import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest

from agent_runtime import (
    Runtime, RetryPolicy, RetryableError, RunCancelledError,
    Step, StepExecutionError, Workflow,
)
from agent_runtime.journal import Journal, JournalError, replay


class DagTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name) / "runtime.sqlite3"

    def assert_projection(self, run_id):
        with Journal(self.db) as journal:
            self.assertEqual(journal.snapshot(run_id), replay(run_id, journal.events(run_id)))

    def test_diamond_parallel_and_direct_dependencies(self):
        parallel = threading.Barrier(2, timeout=5)

        def branch(ctx):
            self.assertEqual(ctx.results, {"root": 4})
            parallel.wait()
            return ctx.results["root"] + 1

        def join(ctx):
            self.assertEqual(ctx.results, {"left": 5, "right": 5})
            return sum(ctx.results.values())

        # A join can appear before its dependencies in the definition.
        workflow = Workflow("diamond", "1", (
            Step("join", join, ("left", "right")),
            Step("right", branch, ("root",)),
            Step("left", branch, ("root",)),
            Step("root", lambda _: 4, ()),
        ))
        results = Runtime(self.db, 2).run(workflow, "diamond", {})
        self.assertEqual(results["join"], 10)
        self.assert_projection("diamond")
        events = Runtime(self.db).events("diamond")
        seq = {(e["step_id"], e["kind"]): e["seq"] for e in events if e["step_id"]}
        self.assertLess(max(seq[(sid, "STEP_STARTED")] for sid in ("left", "right")),
                        min(seq[(sid, "STEP_COMPLETED")] for sid in ("left", "right")))
        self.assertLess(max(seq[(sid, "STEP_COMPLETED")] for sid in ("left", "right")),
                        seq[("join", "STEP_STARTED")])

    def test_cycles_missing_duplicate_and_mixed_dependencies(self):
        fn = lambda ctx: None
        bad_definitions = (
            (Step("a", fn, ("missing",)),),
            (Step("a", fn, ("a",)),),
            (Step("a", fn, ("b",)), Step("b", fn, ("a",))),
            (Step("a", fn, ()), Step("b", fn, ("a", "a"))),
            (Step("a", fn), Step("b", fn, ())),
        )
        for definition in bad_definitions:
            with self.subTest(steps=definition), self.assertRaises(ValueError):
                Workflow("bad", "1", definition)

    def test_worker_limit(self):
        running = peak = 0
        guard = threading.Lock()

        def task(ctx):
            nonlocal running, peak
            with guard:
                running += 1
                peak = max(peak, running)
            time.sleep(0.015)
            with guard:
                running -= 1
            return ctx.step_id

        workflow = Workflow("wide", "1", tuple(Step(str(i), task, ()) for i in range(12)))
        self.assertEqual(len(Runtime(self.db, 3).run(workflow, "wide", {})), 12)
        self.assertLessEqual(peak, 3)
        self.assertGreaterEqual(peak, 2)

    def test_dependency_enforced_by_journal(self):
        workflow = Workflow("graph", "1", (
            Step("join", lambda _: None, ("root",)),
            Step("root", lambda _: None, ()),
        ))
        with Journal(self.db) as journal:
            journal.register("graph", workflow, {})
            with self.assertRaises(JournalError):
                journal.start_step("graph", "join")
            attempt = journal.start_step("graph", "root")
            journal.complete_step("graph", "root", attempt, json.dumps(1))
            self.assertEqual(journal.start_step("graph", "join"), 1)

    def test_dag_definition_or_policy_change_rejected(self):
        first = Workflow("graph", "1", (
            Step("a", lambda _: 1, ()), Step("b", lambda _: 2, ("a",)),
        ))
        runtime = Runtime(self.db)
        runtime.run(first, "graph", {})
        for changed in (
            Workflow("graph", "1", (Step("a", lambda _: 1, ()), Step("b", lambda _: 2, ()))),
            Workflow("graph", "1", (Step("a", lambda _: 1, (), RetryPolicy()),
                                    Step("b", lambda _: 2, ("a",)))),
        ):
            with self.assertRaises(JournalError):
                runtime.run(changed, "graph", {})

    def test_parallel_failure_preserves_committed_sibling(self):
        barrier = threading.Barrier(2, timeout=5)
        calls = []

        def bad(ctx):
            if ctx.attempt == 1:
                barrier.wait()
                raise ValueError("deliberate failure")
            return "fixed"

        def good(ctx):
            calls.append(ctx.attempt)
            barrier.wait()
            return "saved"

        workflow = Workflow("graph", "1", (
            Step("bad", bad, ()), Step("good", good, ()),
            Step("join", lambda c: c.results, ("bad", "good")),
        ))
        runtime = Runtime(self.db, 2)
        with self.assertRaises(StepExecutionError):
            runtime.run(workflow, "graph", {})
        state = runtime.inspect("graph")
        self.assertEqual(state["steps"]["good"]["status"], "COMPLETED")
        self.assertEqual(state["steps"]["join"]["status"], "PENDING")
        resumed = runtime.run(workflow, "graph", {})
        self.assertEqual(resumed["join"], {"bad": "fixed", "good": "saved"})
        self.assertEqual(calls, [1])

    def test_transient_failure_retries_with_stable_key(self):
        starts = []

        def transient(ctx):
            starts.append((ctx.attempt, ctx.idempotency_key))
            if ctx.attempt < 3:
                raise RetryableError("temporarily unavailable")
            return "ok"

        workflow = Workflow("retry", "1", (
            Step("task", transient, (), RetryPolicy(3, 0.0)),
        ))
        runtime = Runtime(self.db)
        self.assertEqual(runtime.run(workflow, "retry", {}), {"task": "ok"})
        self.assertEqual([attempt for attempt, _ in starts], [1, 2, 3])
        self.assertEqual(len({key for _, key in starts}), 1)
        self.assert_projection("retry")

    def test_retry_budget_survives_resume_and_permanent_error(self):
        runtime = Runtime(self.db)
        for error, expected in ((RetryableError("transient"), 2), (ValueError("bad input"), 1)):
            def fail(_):
                raise error
            run_id = str(expected)
            workflow = Workflow("retry", "1", (Step("task", fail, (), RetryPolicy(2, 0)),))
            for _ in range(2):
                with self.assertRaises(StepExecutionError):
                    runtime.run(workflow, run_id, {})
                self.assertEqual(runtime.inspect(run_id)["steps"]["task"]["attempt"], expected)

    def test_retry_schedule_is_read_after_process_restart(self):
        observed = []
        def task(ctx):
            observed.append(time.time())
            return "ok"

        workflow = Workflow("retry", "1", (Step("task", task, (), RetryPolicy(3, 0.1)),))
        with Journal(self.db) as journal:
            journal.register("retry", workflow, {})
            fresh = journal.start_step("retry", "task")
            due = time.time() + 0.12
            journal.fail_step("retry", "task", fresh, "transient", True, due)
        self.assertEqual(Runtime(self.db).run(workflow, "retry", {}), {"task": "ok"})
        self.assertGreaterEqual(observed[0], due)

    def test_deadline_rejects_late_result(self):
        def late(_):
            time.sleep(0.025)
            return "late"

        workflow = Workflow("timeout", "1", (Step("task", late, (), timeout_seconds=0.005),))
        runtime = Runtime(self.db)
        with self.assertRaises(StepExecutionError):
            runtime.run(workflow, "timeout", {})
        failure = next(e for e in runtime.events("timeout") if e["kind"] == "STEP_FAILED")
        self.assertIn("TimeoutError", failure["payload"]["error"])

    def test_cancel_running_run_drains_and_prevents_new_work(self):
        entered, release = threading.Event(), threading.Event()
        errors = []

        def slow(_):
            entered.set()
            if not release.wait(5):
                raise AssertionError("test failed to release step")
            return "saved"

        workflow = Workflow("cancel", "1", (
            Step("active", slow, ()),
            Step("child", lambda _: self.fail("child started after cancellation"), ("active",)),
        ))
        runtime = Runtime(self.db)

        def execute():
            try:
                runtime.run(workflow, "cancel", {})
            except BaseException as exc:
                errors.append(exc)

        worker = threading.Thread(target=execute)
        worker.start()
        try:
            self.assertTrue(entered.wait(5))
            self.assertEqual(runtime.cancel("cancel")["status"], "CANCELLING")
        finally:
            release.set()
            worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], RunCancelledError)
        state = runtime.inspect("cancel")
        self.assertEqual(state["status"], "CANCELLED")
        self.assertEqual(state["steps"]["active"]["status"], "COMPLETED")
        self.assertEqual(state["steps"]["child"]["status"], "PENDING")
        with self.assertRaises(RunCancelledError):
            runtime.run(workflow, "cancel", {})
        self.assert_projection("cancel")

    def test_cancel_interrupted_run_and_completed_run(self):
        workflow = Workflow("cancel", "1", (Step("task", lambda _: 1, ()),))
        runtime = Runtime(self.db)
        with Journal(self.db) as journal:
            journal.register("interrupted", workflow, {})
            journal.start_step("interrupted", "task")
        cancelled = runtime.cancel("interrupted")
        self.assertEqual(cancelled["status"], "CANCELLED")
        self.assertEqual(cancelled["steps"]["task"]["status"], "FAILED")
        self.assert_projection("interrupted")
        runtime.run(workflow, "complete", {})
        before = runtime.events("complete")
        self.assertEqual(runtime.cancel("complete")["status"], "COMPLETED")
        self.assertEqual(before, runtime.events("complete"))

    def test_existing_database_additive_migration(self):
        old_workflow = Workflow("legacy", "1", (Step("a", lambda c: 1), Step("b", lambda c: 2)))
        with Journal(self.db) as journal:
            journal.register("old", old_workflow, {})
            attempt = journal.start_step("old", "a")
            journal.complete_step("old", "a", attempt, "1")
        with sqlite3.connect(str(self.db)) as connection:
            connection.execute("DROP TABLE run_cancellations")
            connection.execute("DROP INDEX events_by_step")
        new_workflow = Workflow("legacy", "1", (
            Step("a", lambda c: self.fail("committed step executed")), Step("b", lambda c: 2),
        ))
        self.assertEqual(Runtime(self.db).run(new_workflow, "old", {}), {"a": 1, "b": 2})
        self.assert_projection("old")
