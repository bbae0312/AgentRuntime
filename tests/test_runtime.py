import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from agent_runtime import Runtime, RunBusyError, Step, StepExecutionError, Workflow
from agent_runtime.journal import Journal, JournalError, replay
from agent_runtime.runtime import run_lock


class Crash(BaseException):
    """Simulate stopping the executor without marking a step as failed."""


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "runtime.sqlite3"
        self.runtime = Runtime(self.path)

    def test_resume_after_committed_step(self):
        calls = []

        def plan(ctx):
            calls.append("plan")
            return {"tool": "lookup"}

        def tool(ctx):
            calls.append("tool")
            self.assertEqual(ctx.results["plan"], {"tool": "lookup"})
            return {"value": 42}

        workflow = Workflow("agent", "1", (Step("plan", plan), Step("tool", tool)))

        def crash(phase, ctx):
            if phase == "after_commit" and ctx.step_id == "plan":
                raise Crash()

        with self.assertRaises(Crash):
            self.runtime.run(workflow, "r1", {"question": "what?"}, crash)
        partial = self.runtime.inspect("r1")
        self.assertEqual(partial["steps"]["plan"]["status"], "COMPLETED")
        self.assertEqual(partial["steps"]["tool"]["status"], "PENDING")

        result = Runtime(self.path).run(workflow, "r1", {"question": "what?"})
        self.assertEqual(result["tool"], {"value": 42})
        self.assertEqual(calls, ["plan", "tool"])
        self.assertEqual(self.runtime.inspect("r1")["status"], "COMPLETED")

        # Calling an already completed workflow must be a read of saved results.
        before = self.runtime.events("r1")
        self.assertEqual(self.runtime.run(workflow, "r1", {"question": "what?"}), result)
        self.assertEqual(before, self.runtime.events("r1"))
        self.assertEqual(calls, ["plan", "tool"])

    def test_uncommitted_work_retries_with_same_key(self):
        attempts = []

        def tool(ctx):
            attempts.append((ctx.attempt, ctx.idempotency_key))
            return {"response": ctx.attempt}

        workflow = Workflow("agent", "1", (Step("tool", tool),))
        def crash_before_commit(phase, ctx):
            if phase == "before_commit":
                raise Crash()

        with self.assertRaises(Crash):
            self.runtime.run(workflow, "r1", {}, crash_before_commit)

        self.assertEqual(self.runtime.inspect("r1")["steps"]["tool"]["status"], "RUNNING")
        with Journal(self.path) as journal:
            self.assertEqual(journal.snapshot("r1"), replay("r1", journal.events("r1")))
        self.assertEqual(self.runtime.run(workflow, "r1", {}), {"tool": {"response": 2}})
        self.assertEqual([x[0] for x in attempts], [1, 2])
        self.assertEqual(attempts[0][1], attempts[1][1])
        self.assertNotEqual(workflow.key("r1", "tool"), workflow.key("r2", "tool"))

    def test_failure_is_recorded_and_resumable(self):
        def tool(ctx):
            if ctx.attempt == 1:
                raise TimeoutError("tool unavailable")
            return "ok"

        workflow = Workflow("agent", "1", (Step("tool", tool),))
        with self.assertRaises(StepExecutionError):
            self.runtime.run(workflow, "r1", {})
        state = self.runtime.inspect("r1")["steps"]["tool"]
        self.assertEqual(state["status"], "FAILED")
        self.assertEqual(state["attempt"], 1)
        failures = [e for e in self.runtime.events("r1") if e["kind"] == "STEP_FAILED"]
        self.assertIn("TimeoutError", failures[0]["payload"]["error"])
        self.assertEqual(self.runtime.run(workflow, "r1", {}), {"tool": "ok"})

    def test_input_or_workflow_change_rejected(self):
        workflow = Workflow("agent", "1", (Step("tool", lambda ctx: 1),))
        self.runtime.run(workflow, "r1", {"a": 1, "b": 2})
        # Object key ordering is immaterial.
        self.assertEqual(self.runtime.run(workflow, "r1", {"b": 2, "a": 1}), {"tool": 1})
        for changed, data in [
            (workflow, {"a": 2}),
            (Workflow("agent", "2", workflow.steps), {"a": 1, "b": 2}),
            (Workflow("agent", "1", (Step("different", lambda ctx: 1),)), {"a": 1, "b": 2}),
        ]:
            with self.subTest(workflow=changed.version, data=data):
                with self.assertRaises(JournalError):
                    self.runtime.run(changed, "r1", data)

    def test_none_result_and_json_roundtrip(self):
        def check(ctx):
            self.assertEqual(ctx.results["first"], ["tuple", 1])
            self.assertIsNone(ctx.results["second"])
            return True

        workflow = Workflow("agent", "1", (
            Step("first", lambda ctx: ("tuple", 1)),
            Step("second", lambda ctx: None),
            Step("check", check),
        ))
        initial = self.runtime.run(workflow, "r1", {})
        self.assertEqual(initial, {"first": ["tuple", 1], "second": None, "check": True})
        self.assertEqual(self.runtime.run(workflow, "r1", {}), initial)

    def test_invalid_json_result_records_failure(self):
        workflow = Workflow("agent", "1", (Step("tool", lambda ctx: float("nan")),))
        with self.assertRaises(StepExecutionError):
            self.runtime.run(workflow, "r1", {})
        self.assertEqual(self.runtime.inspect("r1")["steps"]["tool"]["status"], "FAILED")

    def test_projection_matches_event_replay(self):
        workflow = Workflow("agent", "1", (Step("tool", lambda ctx: {"value": 9}),))
        self.runtime.run(workflow, "r1", {})
        with Journal(self.path) as journal:
            self.assertEqual(journal.snapshot("r1"), replay("r1", journal.events("r1")))

    def test_outdated_attempt_cannot_commit(self):
        workflow = Workflow("agent", "1", (Step("tool", lambda ctx: 1),))
        with Journal(self.path) as journal:
            journal.register("r1", workflow, {})
            old = journal.start_step("r1", "tool")
            current = journal.start_step("r1", "tool")
            with self.assertRaises(JournalError):
                journal.complete_step("r1", "tool", old, json.dumps("stale"))
            journal.complete_step("r1", "tool", current, json.dumps("current"))
            self.assertEqual(journal.completed("r1", "tool"), (True, "current"))

    def test_state_and_event_rollback_together(self):
        workflow = Workflow("agent", "1", (Step("tool", lambda ctx: 1),))
        with Journal(self.path) as journal:
            journal.register("r1", workflow, {})
            attempt = journal.start_step("r1", "tool")
            with patch.object(journal, "_event", side_effect=RuntimeError("write failure")):
                with self.assertRaises(RuntimeError):
                    journal.complete_step("r1", "tool", attempt, json.dumps(1))
            self.assertEqual(journal.snapshot("r1")["steps"]["tool"]["status"], "RUNNING")
            self.assertEqual([e["kind"] for e in journal.events("r1")],
                             ["RUN_CREATED", "STEP_STARTED"])
            journal.complete_step("r1", "tool", attempt, json.dumps(1))
            self.assertEqual(journal.completed("r1", "tool"), (True, 1))

    def test_run_lock_blocks_second_executor(self):
        workflow = Workflow("agent", "1", (Step("tool", lambda ctx: 1),))
        with run_lock(self.path, "r1"):
            with self.assertRaises(RunBusyError):
                self.runtime.run(workflow, "r1", {})
            self.assertEqual(self.runtime.run(workflow, "r2", {}), {"tool": 1})
        self.assertEqual(self.runtime.run(workflow, "r1", {}), {"tool": 1})

    def test_context_mutation_cannot_change_persisted_results(self):
        def modify(ctx):
            ctx.input["task"] = "modified"
            ctx.results["first"]["x"] = -1
            return "ok"

        workflow = Workflow("agent", "1", (
            Step("first", lambda ctx: {"x": 1}),
            Step("modify", modify),
        ))
        results = self.runtime.run(workflow, "id", {"task": "original"})
        self.assertEqual(results["first"], {"x": 1})
        self.assertEqual(self.runtime.inspect("id")["input"], {"task": "original"})

    def test_duplicate_step_ids_rejected(self):
        step = Step("same", lambda ctx: 1)
        with self.assertRaises(ValueError):
            Workflow("agent", "1", (step, step))
