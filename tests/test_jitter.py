import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

from agent_runtime import Runtime, RetryPolicy, RetryableError, Step, StepExecutionError, Workflow
from agent_runtime.journal import Journal, JournalError, replay


class JitterTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "retry.sqlite3"

    def test_bounded_exponential_windows(self):
        policy = RetryPolicy(initial_delay=1, multiplier=2.0, max_delay=3, jitter="full")
        with patch("agent_runtime.model.uniform", side_effect=[0, 1, 3, 2]) as draw:
            self.assertEqual([policy.delay(i) for i in (1, 2, 3, 2000)], [0, 1, 3, 2])
            self.assertEqual(draw.call_args_list, [call(0, 1), call(0, 2), call(0, 3), call(0, 3)])

    def test_default_and_zero_delays_need_no_randomness(self):
        with patch("agent_runtime.model.uniform") as draw:
            self.assertEqual(RetryPolicy().delay(2), 0.2)
            self.assertEqual(RetryPolicy(initial_delay=0, jitter="full").delay(2), 0)
            draw.assert_not_called()
        for value in ("random", True, None):
            with self.assertRaises(ValueError):
                RetryPolicy(jitter=value)

    def test_legacy_definition_and_policy_change(self):
        def workflow(policy):
            return Workflow("jobs", "1", (Step("fetch", lambda _: 1, retry=policy),))

        original = workflow(RetryPolicy())
        self.assertEqual(original.definition["policies"]["fetch"]["retry"], {
            "max_attempts": 3, "initial_delay": 0.1, "multiplier": 2.0, "max_delay": 5.0,
        })
        Runtime(self.db).run(original, "run", {})
        with self.assertRaises(JournalError):
            Runtime(self.db).run(workflow(RetryPolicy(jitter="full")), "run", {})

    def test_restart_waits_only_until_original_sampled_deadline(self):
        def fetch(ctx):
            if ctx.attempt == 1:
                raise RetryableError("busy")
            return ctx.attempt

        policy = RetryPolicy(initial_delay=1, jitter="full")
        workflow = Workflow("jobs", "1", (Step("fetch", fetch, retry=policy),))
        with patch("agent_runtime.model.uniform", return_value=0.25) as draw:
            with patch("agent_runtime.runtime.time", return_value=100.0), patch(
                "agent_runtime.runtime.sleep", side_effect=InterruptedError
            ), self.assertRaises(InterruptedError):
                Runtime(self.db).run(workflow, "run", {})
            with Journal(self.db) as journal:
                self.assertEqual(journal.last_failure("run", "fetch", 1)["retry_at"], 100.25)

            # Simulate resuming 1/32 second before the persisted deadline.
            clock = [100.21875]

            def advance(seconds):
                self.assertEqual(seconds, 0.03125)
                clock[0] += seconds

            with patch("agent_runtime.runtime.time", side_effect=lambda: clock[0]), patch(
                "agent_runtime.runtime.sleep", side_effect=advance
            ) as wait:
                self.assertEqual(Runtime(self.db).run(workflow, "run", {}), {"fetch": 2})
                wait.assert_called_once_with(0.03125)
            draw.assert_called_once_with(0, 1)
        with Journal(self.db) as journal:
            self.assertEqual(journal.snapshot("run"), replay("run", journal.events("run")))

    def test_exhausted_attempt_does_not_sample(self):
        def fail(ctx):
            raise RetryableError("busy")

        policy = RetryPolicy(max_attempts=1, jitter="full")
        workflow = Workflow("jobs", "1", (Step("fetch", fail, retry=policy),))
        with patch("agent_runtime.model.uniform") as draw:
            with self.assertRaises(StepExecutionError):
                Runtime(self.db).run(workflow, "run", {})
            draw.assert_not_called()
