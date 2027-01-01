"""Deterministic journal fixtures with overlapping attempts and retries."""

from datetime import datetime, timedelta, timezone
import unittest

from agent_runtime.profile import profile_run


def event(kind, step=None, ms=0, attempt=1, **payload):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return {"kind": kind, "step_id": step, "attempt": attempt,
            "occurred_at": (start + timedelta(milliseconds=ms)).isoformat(),
            "payload": payload}


def created(ids, deps=None):
    workflow = {"steps": ids}
    if deps is not None:
        workflow["dependencies"] = deps
    return event("RUN_CREATED", workflow=workflow, input={})


class ProfileTests(unittest.TestCase):
    def test_parallel_work_is_not_added_to_path(self):
        deps = {"end": ["a", "b"], "a": ["start"], "b": ["start"], "start": []}
        report = profile_run("fork", [
            created(list(deps), deps),
            event("STEP_STARTED", "start", 0), event("STEP_COMPLETED", "start", 2),
            event("STEP_STARTED", "a", 2), event("STEP_STARTED", "b", 2),
            event("STEP_COMPLETED", "a", 7), event("STEP_COMPLETED", "b", 10),
            event("STEP_STARTED", "end", 10), event("STEP_COMPLETED", "end", 13),
            event("RUN_COMPLETED"),
        ])
        self.assertEqual(report["total_work_ms"], 18)
        self.assertEqual(report["critical_path"],
                         {"steps": ["start", "b", "end"], "duration_ms": 13})

    def test_retry_includes_failed_work_and_excludes_backoff(self):
        report = profile_run("retry", [
            created(["a"]),
            event("STEP_STARTED", "a", 0), event("STEP_FAILED", "a", 2),
            event("STEP_STARTED", "a", 102, 2), event("STEP_COMPLETED", "a", 105, 2),
            event("RUN_COMPLETED"),
        ])
        self.assertEqual(report["step_ms"], {"a": 5})
        self.assertEqual(report["critical_path"]["duration_ms"], 5)

    def test_tied_sinks_use_definition_order(self):
        report = profile_run("tie", [
            created(["a", "b"], {"a": [], "b": []}),
            event("STEP_STARTED", "b", 0), event("STEP_STARTED", "a", 0),
            event("STEP_COMPLETED", "b", 1), event("STEP_COMPLETED", "a", 1),
            event("RUN_COMPLETED"),
        ])
        self.assertEqual(report["critical_path"]["steps"], ["a"])

    def test_clock_reversal_suppresses_estimate(self):
        report = profile_run("clock", [
            created(["a"]), event("STEP_STARTED", "a", 5),
            event("STEP_COMPLETED", "a", 2), event("RUN_COMPLETED"),
        ])
        self.assertEqual(report["unmeasured_attempts"], 1)
        self.assertIsNone(report["critical_path"])
        self.assertEqual(report["total_work_ms"], 0)

    def test_incomplete_and_cancelled_runs_have_no_final_path(self):
        events = [created(["a", "b"]), event("STEP_STARTED", "a", 1),
                  event("STEP_COMPLETED", "a", 3)]
        for ending in ([], [event("RUN_CANCEL_REQUESTED"), event("RUN_CANCELLED")]):
            report = profile_run("partial", events + ending)
            self.assertIsNone(report["critical_path"])
            self.assertEqual(report["step_ms"], {"a": 2, "b": 0})
