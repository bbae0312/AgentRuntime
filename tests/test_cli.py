import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class CrashRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name) / "runtime.sqlite3"

    def command(self, *args):
        return subprocess.run(
            [sys.executable, "-m", "agent_runtime", "--db", str(self.db), *args],
            cwd=ROOT, capture_output=True, text=True, timeout=20,
        )

    def test_abrupt_exit_after_commit(self):
        stopped = self.command("demo", "--run-id", "after", "--crash-after", "lookup")
        self.assertEqual(stopped.returncode, 75, stopped.stderr)
        state = json.loads(self.command("inspect", "--run-id", "after").stdout)
        self.assertEqual(state["status"], "OPEN")
        self.assertEqual(state["steps"]["lookup"]["status"], "COMPLETED")
        resumed = self.command("demo", "--run-id", "after")
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertIn("recommendation", json.loads(resumed.stdout)["summarize"])
        events = json.loads(self.command("events", "--run-id", "after").stdout)
        self.assertEqual([e["step_id"] for e in events if e["kind"] == "STEP_STARTED"],
                         ["plan", "lookup", "summarize"])

    def test_abrupt_exit_before_commit(self):
        stopped = self.command("demo", "--run-id", "before", "--crash-before", "lookup")
        self.assertEqual(stopped.returncode, 75, stopped.stderr)
        self.assertEqual(self.command("demo", "--run-id", "before").returncode, 0)
        events = json.loads(self.command("events", "--run-id", "before").stdout)
        starts = [(e["step_id"], e["attempt"]) for e in events if e["kind"] == "STEP_STARTED"]
        self.assertEqual(starts, [("plan", 1), ("lookup", 1), ("lookup", 2), ("summarize", 1)])

    def test_crash_after_final_step_before_run_completion(self):
        self.assertEqual(self.command("demo", "--crash-after", "summarize").returncode, 75)
        self.assertEqual(self.command("demo").returncode, 0)
        state = json.loads(self.command("inspect").stdout)
        self.assertEqual(state["status"], "COMPLETED")
        self.assertEqual([s["attempt"] for s in state["steps"].values()], [1, 1, 1])
