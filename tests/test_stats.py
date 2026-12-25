import unittest

from agent_runtime.stats import summarize_run


class StatsTests(unittest.TestCase):

    def test_completed_run(self):
        result = summarize_run({
            "run_id": "r1",
            "status": "COMPLETED",
            "steps": {
                "a": {"status": "COMPLETED", "attempt": 1},
                "b": {"status": "COMPLETED", "attempt": 2},
            },
        })

        self.assertEqual(result["total_steps"], 2)
        self.assertEqual(result["completed_steps"], 2)
        self.assertEqual(result["total_attempts"], 3)
        self.assertEqual(result["repeated_attempts"], 1)
        self.assertEqual(result["completion_rate_pct"], 100.0)

    def test_partial_run(self):
        result = summarize_run({
            "run_id": "r2",
            "status": "OPEN",
            "steps": {
                "a": {"status": "COMPLETED", "attempt": 1},
                "b": {"status": "FAILED", "attempt": 3},
                "c": {"status": "PENDING", "attempt": 0},
                "d": {"status": "RUNNING", "attempt": 1},
            },
        })

        self.assertEqual(result["completed_steps"], 1)
        self.assertEqual(result["failed_steps"], 1)
        self.assertEqual(result["pending_steps"], 1)
        self.assertEqual(result["running_steps"], 1)
        self.assertEqual(result["total_attempts"], 5)
        self.assertEqual(result["repeated_attempts"], 2)
        self.assertEqual(result["completion_rate_pct"], 25.0)

    def test_empty_run(self):
        result = summarize_run({
            "run_id": "empty",
            "status": "OPEN",
            "steps": {},
        })

        self.assertEqual(result["total_steps"], 0)
        self.assertEqual(result["completion_rate_pct"], 0.0)


if __name__ == "__main__":
    unittest.main()
