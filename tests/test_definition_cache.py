import json
import tempfile
import unittest
from pathlib import Path

from agent_runtime import Step, Workflow
from agent_runtime.journal import Journal, JournalError


class DefinitionCacheTests(unittest.TestCase):

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "runtime.sqlite3"

    def test_definition_loaded_once_per_run(self):
        workflow = Workflow("cache", "1", (
            Step("a", lambda ctx: 1, ()),
            Step("b", lambda ctx: 2, ("a",)),
        ))

        with Journal(self.path) as journal:
            journal.register("r1", workflow, {})

            queries = []
            journal.db.set_trace_callback(queries.append)

            attempt = journal.start_step("r1", "a")
            journal.complete_step(
                "r1", "a", attempt, json.dumps(1)
            )
            journal.start_step("r1", "b")

            reads = [
                q for q in queries
                if "SELECT definition_json FROM runs" in q
            ]

            self.assertEqual(len(reads), 1)

    def test_cache_isolated_by_run_id(self):
        first = Workflow("first", "1", (
            Step("a", lambda ctx: 1, ()),
        ))

        second = Workflow("second", "1", (
            Step("b", lambda ctx: 2, ()),
        ))

        with Journal(self.path) as journal:
            journal.register("r1", first, {})
            journal.register("r2", second, {})

            journal.start_step("r1", "a")
            journal.start_step("r2", "b")

            self.assertEqual(
                journal._definition("r1")["name"], "first"
            )
            self.assertEqual(
                journal._definition("r2")["name"], "second"
            )

    def test_cached_definition_preserves_dependencies(self):
        workflow = Workflow("deps", "1", (
            Step("a", lambda ctx: 1, ()),
            Step("b", lambda ctx: 2, ("a",)),
        ))

        with Journal(self.path) as journal:
            journal.register("r1", workflow, {})

            attempt = journal.start_step("r1", "a")

            with self.assertRaises(JournalError):
                journal.start_step("r1", "b")

            journal.complete_step(
                "r1", "a", attempt, json.dumps(1)
            )

            self.assertEqual(
                journal.start_step("r1", "b"), 1
            )


if __name__ == "__main__":
    unittest.main()
