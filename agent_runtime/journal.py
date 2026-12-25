"""SQLite state projection and append-only execution journal."""

from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3

from .model import RunCancelledError, encode


SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    definition_json TEXT NOT NULL,
    input_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('OPEN', 'COMPLETED'))
);
CREATE TABLE IF NOT EXISTS steps (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    step_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN
        ('PENDING', 'RUNNING', 'FAILED', 'COMPLETED')),
    attempt INTEGER NOT NULL DEFAULT 0,
    result_json TEXT,
    PRIMARY KEY (run_id, step_id),
    UNIQUE (run_id, position)
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    kind TEXT NOT NULL,
    step_id TEXT,
    attempt INTEGER,
    payload_json TEXT NOT NULL,
    occurred_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_by_run ON events(run_id, seq);
CREATE INDEX IF NOT EXISTS events_by_step ON events(run_id, step_id, kind, seq);
-- Additive migration: older databases retain their runs, steps and events.
CREATE TABLE IF NOT EXISTS run_cancellations (
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id),
    finalized INTEGER NOT NULL DEFAULT 0 CHECK (finalized IN (0, 1))
);
"""


class JournalError(RuntimeError):
    pass


class Journal:
    def __init__(self, path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path), timeout=10, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self._definitions = {}
        try:
            self.db.execute("PRAGMA foreign_keys = ON")
            self.db.execute("PRAGMA journal_mode = WAL")
            self.db.execute("PRAGMA synchronous = FULL")
            self.db.executescript(SCHEMA)
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def _event(self, run_id, kind, payload, step_id=None, attempt=None):
        self.db.execute(
            """INSERT INTO events
               (run_id, kind, step_id, attempt, payload_json, occurred_at)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (run_id, kind, step_id, attempt, encode(payload),
             datetime.now(timezone.utc).isoformat()),
        )

    def register(self, run_id, workflow, input_value):
        definition, supplied_input = encode(workflow.definition), encode(input_value)
        with self.transaction():
            row = self.db.execute(
                "SELECT * FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if row is not None:
                if row["definition_json"] != definition or row["input_json"] != supplied_input:
                    raise JournalError("Run ID already exists with a different workflow or input")
                return
            self.db.execute("INSERT INTO runs VALUES (?, ?, ?, 'OPEN')",
                            (run_id, definition, supplied_input))
            self.db.executemany(
                """INSERT INTO steps(run_id, step_id, position, status)
                   VALUES (?, ?, ?, 'PENDING')""",
                [(run_id, step.id, i) for i, step in enumerate(workflow.steps)],
            )
            self._event(run_id, "RUN_CREATED",
                        {"workflow": workflow.definition, "input": input_value})

    def _step(self, run_id, step_id):
        row = self.db.execute(
            "SELECT * FROM steps WHERE run_id = ? AND step_id = ?",
            (run_id, step_id),
        ).fetchone()
        if row is None:
            raise JournalError("Unknown run or step")
        return row

    def completed(self, run_id, step_id):
        row = self._step(run_id, step_id)
        if row["status"] == "COMPLETED":
            return True, json.loads(row["result_json"])
        return False, None

    def _definition(self, run_id):
        """Cache immutable workflow definitions for this journal session."""
        if run_id not in self._definitions:
            row = self.db.execute(
                "SELECT definition_json FROM runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            if row is None:
                raise JournalError("Unknown run: " + run_id)
            self._definitions[run_id] = json.loads(row[0])
        return self._definitions[run_id]

    def start_step(self, run_id, step_id):
        with self.transaction():
            row = self._step(run_id, step_id)
            if row["status"] == "COMPLETED":
                raise JournalError("Completed steps cannot be started again")
            if self.cancellation(run_id) is not None:
                raise RunCancelledError("Workflow cancellation requested")
            definition = self._definition(run_id)
            if "dependencies" in definition:
                deps = definition["dependencies"][step_id]
                for dep in deps:
                    if self._step(run_id, dep)["status"] != "COMPLETED":
                        raise JournalError("Dependency is incomplete: " + dep)
            else:
                blocked = self.db.execute(
                    """SELECT 1 FROM steps WHERE run_id = ? AND position < ?
                       AND status != 'COMPLETED' LIMIT 1""",
                    (run_id, row["position"]),
                ).fetchone()
                if blocked:
                    raise JournalError("Previous steps are incomplete")
            attempt = row["attempt"] + 1
            self.db.execute(
                """UPDATE steps SET status = 'RUNNING', attempt = ?
                   WHERE run_id = ? AND step_id = ?""",
                (attempt, run_id, step_id),
            )
            self._event(run_id, "STEP_STARTED",
                        {"previous_status": row["status"]}, step_id, attempt)
            return attempt

    def _finish_step(self, run_id, step_id, attempt, status, payload, result=None):
        with self.transaction():
            updated = self.db.execute(
                """UPDATE steps SET status = ?, result_json = ?
                   WHERE run_id = ? AND step_id = ?
                   AND status = 'RUNNING' AND attempt = ?""",
                (status, result, run_id, step_id, attempt),
            )
            if updated.rowcount != 1:
                raise JournalError("Attempt is no longer current")
            self._event(run_id, "STEP_" + status, payload, step_id, attempt)

    def complete_step(self, run_id, step_id, attempt, result_json):
        self._finish_step(run_id, step_id, attempt, "COMPLETED",
                          {"result": json.loads(result_json)}, result_json)

    def fail_step(self, run_id, step_id, attempt, error, retryable=False, retry_at=None):
        self._finish_step(run_id, step_id, attempt, "FAILED",
                          {"error": error, "retryable": retryable, "retry_at": retry_at})

    def last_failure(self, run_id, step_id, attempt):
        row = self.db.execute(
            """SELECT payload_json FROM events WHERE run_id = ? AND step_id = ?
               AND kind = 'STEP_FAILED' AND attempt = ? ORDER BY seq DESC LIMIT 1""",
            (run_id, step_id, attempt),
        ).fetchone()
        return json.loads(row[0]) if row is not None else None

    def cancellation(self, run_id):
        row = self.db.execute(
            "SELECT finalized FROM run_cancellations WHERE run_id = ?", (run_id,)
        ).fetchone()
        return None if row is None else bool(row[0])

    def request_cancel(self, run_id):
        with self.transaction():
            run = self.db.execute("SELECT status FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if run is None:
                raise JournalError("Unknown run: " + run_id)
            if run["status"] == "COMPLETED":
                return False
            inserted = self.db.execute(
                "INSERT OR IGNORE INTO run_cancellations(run_id) VALUES (?)", (run_id,)
            )
            if inserted.rowcount:
                self._event(run_id, "RUN_CANCEL_REQUESTED", {})
            return True

    def finalize_cancel(self, run_id):
        """Call only with the exclusive run lock and no executing steps."""
        with self.transaction():
            if self.cancellation(run_id) is not False:
                return
            running = self.db.execute(
                "SELECT step_id, attempt FROM steps WHERE run_id = ? AND status = 'RUNNING'",
                (run_id,),
            ).fetchall()
            for row in running:
                self.db.execute(
                    "UPDATE steps SET status = 'FAILED' WHERE run_id = ? AND step_id = ?",
                    (run_id, row["step_id"]),
                )
                self._event(run_id, "STEP_FAILED", {
                    "error": "Cancelled with uncommitted attempt",
                    "retryable": False, "retry_at": None,
                }, row["step_id"], row["attempt"])
            self.db.execute("UPDATE run_cancellations SET finalized = 1 WHERE run_id = ?", (run_id,))
            self._event(run_id, "RUN_CANCELLED", {})

    def complete_run(self, run_id):
        with self.transaction():
            if self.cancellation(run_id) is not None:
                raise RunCancelledError("Workflow cancellation requested")
            if self.db.execute(
                "SELECT 1 FROM steps WHERE run_id = ? AND status != 'COMPLETED'",
                (run_id,),
            ).fetchone():
                raise JournalError("Cannot complete a run with incomplete steps")
            updated = self.db.execute(
                "UPDATE runs SET status = 'COMPLETED' WHERE run_id = ? AND status = 'OPEN'",
                (run_id,),
            )
            if updated.rowcount:
                self._event(run_id, "RUN_COMPLETED", {})

    def events(self, run_id):
        if not self.db.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone():
            raise JournalError("Unknown run: " + run_id)
        rows = self.db.execute(
            "SELECT * FROM events WHERE run_id = ? ORDER BY seq", (run_id,)
        )
        return [{"seq": r["seq"], "kind": r["kind"],
                 "step_id": r["step_id"], "attempt": r["attempt"],
                 "payload": json.loads(r["payload_json"]), "occurred_at": r["occurred_at"]}
                for r in rows]

    def snapshot(self, run_id):
        # Use one read transaction so the projection and run status agree.
        self.db.execute("BEGIN")
        try:
            run = self.db.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if run is None:
                raise JournalError("Unknown run: " + run_id)
            steps = self.db.execute(
                "SELECT * FROM steps WHERE run_id = ? ORDER BY position", (run_id,)
            ).fetchall()
            cancellation = self.cancellation(run_id)
            status = run["status"] if cancellation is None else (
                "CANCELLED" if cancellation else "CANCELLING")
            result = {
                "run_id": run_id, "workflow": json.loads(run["definition_json"]),
                "input": json.loads(run["input_json"]), "status": status,
                "steps": {r["step_id"]: {"status": r["status"], "attempt": r["attempt"],
                           "result": json.loads(r["result_json"]) if r["result_json"] is not None else None}
                          for r in steps},
            }
            self.db.execute("COMMIT")
            return result
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise


def replay(run_id, events):
    """Rebuild the state from committed events, with no step execution."""
    state = None
    for event in events:
        kind, payload = event["kind"], event["payload"]
        if kind == "RUN_CREATED":
            state = {
                "run_id": run_id, "workflow": payload["workflow"],
                "input": payload["input"], "status": "OPEN",
                "steps": {sid: {"status": "PENDING", "attempt": 0, "result": None}
                          for sid in payload["workflow"]["steps"]},
            }
        elif kind == "RUN_COMPLETED":
            state["status"] = "COMPLETED"
        elif kind == "RUN_CANCEL_REQUESTED":
            state["status"] = "CANCELLING"
        elif kind == "RUN_CANCELLED":
            state["status"] = "CANCELLED"
        elif kind in ("STEP_STARTED", "STEP_FAILED", "STEP_COMPLETED"):
            step = state["steps"][event["step_id"]]
            step["status"] = {"STEP_STARTED": "RUNNING", "STEP_FAILED": "FAILED",
                              "STEP_COMPLETED": "COMPLETED"}[kind]
            step["attempt"] = event["attempt"]
            step["result"] = payload.get("result")
        else:
            raise JournalError("Unknown event kind: " + kind)
    if state is None:
        raise JournalError("Missing RUN_CREATED event")
    return state
