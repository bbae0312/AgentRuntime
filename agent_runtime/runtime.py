"""Local durable workflow execution."""

from contextlib import contextmanager
import copy
import fcntl
from hashlib import sha256
import json
from pathlib import Path

from .journal import Journal, replay
from .model import StepContext, encode


class RunBusyError(RuntimeError):
    pass


class StepExecutionError(RuntimeError):
    pass


@contextmanager
def run_lock(db_path, run_id):
    """POSIX process lock, released by the OS even after abrupt process exit."""
    directory = db_path.with_name(db_path.name + ".locks")
    directory.mkdir(parents=True, exist_ok=True)
    filename = sha256(run_id.encode("utf-8")).hexdigest() + ".lock"
    # Never unlink lock files: another process could hold the old inode.
    with (directory / filename).open("a+b") as file:
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RunBusyError("Run already has an active executor: " + run_id) from exc
        try:
            yield
        finally:
            fcntl.flock(file, fcntl.LOCK_UN)


class Runtime:
    def __init__(self, db_path):
        self.db_path = Path(db_path).expanduser().resolve()

    def run(self, workflow, run_id, input_value, fault_hook=None):
        """Resume a run, executing only steps without a committed result.

        The optional hook is for fault-injection tests and demo use.
        """
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("Run ID must be a nonempty string")
        input_value = json.loads(encode(input_value))

        with run_lock(self.db_path, run_id), Journal(self.db_path) as journal:
            journal.register(run_id, workflow, input_value)
            results = {}
            for step in workflow.steps:
                done, saved = journal.completed(run_id, step.id)
                if done:
                    results[step.id] = saved
                    continue

                attempt = journal.start_step(run_id, step.id)
                context = StepContext(
                    run_id, step.id, attempt, workflow.key(run_id, step.id),
                    copy.deepcopy(input_value), copy.deepcopy(results),
                )
                try:
                    result_json = encode(step.execute(context))
                except Exception as exc:
                    journal.fail_step(run_id, step.id, attempt,
                                      type(exc).__name__ + ": " + str(exc))
                    raise StepExecutionError("Step failed: " + step.id) from exc

                if fault_hook is not None:
                    fault_hook("before_commit", context)
                journal.complete_step(run_id, step.id, attempt, result_json)
                if fault_hook is not None:
                    fault_hook("after_commit", context)
                results[step.id] = json.loads(result_json)

            journal.complete_run(run_id)
            return results

    def inspect(self, run_id):
        with Journal(self.db_path) as journal:
            # Events alone give a consistent committed view at one read.
            return replay(run_id, journal.events(run_id))

    def events(self, run_id):
        with Journal(self.db_path) as journal:
            return journal.events(run_id)
