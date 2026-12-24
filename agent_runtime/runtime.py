"""Local durable workflow execution."""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
import copy
import fcntl
from hashlib import sha256
from heapq import heappop, heappush
import json
from pathlib import Path
from threading import Event
from time import monotonic, sleep, time

from .journal import Journal, JournalError, replay
from .model import RetryableError, RunCancelledError, StepContext, encode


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
    def __init__(self, db_path, max_workers=1):
        self.db_path = Path(db_path).expanduser().resolve()
        if type(max_workers) is not int or max_workers < 1:
            raise ValueError("max_workers must be a positive integer")
        self.max_workers = max_workers

    @staticmethod
    def _execute(step, context):
        context.check_cancelled()
        context.check_deadline()
        result = encode(step.execute(context))
        # A late result is rejected. Arbitrary Python code cannot be killed safely.
        context.check_deadline()
        return result

    def run(self, workflow, run_id, input_value, fault_hook=None):
        """Run or resume a bounded, local DAG scheduler.

        The coordinator alone writes the journal. Workers execute user code
        outside database transactions. Completed results unlock dependents.
        """
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("Run ID must be a nonempty string")
        input_value = json.loads(encode(input_value))
        with run_lock(self.db_path, run_id), Journal(self.db_path) as journal:
            journal.register(run_id, workflow, input_value)
            try:
                return self._schedule(journal, workflow, run_id, input_value, fault_hook)
            except RunCancelledError:
                journal.finalize_cancel(run_id)
                raise

    def _schedule(self, journal, workflow, run_id, input_value, fault_hook):
        snapshot = journal.snapshot(run_id)
        states = snapshot["steps"]
        steps = {step.id: step for step in workflow.steps}
        order = {sid: index for index, sid in enumerate(steps)}
        dependencies = workflow.dependencies
        results = {sid: state["result"] for sid, state in states.items()
                   if state["status"] == "COMPLETED"}
        if journal.cancellation(run_id) is not None:
            raise RunCancelledError("Workflow has been cancelled")

        children = {sid: [] for sid in steps}
        remaining = {}
        for sid, deps in dependencies.items():
            for dep in deps:
                children[dep].append(sid)
            if sid not in results:
                remaining[sid] = sum(dep not in results for dep in deps)

        ready = []
        active = {}
        stopped = Event()
        failure = None

        def enqueue(sid):
            nonlocal failure
            state, policy = states[sid], steps[sid].retry
            due = 0.0
            if policy is not None:
                if state["attempt"] >= policy.max_attempts:
                    failure = failure or StepExecutionError("Attempt budget exhausted: " + sid)
                    return
                if state["status"] == "FAILED":
                    previous = journal.last_failure(run_id, sid, state["attempt"])
                    if not previous or not previous.get("retryable"):
                        failure = failure or StepExecutionError("Non-retryable failure: " + sid)
                        return
                    due = previous.get("retry_at") or 0.0
            heappush(ready, (due, order[sid], sid))

        for sid, count in remaining.items():
            if count == 0:
                enqueue(sid)

        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            while active or (ready and failure is None and not stopped.is_set()):
                if journal.cancellation(run_id) is not None:
                    stopped.set()

                while (ready and not stopped.is_set() and failure is None
                       and len(active) < self.max_workers and ready[0][0] <= time()):
                    _, _, sid = heappop(ready)
                    step = steps[sid]
                    try:
                        attempt = journal.start_step(run_id, sid)
                    except RunCancelledError:
                        stopped.set()
                        break
                    states[sid].update(status="RUNNING", attempt=attempt)
                    deadline = None if step.timeout_seconds is None else monotonic() + step.timeout_seconds
                    ctx = StepContext(
                        run_id, sid, attempt, workflow.key(run_id, sid), copy.deepcopy(input_value),
                        {dep: copy.deepcopy(results[dep]) for dep in workflow.context_ids(sid)},
                        deadline, stopped,
                    )
                    future = pool.submit(self._execute, step, ctx)
                    active[future] = ctx

                if not active:
                    if stopped.is_set() or failure is not None or not ready:
                        break
                    sleep(min(0.05, max(0.0, ready[0][0] - time())))
                    continue

                timeout = 0.05
                if ready and len(active) < self.max_workers and failure is None and not stopped.is_set():
                    timeout = min(timeout, max(0.0, ready[0][0] - time()))
                finished, _ = wait(active, timeout=timeout, return_when=FIRST_COMPLETED)
                for future in sorted(finished, key=lambda f: order[active[f].step_id]):
                    ctx = active.pop(future)
                    sid, attempt = ctx.step_id, ctx.attempt
                    step = steps[sid]
                    try:
                        result_json = future.result()
                    except Exception as exc:
                        retryable = isinstance(exc, (RetryableError, TimeoutError, ConnectionError))
                        auto_retry = (step.retry is not None and retryable
                                      and attempt < step.retry.max_attempts)
                        retry_at = time() + step.retry.delay(attempt) if auto_retry else None
                        journal.fail_step(run_id, sid, attempt,
                                          type(exc).__name__ + ": " + str(exc), retryable, retry_at)
                        states[sid]["status"] = "FAILED"
                        if auto_retry:
                            enqueue(sid)
                        elif not stopped.is_set() and failure is None:
                            failure = StepExecutionError("Step failed: " + sid)
                            failure.__cause__ = exc
                        continue

                    if fault_hook is not None:
                        fault_hook("before_commit", ctx)
                    journal.complete_step(run_id, sid, attempt, result_json)
                    if fault_hook is not None:
                        fault_hook("after_commit", ctx)
                    results[sid] = json.loads(result_json)
                    states[sid]["status"] = "COMPLETED"
                    for child in children[sid]:
                        if child in results:
                            continue
                        remaining[child] -= 1
                        if remaining[child] == 0:
                            enqueue(child)

        if stopped.is_set() or journal.cancellation(run_id) is not None:
            raise RunCancelledError("Workflow cancellation requested")
        if failure is not None:
            raise failure
        if len(results) != len(steps):
            raise JournalError("Scheduler stalled with incomplete dependencies")
        journal.complete_run(run_id)
        return {sid: results[sid] for sid in steps}

    def cancel(self, run_id):
        with Journal(self.db_path) as journal:
            requested = journal.request_cancel(run_id)
        if requested:
            try:
                with run_lock(self.db_path, run_id), Journal(self.db_path) as journal:
                    journal.finalize_cancel(run_id)
            except RunBusyError:
                # Active coordinator observes the request and drains admitted work.
                pass
        return self.inspect(run_id)

    def inspect(self, run_id):
        with Journal(self.db_path) as journal:
            return replay(run_id, journal.events(run_id))

    def events(self, run_id):
        with Journal(self.db_path) as journal:
            return journal.events(run_id)
