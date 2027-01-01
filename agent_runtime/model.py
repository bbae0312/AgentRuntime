"""Versioned workflow definitions, dependency validation and execution context."""

from collections import deque
from dataclasses import asdict, dataclass, field
from hashlib import sha256
import json
from math import isfinite
from random import uniform
from threading import Event
from time import monotonic
from typing import Any, Callable, Dict, Optional, Tuple


def encode(value: Any) -> str:
    """Stable, strict JSON for persisted inputs, outputs and comparisons."""
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)


class RunCancelledError(RuntimeError):
    """Cancellation has been requested for this workflow."""


class RetryableError(RuntimeError):
    """An explicitly transient tool or model error."""


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    initial_delay: float = 0.1
    multiplier: float = 2.0
    max_delay: float = 5.0
    jitter: str = "none"

    def __post_init__(self):
        if self.jitter not in ("none", "full"):
            raise ValueError("jitter must be 'none' or 'full'")
        if type(self.max_attempts) is not int or self.max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        for name in ("initial_delay", "multiplier", "max_delay"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value):
                raise ValueError(name + " must be finite")
        if self.initial_delay < 0 or self.max_delay < self.initial_delay or self.multiplier < 1:
            raise ValueError("Invalid retry delays")

    def delay(self, failed_attempt):
        if self.initial_delay == 0:
            return 0.0
        try:
            cap = min(self.max_delay, self.initial_delay * self.multiplier ** (failed_attempt - 1))
        except OverflowError:
            cap = self.max_delay
        return uniform(0.0, cap) if self.jitter == "full" else cap

    def definition(self):
        policy = asdict(self)
        # Journals written before jitter was introduced omit this field.
        if self.jitter == "none":
            del policy["jitter"]
        return policy


@dataclass(frozen=True)
class StepContext:
    run_id: str
    step_id: str
    attempt: int
    idempotency_key: str
    input: Any
    results: Dict[str, Any]
    deadline: Optional[float] = field(default=None, repr=False)
    cancel_event: Optional[Event] = field(default=None, repr=False, compare=False)

    def remaining_seconds(self):
        return None if self.deadline is None else max(0.0, self.deadline - monotonic())

    def check_deadline(self):
        if self.deadline is not None and monotonic() >= self.deadline:
            raise TimeoutError("Step deadline exceeded")

    def check_cancelled(self):
        if self.cancel_event is not None and self.cancel_event.is_set():
            raise RunCancelledError("Workflow cancellation requested")


@dataclass(frozen=True)
class Step:
    id: str
    execute: Callable[[StepContext], Any]
    # None retains the original sequential API. Explicit DAGs use tuples.
    depends_on: Optional[Tuple[str, ...]] = None
    retry: Optional[RetryPolicy] = None
    timeout_seconds: Optional[float] = None

    def __post_init__(self):
        if self.depends_on is not None:
            if isinstance(self.depends_on, str):
                raise ValueError("depends_on must be a sequence of step IDs")
            object.__setattr__(self, "depends_on", tuple(self.depends_on))
        if self.retry is not None and not isinstance(self.retry, RetryPolicy):
            raise ValueError("retry must be a RetryPolicy")
        if self.timeout_seconds is not None:
            timeout = self.timeout_seconds
            if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                    or not isfinite(timeout) or timeout <= 0):
                raise ValueError("timeout_seconds must be finite and positive")


@dataclass(frozen=True)
class Workflow:
    name: str
    version: str
    steps: Tuple[Step, ...]
    _legacy: bool = field(init=False, repr=False, compare=False)
    _dependencies: Dict[str, Tuple[str, ...]] = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        object.__setattr__(self, "steps", tuple(self.steps))
        if (not isinstance(self.name, str) or not self.name.strip()
                or not isinstance(self.version, str) or not self.version.strip()
                or not self.steps):
            raise ValueError("A workflow needs a name, version and at least one step")
        ids = [step.id for step in self.steps]
        if any(not isinstance(s, str) or not s.strip() for s in ids):
            raise ValueError("Step IDs must be nonempty strings")
        if len(ids) != len(set(ids)):
            raise ValueError("Step IDs must be unique")
        if any(not callable(step.execute) for step in self.steps):
            raise ValueError("Each step must be callable")

        legacy = all(step.depends_on is None for step in self.steps)
        if not legacy and any(step.depends_on is None for step in self.steps):
            raise ValueError("An explicit DAG must declare dependencies for every step")
        positions = {sid: i for i, sid in enumerate(ids)}
        dependencies = {}
        for i, step in enumerate(self.steps):
            deps = ((ids[i - 1],) if i else ()) if legacy else step.depends_on
            if any(not isinstance(dep, str) or dep not in positions for dep in deps):
                raise ValueError("Unknown dependency for " + step.id)
            if len(deps) != len(set(deps)) or step.id in deps:
                raise ValueError("Duplicate or self dependency for " + step.id)
            dependencies[step.id] = tuple(sorted(deps, key=positions.__getitem__))

        # Topological validation in O(V + E) after dependency normalization.
        remaining = {sid: len(deps) for sid, deps in dependencies.items()}
        children = {sid: [] for sid in ids}
        for sid, deps in dependencies.items():
            for dep in deps:
                children[dep].append(sid)
        queue = deque(sid for sid in ids if remaining[sid] == 0)
        visited = 0
        while queue:
            sid = queue.popleft()
            visited += 1
            for child in children[sid]:
                remaining[child] -= 1
                if remaining[child] == 0:
                    queue.append(child)
        if visited != len(ids):
            raise ValueError("Workflow contains a dependency cycle")
        object.__setattr__(self, "_legacy", legacy)
        object.__setattr__(self, "_dependencies", dependencies)

    @property
    def dependencies(self):
        return dict(self._dependencies)

    def context_ids(self, step_id):
        if self._legacy:
            ids = [step.id for step in self.steps]
            return tuple(ids[:ids.index(step_id)])
        return self._dependencies[step_id]

    @property
    def definition(self):
        definition = {"name": self.name, "version": self.version,
                      "steps": [step.id for step in self.steps]}
        if not self._legacy:
            definition["dependencies"] = self.dependencies
        policies = {
            step.id: {
                "retry": step.retry.definition() if step.retry is not None else None,
                "timeout_seconds": step.timeout_seconds,
            }
            for step in self.steps
            if step.retry is not None or step.timeout_seconds is not None
        }
        if policies:
            definition["policies"] = policies
        return definition

    def key(self, run_id, step_id):
        identity = encode([run_id, self.name, self.version, step_id])
        return sha256(identity.encode("utf-8")).hexdigest()
