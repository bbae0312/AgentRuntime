"""Workflow definitions and the context passed to each step."""

from dataclasses import dataclass
from hashlib import sha256
import json
from typing import Any, Callable, Dict, Tuple


def encode(value: Any) -> str:
    """Stable, strict JSON for persisted inputs, outputs and comparisons."""
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)


@dataclass(frozen=True)
class StepContext:
    run_id: str
    step_id: str
    attempt: int
    idempotency_key: str
    input: Any
    results: Dict[str, Any]


@dataclass(frozen=True)
class Step:
    id: str
    execute: Callable[[StepContext], Any]


@dataclass(frozen=True)
class Workflow:
    name: str
    version: str
    steps: Tuple[Step, ...]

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

    @property
    def definition(self):
        return {"name": self.name, "version": self.version,
                "steps": [step.id for step in self.steps]}

    def key(self, run_id, step_id):
        identity = encode([run_id, self.name, self.version, step_id])
        return sha256(identity.encode("utf-8")).hexdigest()
