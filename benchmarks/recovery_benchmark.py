"""Replay seeded fault locations and compare committed work against a fresh run."""

import argparse
import json
from pathlib import Path
import platform
import random
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from agent_runtime import Runtime, Step, Workflow
from agent_runtime.journal import Journal, replay


class InjectedCrash(BaseException):
    pass


def random_workflow(rng, size):
    ids = [str(i) for i in range(size)]
    steps = []
    for i, sid in enumerate(ids):
        deps = tuple(dep for dep in ids[:i] if rng.random() < 0.25)

        def execute(context):
            return int(context.step_id) + 1 + sum(context.results.values())

        steps.append(Step(sid, execute, deps))
    # Validate unordered definitions as well as different graph shapes.
    rng.shuffle(steps)
    return Workflow("recovery-benchmark", "1", tuple(steps))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=100)
    parser.add_argument("--steps", type=int, default=8)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--seed", type=int, default=2027)
    args = parser.parse_args()
    if min(args.runs, args.steps, args.workers) < 1:
        parser.error("Counts must be positive")
    rng = random.Random(args.seed)
    saved_starts, resume_starts = 0, 0
    faults = {"before_commit": 0, "after_commit": 0}
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "run.sqlite3"
        runtime = Runtime(path, args.workers)
        for i in range(args.runs):
            workflow = random_workflow(rng, args.steps)
            reference = runtime.run(workflow, f"reference-{i}", {})
            run_id = f"fault-{i}"
            phase = rng.choice(tuple(faults))
            target = rng.choice(workflow.steps).id
            faults[phase] += 1

            def crash(when, context):
                if when == phase and context.step_id == target:
                    raise InjectedCrash()

            try:
                runtime.run(workflow, run_id, {}, crash)
            except InjectedCrash:
                pass
            else:
                raise AssertionError("Fault did not execute")
            interrupted = runtime.inspect(run_id)
            completed = {sid: state["attempt"] for sid, state in interrupted["steps"].items()
                         if state["status"] == "COMPLETED"}
            before = len(runtime.events(run_id))
            resumed = runtime.run(workflow, run_id, {})
            if resumed != reference:
                raise AssertionError("Recovered output differs from fresh run")
            after = runtime.inspect(run_id)
            if any(after["steps"][sid]["attempt"] != attempt for sid, attempt in completed.items()):
                raise AssertionError("A committed step was re-executed")
            events = runtime.events(run_id)
            starts = sum(event["kind"] == "STEP_STARTED" for event in events[before:])
            if starts != args.steps - len(completed):
                raise AssertionError("Unexpected step count after resume")
            saved_starts += len(completed)
            resume_starts += starts
            # Check dependency ordering and exactly one committed result per step.
            committed = set()
            for event in events:
                sid = event["step_id"]
                if event["kind"] == "STEP_STARTED" and not set(workflow.dependencies[sid]) <= committed:
                    raise AssertionError("Dependency started before prerequisite commit")
                if event["kind"] == "STEP_COMPLETED":
                    if sid in committed:
                        raise AssertionError("Duplicate step completion")
                    committed.add(sid)
            if len(committed) != args.steps:
                raise AssertionError("Run did not commit all steps")
            with Journal(path) as journal:
                if journal.snapshot(run_id) != replay(run_id, events):
                    raise AssertionError("State projection differs from replay")
    print(json.dumps({
        "platform": platform.platform(), "python": platform.python_version(),
        "seed": args.seed, "fault_scenarios": args.runs,
        "steps_per_workflow": args.steps, "workers": args.workers,
        "injected_faults": faults, "matching_reference_outputs": args.runs,
        "committed_steps_repeated": 0,
        "restart_from_scratch_step_starts": args.runs * args.steps,
        "resume_step_starts": resume_starts,
        "avoided_step_starts": saved_starts,
        "avoided_step_starts_pct": 100 * saved_starts / (args.runs * args.steps),
        "fault_model": "Coordinator exception before or after commit; actual subprocess exits are covered separately by unit tests.",
    }, indent=2))


if __name__ == "__main__":
    main()
