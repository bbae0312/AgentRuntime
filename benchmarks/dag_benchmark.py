"""Compare the same I/O-shaped DAG with sequential and bounded parallel execution."""

import argparse
import json
import platform
from pathlib import Path
from statistics import median
import sys
import tempfile
from time import perf_counter, sleep

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from agent_runtime import Runtime, Step, Workflow


def measure(samples):
    ordered = sorted(samples)
    return {"median_ms": median(ordered),
            "p95_ms": ordered[(95 * len(ordered) + 99) // 100 - 1]}


def workflow_for(branches, delay):
    ids = tuple(f"tool-{i}" for i in range(branches))

    def io_job(context):
        if delay:
            sleep(delay)
        return context.results["plan"] + 1

    return Workflow("io-benchmark", "1",
                    (Step("plan", lambda _: 1, ()),) +
                    tuple(Step(sid, io_job, ("plan",)) for sid in ids) +
                    (Step("join", lambda c: sum(c.results.values()), ids),))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument("--branches", type=int, default=4)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--delay-ms", type=float, default=10)
    args = parser.parse_args()
    if min(args.runs, args.branches, args.workers) < 1 or args.delay_ms < 0:
        parser.error("Counts must be positive and delay non-negative")
    workflow = workflow_for(args.branches, args.delay_ms / 1000)
    durations = {"sequential": [], "parallel": []}
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "run.sqlite3"
        runtimes = {"sequential": Runtime(path, 1), "parallel": Runtime(path, args.workers)}
        for i in range(args.runs):
            # Alternate order to reduce systematic warmup bias.
            modes = ("sequential", "parallel") if i % 2 == 0 else ("parallel", "sequential")
            outputs = {}
            for mode in modes:
                start = perf_counter()
                outputs[mode] = runtimes[mode].run(workflow, f"{mode}-{i}", {})
                durations[mode].append((perf_counter() - start) * 1000)
            if outputs["sequential"] != outputs["parallel"] or outputs["parallel"]["join"] != 2 * args.branches:
                raise AssertionError("Scheduling changed the result")
    sequential, parallel = (measure(durations[mode]) for mode in ("sequential", "parallel"))
    print(json.dumps({
        "platform": platform.platform(), "python": platform.python_version(),
        "runs_per_mode": args.runs, "steps_per_run": len(workflow.steps),
        "branches": args.branches, "parallel_workers": args.workers,
        "simulated_io_ms_per_branch": args.delay_ms,
        "database": "SQLite WAL, synchronous FULL",
        "sequential": sequential, "parallel": parallel,
        "median_speedup": sequential["median_ms"] / parallel["median_ms"],
        "outputs_equal": True,
    }, indent=2))


if __name__ == "__main__":
    main()
