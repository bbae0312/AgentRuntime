"""Measure local journal overhead for a simple agent workflow."""

import argparse
import json
from pathlib import Path
from statistics import median
import sys
import tempfile
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from agent_runtime import Runtime
from agent_runtime.demo import DEMO


def measure(samples):
    ordered = sorted(samples)
    return {"median_ms": median(ordered), "p95_ms": ordered[(95 * len(ordered) + 99) // 100 - 1]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=50)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    task = {"task": "Investigate a failing health check"}
    new, resumed = [], []
    with tempfile.TemporaryDirectory() as directory:
        runtime = Runtime(Path(directory) / "journal.sqlite3")
        for index in range(args.runs):
            run_id = str(index)
            start = perf_counter()
            runtime.run(DEMO, run_id, task)
            new.append((perf_counter() - start) * 1000)
            start = perf_counter()
            runtime.run(DEMO, run_id, task)
            resumed.append((perf_counter() - start) * 1000)
    print(json.dumps({
        "runs": args.runs, "steps_per_run": len(DEMO.steps),
        "workload": "Three local stub steps, sequential, SQLite WAL with synchronous FULL",
        "new_run": measure(new), "completed_run": measure(resumed),
    }, indent=2))


if __name__ == "__main__":
    main()
