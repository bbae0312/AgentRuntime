import json
import sys
import platform
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from agent_runtime import Runtime, Step, Workflow

report = {
    "platform": platform.platform(),
    "python": platform.python_version(),
    "workers": 4,
    "runs_per_size": 5,
    "results": [],
}

with TemporaryDirectory() as directory:
    for size in (100, 500, 1000, 5000):
        workflow = Workflow(
            "scale-test", "1",
            tuple(
                Step(f"step-{i}", lambda ctx: 1, ())
                for i in range(size)
            )
        )

        samples = []

        for run in range(5):
            runtime = Runtime(
                Path(directory) / f"{size}-{run}.sqlite3",
                max_workers=4
            )

            start = perf_counter()
            result = runtime.run(workflow, "benchmark", {})
            elapsed = perf_counter() - start

            assert len(result) == size
            assert all(v == 1 for v in result.values())

            samples.append(elapsed)

        elapsed = median(samples)

        row = {
            "steps": size,
            "median_seconds": elapsed,
            "steps_per_second": size / elapsed,
            "samples_seconds": samples,
        }

        report["results"].append(row)
        print(row, flush=True)

output = Path(sys.argv[1])
output.parent.mkdir(parents=True, exist_ok=True)
output.write_text(json.dumps(report, indent=2))
