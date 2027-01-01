# AgentRuntime

A local durable execution runtime for AI workflows. It schedules dependency graphs, persists step results in SQLite, and resumes interrupted executions without repeating committed work.

**v0.3** adds bounded parallel execution, persisted retry budgets and schedules, cancellation, and optional Ollama and subprocess tool adapters.

## Quick start

Python 3.9+ on macOS or Linux. The runtime and offline demos use only the standard library.

```sh
python3 -m unittest discover -s tests -v
python3 -m agent_runtime dag-demo --run-id first --workers 4
python3 -m agent_runtime inspect --run-id first
python3 -m agent_runtime events --run-id first
python3 -m agent_runtime profile --run-id first
```

The offline example has a planner, two independent tools (a document lookup and synthetic incident signals), and a final summary. It does not call a real model or read production telemetry.

```mermaid
flowchart TD
    A["Plan"] --> B["Lookup documents"]
    A --> C["Inspect diagnostic fixture"]
    B --> D["Summarize"]
    C --> D
```

## Recover from a process crash

Use a fresh run ID:

```sh
python3 -m agent_runtime dag-demo --run-id after-crash --crash-after lookup
python3 -m agent_runtime inspect --run-id after-crash
python3 -m agent_runtime dag-demo --run-id after-crash
python3 -m agent_runtime events --run-id after-crash
```

The first command intentionally exits with status 75. The lookup result has already committed, so its attempt count will remain unchanged during recovery. Other branches may or may not have committed at the time of the crash. The scheduler reconstructs dependency readiness from the database.

Try `--crash-before lookup` with a different ID to see an uncommitted attempt execute again. Every retry of a logical step receives a stable idempotency key. A remote service must implement deduplication or reconciliation for that key to prevent duplicate external effects.

To cancel a run, use `python3 -m agent_runtime cancel --run-id RUN_ID`. Cancellation is durable. The coordinator stops admitting new steps and lets admitted work finish or cooperatively exit. An interrupted run without an active coordinator can be cancelled immediately. A cancelled run is terminal. Inspect its history, or start a new run ID.

The original sequential example is still available as `python3 -m agent_runtime demo`. Existing v0.1 databases and committed sequential results are supported.

## Connect a real model

Optional: start Ollama locally and select a model you have already installed.

```sh
ollama list
python3 -m agent_runtime dag-demo --run-id llm-1 --ollama-model MODEL_NAME --workers 4
```

Replace MODEL_NAME with the model from your installation. The planner asks Ollama for one of three validated topics. Two fixed, local tools run in parallel, then a second model call summarizes the findings. No model response can select arbitrary shell commands. The default Ollama endpoint is `http://127.0.0.1:11434`. Use `--ollama-url` only to configure a trusted server.

The HTTP contract is covered by a local test server, while the live model needs to be tested against your chosen installation. Ollama receives a stable idempotency header, but this runtime does not assume that Ollama implements deduplication.

## Define your own graph

```python
from agent_runtime import Runtime, RetryPolicy, Step, Workflow

workflow = Workflow("example", "1", (
    Step("plan", lambda ctx: ctx.input["question"], ()),
    Step("left", lambda ctx: ctx.results["plan"].upper(), ("plan",)),
    Step("right", lambda ctx: len(ctx.results["plan"]), ("plan",)),
    Step("join", lambda ctx: ctx.results, ("left", "right"),
         retry=RetryPolicy(max_attempts=3), timeout_seconds=5),
))

runtime = Runtime("out/example.sqlite3", max_workers=2)
print(runtime.run(workflow, "example-1", {"question": "How does replay work?"}))
```

Explicit DAG steps declare their dependency IDs, using `()` for roots. Unknown dependencies and cycles are rejected. A step sees only its direct dependency results. The original sequential API omits dependency tuples on every step and retains access to all preceding results. Inputs and outputs are strict JSON values. Steps execute in worker threads and should synchronize any shared mutable state.

By default a failed step can be manually retried on a later invocation. An explicit `RetryPolicy` makes transient failures retry automatically with bounded exponential backoff. Its attempt budget counts all launches, including interrupted attempts, and persists across restarts. Timeouts and connection failures, or an explicitly raised `RetryableError`, are retryable. Permanent errors and exhausted budgets stop admission of new work.

`StepContext` exposes a cooperative deadline and cancellation check. A result returned after its deadline is rejected. Arbitrary Python functions cannot be forcibly terminated safely. The optional `CommandTool` adapter executes trusted, preconfigured argv with JSON input/output and a subprocess timeout, without a shell.

### Spread retries after a shared failure

Use `RetryPolicy(max_attempts=4, initial_delay=1, multiplier=2, max_delay=3, jitter="full")`
when parallel steps share a dependency that can become overloaded. After
each eligible failure, the coordinator draws once from zero to the capped
exponential delay. The three retry windows in this example end at 1, 2 and
3 seconds. This can spread simultaneous retries, though a draw can be near
zero. The attempt budget still limits retries.

The failure event stores the sampled absolute `retry_at` in SQLite. A new
coordinator waits only for the remaining time. Recovery depends on the wall
clock. The default `jitter="none"` preserves deterministic backoff and the
existing journal definition. Use a new run ID when changing policy.

Run `python -m unittest discover -s tests -p test_jitter.py -v` to simulate
an interruption during backoff with a controlled clock and random source.

## Architecture

```mermaid
flowchart TD
    A["Workflow DAG"] --> B["Coordinator"]
    B --> C["Ready queue"]
    C --> D["Bounded worker pool"]
    D --> E["Results"]
    E --> B
    B --> F["SQLite Journal"]
    F --> B
```

The coordinator owns journal writes and dependency readiness. Tool/model calls run outside database transactions. Every accepted result and its event are committed atomically. The coordinator reconstructs the ready queue after a crash. A local per-run OS lock prevents another cooperating process from executing the same run simultaneously.

## Benchmarks

The included results were measured on Linux x86_64 with Python 3.12.16 and SQLite WAL with synchronous FULL. They are local synthetic workloads, not production LLM measurements.

| Experiment | Result |
|---|---:|
| Four independent 10 ms I/O branches, median sequential | 46.19 ms |
| Same workflow, four workers, median parallel | 15.41 ms |
| Median speedup (30 runs per mode) | 3.00× |
| Zero-delay stress, two modes, 500 runs each | 1,000 runs with matching outputs |
| Seeded recovery scenarios | 100/100 matched fresh execution |
| Committed steps repeated during recovery | 0 |
| Step starts avoided on resume | 417/800 (52.1%) |

The zero-delay comparison measured approximately 3.57 ms sequential vs. 3.49 ms parallel, illustrating that the speedup depends on the workload. Recovery scenarios inject coordinator exceptions at selected commit boundaries and compare the recovered output and journal to a fresh execution. Separate CLI tests terminate real child processes.

Reproduce:

```sh
python3 benchmarks/dag_benchmark.py --runs 30 --branches 4 --workers 4 --delay-ms 10
python3 benchmarks/dag_benchmark.py --runs 500 --branches 4 --workers 4 --delay-ms 0
python3 benchmarks/recovery_benchmark.py --runs 100 --steps 8 --workers 4 --seed 2027
```

Raw summaries are in [benchmarks/results/](benchmarks/results/). Recovery counts can vary with concurrent completion order even with a fixed seed. No throughput or model-quality claim is made.

## Repository guide

| Path | Purpose |
|---|---|
| `agent_runtime/model.py` | Workflow definitions, graph validation and retry policy |
| `agent_runtime/journal.py` | Transactional persistence, cancellation and event replay |
| `agent_runtime/runtime.py` | Bounded DAG coordinator, retries and recovery |
| `agent_runtime/tools.py` | Ollama HTTP and trusted subprocess adapters |
| `agent_runtime/demo.py` | Sequential and parallel agent workflows |
| `tests/` | Graph, recovery, cancellation, adapter and concurrency coverage |
| `benchmarks/` | Reproducible scheduling and recovery experiments |
| `docs/design.md` | Guarantees, limitations and next milestones |

## Scope

The runtime supports a single host and thread-based concurrency, especially useful for independent I/O. SQLite and OS locks do not provide a multi-host worker protocol. The runtime protects committed results locally but cannot guarantee exactly-once remote effects after a crash. Network timeouts are not hard wall-clock deadlines for arbitrary Python code or remote work. Cancellation is cooperative and may wait for an uncooperative callable. Workflows and tool commands are trusted code, with no sandbox or secret redaction.

The database is stored under `out/` by default. Keep confidential requests, responses and error messages out of demo databases and public repositories. Bump the workflow version when its implementation or contract changes. A run ID binds to its definition and input.

See [the design notes](docs/design.md) for the protocol, invariants and next milestones.

## Runtime performance

Workflow definitions are immutable for a registered run.
The journal now caches decoded definitions per run ID,
avoiding repeated SQLite reads and JSON deserialization
during step admission.

Dependency checks, cancellation checks, and transactional
state updates remain in place.

### Scale benchmark

macOS ARM64, Python 3.12, four workers.
Median of five runs using independent no-op steps.

| Steps | Before | After | Speedup |
|---:|---:|---:|---:|
| 100 | 20.08 ms | 14.97 ms | 1.34x |
| 500 | 82.15 ms | 58.77 ms | 1.40x |
| 1,000 | 226.72 ms | 111.59 ms | 2.03x |
| 5,000 | 3,327.06 ms | 559.06 ms | 5.95x |

Reproduce the benchmark:

```bash
python3 benchmarks/scale_benchmark.py out/scale.json
```

Raw measurements are available in `benchmarks/results/`.

These results measure local runtime overhead on a synthetic
workload, not LLM inference speed or distributed throughput.

### Execution statistics

```bash
python3 -m agent_runtime stats --run-id first
```

Reports persisted run status, step counts, total attempts,
repeated attempts, and completion percentage.

### Find the critical path

Run `python3 -m agent_runtime profile --run-id first` after the quick start.
The command reads committed events without running any steps. For example,
if planning takes 2 ms, two parallel tools take 5 and 8 ms, and the summary
takes 3 ms, total work is 18 ms. The longest dependency chain takes 13 ms.

The report pairs journal timestamps by step and attempt, sums successful
and failed attempts, and excludes gaps between attempts. Times include
coordinator overhead and can be affected by clock changes. They measure
observed work. Scheduling contention and retry delays can extend wall time.

The profiler visits committed steps in completion order and keeps one
predecessor per step. This takes O(events + steps + dependencies) time.
For incomplete runs or attempts with unmatched or reversed timestamps,
`critical_path` is null. Check `unmeasured_attempts` before comparing runs.

### Live model recovery

Validated a local Qwen3 8B workflow using Ollama.
The process was deliberately terminated after committing
the planner result. Restarting the workflow reused the
persisted plan and completed the remaining steps.

All four steps completed with one attempt each.
This validates recovery at the tested commit boundary,
not exactly-once execution of external services.
