# AgentRuntime

A small durable execution runtime for step-based AI workflows. It records each completed step in SQLite, resumes interrupted workflows, and reconstructs state from an execution journal.

## Quick start

Python 3.9+ on macOS or Linux. The runtime uses only the standard library. Run these commands from this directory:

```sh
python3 -m unittest discover -s tests -v
python3 -m agent_runtime demo --run-id first
python3 -m agent_runtime inspect --run-id first
python3 -m agent_runtime events --run-id first
```

The example uses a local planner stub, document lookup and summary step. It never calls an external model or service.

## Crash recovery

Start a new run and deliberately terminate the process after the tool result is committed:

```sh
python3 -m agent_runtime demo --run-id after-crash --crash-after lookup
python3 -m agent_runtime inspect --run-id after-crash
python3 -m agent_runtime demo --run-id after-crash
python3 -m agent_runtime events --run-id after-crash
```

The first command intentionally exits with status 75. The inspection shows `plan` and `lookup` completed, with `summarize` pending. The resumed command runs the summary only. The journal should contain one `STEP_STARTED` for each step.

Try an interruption before the tool result is committed:

```sh
python3 -m agent_runtime demo --run-id before-crash --crash-before lookup
python3 -m agent_runtime demo --run-id before-crash
python3 -m agent_runtime events --run-id before-crash
```

The lookup now has two attempts. Each attempt receives the same idempotency key. An external service must recognize that key, or provide its own reconciliation mechanism, to prevent duplicate side effects.

Use a fresh run ID for a separate execution. Resuming with a different input or workflow version is rejected. The default database stays under `out/`. Use `--db PATH` before the subcommand to choose another file.

## Define a workflow

```python
from agent_runtime import Runtime, Step, Workflow

workflow = Workflow("example", "1", (
    Step("plan", lambda ctx: {"query": ctx.input["question"]}),
    Step("answer", lambda ctx: {"echo": ctx.results["plan"]["query"]}),
))

runtime = Runtime("out/example.sqlite3")
print(runtime.run(workflow, "example-1", {"question": "How does replay work?"}))
```

Inputs and outputs must be JSON-serializable. Steps receive the original input, previously committed results, their attempt number and a stable idempotency key.

## Architecture

```mermaid
flowchart TD
    A["Workflow definition"] --> B["Local executor"]
    B --> C["Acquire per-run lock"]
    C --> J{"More steps?"}
    J -->|No| K["Mark run complete"]
    J -->|Yes| D{"Step completed?"}
    D -->|Yes| E["Read saved result"]
    D -->|No| F["Record attempt"]
    F --> G["Execute tool or model"]
    G --> H["Commit result + event"]
    H --> I["Next step"]
    E --> I
    I --> J
```

The SQLite database contains a run record, a step-state projection and an append-only event journal. Each state update and corresponding event are written in one transaction. The executor never holds a database transaction open while a step runs. A local OS lock prevents a second cooperating executor from running the same ID at the same time.

## Benchmark

```sh
python3 benchmarks/benchmark.py --runs 50
```

The benchmark reports median and p95 latency for fresh and completed workflows. The small workload measures local orchestration overhead, so its numbers should not be interpreted as LLM serving performance.

## Repository guide

| Path | Purpose |
|---|---|
| `agent_runtime/model.py` | Versioned workflow and step interfaces |
| `agent_runtime/journal.py` | Transactional persistence and event replay |
| `agent_runtime/runtime.py` | Step execution, recovery and local process locking |
| `agent_runtime/demo.py` | Offline example agent |
| `tests/` | Unit tests and actual process termination tests |
| `benchmarks/` | Local runtime latency benchmark |
| `docs/design.md` | Guarantees, limitations and design decisions |

## Scope

The initial version supports sequential workflows on one machine. It reuses committed step responses on resume and reconstructs state from the journal without invoking user code. If a tool completes externally but the result is not committed, that step can execute again. The idempotency key does not itself enforce deduplication at the service.

Use local disk storage and one canonical database path. The OS locks are advisory and do not coordinate hosts. The runtime has no network scheduler, lease service, sandbox, secret redaction, or distributed exactly-once guarantee. Keep confidential requests, model responses, tool results and errors out of demo databases and public repositories. Bump the workflow version whenever the implementation or contract changes.

See [the design notes](docs/design.md) for the recovery protocol and next engineering milestones.
