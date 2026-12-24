# Design notes

## Goal

Execute a graph of agent steps while preserving completed results across process failures. The local coordinator decides when a step can start. The journal is the source of recovery information. Workers never write the journal directly.

## Definition and scheduling

A workflow includes a name, version, step identities, dependency edges, retry policies and optional per-attempt deadlines. The encoder binds the definition and canonical JSON input to the run ID. An explicit DAG can be declared out of topological order. Kahn's algorithm checks for cycles in O(V + E), with additional normalization of dependency lists.

The coordinator creates an adjacency index and counts unsatisfied prerequisites. A min-heap holds ready steps ordered first by persisted retry time and then definition position. Each successful commit decrements the count of its dependent steps. A bounded thread pool provides concurrency for independent I/O. Only direct prerequisite results are passed to explicit DAG steps, preventing accidental dependencies on completion order. The sequential compatibility API still exposes preceding results.

Queue construction is O(V + E), and ordinary dispatch/ready insertion is O(log V). The database also checks dependencies when a step begins. Serialization and SQLite transactions contribute overhead beyond the scheduler's in-memory complexity. The current journal loads the workflow definition to enforce its start rules, which is a candidate for future indexing and optimization.

## State and atomicity

A run is OPEN until all steps complete. Each step begins PENDING, then RUNNING with an increasing attempt number. A successful commit updates both the projection and event journal in a single transaction. A failed attempt records error and retry metadata atomically. An abrupt exit can leave a RUNNING attempt without a final event.

| Failure point | Persisted state | Behavior on resume |
|---|---|---|
| Before step starts | PENDING | Wait for dependencies, then start |
| After attempt recorded | RUNNING | Retry if the attempt budget allows |
| Tool returns before commit | RUNNING | Retry with the same idempotency key |
| After result commit | COMPLETED | Read saved result; unlock dependents |
| Final result before run completion | All steps completed, run OPEN | Mark complete |
| Transient exception | FAILED | Respect persisted retry time and budget |
| Permanent exception | FAILED | Explicit policy stops further retries |
| Cancellation requested | CANCELLING | Stop admission, drain admitted work |
| Cancellation finalized | CANCELLED | No further execution of that run ID |

Without an explicit retry policy, a failed step can be reattempted on a later invocation. With a policy, every started attempt consumes budget, including a crash. Retry timestamps are persisted as wall-clock seconds; a wall-clock jump may shift when a retry is eligible. Invalid output is a permanent failure. A terminal failure stops admitting new tasks and allows already admitted tasks to finish. Unfinished steps can be resumed subject to their policy.

The database migration is additive. A cancellation table preserves existing run status constraints and records the new run-level state. Cancellation requests are serialized with starting and completing a run. The coordinator observes cancellation and stops admission. In-flight steps may commit during draining or explicitly check the cancellation event. After a crash, a new coordinator holding the exclusive run lock can finalize cancellation and mark abandoned attempts failed.

## Invariants

- A run ID binds to the workflow definition and canonical JSON input.
- A committed step result is immutable through the runtime.
- Each dependency is committed before the dependent step is started.
- A stale attempt cannot replace a newer attempt's state.
- The projection and event are committed together.
- Replaying committed events performs no model or tool calls.
- Completed runs do not add events when called again.
- Explicit retry budgets persist across restarts.
- Cancellation prevents newly recorded attempts after its request transaction.

The idempotency key hashes the run ID, workflow identity and step ID. It stays stable across retries, but does not enforce external deduplication. Use a service supporting idempotency or an explicit reconciliation protocol for uncertain external effects.

## Timeouts and worker model

A deadline is measured on a monotonic clock per execution attempt. Cooperative steps can check it. Late-returning values are rejected and a configured retry policy may retry them. Python threads cannot safely be forcibly killed, so a non-cooperative function can delay cancellation or execution beyond its deadline. A trusted subprocess adapter can time out the direct child; it does not guarantee termination of descendants or reversal of external effects. HTTP socket timeouts bound individual blocking I/O, not an entire remote workflow.

The coordinator alone writes state. It holds an advisory per-run file lock, released at process exit on supported local filesystems. The lock does not coordinate hosts, and all cooperating executors must use the same canonical database path. SQLite WAL and short transactions allow readers to inspect committed history while the coordinator progresses.

## Verification

Unit tests exercise dependency ordering, concurrent fan-out/fan-in, worker limits, stale attempts, retry budgets and schedules, database migration, cancellation, atomic writes and actual subprocess crashes. The HTTP adapter is verified against a local server. Live model generation is opt-in and has to be verified on the user's server.

The recovery benchmark deliberately interrupts coordinator processing before or after commits across seeded DAGs. After restart it compares outputs with a fresh run, checks dependency order, checks for duplicate commits and compares state projection with journal replay. It measures avoided step starts, not remote side-effect deduplication. The I/O benchmark uses fixed sleeps to isolate scheduling overhead; a zero-delay comparison shows the lower benefit for extremely small tasks.

## Next milestones

| Version | Milestone | Verification |
|---|---|---|
| 0.4 | PostgreSQL queue and distributed workers with leases and fencing | Worker death, stale results, lease takeover |
| 0.5 | External effects protocol, version-aware replay, checkpointing | Duplicate requests, commit gap, compatibility, replay cost |
| 0.6+ | Failure simulator and TLA+ protocol model, tracing, quotas | Seeded scenarios, safety/liveness properties, throughput and latency |

Further extensions include model streaming, graph inspection, tracing and integration with a separate inference runtime. Extend the recovery guarantees and verification before expanding agent features.
