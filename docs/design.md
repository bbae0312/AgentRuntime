# Design notes

## Problem

An agent may spend time generating a plan and calling tools before its process dies. Starting the whole workflow again wastes work and can repeat effects. The first implementation explores which work can be safely reused after a restart.

## State model

A run is OPEN until every step has a committed result. Each step begins PENDING. Starting it increments the attempt number and records STEP_STARTED. A successful transaction writes both the result and STEP_COMPLETED. An ordinary exception writes STEP_FAILED with the error. A process exit can leave a RUNNING attempt without a final event.

On resume the executor reads each completed result. A missing result triggers a new attempt. Completion is a separate idempotent transaction, so stopping after the final step also permits recovery.

| Failure point | Persisted state | Behavior on resume |
|---|---|---|
| Before a step starts | PENDING | Start the step |
| After attempt recorded | RUNNING | Start a new attempt |
| After tool returns, before commit | RUNNING | Retry the tool with the same idempotency key |
| After result commit | COMPLETED | Read saved result |
| After final result, before run completion | All steps completed, run OPEN | Mark run complete |
| Ordinary tool exception | FAILED | Start a new attempt |

## Invariants

- One run ID binds to a workflow name, version, step order and canonical JSON input.
- A committed result is immutable through the runtime.
- A step cannot begin before earlier steps complete.
- A stale attempt cannot replace another attempt's state.
- The projection and event are committed together.
- Replaying committed events performs no model or tool calls.
- Completed runs do not add events when called again.

The idempotency key hashes the run ID, workflow identity and step ID. It stays stable over retries, but it needs a cooperating external service to prevent duplicate external effects.

## Recovery example

The offline workflow contains three steps: plan, lookup, summarize. Test cases launch an actual child process, terminate it before or after a result commit and restart using the same database. The test checks the journal for attempt counts. This validates process crash recovery on the test host, not power-loss behavior or the durability guarantees of a particular filesystem.

## Why SQLite

SQLite is available in Python's standard library, supports transactions and permits a durable local journal without operating a service. WAL mode lets readers observe committed history while writers progress. Each state transition takes a short write transaction. The synchronization overhead is measurable with the included benchmark.

The database is not a network coordinator. A per-run POSIX file lock prevents cooperating local executors overlapping the same run and is released when a process exits. It is not a distributed lease. Event replay reconstructs state; it does not execute arbitrary workflow code deterministically.

## Next milestones

| Version | Engineering milestone | Verification |
|---|---|---|
| 0.2 | Configurable retry policy, timeout and cancellation, explicit tool interface, deterministic fault injection | Retry budgets, cancellation races, crash-point matrix |
| 0.3 | Parallel task DAG and dependency readiness | Cycle rejection, independent branches, concurrent commits |
| 0.4 | PostgreSQL worker queue with leases, heartbeats and fencing tokens | Worker death, stale result rejection, lease takeover |
| 0.5 | External effects protocol, version-aware replay, checkpointing | Duplicate requests, commit gap, compatibility, replay cost |
| 0.6+ | Failure simulator and TLA+ protocol model, tracing, resource quotas | Seeded scenarios, safety and liveness properties, throughput and latency |

Optional future extensions include real LLM adapters and streaming, a web inspection interface, distributed tracing and integration with a separate inference runtime. Extend the recovery guarantees and test protocol before expanding the number of agent features.
