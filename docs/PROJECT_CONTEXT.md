# Loom project context

## Problem and audience

An onboarding job, document pipeline, or agent run may wait for approval, call a slow service, or outlive the process that started it. A restart destroys in-memory progress. Naively retrying the whole job can repeat a side effect. Loom gives backend developers a way to define this work in Python and recover it from a durable record.

The project is aimed at backend, platform, and ML infrastructure interviews. A reviewer should be able to reproduce a deliberately induced failure, inspect the resulting history, and explain which layer kept the work consistent. The reusable piece is the engine. The first example is a local review pipeline with simulated effects.

## Design

| Component | Responsibility |
|---|---|
| Server | Start and inspect runs, accept signals, dispatch work, validate completion, and advance durable timers |
| PostgreSQL | Store run state, ordered immutable events, tasks and leases, timers, and mutation receipts |
| Python worker | Poll for tasks, replay workflow code, run activities, and report commands or outcomes |
| Python workflow library | Register workflows and activities, resolve recorded results, and expose sequential activity, timer, and signal commands |
| Python CLI | Use `argparse` to start, describe, show history, and signal a run. Export machine-readable history for verification |
| Demo activity | Generate a review artifact and apply a simulated effect through a durable idempotency key |

Use Python 3.12, a single FastAPI server process with an HTTP/JSON API, PostgreSQL through Psycopg 3, Docker Compose, and pytest. Model sequential workflows as Python generators that yield commands. Replay starts a fresh generator, matches its yielded commands against history, and sends back recorded results. When a command needs new work, the worker reports it to the server for persistence. Start with full-history replay and one workflow decision task in flight per run. Run workers as separate processes so the demo can terminate and restart them independently. [FastAPI tutorial](https://fastapi.tiangolo.com/tutorial/) · [Psycopg transactions](https://www.psycopg.org/psycopg3/docs/basic/transactions.html) · [Temporal event history](https://docs.temporal.io/encyclopedia/event-history)

### One run through the system

1. The client starts a review run. One transaction writes the first event and queues a decision task.
2. A worker plays the workflow against that history and proposes a command to generate an artifact. The server commits the scheduling event and activity task together.
3. An activity worker stores the artifact and its durable effect receipt, then dies before reporting. A new worker claims the expired task with a fresh lease and calls the activity again with the same effect key.
4. The activity finds the receipt and returns the stored result. The engine records one logical activity completion. Replay feeds that recorded result into the workflow.
5. The run can now wait for an approval signal, survive a server restart, schedule a durable timer, and finish. Reading the history shows how it advanced.

## Milestones

| Milestone | Output | Exit check |
|---|---|---|
| 0. Foundations | Environment checks and paper walkthrough | Explain a crash before commit, a lost reply after commit, and a crash after an external effect |
| 1. In-memory replay | Pure replay function and a two-activity Python generator | Replay yields the same commands and result from the same history, and identifies a changed command |
| 2. Persistence | Migrations, event append, run start, task claim, lease fencing | PostgreSQL tests show atomic start, one active claim per task, and rejection of stale workers |
| 3. Recovery | Worker, completion receipts, retry policy, mock effect store, CLI readout | Crash after the effect, recover on a second worker, and verify one recorded effect and completion |
| 4. First release | Timer, approval signal, invariant checker, scripted demo and README | Replay the demo from a clean local setup and run the required fault cases in the requirements |
| 5. Evidence | Seeded simulation, real-process test results, measured replay and queue behavior | Publish seeds, commands, system details, raw output, and limits behind every claim |
| 6. Extensions | Optional agent integration and platform features | Each extension has an independent acceptance test and preserves the release guarantees |

The first release targets sequential activities, recovery, timers, and one approval flow. Defer heartbeats and checkpoint resumption, cancellation and compensation, arbitrary workflow queries, parallel workflow branches, gRPC, code version markers, continue-as-new, and hosted operations. A read-only timeline is a presentation enhancement after the inspectable CLI demo. Keep a single PostgreSQL server and trusted local clients for the initial release.

PostgreSQL commits replay decisions to durable history. Each activity can execute up to three attempts. Reported retryable failures and expired activity leases delay the next attempt by one or two seconds. A worker that claims an exhausted activity records failure without executing the handler. Task completion receipts let the same lease recover an accepted outcome after a lost reply. The crash demo stores the mock artifact and its receipt in a separate SQLite transaction under the workflow run and activity step IDs. Durable timers and approval signals are implemented. A trusted-local FastAPI server and `loom` CLI start, describe, and approve runs, and a demo worker runs the timer-then-approval workflow; the invariant checker, evidence tooling, and CI release checks are in place.

Anvil can later supply a checkpointable activity, with approval before applying changes. Proving Ground can later supply the trial workload and result comparison. Integration starts once those projects expose stable contracts and Loom's standalone demo passes.
