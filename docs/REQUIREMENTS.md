# Loom v0.1 requirements

These are proposed acceptance criteria. The test names below describe cases to implement alongside each milestone.

## Operating assumptions

One server process at a time, multiple worker processes, one PostgreSQL primary with persistent storage, and trusted local clients and workers. Recovery assumes committed database state survives, service connectivity is restored, and a healthy worker polls the correct queue. Retried activities may run again, including concurrently with an old worker that temporarily lost connectivity. The finite retry policy allows a run to fail explicitly when attempts are exhausted. Recovery after destruction of the database volume and high availability live outside v0.1.

## State and transaction boundaries

| Record | Minimum fields and identity |
|---|---|
| Run | Immutable run ID, client workflow ID, type, input, queue, status, history version, terminal result or error |
| Event | Run ID, contiguous sequence, stable logical identity where applicable, type, payload, timestamp. Primary key `(run_id, sequence)` |
| Task | Task ID, run ID, type, queue, status, availability, attempt, lease expiry, current lease token, scheduling event reference |
| Timer | Run ID, deterministic timer ID, due time, status, scheduling event reference |
| Receipt | Operation identity, canonical request fingerprint, stored outcome. Scoped to the relevant workflow or task |

Use a per-run row lock to serialize history mutations. Acquire the run lock before task or timer locks when a mutation needs both. Claim work in a short, separate transaction using a queue selection with `FOR UPDATE SKIP LOCKED`. Establish a transaction boundary for start, decision commit, activity completion, timer fire, and signal ingestion. Within each boundary, persist events, dependent work, state updates, and the operation receipt together where applicable. Check the run version when committing a decision produced from a prior snapshot. If history advanced, discard that decision and schedule or retain a task that sees the new history. When a late input arrives during a leased decision, ensure it gets processed via that version check and fresh decision. [PostgreSQL transactions](https://www.postgresql.org/docs/current/tutorial-transactions.html) · [PostgreSQL SELECT locking](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)

## Functional requirements

| ID | Required behavior | Acceptance evidence |
|---|---|---|
| R1 | Start by client workflow ID. Matching repeat returns the original run and conflicting input returns a conflict. In v0.1 IDs stay reserved after terminal completion. | Concurrent duplicate starts yield one run, one start event, and one initial decision task. A simulated lost reply is safely retried. |
| R2 | Poll for available tasks in the named queue. Lease acquisition sets a new token and expiry using database time. Expired work is reclaimable. Accept a fresh mutation only for the current unexpired token. | Two workers race for the same task. After expiry, the second claim changes the token and the old completion cannot change history. |
| R3 | Replay walks durable events in order. Match command kind, stable logical ID, and canonical inputs. Deliver recorded results, elapsed timers, and signals to the workflow. Stop at the first operation that requires new work or input. | Replaying the same history is stable; reordering or changing an already-recorded command returns an expected-versus-actual error and commits none of the mismatched commands. Run status exposes the mismatch. |
| R4 | A repeated, originally accepted mutation with matching identity and fingerprint returns its stored outcome even after timeout or terminal transition. Check existing receipts before evaluating stale lease or terminal guards for a new mutation. | Drop the reply after a completion commit. Retry the same request and verify its original outcome. Try a changed payload under the same identity and verify rejection. |
| R5 | Retry retryable activity failure or lease expiry using server-side bounded backoff and a finite attempt limit. Persist attempt state. Keep one logical activity identity across attempts. Record a single logical terminal activity outcome. | Recover from a killed worker, stop retrying on terminal failure or capped attempts, and show that two completions cannot both win. |
| R6 | Supply a stable effect key derived from run and activity IDs. The demo effect store atomically writes its effect and receipt in its own operation and returns the previous result for the same key. | Kill a worker after the demo effect commits but before the engine receives completion. Retry the activity and verify multiple attempts, one effect, and one logical activity completion. |
| R7 | Schedule and fire durable timers using database time. Fire overdue timers when the server restarts. Consume each timer once. | Stop the server across a timer deadline, restart with the same volume, and observe one timer fire and eventual progress. |
| R8 | Accept approval signals for an open run. Persist them on receipt, including when the workflow has yet to reach its wait. Dedupe by client signal ID, reject conflicting reuse and newly submitted signals to closed runs, and consume each applicable signal once in recorded order. | Signal before and during a decision, repeat delivery, and restart. Approval remains visible and the run proceeds once. |
| R9 | Terminal transition commits exactly one terminal event per run. Subsequent attempts to advance work have no effect. Bare polling and CLI inspection have no workflow side effects. | Race a late completion or signal against terminalization, then inspect history and confirm one terminal event and consistent status. |
| R10 | Provide CLI commands for start, describe, history, and signal. History has stable IDs and machine-readable output. The demo also shows attempts and the mock effect receipt. | A clean local setup executes the documented commands and produces an inspectable history whose IDs match the fault report. |

States visible to callers should distinguish running, waiting, completed, failed, and replay error. Waiting can be derived from durable history and outstanding work. Retries may be visible through attempts even when they do not add logical workflow commands. Use the database clock for deadline comparisons after locks needed for the mutation are acquired. Raw clock reads, randomness, I/O, and background threads or tasks belong outside replayable workflow code. [Temporal workflow definition](https://docs.temporal.io/workflow-definition)

## Failure matrix and verification

| Scenario | Expected observation |
|---|---|
| Server cut before a start or decision commit | Transaction leaves neither a partial event nor orphaned work. Retrying can complete the operation. |
| Server or connection cut after commit and before reply | Receipt resolves the ambiguity and the operation appears once. |
| Worker killed during decision replay | Lease expires and a replacement replays the committed history. |
| Worker killed after external effect and before report | Another attempt returns the stored effect outcome. |
| Old worker reports after another claim | New work from the stale token is rejected. |
| Signal arrives during an outstanding decision | Completion based on old history cannot drop the signal. |
| Server unavailable at timer deadline | Timer fires after restart, once. |
| Code changes a previously recorded command | Run surfaces a replay error with useful command details. |

Check contiguous event sequences, exactly one start per run, at most one logical outcome per activity or timer, at most one terminal event with matching aggregate status, and that every task and timer references its scheduling event. For open runs check that pending progress is attributable to ready or leased work, a retry delay, a durable timer, or a legitimate signal wait. Use an independent effect-store check in the demo. A sequence primary key alone cannot rule out duplicated logical events at two sequence numbers.

Verify pure replay with unit tests and the transaction boundaries with multiple connections to real PostgreSQL. Exercise the fault matrix with reproducible process tests and a documented cut point. Then add seeded simulation over the workflow shapes actually supported, recording seed and full failing trace. Compare with a no-fault reference for cases whose script keeps external input ordering and retry assumptions equivalent. Report seed counts and fault coverage separately from real-process runs.

## Release checks

- A clean local environment can start the server, database, and workers using documented commands and run a normal and faulted demo without credentials.
- The required fault cases pass with stored commands and results. Timeouts or failures are visible in the report.
- The failure guarantee states exactly what is tracked in Loom and which effect guarantee depends on the demo store or the downstream activity. No duplicate external effect claim is made for arbitrary services.
- CI runs deterministic unit and integration checks. The demo can export its event trace and checker result. Performance measurements and wider simulation are evidence milestones beyond the first release gate.
