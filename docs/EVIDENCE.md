# Verification evidence

Everything here was measured on one development machine, on `ompatelz/loom-evidence`
(merged with wait commit `81c9a07`). Re-run the commands to reproduce; timings vary.

## What is checked, and how real it is

| Tool | What it exercises |
| --- | --- |
| `loom.invariants.check_history` | Pure checker over any event list. Understands activity, retry, timer, signal and `replay_error` events. Unit-tested on hand-built histories (`tests/test_invariants.py`). |
| `loom.invariants.check_run` | `check_history` plus cross-checks of the `workflow_runs`, `workflow_tasks`, `workflow_timers` and `workflow_signals` rows. Tested on histories made by the real engine (`tests/test_invariants_postgres.py`). |
| `loom.simulation --mode simulated` | Real `Store`/worker on real PostgreSQL. Crashes are **exceptions** in one process; no process dies. |
| `loom.simulation --mode process` | Same, but crash faults call `os._exit(77)` in a **child worker process**, so the lease really is orphaned. |
| `loom.recovery_demo` | Starts two worker processes and verifies the saved SQLite effect before and after recovery. The report records the first worker's exit code, the PostgreSQL history before the second worker starts, and the committed events that reuse the saved artifact. |
| `loom.benchmark` | Real `replay` and real PostgreSQL engine; no mocks. |

Simulated and process runs use the same seeded fault plan and are compared with a pure
model of the expected outcome, so they must agree. Neither exercises timers or signals;
those are covered by `tests/test_waits.py` and `tests/test_invariants_postgres.py`.

### Wait rules the checker enforces
- At most one blocker (activity, timer or signal wait) is open; `signal_received` and
  `timer_fired` are external and may arrive any time before the terminal event.
- A run blocked on a timer or signal wait may have **no open task** (idle) or one
  (woken); any other non-terminal run has exactly one; terminal runs have none.
- `timer_fired` must reference a scheduled, unfired timer; timer IDs are unique.
- `signal_consumed` must reference a previously received signal with the same name and
  payload, consume it once, in arrival order per name, and match the open wait (or be an
  early consumption with a new `wait_id`). Terminals: `completed`, `failed`, `replay_error`.
- Rows: every timer/signal row must point at the matching event, and counts must match.

## Environment
Windows 11 (10.0.26300), Python 3.12.9, psycopg 3.3.9, PostgreSQL 17.5 on
127.0.0.1:55439, uv 0.12.7. Scope: local, single machine, isolated schema per run.
CI uses `postgres:17` as a service on `ubuntu-latest`; CI runs on every push and pull request; the latest `main` run (#11, 2026-12-18) passed.

## Commands and results
Set `LOOM_DSN` and `LOOM_TEST_DSN` to the PostgreSQL DSN first.

- `uv run ruff check .` — clean.
- `uv run pytest -q -rs` — 141 tests against PostgreSQL 17.5 (includes the worker-restart,
  timer-restart, HTTP/CLI and recovery-console tests): 140 passed, 1 failed, ~265 s. The failure was
  `test_simulation.py::test_scenario_matches_model_and_invariants` (a model mismatch) on a loaded
  machine and passed on rerun (3 passed, 65 s). The simulation uses 1 s leases, so a CPU-starved
  worker can lose its lease mid-activity, spend extra attempts and end `failed` where the model
  predicts `completed`; this reproduced with eight busy-loop processes running alongside.
  Without `LOOM_TEST_DSN`: 93 passed, 48 skipped.
- `uv run python -m loom.recovery_demo` — passes.

Seeded scenarios, 6 workflows each (two activities per workflow, 3 attempts per
activity, 1 s lease):

| Command | Crash restarts | Predicted = observed outcomes | Effect rows | Duplicate effects | Invariant violations | Model mismatches | Time |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `python -m loom.simulation --seed 1 --mode simulated` | 2 | 4 completed / 2 failed | 11 | 0 | 0 | 0 | 16.2 s |
| `python -m loom.simulation --seed 1 --mode process` | 2 | 4 completed / 2 failed | 11 | 0 | 0 | 0 | 16.6 s |
| `python -m loom.simulation --seed 3 --mode simulated` | 3 | 2 / 4 | 7 | 0 | 0 | 0 | 16.8 s |
| `python -m loom.simulation --seed 3 --mode process` | 3 | 2 / 4 | 7 | 0 | 0 | 0 | 20.0 s |
| `python -m loom.simulation --seed 11 --mode process` | 4 | 3 / 3 | 8 | 0 | 0 | 0 | 19.7 s |

(Seed 1 rows were measured before the wait merge; the others after.)

### Benchmark
`python -m loom.benchmark` (defaults: 20 workflows, workers 1 and 4, replay sizes
10/100/1000, 20 repeats; each workflow is the two-activity `review` example = 5 tasks).

| Measure | Result |
| --- | --- |
| Replay median, 10 / 100 / 1000 activities | 0.18 / 1.8 / 20.4 ms (linear) |
| Engine, 1 worker, 100 tasks | 0.4 workflows/s; task p50 440 ms, p95 637 ms |
| Engine, 4 worker threads, 100 tasks | 1.0 workflows/s; task p50 742 ms, p95 1167 ms |

An earlier run before the wait merge (same settings) gave 0.5 and 2.1 workflows/s, p50
about 350 ms. The spread is large and the machine was busy during the later run, so
treat these as order-of-magnitude only. A single PostgreSQL connection costs about
115 ms here and `Store` opens several per task, which dominates task latency. Samples are
small (100 tasks), with no warm-up, confidence intervals or repeated trials.

## CI deadlines
Simulation deadlines default to 180 s and CI sets `LOOM_SIM_DEADLINE_S=240`; the job has a
20-minute limit. The core demo's own 15 s/20 s deadlines are not changed here.
The pytest step fails if any test is skipped, so a missing PostgreSQL cannot pass silently.

## PostgreSQL connection pooling comparison

This experiment compares opening a connection per store operation with reusing connections from a warm Psycopg pool. It uses the same engine, two-activity workflow, PostgreSQL instance, and queue size in both modes. The pool holds one connection per worker thread. Each timed trial starts after pool initialization, schema migration, and enqueue. It ends after all worker threads drain the queue. Each trial uses a fresh schema and verifies that all workflows completed and each produced five task samples.

Four pairs run at each of one and four workers, with 15 workflows per trial. The two modes run in alternating order across pairs. Task p95 measures elapsed time inside successful `work_once` calls, including database operations and handler work. It does not include time spent waiting in the queue or measure external service latency. Each table cell uses the median of four trial-level metrics. [Psycopg connection pools](https://www.psycopg.org/psycopg3/docs/advanced/pool.html)

| Worker threads | Unpooled workflows/s | Pooled workflows/s | Unpooled task p95 | Pooled task p95 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.84 | 3.44 | 281.54 ms | 69.43 ms |
| 4 | 3.09 | 13.29 | 328.09 ms | 82.60 ms |

The 16 trials completed 240 workflows and measured 1,200 successful tasks. With four workers, the warm pool delivered 4.30× the throughput and about 75% lower task p95 in this experiment. The database was PostgreSQL 17.12 in Docker Desktop on a Windows laptop with an Intel Core i7-13700H. This is a single-machine comparison with small mock activities. The result will depend on connection setup cost, network placement, and handler workload. Pooling is opt-in for the benchmark. The server and CLI worker still use the default connection-per-operation behavior.

```powershell
uv run --locked --group benchmark python -m loom.benchmark --compare-pool --workflows 15 --trials 4 --workers 1 4
```

Set `LOOM_DSN` to a disposable PostgreSQL database first. [Raw results and versions](../resources/pooling-results.json)
