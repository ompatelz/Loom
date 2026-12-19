# Loom

**A Python workflow engine with deterministic replay, PostgreSQL-backed worker leases, and durable waits.**

In the recovery demo, a worker exits after committing a mock effect. A replacement takes over after the lease expires and completes the workflow on the **second attempt** with **one persisted effect**. Set `LOOM_DSN` and run `uv run --locked python -m loom.recovery_demo` to reproduce it. [76-second walkthrough](resources/loom-recovery.mp4)

**v0.1** supports sequential workflows, bounded activity retries, timers, approval signals, and a local HTTP API and CLI. A separate single-machine benchmark with mock activities measured **4.30×** the median throughput with a warm PostgreSQL connection pool and four workers. [Verification and benchmark details](docs/EVIDENCE.md)

## Run the replay milestone

From the Loom folder, with Python 3.12 and `uv` available:

```powershell
uv sync --locked --python 3.12
uv run --locked python -m loom.demo
uv run --locked pytest -q
uv run --locked ruff check src tests
uv run --locked ruff format --check src tests
```

The demo replays a two-activity review workflow from five prefixes of the same in-memory history. The decisions progress through schedule, wait, schedule, wait, and completion. The second activity receives the first activity's recorded result. The tests also cover a changed workflow command, invalid event order, and replay input isolation.

## Run with PostgreSQL

Use a disposable PostgreSQL database. The demo creates its tables and prints the committed history for a fresh run. Replace the local database connection string as needed.

```powershell
docker run --rm -d --name loom-postgres -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=loom_dev -e POSTGRES_DB=loom postgres:17-alpine
$env:LOOM_DSN = 'postgresql://postgres:loom_dev@127.0.0.1:5432/loom'
uv run --locked python -m loom.postgres_demo
$env:LOOM_TEST_DSN = $env:LOOM_DSN
uv run --locked pytest -q
```

Wait for `docker exec loom-postgres pg_isready` to report that PostgreSQL is accepting connections before running the demo. The integration tests use isolated schemas and skip when `LOOM_TEST_DSN` is unset.

With `LOOM_DSN` still set, run `uv run --locked python -m loom.recovery_demo`. Two Python worker processes exercise the crash window. The first exits abruptly after committing a mock artifact in a separate SQLite database. The replacement waits for the task to become claimable, reuses the saved artifact, and completes the workflow. The JSON report includes both attempts, the effect row count, and the committed history. The mock effect and its receipt are stored in the same row. For an external service, its activity handler must supply an equivalent idempotency guarantee. [Python process exit](https://docs.python.org/3.12/library/os.html#os._exit) · [SQLite transaction context](https://docs.python.org/3.12/library/sqlite3.html#how-to-use-the-connection-context-manager)

## Try the approval workflow (API, worker, client)

The demo workflow `approval_demo` waits for a timer (2 seconds by default), then for an `approval` signal, and completes with the approval payload. It needs PostgreSQL and three PowerShell terminals in the Loom folder. The API has no authentication and binds to `127.0.0.1`; it is for trusted local use only. It answers 421 to a Host header other than `127.0.0.1`, `localhost` or `[::1]` (a guard against DNS rebinding), rejects run and signal bodies over 1 MiB with 413, and sets no CORS headers, so other web pages cannot call it. `loom serve --host` accepts another address, prints a warning, and then accepts any Host header; add authentication before exposing it.

Database, once (reuse the container from the previous section):

```powershell
docker run --rm -d --name loom-postgres -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=loom_dev -e POSTGRES_DB=loom postgres:17-alpine
docker exec loom-postgres pg_isready
```

In every terminal, set the connection string (the client terminal only needs `--url` if you change the port):

```powershell
$env:LOOM_DSN = 'postgresql://postgres:loom_dev@127.0.0.1:5432/loom'
```

Terminal 1, API (applies migrations, listens on `http://127.0.0.1:8000`, stop with Ctrl-C):

```powershell
uv run --locked loom serve
```

Terminal 2, worker (processes tasks and fires timers; exits by itself after `--max-seconds`, default 600, or on Ctrl-C):

```powershell
uv run --locked loom worker
```

With the API and worker running, open [the local run timeline](http://127.0.0.1:8000/).
Choose **Start approval demo** or open an existing run by UUID. Expand an event to
inspect its payload. **Send demo approval** records a signal even when the worker
is stopped. Restart the worker to see it consume the signal and finish. Bookmark
the run URL to reopen its history.

Open [Crash recovery](http://127.0.0.1:8000/recovery) to launch a separate
two-process document-review demo. Upload a text-based PDF (up to 100 pages), UTF-8 TXT or Markdown file up to 2 MiB, or leave the picker empty for the sample. Worker A extracts text and saves a report with a word count and source checksum in the same SQLite transaction as the effect. Open the saved report from the artifact card. Worker B verifies its bytes against the stored digest. Uploaded bytes and the report are local and expire when the next demo starts or the API exits. Worker A
commits an artifact record in a temporary SQLite store and exits with code 77.
Worker B retries under a new lease, reuses the artifact ID and records the review.
Inspect real process IDs, task attempts, the verified row count and the linked
PostgreSQL history. Use the event slider to revisit the crash. The observer keeps
the latest trace until another demo starts or the API restarts.

Terminal 3, client. Commands print JSON on success and print the error JSON to stderr with exit code 1 on failure:

```powershell
$run = (uv run --locked loom start demo-1 | ConvertFrom-Json).run_id
uv run --locked loom describe $run
uv run --locked loom approve $run approval-1 --payload true
uv run --locked loom describe $run
uv run --locked loom history $run
```

`start` takes a unique workflow ID, so repeating the same command returns the same run and a different input under that ID is a 409 conflict. Use `--input '{"delay_seconds": 30}'` to lengthen the timer. After the timer, `describe` shows `status: waiting` with `waiting_for.type: signal`. Approving sends one signal, identified by the ID you choose. Retrying the same ID with the same payload returns the same `sequence`, the same ID with a different payload is a 409, and an unknown run is a 404. You may approve early: the signal is kept under `pending_signals` and consumed once the workflow reaches its wait.

`--payload` is JSON and defaults to `null`. A bare `loom approve $run approval-1` therefore completes the run with `{"approved": null}`; pass `--payload true` to see `{"approved": true}`. After completion, `describe` reports `status: completed` and the payload under `outcome`, and `history` lists `started`, `timer_scheduled`, `timer_fired`, `signal_wait_scheduled`, `signal_received`, `signal_consumed`, and `completed` in order. Other terminal statuses are `failed` and `replay_error` (workflow code no longer matches its recorded history).

The worker runs only `approval_demo`. This demo is separate from the crash demo above: the crash demo (`python -m loom.recovery_demo`) starts its own worker processes and kills one on purpose, while `loom worker` is a single long-lived process you stop yourself.

For `approval_demo`, an explicit `delay_seconds` must be a finite non-negative number of at most 100 years. The API rejects invalid delays with HTTP 422 before creating the run. If an older run already contains an invalid delay, the worker records `replay_error` when it next claims that run.

## Evidence and scope

[docs/EVIDENCE.md](docs/EVIDENCE.md) lists what each check exercises, the commands to reproduce it, and the measurements, which come from one development machine.

**v0.1 supports:** sequential workflows written as Python generators, deterministic replay against recorded history, PostgreSQL-backed events, tasks, and fenced leases, bounded activity retries with crash recovery, durable timers, approval signals with client-chosen idempotency IDs, and the trusted-local HTTP API and `loom` CLI described above. The crash demo (`python -m loom.recovery_demo`) shows one worker dying after a committed effect and a replacement completing the run with one recorded effect.

**Limits:** one PostgreSQL server, no authentication, and a localhost-only API, so deploy it for trusted local use only. The only workflow the CLI worker runs is `approval_demo`, and the only signal the API accepts is `approval`. A bare `loom approve` sends `null`, which completes the run with `{"approved": null}`; pass `--payload true` for an approval. Parallel branches, cancellation, heartbeats, workflow versioning, and companion-project integrations are beyond v0.1.

## Start here

1. [Project context](docs/PROJECT_CONTEXT.md) explains the problem, architecture, chosen scope, and build milestones.
2. [Requirements and acceptance tests](docs/REQUIREMENTS.md) specifies behavior at transaction, lease, retry, and replay boundaries.
3. [Prerequisite roadmap](docs/PREREQUISITES.md) breaks the material into roughly 40-minute sessions with exercises and readiness checks.
4. [Portfolio and demo plan](docs/PORTFOLIO.md) maps the live demo, evidence, and future résumé bullets.
5. [Agent context](AGENTS.md) gives future sessions the reading order, current state, and implementation rules.

The first learning exercise is to trace what happens when a worker writes a result and dies before it can report success.
