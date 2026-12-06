# Loom

**A Python workflow engine designed to pick up after a worker crash.** The design stores workflow decisions in PostgreSQL and replays them to recover progress.

**Status:** Loom supports replay, PostgreSQL persistence, and bounded recovery of sequential activities. Durable timers and approval signals are next.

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

## Start here

1. [Project context](docs/PROJECT_CONTEXT.md) explains the problem, architecture, chosen scope, and build milestones.
2. [Requirements and acceptance tests](docs/REQUIREMENTS.md) specifies behavior at transaction, lease, retry, and replay boundaries.
3. [Prerequisite roadmap](docs/PREREQUISITES.md) breaks the material into roughly 40-minute sessions with exercises and readiness checks.
4. [Portfolio and demo plan](docs/PORTFOLIO.md) maps the live demo, evidence, and future résumé bullets.
5. [Agent context](AGENTS.md) gives future sessions the reading order, current state, and implementation rules.

The first learning exercise is to trace what happens when a worker writes a result and dies before it can report success.
