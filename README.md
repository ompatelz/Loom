# Loom

**A Python workflow engine designed to pick up after a worker crash.** The design stores workflow decisions in PostgreSQL and replays them to recover progress.

**Status:** the in-memory replay milestone is implemented. PostgreSQL persistence and real-process crash recovery are upcoming milestones.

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

## Start here

1. [Project context](docs/PROJECT_CONTEXT.md) explains the problem, architecture, chosen scope, and build milestones.
2. [Requirements and acceptance tests](docs/REQUIREMENTS.md) specifies behavior at transaction, lease, retry, and replay boundaries.
3. [Prerequisite roadmap](docs/PREREQUISITES.md) breaks the material into roughly 40-minute sessions with exercises and readiness checks.
4. [Portfolio and demo plan](docs/PORTFOLIO.md) maps the live demo, evidence, and future résumé bullets.
5. [Agent context](AGENTS.md) gives future sessions the reading order, current state, and implementation rules.

The first learning exercise is to trace what happens when a worker writes a result and dies before it can report success. The next engineering milestone is the PostgreSQL event store and fenced task claims.
