# Loom prerequisite roadmap

Begin with one session. Spend 5 minutes recalling what you know, 12 minutes on the concept, 3 minutes taking a break, 15 minutes on the exercise, and 5 minutes explaining your answer. Repeat a session when the explanation is shaky. Exercises can live on paper or in throwaway files until you start building Loom.

## Setup when you reach the first Python exercise

| Tool | Current check and next action |
|---|---|
| Git | Available in PowerShell. Know `status`, `diff`, and commits before keeping project code. |
| Python | Python 3.12.9 is available through `py -V:Astral/CPython3.12.9`. From Loom, create the project environment with `py -V:Astral/CPython3.12.9 -m venv .venv`, then check `./.venv/Scripts/python.exe --version`. [Python virtual environments](https://docs.python.org/3.12/library/venv.html) |
| Docker and Compose | Both CLIs responded. `docker info` could not reach the Docker Desktop Linux engine. Start Docker Desktop before the PostgreSQL labs and recheck `docker info` and `docker compose version`. [Docker Compose quickstart](https://docs.docker.com/compose/gettingstarted/) |
| PostgreSQL | Use a pinned local container and persistent named volume for the labs. Verify you can connect with `psql`, execute `SELECT 1`, and recover your rows after restarting the container. |

Day 1 needs paper and a pen. Docker and PostgreSQL become necessary when you reach the transaction exercises. No paid APIs, GPU, or companion projects are needed for the standalone engine.

## Learn in this order

| Session | Learn | Exercise and pass check |
|---|---|---|
| 1 | Processes, RAM, durable storage, workflow versus activity | Trace `claim → write effect → crash → retry`. Mark what survives and explain why attempt two needs the same effect key. |
| 2 | Typed Python records, exceptions, JSON | Parse three event records and return a status. If this is familiar, complete the exercise and move on. |
| 3 | Parametrized tests with pytest | Test empty, partial, and completed histories with one parametrized test. Run `./.venv/Scripts/python.exe -m pytest` after installing pytest into the environment. |
| 4 | Events, state machines, Python generators with `yield` and `send` | Hand-replay two activity results in order. Then write a generator that yields both commands and receives their recorded results. |
| 5 | FastAPI, HTTP/JSON, and request deadlines | Make a local request whose reply is lost after a successful operation. Explain why a timeout leaves the outcome ambiguous. |
| 6 | SQL, constraints, indexes, migrations | Create simple run and event tables. Show what `(run_id, sequence)` blocks and what duplicate logical event it still permits. |
| 7 | Explicit Psycopg transactions and concurrent sessions | Insert an event and task in one transaction. Roll it back and verify both are absent. Commit and verify both are visible. |
| 8 | Separate worker processes, database locks, and work queues | Use two database sessions to claim jobs. Explain what the row lock protects and why work runs after the claim transaction ends. |
| 9 | Leases, fencing, retry, idempotency receipts | Draw old-worker and new-worker timelines. Show why both can run activity code and why only a valid completion can advance the run. |
| 10 | Timers, ordering, signals | On paper, restart the server across a due time and send approval before the workflow waits. Explain what must already be persisted. |
| 11 | Integration tests, fault injection, invariants | Pick a before-commit and after-commit cut point. State what rows and events a test must assert for each. |
| 12 | Seeded simulation and benchmark interpretation | Reproduce a toy interleaving from a saved seed. Explain what it models, what a PostgreSQL test verifies separately, and what p95 measures. |

Reference material for the exercises. [pytest parametrization](https://docs.pytest.org/en/stable/how-to/parametrize.html) · [FastAPI tutorial](https://fastapi.tiangolo.com/tutorial/) · [Psycopg transactions](https://www.psycopg.org/psycopg3/docs/basic/transactions.html) · [PostgreSQL row locking](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE) · [Temporal event history](https://docs.temporal.io/encyclopedia/event-history)

## When to build each piece

After sessions 1–4, you can build the in-memory replay milestone. After sessions 5–8, you can build the server and PostgreSQL queue. Session 9 prepares you for the crash-recovery milestone. Learn 10–12 when adding timers, signals, tests, and evidence. Parallel workflow branches, workflow versioning, and database sharding can wait until the first release is demonstrable.

## First exercise

Worker A claims a task. It writes artifact `R` and its receipt in the same storage operation. The worker dies before sending completion. Worker B claims the same task after expiry. Write three sentences answering these questions.

1. What does Loom know before worker B starts?
2. How can worker B recover `R` without creating a second artifact?
3. If worker A reconnects and reports completion after the new claim, what must Loom check before it changes history?
