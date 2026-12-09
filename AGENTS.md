# Loom agent context

Work within the Loom project folder. The enclosing Orca Home directory is shared with other projects. Locate the actual Git root before using Git and keep changes within the requested project scope.

## Read in this order

1. [README](README.md) for current status and navigation.
2. [Project context](docs/PROJECT_CONTEXT.md) for scope and milestones.
3. [Requirements](docs/REQUIREMENTS.md) for semantics and acceptance criteria. Update them alongside any intentional contract change.
4. [Prerequisites](docs/PREREQUISITES.md) for teaching and [Portfolio](docs/PORTFOLIO.md) for evidence and presentation.

## Current handoff

Loom implements sequential replay, the PostgreSQL event store, fenced leases, worker crash recovery with bounded activity attempts, durable timers and approval signals, and a trusted-local FastAPI server with a `loom` CLI (`serve`, `worker`, `start`, `describe`, `history`, `approve`) running the `approval_demo` workflow. Integration tests use `LOOM_TEST_DSN` and include the two-process crash demo and HTTP/CLI tests against the real store. The invariant checker, seeded simulation, benchmark tooling, and CI checks are in place (see `docs/EVIDENCE.md`); work beyond v0.1 is optional extensions. Python 3.12 resolves via `py -V:Astral/CPython3.12.9` in PowerShell.

## How to work

- For a learning session, start from process, memory, and disk. Use one exercise, ask for a prediction and explanation, and record only confirmed understanding. Plan around 40 minutes. For a build request, start at the first incomplete milestone and deliver a runnable slice along with its checks.
- Preserve transactional coupling between history and derived work. Treat semantic deduplication, fencing, external effect idempotency, and history sequence integrity as four distinct mechanisms.
- Keep replay deterministic. During replay, match commands against history and supply recorded inputs and results. Activity effects live in worker code, outside replay.
- For a concurrency fix, add the smallest regression that exposes the original failure. Record process fault points, simulator seeds, exact test commands, and observed failures. Use real PostgreSQL integration tests for database semantics and separate those results from simulation.
- Report plans as plans and results with their supporting artifacts, scope, and revision. Keep placeholder numbers out of published résumé copy. The standalone demo must run with a local stub activity and no paid providers.
- Keep `src/` for implementation, `docs/` for decisions and evidence, and `resources/` for exported demo/reference material. Update the README status when a milestone is verified.
- Verify each change with the README checks. Once the owner sets up the standalone repository, keep changes in focused PRs with a clear contract change and verification notes. Check the current base before merging, use the repository's merge rules, and wait for required review and green CI. Get the owner's go-ahead for merging.
