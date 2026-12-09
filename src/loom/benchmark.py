"""Benchmarks of the real replay function and the real PostgreSQL-backed engine.

    python -m loom.benchmark            # needs LOOM_DSN; prints JSON

Numbers depend on the machine and database; they are not portable claims.
"""

import json
import os
import statistics
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from time import perf_counter

from loom.demo import review
from loom.replay import Activity, ActivityCompleted, ActivityScheduled, replay
from loom.simulation import isolated_schema
from loom.store import Store
from loom.worker import work_once


def _chain(n):
    def workflow(_input):
        for i in range(n):
            yield Activity(f"s{i}", "noop", i)
        return n

    return workflow


def bench_replay(sizes=(10, 100, 1000), repeats=20) -> list[dict]:
    """Replay cost is linear in history length: every decision re-reads all events."""
    rows = []
    for n in sizes:
        history = []
        for i in range(n):
            history += [ActivityScheduled(Activity(f"s{i}", "noop", i)), ActivityCompleted(f"s{i}", i)]
        times = []
        for _ in range(repeats):
            t = perf_counter()
            replay(_chain(n), None, history)
            times.append(perf_counter() - t)
        rows.append({"activities": n, "events": 2 * n, "median_ms": round(statistics.median(times) * 1e3, 3)})
    return rows


def bench_engine(dsn: str, workflows=20, workers=(1, 4)) -> list[dict]:
    """Drain `workflows` two-activity runs (5 tasks each) with N polling threads."""
    handlers = {"generate_artifact": lambda *_: {"a": 1}, "record_review": lambda *_: {"r": 1}}
    rows = []
    for n in workers:
        with isolated_schema(dsn) as schema_dsn:
            store = Store(schema_dsn)
            store.migrate()
            queue = f"bench-{n}"
            for i in range(workflows):
                store.start(f"{queue}-{i}", "review", queue, {"i": i})
            latencies: list[float] = []

            def drain():
                local = []
                while True:
                    t = perf_counter()
                    if not work_once(store, queue, {"review": review}, handlers, lease_for=timedelta(seconds=30)):
                        break
                    local.append(perf_counter() - t)
                latencies.extend(local)

            start = perf_counter()
            with ThreadPoolExecutor(n) as pool:
                for f in [pool.submit(drain) for _ in range(n)]:
                    f.result()
            elapsed = perf_counter() - start
            latencies.sort()
            rows.append({
                "workers": n, "workflows": workflows, "tasks": len(latencies),
                "workflows_per_s": round(workflows / elapsed, 1),
                "task_p50_ms": round(latencies[len(latencies) // 2] * 1e3, 2),
                "task_p95_ms": round(latencies[int(len(latencies) * 0.95)] * 1e3, 2),
            })
    return rows


def main() -> None:
    dsn = os.environ.get("LOOM_DSN")
    if not dsn:
        raise SystemExit("Set LOOM_DSN to a PostgreSQL database")
    print(json.dumps({"replay": bench_replay(), "engine": bench_engine(dsn)}, indent=2))


if __name__ == "__main__":
    main()
