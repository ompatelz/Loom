"""Benchmarks of the real replay function and the real PostgreSQL-backed engine.

    python -m loom.benchmark            # needs LOOM_DSN; prints JSON

Numbers depend on the machine and database; they are not portable claims.
"""

import argparse
import json
import os
import platform
import statistics
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import timedelta
from importlib.metadata import PackageNotFoundError, version
from math import ceil
from time import perf_counter

import psycopg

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
            history += [
                ActivityScheduled(Activity(f"s{i}", "noop", i)),
                ActivityCompleted(f"s{i}", i),
            ]
        times = []
        for _ in range(repeats):
            t = perf_counter()
            replay(_chain(n), None, history)
            times.append(perf_counter() - t)
        rows.append(
            {
                "activities": n,
                "events": 2 * n,
                "median_ms": round(statistics.median(times) * 1e3, 3),
            }
        )
    return rows


def bench_engine(dsn: str, workflows=20, workers=(1, 4)) -> list[dict]:
    """Drain `workflows` two-activity runs (5 tasks each) with N polling threads."""
    return [_measure_engine(dsn, workflows, n) for n in workers]


def compare_connections(
    dsn: str, workflows: int, workers: tuple[int, ...], trials: int
) -> list[dict]:
    """Alternate connection mode order for each worker count in independent schemas."""
    rows = []
    for count in workers:
        for trial in range(1, trials + 1):
            order = (False, True) if trial % 2 else (True, False)
            for pooled in order:
                rows.append(
                    {"trial": trial, "mode": "pooled" if pooled else "unpooled"}
                    | _measure_engine(dsn, workflows, count, pooled=pooled)
                )
    return rows


def _measure_engine(
    dsn: str, workflows: int, workers: int, *, pooled: bool = False
) -> dict:
    handlers = {
        "generate_artifact": lambda *_: {"a": 1},
        "record_review": lambda *_: {"r": 1},
    }
    with isolated_schema(dsn) as schema_dsn:
        if pooled:
            from psycopg_pool import ConnectionPool

            connections = ConnectionPool(
                schema_dsn, min_size=workers, max_size=workers, open=False
            )
        else:
            connections = nullcontext()
        with connections as pool:
            if pool is not None:
                pool.wait()
            store = Store(
                schema_dsn, connection=pool.connection if pool is not None else None
            )
            store.migrate()
            queue = "benchmark"
            run_ids = [
                store.start(f"review-{i}", "review", queue, {"i": i})
                for i in range(workflows)
            ]

            def drain() -> list[float]:
                latencies = []
                while True:
                    started = perf_counter()
                    if not work_once(
                        store,
                        queue,
                        {"review": review},
                        handlers,
                        lease_for=timedelta(seconds=30),
                    ):
                        return latencies
                    latencies.append(perf_counter() - started)

            with ThreadPoolExecutor(workers) as executor:
                started = perf_counter()
                samples = [executor.submit(drain) for _ in range(workers)]
                latencies = sorted(
                    sample for task in samples for sample in task.result()
                )
                elapsed = perf_counter() - started
            if len(latencies) != workflows * 5 or any(
                store.history(run_id)[-1].kind != "completed" for run_id in run_ids
            ):
                raise RuntimeError("Benchmark did not complete its full workload")

    return {
        "workers": workers,
        "workflows": workflows,
        "tasks": len(latencies),
        "elapsed_seconds": round(elapsed, 6),
        "workflows_per_s": round(workflows / elapsed, 3),
        "task_p50_ms": round(statistics.median(latencies) * 1e3, 3),
        "task_p95_ms": round(latencies[ceil(len(latencies) * 0.95) - 1] * 1e3, 3),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workflows", type=int, default=20)
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 4])
    parser.add_argument("--replay-sizes", type=int, nargs="+", default=[10, 100, 1000])
    parser.add_argument("--replay-repeats", type=int, default=20)
    parser.add_argument(
        "--compare-pool",
        action="store_true",
        help="requires the benchmark dependency group",
    )
    parser.add_argument(
        "--trials",
        type=int,
        default=4,
        help="paired trials per worker count in pool mode",
    )
    args = parser.parse_args()
    if (
        min(
            args.workflows,
            args.trials,
            args.replay_repeats,
            *args.workers,
            *args.replay_sizes,
        )
        < 1
    ):
        parser.error("Workflow, worker, trial and replay counts must be positive")
    pool_version = None
    if args.compare_pool:
        try:
            pool_version = version("psycopg-pool")
        except PackageNotFoundError:
            parser.error("Run with uv run --group benchmark to install psycopg-pool")
    dsn = os.environ.get("LOOM_DSN")
    if not dsn:
        parser.error("Set LOOM_DSN to a PostgreSQL database")
    with psycopg.connect(dsn) as conn:
        server = conn.execute("SHOW server_version").fetchone()[0]
    print(
        json.dumps(
            {
                "settings": vars(args)
                | {
                    "python": sys.version.split()[0],
                    "psycopg": psycopg.__version__,
                    "postgresql": server,
                    "os": platform.platform(),
                    "psycopg_pool": pool_version,
                },
                "replay": bench_replay(tuple(args.replay_sizes), args.replay_repeats),
                "engine": (
                    compare_connections(
                        dsn, args.workflows, tuple(args.workers), args.trials
                    )
                    if args.compare_pool
                    else bench_engine(dsn, args.workflows, tuple(args.workers))
                ),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
