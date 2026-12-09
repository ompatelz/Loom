"""Seeded failure scenarios against the real engine and a real PostgreSQL schema.

Two modes share one worker loop and one fault plan:
  simulated: faults are exceptions inside this process (no process dies).
  process:   crash faults call os._exit in a child worker process.
A pure model predicts each workflow's outcome from the plan; results must match it.

    python -m loom.simulation --seed 7 --mode process
"""

import argparse
import json
import os
import random
import subprocess
import sys
from contextlib import contextmanager
from datetime import timedelta
from time import monotonic, sleep
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from loom.demo import review
from loom.invariants import check_run
from loom.store import MAX_ACTIVITY_ATTEMPTS, StaleLease, Store
from loom.worker import ActivityError, work_once

CRASH_EXIT_CODE = 77
FAULTS = ("ok", "ok", "crash_before_effect", "crash_after_effect", "retryable", "fatal")
LEASE = timedelta(seconds=1)
# Generous, overridable ceiling so slow CI runners fail on bugs, not on timing.
DEADLINE_S = float(os.environ.get("LOOM_SIM_DEADLINE_S", "180"))


class SimulatedCrash(Exception):
    pass


def make_plan(seed: int, workflows: int) -> list[dict[str, list[str]]]:
    """Per workflow, per step, the fault injected on each attempt (ok once exhausted)."""
    rng = random.Random(seed)
    return [
        {
            step: [
                rng.choice(FAULTS) for _ in range(rng.randint(0, MAX_ACTIVITY_ATTEMPTS))
            ]
            for step in ("generate", "review")
        }
        for _ in range(workflows)
    ]


def predict(plan: dict[str, list[str]]) -> str:
    """Model of the engine: expected terminal event kind for one workflow."""
    for step in ("generate", "review"):
        faults = plan[step]
        for attempt in range(1, MAX_ACTIVITY_ATTEMPTS + 2):
            if attempt > MAX_ACTIVITY_ATTEMPTS:
                return "failed"  # leases exhausted by crashes
            fault = faults[attempt - 1] if attempt <= len(faults) else "ok"
            if fault == "ok":
                break
            if fault == "fatal" or (
                fault == "retryable" and attempt == MAX_ACTIVITY_ATTEMPTS
            ):
                return "failed"
    return "completed"


@contextmanager
def isolated_schema(base_dsn: str):
    schema = "loom_sim_" + uuid4().hex
    with psycopg.connect(base_dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            yield make_conninfo(base_dsn, options=f"-csearch_path={schema}")
        finally:
            conn.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


def _all_done(store: Store, queue: str) -> bool:
    with psycopg.connect(store.dsn) as conn:
        return (
            conn.execute(
                "SELECT bool_and(completed) FROM workflow_runs WHERE queue = %s",
                (queue,),
            ).fetchone()[0]
            is True
        )


def worker_loop(store, queue, seed, workflows, crash, deadline_s=None):
    """Process tasks until every run on the queue is terminal. `crash` ends the worker."""
    plan = make_plan(seed, workflows)

    def generate_or_review(lease, activity):
        index = int(store.history(lease.run_id)[0].payload["i"])
        faults = plan[index][activity.step_id]
        fault = faults[lease.attempt - 1] if lease.attempt <= len(faults) else "ok"
        if fault == "crash_before_effect":
            crash()
        if fault == "retryable":
            raise ActivityError("injected retryable failure")
        if fault == "fatal":
            raise ActivityError("injected fatal failure", retryable=False)
        with psycopg.connect(
            store.dsn
        ) as conn:  # idempotent effect keyed by (run, step)
            conn.execute(
                "INSERT INTO sim_effects VALUES (%s, %s) ON CONFLICT DO NOTHING",
                (lease.run_id, activity.step_id),
            )
        if fault == "crash_after_effect":
            crash()
        return {"ok": activity.step_id}

    handlers = {
        "generate_artifact": generate_or_review,
        "record_review": generate_or_review,
    }
    end = monotonic() + (deadline_s or DEADLINE_S)
    while monotonic() < end:
        try:
            worked = work_once(
                store, queue, {"review": review}, handlers, lease_for=LEASE
            )
        except StaleLease:
            continue  # a slow worker lost its lease; the engine rejected the write
        if not worked:
            if _all_done(store, queue):
                return
            sleep(0.05)
    raise TimeoutError("simulation worker missed its deadline")


def _hard_exit():
    os._exit(CRASH_EXIT_CODE)


def _soft_crash():
    raise SimulatedCrash


def run_scenario(base_dsn: str, seed: int, mode: str, workflows: int = 6) -> dict:
    with isolated_schema(base_dsn) as dsn:
        store = Store(dsn)
        store.migrate()
        with psycopg.connect(dsn) as conn:
            conn.execute(
                "CREATE TABLE sim_effects (run_id uuid, step_id text, PRIMARY KEY (run_id, step_id))"
            )
        queue = f"sim-{seed}-{mode}"
        runs = [
            store.start(f"{queue}-{i}", "review", queue, {"i": i})
            for i in range(workflows)
        ]
        plan = make_plan(seed, workflows)
        started, crashes = monotonic(), 0
        while not _all_done(store, queue):
            if monotonic() - started > DEADLINE_S:
                raise TimeoutError("scenario did not finish")
            if mode == "simulated":
                try:
                    worker_loop(store, queue, seed, workflows, _soft_crash)
                except SimulatedCrash:
                    crashes += 1
            else:
                child = subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "loom.simulation",
                        "--child",
                        queue,
                        "--seed",
                        str(seed),
                        "--workflows",
                        str(workflows),
                    ],
                    env={**os.environ, "LOOM_DSN": dsn},
                    capture_output=True,
                    text=True,
                    timeout=DEADLINE_S,
                )
                if child.returncode == CRASH_EXIT_CODE:
                    crashes += 1
                elif child.returncode:
                    raise RuntimeError(child.stderr)
        elapsed = monotonic() - started
        with psycopg.connect(dsn) as conn:
            violations, mismatches = [], []
            for run, faults in zip(runs, plan, strict=True):
                violations += [str(v) for v in check_run(conn, run)]
                kind = conn.execute(
                    "SELECT kind FROM workflow_events WHERE run_id = %s ORDER BY sequence DESC LIMIT 1",
                    (run,),
                ).fetchone()[0]
                if kind != predict(faults):
                    mismatches.append(
                        {"run": str(run), "expected": predict(faults), "actual": kind}
                    )
            (effects,) = conn.execute("SELECT count(*) FROM sim_effects").fetchone()
            (over,) = conn.execute(
                "SELECT count(*) FROM (SELECT 1 FROM sim_effects GROUP BY run_id, step_id HAVING count(*) > 1) x"
            ).fetchone()
        return {
            "seed": seed,
            "mode": mode,
            "workflows": workflows,
            "worker_crashes": crashes,
            "outcomes": {
                k: sum(predict(p) == k for p in plan) for k in ("completed", "failed")
            },
            "effect_rows": effects,
            "duplicate_effects": over,
            "invariant_violations": violations,
            "model_mismatches": mismatches,
            "elapsed_s": round(elapsed, 2),
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--mode", choices=["simulated", "process"], default="simulated")
    parser.add_argument("--workflows", type=int, default=6)
    parser.add_argument("--child", help=argparse.SUPPRESS)
    args = parser.parse_args()
    dsn = os.environ.get("LOOM_DSN")
    if not dsn:
        parser.error("Set LOOM_DSN to a PostgreSQL database")
    if args.child:
        worker_loop(Store(dsn), args.child, args.seed, args.workflows, _hard_exit)
        return
    result = run_scenario(dsn, args.seed, args.mode, args.workflows)
    print(json.dumps(result, indent=2))
    if (
        result["invariant_violations"]
        or result["model_mismatches"]
        or result["duplicate_effects"]
    ):
        sys.exit(1)


if __name__ == "__main__":
    main()
