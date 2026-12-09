"""The checker against histories produced by the real PostgreSQL engine."""

import os
from datetime import timedelta
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from loom.invariants import check_history, check_run
from loom.replay import Activity, Timer, WaitSignal
from loom.store import Store
from loom.worker import work_once

LEASE = timedelta(minutes=1)


def flow(_input):
    yield Timer("delay", 30)
    approval = yield WaitSignal("approval", "approve")
    out = yield Activity("act", "act", approval)
    return out


@pytest.fixture
def store():
    dsn = os.environ.get("LOOM_TEST_DSN")
    if not dsn:
        pytest.skip("Set LOOM_TEST_DSN to run against PostgreSQL")
    schema = "loom_inv_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            s = Store(make_conninfo(dsn, options=f"-csearch_path={schema}"))
            s.migrate()
            yield s
        finally:
            conn.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


def drain(store, workflows=None):
    while work_once(
        store, "q", workflows or {"flow": flow}, {"act": lambda *_: 7}, lease_for=LEASE
    ):
        pass


def violations(store, run_id):
    with psycopg.connect(store.dsn) as conn:
        return {v.rule for v in check_run(conn, run_id)}


def make_due(store):
    with psycopg.connect(store.dsn) as conn:
        conn.execute(
            "UPDATE workflow_timers SET due_at = clock_timestamp() - interval '1 second'"
        )


def test_every_blocked_and_terminal_state_of_a_real_run_is_valid(store):
    run_id = store.start("w", "flow", "q", None)
    assert violations(store, run_id) == set()  # started, decision task open
    drain(store)
    assert [e.kind for e in store.history(run_id)] == ["started", "timer_scheduled"]
    assert violations(store, run_id) == set()  # blocked on a timer, no open task
    store.signal(run_id, "early", "approve", "yes")
    store.signal(run_id, "extra", "approve", "never consumed")  # stays queued: valid
    make_due(store)
    drain(store)
    assert [e.kind for e in store.history(run_id)][-4:] == [
        "signal_consumed",
        "activity_scheduled",
        "activity_completed",
        "completed",
    ]
    assert violations(store, run_id) == set()
    assert not check_history(store.history(run_id))


def test_idle_signal_wait_and_wake_are_valid(store):
    run_id = store.start("w", "flow", "q", None)
    drain(store)
    make_due(store)
    drain(store)
    assert store.history(run_id)[-1].kind == "signal_wait_scheduled"
    assert violations(store, run_id) == set()  # idle wait, no task
    store.signal(run_id, "s1", "approve", 1)
    assert violations(store, run_id) == set()  # woken: one open task
    drain(store)
    assert store.history(run_id)[-1].kind == "completed"
    assert violations(store, run_id) == set()


def test_replay_error_run_is_valid_and_tampering_is_detected(store):
    def v1(_input):
        yield Activity("a", "act", None)

    def v2(_input):
        yield Timer("a", 1)

    run_id = store.start("w", "w", "q", None)
    for _ in range(2):
        work_once(store, "q", {"w": v1}, {"act": lambda *_: 1}, lease_for=LEASE)
    work_once(store, "q", {"w": v2}, {}, lease_for=LEASE)
    assert store.history(run_id)[-1].kind == "replay_error"
    assert violations(store, run_id) == set()

    with psycopg.connect(store.dsn) as conn:
        conn.execute("UPDATE workflow_runs SET completed = false")
    assert "completed-flag" in violations(store, run_id)


def test_tampered_signal_and_timer_rows_are_detected(store):
    run_id = store.start("w", "flow", "q", None)
    drain(store)
    store.signal(run_id, "s1", "approve", 1)
    make_due(store)
    drain(store)
    assert violations(store, run_id) == set()
    with psycopg.connect(store.dsn) as conn:
        conn.execute("UPDATE workflow_signals SET consumed_sequence = NULL")
        conn.execute("UPDATE workflow_timers SET fired_sequence = NULL")
    assert {"signal-rows", "timer-rows"} <= violations(store, run_id)


def test_duplicate_signal_consumption_in_a_real_history_is_detected(store):
    run_id = store.start("w", "flow", "q", None)
    drain(store)
    store.signal(run_id, "s1", "approve", 1)
    make_due(store)
    drain(store)
    history = store.history(run_id)
    consumed = next(e for e in history if e.kind == "signal_consumed")
    dup = type(consumed)(
        history[-1].sequence + 1,
        "signal_consumed",
        {**consumed.payload, "wait_id": "again"},
    )
    found = {v.rule for v in check_history([*history, dup])}
    assert {"signal-consumed-once", "nothing-after-terminal"} <= found
