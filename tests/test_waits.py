import os
import subprocess
import sys
import textwrap
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from importlib.resources import files
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from loom.replay import (
    MAX_TIMER_SECONDS,
    Activity,
    ActivityCompleted,
    ActivityScheduled,
    AwaitSignal,
    Completed,
    ConsumeSignal,
    InvalidHistory,
    ReplayMismatch,
    Schedule,
    SignalConsumed,
    SignalReceived,
    SignalWaitScheduled,
    StartTimer,
    Timer,
    TimerFired,
    TimerScheduled,
    Waiting,
    WaitSignal,
    canonical_json,
    replay,
)
from loom.store import Conflict, StaleLease, Store
from loom.worker import work_once

LEASE = timedelta(minutes=1)
TIMER = Timer("delay", 30)
APPROVAL = WaitSignal("approval", "approve")


def gated(run_input):
    yield TIMER
    approved = yield APPROVAL
    return {"approved": approved}


def approval_only(run_input):
    first = yield WaitSignal("a", "approve")
    second = yield WaitSignal("b", "approve")
    return [first, second]


def sig(signal_id, payload, name="approve"):
    return SignalReceived(signal_id, name, payload)


# ---- pure replay -------------------------------------------------------------


def test_timer_decisions_and_resolved_result():
    assert replay(gated, None, []) == StartTimer(TIMER)
    assert replay(gated, None, [TimerScheduled(TIMER)]) == Waiting("delay")
    history = [TimerScheduled(TIMER), TimerFired("delay")]
    assert replay(gated, None, history) == AwaitSignal(APPROVAL)
    assert replay(gated, None, [*history, SignalWaitScheduled(APPROVAL)]) == Waiting(
        "approval"
    )


def test_early_signal_resolves_without_a_recorded_wait_and_is_consumed_once():
    early = [sig("s1", "yes"), TimerScheduled(TIMER), TimerFired("delay")]
    assert replay(gated, None, early) == ConsumeSignal(APPROVAL, "s1", "yes")
    done = [*early, SignalConsumed("approval", "s1", "approve", "yes")]
    assert replay(gated, None, done) == Completed({"approved": "yes"})
    # Other signals stay queued, in order, for the next wait.
    two = [sig("s1", 1), sig("s2", 2)]
    assert replay(approval_only, None, two) == ConsumeSignal(
        WaitSignal("a", "approve"), "s1", 1
    )
    after = [*two, SignalConsumed("a", "s1", "approve", 1)]
    assert replay(approval_only, None, after) == ConsumeSignal(
        WaitSignal("b", "approve"), "s2", 2
    )


def test_replay_rejects_bad_signal_history_and_changed_commands():
    skipped = [sig("s1", 1), sig("s2", 2), SignalConsumed("a", "s2", "approve", 2)]
    with pytest.raises(InvalidHistory):
        replay(approval_only, None, skipped)
    late = [SignalConsumed("a", "s1", "approve", 1), sig("s1", 1)]
    with pytest.raises(InvalidHistory):
        replay(approval_only, None, late)
    with pytest.raises(ReplayMismatch):
        replay(gated, None, [ActivityScheduled(Activity("delay", "x", None))])
    with pytest.raises(ReplayMismatch):
        replay(gated, None, [TimerScheduled(Timer("delay", 31))])
    with pytest.raises(ValueError):
        Timer("t", -1)


@pytest.mark.parametrize(
    "seconds", [float("inf"), float("nan"), 1e13, MAX_TIMER_SECONDS + 1]
)
def test_timer_rejects_delays_postgresql_cannot_store(seconds):
    with pytest.raises(ValueError):
        Timer("t", seconds)
    assert Timer("t", MAX_TIMER_SECONDS).seconds == MAX_TIMER_SECONDS


# ---- PostgreSQL --------------------------------------------------------------


@pytest.fixture
def schema_dsn():
    dsn = os.environ.get("LOOM_TEST_DSN")
    if not dsn:
        pytest.skip("Set LOOM_TEST_DSN to run against PostgreSQL")
    schema = "loom_test_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            yield make_conninfo(dsn, options=f"-csearch_path={schema}")
        finally:
            conn.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


@pytest.fixture
def store(schema_dsn):
    storage = Store(schema_dsn)
    storage.migrate()
    return storage


def _step(store, workflows, queue="default"):
    return work_once(store, queue, workflows, {}, lease_for=LEASE)


def _drain(store, workflows):
    while _step(store, workflows):
        pass


def _kinds(store, run_id):
    return [e.kind for e in store.history(run_id)]


def _make_due(store):
    with psycopg.connect(store.dsn) as conn:
        conn.execute(
            "UPDATE workflow_timers SET due_at = clock_timestamp() - interval '1 second'"
        )


def test_signal_dedupes_conflicts_and_rejects_unknown_and_closed_runs(store):
    run_id = store.start("w", "approval_only", "default", None)
    first = store.signal(run_id, "s1", "approve", {"by": "om"})
    assert store.signal(run_id, "s1", "approve", {"by": "om"}) == first
    with pytest.raises(Conflict, match="different signal"):
        store.signal(run_id, "s1", "approve", {"by": "x"})
    with pytest.raises(Conflict, match="different signal"):
        store.signal(run_id, "s1", "other", {"by": "om"})
    with pytest.raises(LookupError):
        store.signal(uuid4(), "s1", "approve", None)
    assert _kinds(store, run_id) == ["started", "signal_received"]

    _drain(store, {"approval_only": approval_only})
    second = store.signal(run_id, "s2", "approve", 2)
    _drain(store, {"approval_only": approval_only})
    assert _kinds(store, run_id)[-1] == "completed"
    with pytest.raises(Conflict, match="closed"):
        store.signal(run_id, "late", "approve", 3)
    assert store.signal(run_id, "s2", "approve", 2) == second  # dedupe survives close
    assert store.history(run_id)[-1].payload == [{"by": "om"}, 2]


def test_signal_before_wait_is_persisted_and_consumed_once(store):
    run_id = store.start("w", "gated", "default", None)
    store.signal(run_id, "early", "approve", "yes")
    _drain(store, {"gated": gated})
    _make_due(store)
    _drain(store, {"gated": gated})
    kinds = _kinds(store, run_id)
    assert kinds == [
        "started",
        "signal_received",
        "timer_scheduled",
        "timer_fired",
        "signal_consumed",
        "completed",
    ]
    assert store.history(run_id)[-1].payload == {"approved": "yes"}


def test_signal_wakes_an_idle_wait_only_when_the_name_matches(store):
    run_id = store.start("w", "approval_only", "default", None)
    workflows = {"approval_only": approval_only}
    assert _step(store, workflows)
    assert _kinds(store, run_id) == ["started", "signal_wait_scheduled"]
    assert not _step(store, workflows)
    store.signal(run_id, "x", "unrelated", 0)
    assert not _step(store, workflows)  # no task for a non-matching signal
    store.signal(run_id, "s1", "approve", 1)
    store.signal(run_id, "s2", "approve", 2)  # second signal must not add a second task
    _drain(store, workflows)
    assert store.history(run_id)[-1].payload == [1, 2]


def test_signal_during_leased_decision_is_not_lost(store):
    run_id = store.start("w", "approval_only", "default", None)
    lease = store.claim("default", LEASE)
    # The decision was computed from version 1 and will say "wait".
    sequence = store.signal(run_id, "s1", "approve", 1)
    with pytest.raises(Conflict, match="version"):
        store.complete(lease, 1, AwaitSignal(WaitSignal("a", "approve")))
    assert _kinds(store, run_id) == ["started", "signal_received"]
    # The task is claimable at once; no lease expiry wait.
    workflows = {"approval_only": approval_only}
    assert _step(store, workflows)
    assert store.history(run_id)[-1].kind == "signal_consumed"
    assert sequence == 2
    store.signal(run_id, "s2", "approve", 2)
    _drain(store, workflows)
    assert _kinds(store, run_id)[-1] == "completed"


def test_signal_while_decision_is_unclaimed_needs_no_second_task(store):
    run_id = store.start("w", "approval_only", "default", None)
    store.signal(run_id, "s1", "approve", 1)
    with psycopg.connect(store.dsn) as conn:
        assert conn.execute(
            "SELECT count(*) FROM workflow_tasks WHERE completion_sequence IS NULL"
        ).fetchone() == (1,)


def test_timer_fires_once_by_database_time_and_run_proceeds(store):
    run_id = store.start("w", "gated", "default", None)
    workflows = {"gated": gated}
    _drain(store, workflows)
    assert store.fire_due_timers("default") == 0
    assert not _step(store, workflows)  # polling an undue timer changes nothing
    _make_due(store)
    assert store.fire_due_timers("other") == 0
    assert store.fire_due_timers("default") == 1
    assert store.fire_due_timers("default") == 0
    _drain(store, workflows)
    store.signal(run_id, "s1", "approve", True)
    _drain(store, workflows)
    assert _kinds(store, run_id).count("timer_fired") == 1
    assert store.history(run_id)[-1].payload == {"approved": True}


def test_real_short_timer_waits_for_its_deadline(store):
    def nap(_input):
        yield Timer("nap", 0.4)
        return "rested"

    run_id = store.start("w", "nap", "default", None)
    assert _step(store, {"nap": nap})
    assert not _step(store, {"nap": nap})
    time.sleep(0.5)
    _drain(store, {"nap": nap})
    assert store.history(run_id)[-1].payload == "rested"


def test_concurrent_firers_fire_a_timer_once(store):
    run_id = store.start("w", "gated", "default", None)
    _drain(store, {"gated": gated})
    _make_due(store)
    barrier = Barrier(4, timeout=10)

    def fire():
        barrier.wait()
        return store.fire_due_timers("default")

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(lambda _: fire(), range(4))) == 1
    assert _kinds(store, run_id).count("timer_fired") == 1


def test_concurrent_duplicate_signals_record_one_event(store):
    run_id = store.start("w", "approval_only", "default", None)
    barrier = Barrier(4, timeout=10)

    def send():
        barrier.wait()
        return store.signal(run_id, "same", "approve", {"k": 1})

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert len(set(pool.map(lambda _: send(), range(4)))) == 1
    assert _kinds(store, run_id).count("signal_received") == 1


def test_signal_racing_terminalization_leaves_one_terminal_event(store):
    for attempt in range(5):
        run_id = store.start(f"w{attempt}", "x", "default", None)
        lease = store.claim("default", LEASE)
        barrier = Barrier(2, timeout=10)

        def finish():
            barrier.wait()
            try:
                return store.complete(lease, 1, Completed("done"))
            except Conflict:
                return None

        def signal():
            barrier.wait()
            try:
                return store.signal(run_id, "s", "approve", 1)
            except Conflict:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            done, accepted = (
                f.result() for f in (pool.submit(finish), pool.submit(signal))
            )
        kinds = _kinds(store, run_id)
        if done is None:  # signal won; the decision is redone against fresh history
            assert accepted == 2
            retry = store.claim("default", LEASE)
            assert retry is not None
            store.complete(retry, 2, Completed("done"))
        else:
            assert accepted is None
        kinds = _kinds(store, run_id)
        assert kinds.count("completed") == 1 and kinds[-1] == "completed"
        with pytest.raises(Conflict):
            store.signal(run_id, "later", "approve", 1)
        assert store.claim("default", LEASE) is None


def test_changed_workflow_code_commits_a_distinguishable_replay_error(store):
    run_id = store.start("w", "w", "default", None)

    def v1(_input):
        yield Activity("a", "act", None)

    def v2(_input):
        yield Timer("a", 1)

    activities = {"act": lambda *_: 1}
    for _ in range(2):  # decision schedules the activity; the worker completes it
        assert work_once(store, "default", {"w": v1}, activities, lease_for=LEASE)
    assert _step(store, {"w": v2})
    kinds = _kinds(store, run_id)
    assert kinds[-1] == "replay_error"
    assert "Expected" in store.history(run_id)[-1].payload["message"]
    assert not _step(store, {"w": v2})
    with pytest.raises(Conflict, match="closed"):
        store.signal(run_id, "s", "approve", 1)


def test_timer_survives_process_restart(schema_dsn):
    code = textwrap.dedent(
        """
        import sys
        from datetime import timedelta
        from loom.replay import Timer
        from loom.store import Store
        from loom.worker import work_once

        def wf(_input):
            yield Timer("t", 1.5)
            return "done"

        store = Store(sys.argv[1])
        while work_once(store, "default", {"wf": wf}, {}, lease_for=timedelta(minutes=1)):
            pass
        """
    )
    storage = Store(schema_dsn)
    storage.migrate()
    run_id = storage.start("w", "wf", "default", None)

    def run_process():
        subprocess.run(
            [sys.executable, "-I", "-c", code, schema_dsn], check=True, timeout=60
        )

    run_process()  # schedules the timer, then the process exits ("server stops")
    assert [e.kind for e in storage.history(run_id)] == ["started", "timer_scheduled"]
    time.sleep(1.8)  # deadline passes while nothing is running
    run_process()  # restart: fires the overdue timer once and finishes
    assert [e.kind for e in storage.history(run_id)] == [
        "started",
        "timer_scheduled",
        "timer_fired",
        "completed",
    ]
    run_process()
    assert len(storage.history(run_id)) == 4


def test_stale_decision_requeue_voids_the_old_token(store):
    run_id = store.start("w", "approval_only", "default", None)
    old = store.claim("default", LEASE)
    store.signal(run_id, "s1", "approve", 1)
    wait = AwaitSignal(WaitSignal("a", "approve"))
    with pytest.raises(Conflict, match="version"):
        store.complete(old, 1, wait)
    # Before any replacement claims, the old token cannot commit even at the new version.
    with pytest.raises(StaleLease):
        store.complete(old, 2, ConsumeSignal(WaitSignal("a", "approve"), "s1", 1))
    new = store.claim("default", LEASE)
    assert new.task_id == old.task_id and new.token != old.token
    assert _kinds(store, run_id) == ["started", "signal_received"]


def _leased_activity(store, name="act"):
    def wf(_input):
        return (yield Activity("a", name, None))

    run_id = store.start("w", "wf", "default", None)
    assert _step(store, {"wf": wf})
    return run_id, wf, store.claim("default", LEASE)


def test_signal_during_leased_activity_does_not_reject_or_charge_an_attempt(store):
    run_id, wf, lease = _leased_activity(store)
    assert lease.kind == "activity" and lease.attempt == 1
    store.signal(run_id, "s1", "approve", 1)
    store.signal(run_id, "s2", "approve", 2)
    sequence = store.complete(lease, 2, ActivityCompleted("a", "result"))
    assert sequence == 5
    # Lost response: the same report is accepted again, also with a refreshed version.
    assert store.complete(lease, 2, ActivityCompleted("a", "result")) == sequence
    assert store.complete(lease, 4, ActivityCompleted("a", "result")) == sequence
    with pytest.raises(Conflict, match="different completion"):
        store.complete(lease, 2, ActivityCompleted("a", "other"))
    assert _kinds(store, run_id) == [
        "started",
        "activity_scheduled",
        "signal_received",
        "signal_received",
        "activity_completed",
    ]
    assert _step(store, {"wf": wf})
    assert store.history(run_id)[-1].payload == "result"


def test_worker_commits_activity_result_once_despite_signal_during_execution(store):
    def wf(_input):
        return (yield Activity("a", "act", None))

    run_id = store.start("w", "wf", "default", None)
    assert _step(store, {"wf": wf})
    calls = []

    def act(lease, _activity):
        calls.append(lease.attempt)
        store.signal(run_id, "s1", "approve", 1)
        return "ok"

    assert work_once(store, "default", {"wf": wf}, {"act": act}, lease_for=LEASE)
    assert calls == [1]
    kinds = _kinds(store, run_id)
    assert kinds == [
        "started",
        "activity_scheduled",
        "signal_received",
        "activity_completed",
    ]
    assert "activity_retry_scheduled" not in kinds


def test_activity_result_rejected_if_non_signal_history_intervened(store):
    run_id, _wf, lease = _leased_activity(store)
    with pytest.raises(Conflict, match="conflicts"):
        store.complete(lease, 1, ActivityCompleted("a", 1))  # claims a stale snapshot
    with pytest.raises(Conflict, match="conflicts"):
        store.complete(lease, 9, ActivityCompleted("a", 1))  # claims a future snapshot
    with psycopg.connect(store.dsn) as conn:  # a foreign event slips in
        conn.execute(
            "INSERT INTO workflow_events (run_id, sequence, kind, payload) VALUES (%s, 3, 'timer_fired', '{}')",
            (run_id,),
        )
        conn.execute("UPDATE workflow_runs SET version = 3")
    with pytest.raises(Conflict, match="conflicts"):
        store.complete(lease, 2, ActivityCompleted("a", 1))


def test_consume_signal_must_match_the_persisted_signal(store):
    run_id = store.start("w", "approval_only", "default", None)
    store.signal(run_id, "s1", "approve", {"ok": True})
    store.signal(run_id, "s2", "approve", 2)
    lease = store.claim("default", LEASE)
    wait = WaitSignal("a", "approve")
    for bad in (
        ConsumeSignal(wait, "s1", {"ok": False}),  # forged payload
        ConsumeSignal(wait, "s2", 2),  # skips the earlier signal
        ConsumeSignal(wait, "missing", 2),
        ConsumeSignal(WaitSignal("a", "other"), "s1", {"ok": True}),  # wrong name
    ):
        with pytest.raises(Conflict, match="signal|Signal"):
            store.complete(lease, 3, bad)
    assert _kinds(store, run_id) == ["started", "signal_received", "signal_received"]
    store.complete(lease, 3, ConsumeSignal(wait, "s1", {"ok": True}))


def test_upgrade_accepts_pre_003_activity_receipts(schema_dsn):
    with psycopg.connect(schema_dsn) as conn:
        for name in ("001_persistence.sql", "002_recovery.sql"):
            conn.execute(files("loom").joinpath("migrations", name).read_text("utf-8"))
        conn.execute("CREATE TABLE loom_migrations (version integer PRIMARY KEY)")
        conn.execute("INSERT INTO loom_migrations VALUES (1), (2)")
    storage = Store(schema_dsn)
    run_id = storage.start("w", "wf", "default", None)
    decision = storage.claim("default", LEASE)
    storage.complete(decision, 1, Schedule(Activity("a", "act", None)))
    lease = storage.claim("default", LEASE)
    old_receipt = canonical_json(
        {
            "version": 2,
            "kind": "activity_completed",
            "payload": {"step_id": "a", "result": 7},
        }
    )
    with psycopg.connect(schema_dsn) as conn:  # what the pre-003 code committed
        conn.execute(
            'INSERT INTO workflow_events (run_id, sequence, kind, payload) VALUES (%s, 3, \'activity_completed\', \'{"step_id":"a","result":7}\')',
            (run_id,),
        )
        conn.execute(
            "UPDATE workflow_tasks SET completion_sequence = 3, completion_request = %s WHERE id = %s",
            (old_receipt, lease.task_id),
        )
        conn.execute("UPDATE workflow_runs SET version = 3")
    storage.migrate()
    storage.signal(run_id, "s", "approve", 1)  # refreshes the run version to 4
    done = ActivityCompleted("a", 7)
    assert storage.complete(lease, 2, done) == 3
    assert storage.complete(lease, 4, done) == 3
    with pytest.raises(Conflict, match="different completion"):
        storage.complete(lease, 2, ActivityCompleted("a", 8))
