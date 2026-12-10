import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from importlib.resources import files
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from loom.demo import review
from loom.recovery_demo import run_demo
from loom.replay import (
    Activity,
    ActivityCompleted,
    ActivityScheduled,
    Completed,
    Schedule,
    replay,
)
from loom.store import (
    MAX_ACTIVITY_ATTEMPTS,
    ActivityFailed,
    Conflict,
    StaleLease,
    Store,
)
from loom.worker import work_once

LEASE = timedelta(minutes=1)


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


def test_migration_preserves_an_existing_lease(schema_dsn):
    migration = (
        files("loom").joinpath("migrations", "001_persistence.sql").read_text("utf-8")
    )
    with psycopg.connect(schema_dsn) as conn:
        conn.execute(migration)
        conn.execute("CREATE TABLE loom_migrations (version integer PRIMARY KEY)")
        conn.execute("INSERT INTO loom_migrations VALUES (1)")
    storage = Store(schema_dsn)
    run_id = storage.start("before-migration", "review", "default", None)
    with psycopg.connect(schema_dsn) as conn:
        conn.execute(
            "UPDATE workflow_tasks SET lease_token = %s, claimable_at = clock_timestamp() + interval '1 minute', attempt = 1",
            (uuid4(),),
        )
    storage.migrate()
    assert storage.claim("default", LEASE) is None
    with psycopg.connect(schema_dsn) as conn:
        assert conn.execute(
            "SELECT lease_expires_at = claimable_at FROM workflow_tasks"
        ).fetchone() == (True,)
    assert storage.history(run_id)[0].kind == "started"


def _expire(store, task_id):
    with psycopg.connect(store.dsn) as conn:
        conn.execute(
            """
            UPDATE workflow_tasks SET claimable_at = clock_timestamp() - interval '1 second',
                lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = %s
            """,
            (task_id,),
        )


def test_concurrent_duplicate_start_and_claim(store):
    store.migrate()
    start_barrier = Barrier(2, timeout=10)
    claim_barrier = Barrier(2, timeout=10)

    def worker():
        start_barrier.wait()
        run_id = store.start("review-1", "review", "default", {"a": 1.0, "b": True})
        claim_barrier.wait()
        return run_id, store.claim("default", LEASE)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.map(lambda _: worker(), range(2))

    run_id = first[0]
    assert (
        second[0]
        == run_id
        == store.start("review-1", "review", "default", {"b": True, "a": 1.0})
    )
    assert [(event.sequence, event.kind) for event in store.history(run_id)] == [
        (1, "started")
    ]
    assert sum(lease is not None for _, lease in (first, second)) == 1
    with pytest.raises(Conflict, match="different start parameters"):
        store.start("review-1", "review", "default", {"a": 1.0, "b": 1})


def test_queue_claim_skips_a_locked_task_and_respects_queue(store):
    locked = store.start("locked", "review", "default", None)
    available = store.start("available", "review", "default", None)
    with psycopg.connect(store.dsn) as conn:
        conn.execute(
            "SELECT id FROM workflow_tasks WHERE run_id = %s FOR UPDATE", (locked,)
        )
        assert store.claim("unused", LEASE) is None
        assert store.claim("default", LEASE).run_id == available
    assert store.claim("default", LEASE).run_id == locked


def test_expired_lease_cannot_mutate_and_is_reclaimed_with_a_new_token(store):
    run_id = store.start("review-1", "review", "default", None)
    previous = store.claim("default", LEASE)
    _expire(store, previous.task_id)
    decision = Schedule(Activity("step", "do_work", None))
    with pytest.raises(StaleLease, match="expired"):
        store.complete(previous, 1, decision)
    current = store.claim("default", LEASE)
    assert current.task_id == previous.task_id
    assert current.token != previous.token and current.attempt == 2
    with pytest.raises(StaleLease):
        store.complete(previous, 1, decision)
    with pytest.raises(Conflict, match="version"):
        store.complete(current, 0, decision)
    assert [event.kind for event in store.history(run_id)] == ["started"]
    with pytest.raises(StaleLease):  # the version conflict voided this lease
        store.complete(current, 1, decision)
    assert store.complete(store.claim("default", LEASE), 1, decision) == 2


def test_atomic_rollback_when_queue_insertion_fails(store):
    with psycopg.connect(store.dsn) as conn:
        conn.execute("ALTER TABLE workflow_tasks ADD CHECK (queue != 'rejected')")
    with pytest.raises(psycopg.errors.CheckViolation):
        store.start("bad-queue", "review", "rejected", None)
    with psycopg.connect(store.dsn) as conn:
        assert conn.execute("SELECT count(*) FROM workflow_runs").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM workflow_events").fetchone() == (0,)

    run_id = store.start("review-1", "review", "default", None)
    lease = store.claim("default", LEASE)
    with psycopg.connect(store.dsn) as conn:
        conn.execute("ALTER TABLE workflow_tasks ADD CHECK (kind != 'activity')")
    with pytest.raises(psycopg.errors.CheckViolation):
        store.complete(lease, 1, Schedule(Activity("step", "do_work", None)))
    assert [event.kind for event in store.history(run_id)] == ["started"]
    assert store.complete(lease, 1, Completed(None)) == 2


def test_two_activity_workflow_commits_from_replay_and_accepts_completion_retries(
    store,
):
    run_input = {"document": "sample.txt", "priority": 1e-7}
    run_id = store.start("review-1", "review", "default", run_input)
    history = []
    for activity_output in ({"artifact_id": "one"}, {"reviewed": True}):
        decision_lease = store.claim("default", LEASE)
        scheduled = replay(review, store.history(run_id)[0].payload, history)
        assert isinstance(scheduled, Schedule)
        version = store.complete(
            decision_lease, decision_lease.source_sequence, scheduled
        )
        payload = store.history(run_id)[-1].payload
        history.append(ActivityScheduled(Activity(**payload)))

        activity_lease = store.claim("default", LEASE)
        with pytest.raises(Conflict, match="scheduled step"):
            store.complete(
                activity_lease, version, ActivityCompleted("wrong", activity_output)
            )
        completion = ActivityCompleted(payload["step_id"], activity_output)
        store.complete(activity_lease, version, completion)
        history.append(ActivityCompleted(**store.history(run_id)[-1].payload))

    lease = store.claim("default", LEASE)
    terminal = replay(review, run_input, history)
    assert terminal == Completed({"reviewed": True})
    assert store.complete(lease, 5, terminal) == 6
    _expire(store, lease.task_id)
    assert store.complete(lease, 5, terminal) == 6
    with pytest.raises(Conflict, match="different completion"):
        store.complete(lease, 5, Completed(None))
    assert store.claim("default", LEASE) is None
    assert [event.sequence for event in store.history(run_id)] == list(range(1, 7))
    assert store.start("review-1", "review", "default", run_input) == run_id


def test_reported_failure_retries_and_keeps_the_original_activity_identity(store):
    run_id = store.start("retry", "review", "queue", None)
    decision = store.claim("queue", LEASE)
    store.complete(
        decision, 1, Schedule(Activity("generate", "generate_artifact", None))
    )
    first = store.claim("queue", LEASE)
    failure = ActivityFailed("generate", "temporary failure")
    assert store.complete(first, 2, failure) == 3
    assert store.complete(first, 2, failure) == 3
    with psycopg.connect(store.dsn) as conn:
        delay = conn.execute(
            "SELECT claimable_at - e.created_at FROM workflow_tasks t JOIN workflow_events e "
            "ON (e.run_id, e.sequence) = (t.run_id, 3) WHERE t.completion_sequence IS NULL"
        ).fetchone()[0]
        assert delay >= timedelta(seconds=1)
        conn.execute(
            "UPDATE workflow_tasks SET claimable_at = clock_timestamp() WHERE completion_sequence IS NULL"
        )
    second = store.claim("queue", LEASE)
    assert second.attempt == 2 and second.source_sequence == first.source_sequence
    store.complete(
        second, 3, ActivityFailed("generate", "permanent failure", retryable=False)
    )
    assert store.history(run_id)[-1].kind == "failed"
    assert store.claim("queue", LEASE) is None


def test_expired_activity_attempts_stop_at_the_budget(store):
    run_id = store.start("exhaustion", "review", "queue", None)
    assert work_once(store, "queue", {"review": review}, {}, lease_for=LEASE)
    for attempt in range(1, MAX_ACTIVITY_ATTEMPTS + 1):
        lease = store.claim("queue", LEASE)
        assert lease.attempt == attempt
        _expire(store, lease.task_id)

    def must_not_execute(*_):
        pytest.fail("Activity executed beyond its attempt budget")

    assert work_once(
        store,
        "queue",
        {"review": review},
        {"generate_artifact": must_not_execute},
        lease_for=LEASE,
    )
    assert store.history(run_id)[-1].payload["attempts"] == MAX_ACTIVITY_ATTEMPTS
    assert store.history(run_id)[-1].kind == "failed"
    assert store.claim("queue", LEASE) is None


def test_real_worker_crash_preserves_one_effect(store):
    report = run_demo(store)
    assert report["crash_exit_code"] == 77
    assert report["effect_rows_after_crash"] == 1
    assert report["history_before_recovery"] == report["history"][:2]
    assert report["effect_rows"] == 1
    assert [attempt["attempt"] for attempt in report["attempts"]] == [1, 2]
    assert [event["kind"] for event in report["history"]] == [
        "started",
        "activity_scheduled",
        "activity_completed",
        "activity_scheduled",
        "activity_completed",
        "completed",
    ]
    artifact = {"artifact_id": report["attempts"][0]["artifact_id"]}
    assert report["history"][2]["payload"]["result"] == artifact
    assert report["history"][3]["payload"]["arguments"] == artifact
