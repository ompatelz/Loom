import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from loom.demo import review
from loom.replay import (
    Activity,
    ActivityCompleted,
    ActivityScheduled,
    Completed,
    Schedule,
    replay,
)
from loom.store import Conflict, StaleLease, Store

LEASE = timedelta(minutes=1)


@pytest.fixture
def store():
    dsn = os.environ.get("LOOM_TEST_DSN")
    if not dsn:
        pytest.skip("Set LOOM_TEST_DSN to run against PostgreSQL")
    schema = "loom_test_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            storage = Store(make_conninfo(dsn, options=f"-csearch_path={schema}"))
            storage.migrate()
            yield storage
        finally:
            conn.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


def _expire(store, task_id):
    with psycopg.connect(store.dsn) as conn:
        conn.execute(
            "UPDATE workflow_tasks SET claimable_at = clock_timestamp() - interval '1 second' WHERE id = %s",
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
    assert store.complete(current, 1, decision) == 2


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
