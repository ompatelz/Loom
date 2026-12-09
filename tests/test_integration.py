"""HTTP and CLI against a real PostgreSQL Store, with the demo worker."""

import json
import os
from datetime import timedelta
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.conninfo import make_conninfo

from loom.api import create_app
from loom.cli import main
from loom.local_worker import approval_demo, run_worker
from loom.store import Store
from loom.worker import work_once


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
def env(schema_dsn, capsys):
    store = Store(schema_dsn)
    store.migrate()
    client = TestClient(create_app(store))

    def cli(*argv):
        code = main(list(argv), client)
        out = capsys.readouterr()
        return code, json.loads(out.out or out.err)

    def pump():
        while work_once(
            store,
            "default",
            {"approval_demo": approval_demo},
            {},
            lease_for=timedelta(minutes=1),
        ):
            pass

    def expire_timer():
        with psycopg.connect(schema_dsn) as conn:
            conn.execute("UPDATE workflow_timers SET due_at = now() - interval '1s'")

    return store, client, cli, pump, expire_timer


def test_timer_then_approval_completes_via_cli(env):
    _, _, cli, pump, _ = env
    _, started = cli("start", "w1", "--input", '{"delay_seconds": 0}')
    run_id = started["run_id"]
    pump()
    _, run = cli("describe", run_id)
    assert (run["status"], run["waiting_for"]["type"]) == ("waiting", "signal")

    assert cli("approve", run_id, "a1", "--payload", '"ship"')[0] == 0
    pump()
    _, run = cli("describe", run_id)
    assert (run["status"], run["outcome"]) == ("completed", {"approved": "ship"})
    kinds = [e["kind"] for e in cli("history", run_id)[1]["events"]]
    assert kinds[0] == "started" and kinds[-1] == "completed"


def test_early_approval_is_kept_and_consumed_after_the_timer(env):
    _, _, cli, pump, expire_timer = env
    run_id = cli("start", "w1", "--input", '{"delay_seconds": 3600}')[1]["run_id"]
    pump()
    assert cli("approve", run_id, "a1", "--payload", "true")[0] == 0
    pump()
    _, run = cli("describe", run_id)
    assert (run["status"], run["waiting_for"]["type"]) == ("waiting", "timer")
    assert run["pending_signals"] == [{"signal_id": "a1", "name": "approval"}]

    expire_timer()
    pump()
    _, run = cli("describe", run_id)
    assert (run["status"], run["outcome"], run["pending_signals"]) == (
        "completed",
        {"approved": True},
        [],
    )


def test_same_id_retry_is_idempotent_and_changed_retry_conflicts(env):
    _, client, cli, pump, _ = env
    run_id = cli("start", "w1", "--input", '{"delay_seconds": 0}')[1]["run_id"]
    pump()
    first = cli("approve", run_id, "a1", "--payload", "1")
    assert cli("approve", run_id, "a1", "--payload", "1") == first
    code, error = cli("approve", run_id, "a1", "--payload", "2")
    assert (code, "different signal" in error["detail"]) == (1, True)
    pump()
    assert cli("describe", run_id)[1]["outcome"] == {"approved": 1}
    # A retry after completion still returns the original receipt; a new ID is refused.
    assert cli("approve", run_id, "a1", "--payload", "1") == first
    assert cli("approve", run_id, "a2", "--payload", "1")[0] == 1
    assert client.get(f"/runs/{run_id}").json()["status"] == "completed"


def test_unknown_runs_are_404_over_real_store(env):
    _, client, cli, _, _ = env
    missing = str(uuid4())
    assert cli("describe", missing)[0] == 1
    assert (
        client.post(
            f"/runs/{missing}/signals/approval", json={"signal_id": "s"}
        ).status_code
        == 404
    )


def test_bounded_worker_runs_the_timer_and_exits(env):
    store, _, cli, _, _ = env
    run_id = cli("start", "w1", "--input", '{"delay_seconds": 0.2}')[1]["run_id"]
    assert run_worker(store, "default", max_seconds=1.5, poll=0.05) > 0
    assert cli("describe", run_id)[1]["waiting_for"]["type"] == "signal"
