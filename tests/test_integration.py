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
    client = TestClient(create_app(store), base_url="http://127.0.0.1")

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


@pytest.mark.parametrize("delay", [-1, True, "1", None, 1e13, 1e300])
def test_invalid_approval_delay_does_not_create_a_run(env, delay):
    _, _, cli, _, _ = env
    code, rejected = cli("start", "w1", "--input", json.dumps({"delay_seconds": delay}))
    assert code == 1
    assert (
        rejected["detail"]
        == "delay_seconds must be a finite non-negative number of at most 100 years"
    )
    code, started = cli("start", "w1", "--input", '{"delay_seconds": 0}')
    assert code == 0 and started["run_id"]


def test_previously_stored_invalid_approval_delay_becomes_terminal(env):
    store, _, cli, pump, _ = env
    run_id = store.start("w1", "approval_demo", "default", {"delay_seconds": -1})
    pump()
    status = cli("describe", str(run_id))[1]
    assert status["status"] == "replay_error"
    assert (
        status["outcome"]["message"]
        == "delay_seconds must be a finite non-negative number of at most 100 years"
    )


def test_recovery_console_runs_real_workers(schema_dsn):
    from time import monotonic, sleep

    client = TestClient(create_app(Store(schema_dsn)), base_url="http://127.0.0.1")
    assert client.get("/recovery").status_code == 200
    assert client.get("/recovery/status").json() == {"active": False, "events": []}
    start = {"document": "quarterly-report.pdf"}
    assert client.post("/recovery/start", json=start).status_code == 202
    assert client.post("/recovery/start", json=start).status_code == 409
    deadline = monotonic() + 55
    while monotonic() < deadline:
        snapshot = client.get("/recovery/status").json()
        if not snapshot["active"]:
            break
        sleep(0.15)
    assert not snapshot["active"]
    events = snapshot["events"]
    assert [row["event"] for row in events] == [
        "submitted",
        "queued",
        "online",
        "claimed",
        "saved",
        "crashed",
        "online",
        "claimed",
        "reused",
        "reviewing",
        "verified",
    ]
    assert events[2]["pid"] != events[6]["pid"]
    assert events[1]["details"]["document"] == start["document"]
    assert events[5]["details"]["exit_code"] == 77
    assert events[5]["details"]["rows"] == events[-1]["details"]["rows"] == 1
    assert events[4]["details"]["artifact_id"] == events[8]["details"]["artifact_id"]
    run_id = events[1]["details"]["run_id"]
    assert client.get(f"/runs/{run_id}").json()["status"] == "completed"


def test_uploaded_document_is_saved_once_and_verified(schema_dsn):
    from hashlib import sha256
    from time import monotonic, sleep

    client = TestClient(create_app(Store(schema_dsn)), base_url="http://127.0.0.1")
    headers = {"Content-Type": "application/octet-stream"}
    upload = "/recovery/upload?filename=agenda.md"
    assert client.post(upload, content=b"", headers=headers).status_code == 422
    assert (
        client.post(upload, content=b"x" * (2**21 + 1), headers=headers).status_code
        == 413
    )
    original = b"Review agenda\nShip the first release."
    assert client.post(upload, content=original, headers=headers).status_code == 202
    deadline = monotonic() + 55
    while monotonic() < deadline:
        status = client.get("/recovery/status").json()
        if not status["active"]:
            break
        sleep(0.1)
    events = {e["event"]: e["details"] for e in status["events"]}
    assert events["verified"]["rows"] == events["crashed"]["rows"] == 1
    artifact = events["saved"]["artifact_id"]
    assert artifact == events["reused"]["artifact_id"]
    report = client.get("/recovery/artifacts/" + artifact)
    assert report.status_code == 200
    assert original in report.content and b"Words: 6" in report.content
    assert events["report_checked"]["sha256"] == sha256(report.content).hexdigest()
    assert sha256(original).hexdigest() in report.text
