from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient

from loom.api import create_app
from loom.store import Conflict, RecordedEvent


class FakeStore:
    """Mock of the Store contract: signal(run_id, signal_id, name, payload) -> int."""

    def __init__(self):
        self.runs: dict[UUID, list[RecordedEvent]] = {}
        self.ids: dict[str, UUID] = {}
        self.signals: list[tuple] = []

    def start(self, workflow_id, workflow_type, queue, input):
        if workflow_id in self.ids:
            raise Conflict("different start parameters")
        run_id = self.ids[workflow_id] = uuid4()
        self.runs[run_id] = [RecordedEvent(1, "started", input)]
        return run_id

    def history(self, run_id):
        return self.runs.get(run_id, [])

    def signal(self, run_id, signal_id, name, payload):
        if signal_id == "dup":
            raise Conflict("signal ID reused with a different payload")
        self.signals.append((run_id, signal_id, name, payload))
        return 7


@pytest.fixture
def store():
    return FakeStore()


@pytest.fixture
def client(store):
    return TestClient(create_app(store))


START = {"workflow_id": "w1", "workflow_type": "review", "input": {"a": 1}}


def test_start_describe_and_history(client):
    run_id = client.post("/runs", json=START).json()["run_id"]
    assert client.get(f"/runs/{run_id}").json() == {
        "run_id": run_id,
        "status": "running",
        "last_sequence": 1,
        "input": {"a": 1},
        "waiting_for": None,
        "outcome": None,
    }
    assert client.get(f"/runs/{run_id}/history").json()["events"] == [
        {"sequence": 1, "kind": "started", "payload": {"a": 1}}
    ]


@pytest.mark.parametrize(
    ("kind", "payload", "status", "waiting"),
    [
        (
            "activity_scheduled",
            {"step_id": "s"},
            "waiting",
            {"type": "activity", "step_id": "s"},
        ),
        (
            "approval_requested",
            {"name": "approval"},
            "waiting",
            {"type": "signal", "name": "approval"},
        ),
        ("signal_received", {}, "running", None),
        ("completed", "ok", "completed", None),
        ("failed", {"reason": "x"}, "failed", None),
    ],
)
def test_status_derived_from_last_event(client, store, kind, payload, status, waiting):
    run_id = client.post("/runs", json=START).json()["run_id"]
    store.runs[UUID(run_id)].append(RecordedEvent(2, kind, payload))
    body = client.get(f"/runs/{run_id}").json()
    assert (body["status"], body["waiting_for"], body["last_sequence"]) == (
        status,
        waiting,
        2,
    )
    assert body["outcome"] == (payload if status in ("completed", "failed") else None)


def test_missing_run_is_404_everywhere(client):
    run_id = uuid4()
    assert client.get(f"/runs/{run_id}").status_code == 404
    assert client.get(f"/runs/{run_id}/history").status_code == 404
    body = {"signal_id": "s"}
    assert client.post(f"/runs/{run_id}/signals/approval", json=body).status_code == 404


def test_bad_run_id_and_body_are_422(client):
    assert client.get("/runs/nope").status_code == 422
    assert client.post("/runs", json={}).status_code == 422


def test_start_conflict_is_409(client):
    client.post("/runs", json=START)
    assert client.post("/runs", json=START).status_code == 409


def test_approval_signal(client, store):
    run_id = client.post("/runs", json=START).json()["run_id"]
    response = client.post(
        f"/runs/{run_id}/signals/approval", json={"signal_id": "s1", "payload": True}
    )
    assert (response.status_code, response.json()) == (200, {"sequence": 7})
    assert store.signals == [(UUID(run_id), "s1", "approval", True)]
    conflict = client.post(
        f"/runs/{run_id}/signals/approval", json={"signal_id": "dup"}
    )
    assert conflict.status_code == 409


@pytest.mark.parametrize(
    "body",
    [
        {**START, "workflow_id": ""},
        {**START, "workflow_type": "  "},
        {**START, "queue": ""},
        {**START, "workflow_id": 5},
    ],
)
def test_start_rejects_bad_identifiers(client, body):
    assert client.post("/runs", json=body).status_code == 422


@pytest.mark.parametrize("bad", ["NaN", "Infinity", "-Infinity", '{"x": [NaN]}'])
def test_non_finite_json_is_422_not_500(client, bad):
    start = client.post(
        "/runs",
        content=f'{{"workflow_id":"w","workflow_type":"t","input":{bad}}}',
        headers={"content-type": "application/json"},
    )
    assert start.status_code == 422
    run_id = client.post("/runs", json=START).json()["run_id"]
    signal = client.post(
        f"/runs/{run_id}/signals/approval",
        content=f'{{"signal_id":"s","payload":{bad}}}',
        headers={"content-type": "application/json"},
    )
    assert signal.status_code == 422


def test_signal_rejects_empty_id(client):
    run_id = client.post("/runs", json=START).json()["run_id"]
    body = {"signal_id": ""}
    assert client.post(f"/runs/{run_id}/signals/approval", json=body).status_code == 422
