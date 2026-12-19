from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient

from loom.api import MAX_BODY, create_app, describe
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
        if run_id not in self.runs:
            raise LookupError(run_id)
        if signal_id == "dup":
            raise Conflict("signal ID reused with a different payload")
        self.signals.append((run_id, signal_id, name, payload))
        return 7


@pytest.fixture
def store():
    return FakeStore()


@pytest.fixture
def client(store):
    return TestClient(create_app(store), base_url="http://127.0.0.1")


START = {"workflow_id": "w1", "workflow_type": "review", "input": {"a": 1}}


def test_timeline_page(client):
    response = client.get("/")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert "Start approval demo" in response.text


def test_start_describe_and_history(client):
    run_id = client.post("/runs", json=START).json()["run_id"]
    assert client.get(f"/runs/{run_id}").json() == {
        "run_id": run_id,
        "status": "running",
        "last_sequence": 1,
        "input": {"a": 1},
        "waiting_for": None,
        "pending_signals": [],
        "outcome": None,
    }
    assert client.get(f"/runs/{run_id}/history").json()["events"] == [
        {"sequence": 1, "kind": "started", "payload": {"a": 1}}
    ]


def derive(*events):
    history = [RecordedEvent(1, "started", {})]
    history += [RecordedEvent(n, k, p) for n, (k, p) in enumerate(events, start=2)]
    return describe(uuid4(), history)


@pytest.mark.parametrize(
    ("events", "status", "waiting"),
    [
        ([], "running", None),
        (
            [("activity_scheduled", {"step_id": "s"})],
            "waiting",
            {"type": "activity", "id": "s"},
        ),
        (
            [
                ("activity_scheduled", {"step_id": "s"}),
                ("activity_completed", {"step_id": "s"}),
            ],
            "running",
            None,
        ),
        (
            [("timer_scheduled", {"timer_id": "t", "seconds": 5})],
            "waiting",
            {"type": "timer", "id": "t", "seconds": 5},
        ),
        (
            [
                ("timer_scheduled", {"timer_id": "t", "seconds": 5}),
                ("timer_fired", {"timer_id": "t"}),
            ],
            "running",
            None,
        ),
        (
            [("signal_wait_scheduled", {"wait_id": "w", "name": "approval"})],
            "waiting",
            {"type": "signal", "id": "w", "name": "approval"},
        ),
        ([("completed", "ok")], "completed", None),
        ([("failed", {"reason": "x"})], "failed", None),
        ([("replay_error", {"message": "m"})], "replay_error", None),
    ],
)
def test_status_derived_from_history(events, status, waiting):
    body = derive(*events)
    assert (body["status"], body["waiting_for"]) == (status, waiting)
    terminal = status in ("completed", "failed", "replay_error")
    assert (body["outcome"] is not None) == terminal


def test_pending_signals_until_consumed():
    received = (
        "signal_received",
        {"signal_id": "s1", "name": "approval", "payload": 1},
    )
    assert derive(received)["pending_signals"] == [
        {"signal_id": "s1", "name": "approval"}
    ]
    consumed = (
        "signal_consumed",
        {"wait_id": "w", "signal_id": "s1", "name": "approval", "payload": 1},
    )
    assert derive(received, consumed)["pending_signals"] == []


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


@pytest.mark.parametrize(
    ("name", "headers", "body", "status"),
    [
        ("a.txt", {"content-type": "text/plain"}, b"x", 415),
        ("a.exe", {"content-type": "application/octet-stream"}, b"x", 422),
        ("noext", {"content-type": "application/octet-stream"}, b"x", 422),
        ("a.txt", {"content-type": "application/octet-stream"}, b"", 422),
        (
            "a.txt",
            {"content-type": "application/octet-stream"},
            b"x" * 2**21 + b"x",
            413,
        ),
    ],
)
def test_upload_validation_never_starts_a_run(client, name, headers, body, status):
    response = client.post(
        "/recovery/upload", params={"filename": name}, content=body, headers=headers
    )
    assert response.status_code == status
    assert client.get("/recovery/status").json() == {"active": False, "events": []}


def test_recovery_start_validates_document_name(client):
    assert client.post("/recovery/start", json={"document": " "}).status_code == 422
    assert client.get("/recovery/artifacts/nope").status_code == 404


def _nested(depth):
    return {"a": [None] * 2} if depth == 0 else [_nested(depth - 1)]


@pytest.mark.parametrize("bad", ["a\x00b", "x" * 256, "\x00", " \n"])
def test_identifiers_postgres_cannot_store_are_422(client, store, bad):
    for field in ("workflow_id", "workflow_type", "queue"):
        body = {**START, field: bad}
        assert client.post("/runs", json=body).status_code == 422
    rid = client.post("/runs", json=START).json()["run_id"]
    sig = {"signal_id": bad, "payload": True}
    assert client.post(f"/runs/{rid}/signals/approval", json=sig).status_code == 422
    assert store.signals == []


def test_maximum_length_identifier_is_accepted(client):
    assert (
        client.post("/runs", json={**START, "workflow_id": "x" * 255}).status_code
        == 200
    )


def test_deeply_nested_input_is_422_and_shallow_input_is_readable(client):
    deep = client.post(
        "/runs", json={**START, "workflow_id": "deep", "input": _nested(70)}
    )
    assert deep.status_code == 422
    ok = client.post("/runs", json={**START, "workflow_id": "ok", "input": _nested(40)})
    assert ok.status_code == 200
    assert client.get(f"/runs/{ok.json()['run_id']}").status_code == 200
    sig = {"signal_id": "s", "payload": _nested(70)}
    assert (
        client.post(
            f"/runs/{ok.json()['run_id']}/signals/approval", json=sig
        ).status_code
        == 422
    )


def _signal_path(client):
    rid = client.post("/runs", json=START).json()["run_id"]
    return f"/runs/{rid}/signals/approval"


def _json_of(size):
    return (
        b'{"workflow_id":"big","workflow_type":"review","input":"' + b"x" * size + b'"}'
    )


def test_body_at_the_limit_is_accepted_and_one_byte_over_is_413(client, store):
    json_headers = {"content-type": "application/json"}
    overhead = len(_json_of(0))
    ok = client.post(
        "/runs", content=_json_of(MAX_BODY - overhead), headers=json_headers
    )
    assert ok.status_code == 200
    over = client.post(
        "/runs", content=_json_of(MAX_BODY - overhead + 1), headers=json_headers
    )
    assert over.status_code == 413 and "1 MiB" in over.json()["detail"]
    assert "big" not in store.ids or len(store.ids) == 1


def test_signal_body_over_the_limit_is_413(client, store):
    path = _signal_path(client)
    body = b'{"signal_id":"s","payload":"' + b"x" * MAX_BODY + b'"}'
    response = client.post(
        path, content=body, headers={"content-type": "application/json"}
    )
    assert response.status_code == 413 and store.signals == []


def test_chunked_body_is_cut_off_without_a_content_length(client, store):
    def chunks():  # no Content-Length: only the streaming count can stop it
        yield b'{"workflow_id":"c","workflow_type":"review","input":"'
        for _ in range(3 * MAX_BODY // 65536):
            yield b"x" * 65536
        yield b'"}'

    response = client.post(
        "/runs", content=chunks(), headers={"content-type": "application/json"}
    )
    assert response.status_code == 413 and "c" not in store.ids


def test_foreign_host_header_is_rejected(client):
    assert client.get("/", headers={"host": "evil.example"}).status_code == 421
    assert client.get("/", headers={"host": "evil.example:8000"}).status_code == 421
    for host in ("localhost:8000", "127.0.0.1:8000", "[::1]:8000", "LOCALHOST"):
        assert client.get("/", headers={"host": host}).status_code == 200


def test_allowed_hosts_none_disables_the_host_check(store):
    open_client = TestClient(create_app(store, allowed_hosts=None))
    assert open_client.get("/").status_code == 200


def test_pages_and_errors_forbid_framing(client):
    for response in (
        client.get("/"),
        client.get("/recovery"),
        client.get("/runs/nope"),
    ):
        assert response.headers["x-frame-options"] == "DENY"
        assert response.headers["x-content-type-options"] == "nosniff"
    rejected = client.get("/", headers={"host": "evil.example"})
    assert rejected.headers["x-frame-options"] == "DENY"


def test_server_errors_do_not_leak_internals(store):
    class Broken(FakeStore):
        def history(self, run_id):
            raise RuntimeError("password=hunter2 host=db.internal")

    broken = TestClient(
        create_app(Broken()), base_url="http://127.0.0.1", raise_server_exceptions=False
    )
    response = broken.get(f"/runs/{uuid4()}")
    assert response.status_code == 500 and "hunter2" not in response.text


def test_recovery_start_body_is_capped_too(client):
    body = b'{"document":"' + b"x" * MAX_BODY + b'"}'
    response = client.post(
        "/recovery/start", content=body, headers={"content-type": "application/json"}
    )
    assert response.status_code == 413


def test_fully_qualified_localhost_is_accepted(client):
    assert client.get("/", headers={"host": "localhost.:8000"}).status_code == 200
