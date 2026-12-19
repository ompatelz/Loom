import json

import httpx
import pytest
from fastapi.testclient import TestClient
from test_api import FakeStore

from loom.api import create_app
from loom.cli import main


@pytest.fixture
def run(capsys):
    client = TestClient(create_app(FakeStore()), base_url="http://127.0.0.1")

    def invoke(*argv):
        code = main(list(argv), client)
        captured = capsys.readouterr()
        return code, captured.out, captured.err

    return invoke


def test_cli_round_trip(run):
    code, out, _ = run("start", "w1", "review", "--input", '{"a": 1}')
    assert code == 0
    run_id = json.loads(out)["run_id"]
    assert json.loads(run("describe", run_id)[1])["status"] == "running"
    assert json.loads(run("history", run_id)[1])["events"][0]["kind"] == "started"
    code, out, _ = run("approve", run_id, "s1", "--payload", "true")
    assert (code, json.loads(out)) == (0, {"sequence": 7})


def test_cli_errors_go_to_stderr_with_nonzero_exit(run):
    code, out, err = run("describe", "00000000-0000-0000-0000-000000000000")
    assert (code, out) == (1, "")
    assert "not found" in json.loads(err)["detail"]
    run("start", "w1", "review")
    assert run("start", "w1", "other")[0] == 1


def test_cli_rejects_invalid_json(run):
    with pytest.raises(SystemExit) as exit_info:
        run("start", "w1", "review", "--input", "{")
    assert exit_info.value.code == 2


def test_cli_handles_non_json_http_failure(capsys):
    transport = httpx.MockTransport(
        lambda r: httpx.Response(502, text="<html>bad</html>")
    )
    code = main(
        ["describe", "x"], httpx.Client(base_url="http://t", transport=transport)
    )
    err = json.loads(capsys.readouterr().err)
    assert (code, err["error"], err["body"]) == (1, "HTTP 502", "<html>bad</html>")


def test_cli_closes_only_clients_it_owns(monkeypatch, capsys):
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json={}))
    injected = httpx.Client(base_url="http://t", transport=transport)
    main(["describe", "x"], injected)
    assert not injected.is_closed
    created = []
    real = httpx.Client
    monkeypatch.setattr(
        httpx,
        "Client",
        lambda **kw: created.append(real(transport=transport, **kw)) or created[-1],
    )
    main(["describe", "x"])
    assert created[0].is_closed


@pytest.mark.parametrize(
    ("host", "foreign_host_status", "warned"),
    [("127.0.0.1", 421, False), ("localhost", 421, False), ("0.0.0.0", 200, True)],
)
def test_serve_guards_the_host_header_off_loopback_only(
    monkeypatch, capsys, host, foreign_host_status, warned
):
    served = {}
    monkeypatch.setattr("loom.store.Store.migrate", lambda self: None)
    monkeypatch.setattr("uvicorn.run", lambda app, **kw: served.update(app=app, **kw))
    assert main(["serve", "--dsn", "postgresql://unused", "--host", host]) == 0
    assert served["host"] == host
    client = TestClient(served["app"], base_url="http://127.0.0.1")
    response = client.get("/", headers={"host": "evil.example"})
    assert response.status_code == foreign_host_status
    assert ("no authentication" in capsys.readouterr().err) is warned
