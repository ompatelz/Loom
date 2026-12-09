import json

import pytest
from fastapi.testclient import TestClient
from test_api import FakeStore

from loom.api import create_app
from loom.cli import main


@pytest.fixture
def run(capsys):
    client = TestClient(create_app(FakeStore()))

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
