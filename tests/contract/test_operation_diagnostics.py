from __future__ import annotations

import json

import pytest

from royaltechno.cli import main
from royaltechno.diagnostics import DiagnosticRecorder, OperationContext
from royaltechno.history import HistoryStore


def test_early_api_key_failure_emits_one_json_with_operation_id(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.delenv("ROYALTECHNO_API_KEY", raising=False)
    assert main(["status", "fixture-job"]) == 1
    output = capsys.readouterr().out
    result = json.loads(output)
    assert output.count("\n") == 1
    assert result["operation_id"]
    assert result["error"]["code"] == "missing_api_key"
    assert result["diagnostics"] if "diagnostics" in result else True
    store = HistoryStore(tmp_path / "state" / "history.sqlite3")
    events = store.query("operation_id", result["operation_id"], scope_hash=None)[
        "events"
    ]
    assert [event["event_type"] for event in events] == [
        "operation_started",
        "validation_result",
        "operation_finished",
    ]


def test_operation_events_contain_no_input_or_response_payload(tmp_path, monkeypatch):
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    from royaltechno.diagnostics import DiagnosticRecorder, OperationContext

    store = HistoryStore(tmp_path / "state" / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("models"))
    recorder.start()
    recorder.emit(
        "request_result",
        "dispatch",
        "data",
        details={
            "message": "input accepted",
            "payload": "secret prompt",
            "source": "upstream",
        },
    )
    recorder.finish("data")
    rows = store.query("operation_id", recorder.context.operation_id, scope_hash=None)[
        "events"
    ]
    assert all(
        "payload" not in json.dumps(row) and "secret prompt" not in json.dumps(row)
        for row in rows
    )


@pytest.mark.parametrize(
    ("operation", "payload"),
    [
        ("models", {"data": [{"name": "model-a", "secret": "returned-value"}]}),
        ("account", {"data": {"account_id": "account-a", "limits": {}}}),
    ],
)
def test_standalone_reads_are_recorded_without_copying_response(
    tmp_path, monkeypatch, capsys, operation, payload
):
    from royaltechno import cli

    class FakeAPI:
        def close(self):
            pass

    class FakeScheduler:
        def request(self, method, path):
            return 200, payload, {}

        def close(self):
            pass

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "api-key")
    monkeypatch.setattr(cli, "RoyalTechnoAPI", lambda *_args, **_kwargs: FakeAPI())
    monkeypatch.setattr(cli, "Scheduler", lambda *_args, **_kwargs: FakeScheduler())
    assert main([operation]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["operation"] == operation
    assert result["outcome"] == "data"
    assert result["operation_id"]
    events = HistoryStore(tmp_path / "state" / "history.sqlite3").query(
        "operation_id", result["operation_id"], scope_hash=None
    )["events"]
    assert all(
        row["job_id"] is None and row["idempotency_key"] is None for row in events
    )
    assert "returned-value" not in json.dumps(events)


@pytest.mark.parametrize(
    "job_status", ["queued", "processing", "succeeded", "failed", "canceled"]
)
def test_job_state_emit_finishes_diagnostics_with_confirmed_status(
    tmp_path, monkeypatch, capsys, job_status
):
    from royaltechno import cli

    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path))
    recorder = DiagnosticRecorder(
        HistoryStore(tmp_path / "history.sqlite3"), OperationContext("status")
    )
    recorder.start()
    monkeypatch.setattr(cli, "_active_recorder", recorder)
    result = cli._emit(
        "status",
        "job_state",
        job_id="job-a",
        job={"id": "job-a", "status": job_status},
    )
    output = json.loads(capsys.readouterr().out)
    assert result == 0
    assert output["outcome"] == "job_state"
    events = recorder.store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    assert events[-1]["event_type"] == "operation_finished"
    assert events[-1]["outcome"] == job_status


def test_wait_timeout_remains_an_operation_timeout(tmp_path, monkeypatch, capsys):
    from royaltechno import cli

    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path))
    recorder = DiagnosticRecorder(
        HistoryStore(tmp_path / "history.sqlite3"), OperationContext("wait")
    )
    recorder.start()
    monkeypatch.setattr(cli, "_active_recorder", recorder)
    assert (
        cli._emit("wait", "wait_timeout", error={"code": "wait_deadline_exceeded"}) == 1
    )
    output = json.loads(capsys.readouterr().out)
    assert output["outcome"] == "wait_timeout"
    events = recorder.store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    assert events[-1]["outcome"] == "wait_timeout"
