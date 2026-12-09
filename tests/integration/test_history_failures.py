from __future__ import annotations

from royaltechno.diagnostics import DiagnosticRecorder, OperationContext
from royaltechno.history import HistoryStore


def test_write_failure_keeps_operation_result_and_persists_incomplete_marker(tmp_path):
    class FailOnceStore:
        def __init__(self, path):
            self.delegate = HistoryStore(path)
            self.fail = True

        def insert(self, event):
            if self.fail and event["event_type"] == "validation_result":
                self.fail = False
                raise OSError("do not persist this exception text")
            return self.delegate.insert(event)

    store = FailOnceStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("submit"))
    recorder.start()
    recorder.emit("validation_result", "input", "data")
    result = {"outcome": "accepted", "job_id": "job-kept"}
    recorder.bind(job_id=result["job_id"])
    recorder.finish(result["outcome"])
    rows = store.delegate.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    assert result["outcome"] == "accepted"
    assert rows[-1]["details"]["history_incomplete"] is True
    assert rows[-1]["details"]["logging_failure_code"] == "write_failed"
    assert "do not persist" not in str(rows)


def test_history_corruption_is_reported_without_replacing_file(tmp_path):
    path = tmp_path / "history.sqlite3"
    path.write_bytes(b"corrupt")
    with open(path, "rb") as stream:
        original = stream.read()
    try:
        HistoryStore(path)
    except Exception as exc:
        assert str(exc) == "History storage unavailable"
    else:
        raise AssertionError("corrupt store was accepted")
    assert path.read_bytes() == original


def test_startup_cleanup_failure_keeps_successful_cli_result(
    tmp_path, monkeypatch, capsys
):
    from royaltechno import cli

    input_file = tmp_path / "request.json"
    input_file.write_text('{"model":"m","input":{"prompt":"test"}}', encoding="utf-8")
    calls = []

    class FakeAPI:
        def close(self):
            pass

    class FakeScheduler:
        def __init__(self, *args):
            pass

        def close(self):
            pass

    class SuccessfulService:
        def __init__(self, *args):
            pass

        def submit(self, body, idem_key=None):
            calls.append((body, idem_key))
            return {
                "outcome": "job_state",
                "job_id": "job-a",
                "job": {"id": "job-a", "status": "queued"},
            }

    class FailedCleanup:
        def __init__(self, store, context):
            context.warning("history_cleanup_failed")

        def close(self):
            pass

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "api-key")
    monkeypatch.setattr(cli, "HistoryMaintenance", FailedCleanup)
    monkeypatch.setattr(cli, "RoyalTechnoAPI", lambda *args, **kwargs: FakeAPI())
    monkeypatch.setattr(cli, "Scheduler", FakeScheduler)
    monkeypatch.setattr(cli, "JobService", SuccessfulService)
    assert cli.main(["submit", "--input", str(input_file)]) == 0
    output = capsys.readouterr().out
    result = __import__("json").loads(output)
    assert output.count("\n") == 1
    assert len(calls) == 1
    assert result["job_id"] == "job-a"
    assert result["diagnostics"]["history_incomplete"] is True
    assert result["diagnostics"]["warnings"][0]["code"] == "history_cleanup_failed"


def test_initialization_lock_timeout_keeps_successful_cli_operation(
    tmp_path, monkeypatch, capsys
):
    import json

    from royaltechno import cli
    from royaltechno.history import HistoryError

    input_file = tmp_path / "request.json"
    input_file.write_text('{"model":"m","input":{"prompt":"test"}}', encoding="utf-8")
    calls = []

    class FakeAPI:
        def close(self):
            pass

    class FakeScheduler:
        def __init__(self, *args):
            pass

        def close(self):
            pass

    class SuccessfulService:
        def __init__(self, *args):
            pass

        def submit(self, body, idem_key=None):
            calls.append((body, idem_key))
            return {
                "outcome": "job_state",
                "job_id": "job-a",
                "job": {"id": "job-a", "status": "queued"},
            }

    def blocked_history_store(*args, **kwargs):
        raise HistoryError("History storage unavailable")

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "api-key")
    monkeypatch.setattr(cli, "HistoryStore", blocked_history_store)
    monkeypatch.setattr(cli, "RoyalTechnoAPI", lambda *args, **kwargs: FakeAPI())
    monkeypatch.setattr(cli, "Scheduler", FakeScheduler)
    monkeypatch.setattr(cli, "JobService", SuccessfulService)
    assert cli.main(["submit", "--input", str(input_file)]) == 0
    output = capsys.readouterr().out
    result = json.loads(output)
    assert output.count("\n") == 1
    assert len(calls) == 1
    assert result["outcome"] == "job_state"
    assert result["diagnostics"]["history_incomplete"] is True
    assert result["diagnostics"]["warnings"][0]["code"] == "history_write_failed"
    assert "init.lock" not in output
