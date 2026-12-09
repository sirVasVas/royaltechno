from __future__ import annotations

import json
import uuid
from types import SimpleNamespace

from royaltechno.api_v1 import APIError
from royaltechno.cli import main
from royaltechno.diagnostics import DiagnosticRecorder, OperationContext
from royaltechno.history import HistoryStore, _decode_cursor, _encode_cursor
from royaltechno.policy import Policy
from royaltechno.state import StateStore


def test_operation_selector_reads_local_json_without_api_key(
    tmp_path, monkeypatch, capsys
):
    state = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state))
    monkeypatch.delenv("ROYALTECHNO_API_KEY", raising=False)
    recorder = DiagnosticRecorder(
        HistoryStore(state / "history.sqlite3"), OperationContext("models")
    )
    recorder.start()
    recorder.finish("data")
    assert main(["history", "--operation-id", recorder.context.operation_id]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["data"]["events"]
    assert "scope_hash" not in result["data"]["events"][0]


def test_job_selector_requires_key_and_invalid_limit_is_json(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.delenv("ROYALTECHNO_API_KEY", raising=False)
    assert main(["history", "--job-id", "job-a"]) == 1
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "missing_api_key"
    assert (
        main(["history", "--operation-id", str(uuid.uuid4()), "--limit", "1001"]) == 1
    )
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "invalid_arguments"


def test_history_does_not_create_store_for_missing_history(
    tmp_path, monkeypatch, capsys
):
    state = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state))
    assert main(["history", "--operation-id", str(uuid.uuid4())]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["data"]["events"] == []
    assert not (state / "history.sqlite3").exists()


def test_history_missing_store_race_emits_json_without_rechecking_target(
    tmp_path, monkeypatch, capsys
):
    from royaltechno import history

    state = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state))

    class StoreCreatedDuringCommand:
        def __init__(self):
            self.exists_calls = 0

        def exists(self):
            self.exists_calls += 1
            # A second check would observe the racing process's newly created file.
            return self.exists_calls > 1

    target = StoreCreatedDuringCommand()
    monkeypatch.setattr(history, "history_path", lambda: target)
    assert main(["history", "--operation-id", str(uuid.uuid4())]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["operation"] == "history"
    assert result["data"]["events"] == []
    assert target.exists_calls == 1


def test_history_reports_initialization_lock_timeout_as_storage_error(
    tmp_path, monkeypatch, capsys
):
    from royaltechno import cli
    from royaltechno.history import HistoryError

    state = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state))
    state.mkdir()
    (state / "history.sqlite3").touch()

    def blocked_store(*args, **kwargs):
        raise HistoryError("History storage unavailable")

    monkeypatch.setattr(cli, "HistoryStore", blocked_store)
    assert main(["history", "--operation-id", str(uuid.uuid4())]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["error"]["code"] == "history_unavailable"
    assert result["error"]["message"] == "History storage unavailable"


def test_filtered_empty_snapshot_reports_no_retained_events(
    tmp_path, monkeypatch, capsys
):
    state = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state))
    recorder = DiagnosticRecorder(
        HistoryStore(state / "history.sqlite3"), OperationContext("models")
    )
    recorder.start()
    assert (
        main(
            [
                "history",
                "--operation-id",
                recorder.context.operation_id,
                "--since",
                "2035-01-01T00:00:00Z",
            ]
        )
        == 0
    )
    result = json.loads(capsys.readouterr().out)["data"]
    assert result["events"] == []
    assert result["completeness"] == "unknown"
    assert result["completeness_reasons"] == ["no_retained_events"]


def test_full_requires_final_false_marker_in_persisted_history(
    tmp_path, monkeypatch, capsys
):
    state = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state))
    store = HistoryStore(state / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("models"))
    recorder.start()
    store.insert(
        {
            "schema_version": 1,
            "occurred_at_us": 1_800_000_000_000_000,
            "operation_id": recorder.context.operation_id,
            "operation": "models",
            "operation_sequence": 2,
            "scope_hash": None,
            "idempotency_key": None,
            "job_id": None,
            "level": "info",
            "event_type": "operation_finished",
            "stage": "complete",
            "outcome": "data",
            "request_sequence": None,
            "attempt": None,
            "details": {},
        }
    )
    assert main(["history", "--operation-id", recorder.context.operation_id]) == 0
    result = json.loads(capsys.readouterr().out)["data"]
    assert result["completeness"] == "unknown"
    assert result["completeness_reasons"] == ["missing_finish"]


def test_history_routing_does_not_initialize_api_components(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(
        "royaltechno.cli.load_policy",
        lambda *_: (_ for _ in ()).throw(AssertionError("policy loaded")),
    )
    monkeypatch.setattr(
        "royaltechno.cli.RoyalTechnoAPI",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("network initialized")
        ),
    )
    monkeypatch.setattr(
        "royaltechno.cli.StateStore",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("work state opened")
        ),
    )
    monkeypatch.setattr(
        "royaltechno.cli.Scheduler",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("scheduler initialized")
        ),
    )
    assert main(["history", "--operation-id", str(uuid.uuid4())]) == 0
    assert json.loads(capsys.readouterr().out)["operation"] == "history"


def test_cursor_paginates_and_rejects_changed_filters(tmp_path, monkeypatch, capsys):
    state = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state))
    recorder = DiagnosticRecorder(
        HistoryStore(state / "history.sqlite3"), OperationContext("submit")
    )
    recorder.start()
    recorder.emit("validation_result", "input", "data")
    recorder.emit("request_result", "dispatch", "data")
    recorder.finish("accepted")
    selector = ["history", "--operation-id", recorder.context.operation_id]
    assert main([*selector, "--limit", "2"]) == 0
    first = json.loads(capsys.readouterr().out)["data"]
    assert len(first["events"]) == 2
    assert first["next_cursor"]
    assert main([*selector, "--limit", "2", "--cursor", first["next_cursor"]]) == 0
    second = json.loads(capsys.readouterr().out)["data"]
    assert [row["operation_sequence"] for row in second["events"]] == [3, 4]
    assert main([*selector, "--limit", "3", "--cursor", first["next_cursor"]]) == 1
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "invalid_cursor"


def test_cursor_rejects_numeric_fields_above_sqlite_integer_range(
    tmp_path, monkeypatch, capsys
):
    state = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state))
    recorder = DiagnosticRecorder(
        HistoryStore(state / "history.sqlite3"), OperationContext("models")
    )
    recorder.start()
    recorder.emit("validation_result", "input", "data")
    recorder.finish("data")
    selector = ["history", "--operation-id", recorder.context.operation_id]
    assert main([*selector, "--limit", "1"]) == 0
    first = json.loads(capsys.readouterr().out)["data"]
    valid_token = _decode_cursor(first["next_cursor"])

    for field in ("max_id", "last_time", "last_id"):
        token = dict(valid_token)
        token[field] = 2**100
        assert (
            main(
                [
                    *selector,
                    "--limit",
                    "1",
                    "--cursor",
                    _encode_cursor(token),
                ]
            )
            == 1
        )
        result = json.loads(capsys.readouterr().out)
        assert result["error"]["code"] == "invalid_cursor"


def test_timestamps_require_timezone_and_order(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    operation = str(uuid.uuid4())
    assert (
        main(
            [
                "history",
                "--operation-id",
                operation,
                "--since",
                "2026-12-01T00:00:00",
            ]
        )
        == 1
    )
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "invalid_arguments"


def test_missing_store_rejects_malformed_cursor(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    assert (
        main(
            ["history", "--operation-id", str(uuid.uuid4()), "--cursor", "not-a-cursor"]
        )
        == 1
    )
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "invalid_cursor"
    assert not (tmp_path / "state" / "history.sqlite3").exists()


def test_uuid_selector_spelling_is_canonicalized(tmp_path, monkeypatch, capsys):
    state = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state))
    operation_id = str(uuid.uuid4())
    recorder = DiagnosticRecorder(
        HistoryStore(state / "history.sqlite3"), OperationContext("models")
    )
    operation_id = recorder.context.operation_id
    recorder.start()
    assert main(["history", "--operation-id", operation_id.upper()]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["data"]["events"][0]["operation_id"] == operation_id


def test_rfc3339_requires_literal_t_and_accepts_numeric_offset(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    operation = str(uuid.uuid4())
    assert (
        main(
            ["history", "--operation-id", operation, "--since", "2026-12-01 00:00:00Z"]
        )
        == 1
    )
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "invalid_arguments"
    assert (
        main(
            [
                "history",
                "--operation-id",
                operation,
                "--since",
                "2026-12-01T01:00:00+01:00",
            ]
        )
        == 0
    )


def test_failed_job_observations_keep_scoped_job_correlation(
    tmp_path, monkeypatch, capsys
):
    from royaltechno.cli import main

    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "scoped-api-key")
    monkeypatch.setattr("royaltechno.cli.load_policy", lambda *_: Policy())
    monkeypatch.setattr(
        "royaltechno.cli.StateStore", lambda: StateStore(tmp_path / "work.db")
    )
    monkeypatch.setattr(
        "royaltechno.cli.RoyalTechnoAPI",
        lambda *_args, **_kwargs: SimpleNamespace(close=lambda: None),
    )

    for operation, failure in (
        (
            "status",
            APIError({"error": {"code": "job_not_found", "message": "secret"}}, 404),
        ),
        (
            "wait",
            APIError({"error": {"code": "job_not_found", "message": "secret"}}, 404),
        ),
        ("cancel", RuntimeError("secret transport data")),
    ):

        class FailingScheduler:
            def __init__(self, *_args, **_kwargs):
                pass

            def request(self, *_args, **_kwargs):
                raise failure

            def close(self):
                pass

        monkeypatch.setattr("royaltechno.cli.Scheduler", FailingScheduler)
        argv = [operation, "job-observation-7"]
        if operation == "wait":
            argv += ["--timeout", "0.1"]
        assert main(argv) == 1
        response = json.loads(capsys.readouterr().out)
        operation_id = response["operation_id"]
        store = HistoryStore(tmp_path / "state" / "history.sqlite3")
        scope = __import__(
            "royaltechno.history", fromlist=["scope_for_key"]
        ).scope_for_key("scoped-api-key")
        by_job = store.query("job_id", "job-observation-7", scope_hash=scope)
        by_operation = store.query("operation_id", operation_id, scope_hash=None)
        assert by_job["events"]
        assert all(
            any(
                candidate["operation_id"] == operation_id
                and candidate["event_type"] == event["event_type"]
                for candidate in by_job["events"]
            )
            for event in by_operation["events"]
        )
        assert all(e["job_id"] == "job-observation-7" for e in by_job["events"])
        assert store.identifiers(scope, job_id="job-observation-7") == (None, None)
        assert "secret" not in str(by_job["events"])
    assert (
        main(
            [
                "history",
                "--operation-id",
                operation,
                "--since",
                "2026-12-02T00:00:00Z",
                "--until",
                "2026-12-01T00:00:00Z",
            ]
        )
        == 1
    )
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "invalid_arguments"
