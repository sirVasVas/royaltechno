from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from royaltechno.api_v1 import APIError
from royaltechno.diagnostics import DiagnosticRecorder, OperationContext
from royaltechno.history import HistoryStore, scope_for_key
from royaltechno.job_service import JobService
from royaltechno.policy import Policy
from royaltechno.state import StateStore


def test_operation_history_has_stable_order_and_scope_isolation(tmp_path, monkeypatch):
    monkeypatch.setattr("royaltechno.diagnostics.now_us", lambda: 1_800_000_000_000_000)
    store = HistoryStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(
        store, OperationContext("submit", scope_hash="scope-a")
    )
    recorder.start()
    recorder.bind(idempotency_key="logical-key", job_id="job-a")
    recorder.emit("job_observed", "poll", "queued")
    recorder.emit("job_observed", "poll", "succeeded")
    recorder.finish("succeeded")
    other = DiagnosticRecorder(store, OperationContext("submit", scope_hash="scope-b"))
    other.start()
    other.bind(idempotency_key="other-key", job_id="job-b")
    other.finish("accepted")
    selected = store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )
    assert [event["operation_sequence"] for event in selected["events"]] == [1, 2, 3, 4]
    assert {event["job_id"] for event in selected["events"]} == {None, "job-a"}
    by_job = store.query("job_id", "job-a", scope_hash="scope-a")
    assert len(by_job["events"]) == 4
    assert store.query("job_id", "job-a", scope_hash="scope-b")["events"] == []


def test_failed_operation_has_unknown_job_result_not_synthetic_failure(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("wait"))
    recorder.start()
    recorder.finish("wait_timeout")
    data = store.query("operation_id", recorder.context.operation_id, scope_hash=None)
    assert data["events"][-1]["outcome"] == "wait_timeout"
    assert data["events"][-1]["event_type"] == "operation_finished"


def test_failed_job_diagnostic_retains_only_allowlisted_error_code(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("status"))
    recorder.start()

    class FailedJobScheduler:
        def request(self, method, path, **kwargs):
            assert method == "GET"
            assert path == "/jobs/job-failed"
            return (
                200,
                {
                    "id": "job-failed",
                    "status": "failed",
                    "error": {
                        "type": "job_error",
                        "code": "storage_unavailable",
                        "message": "secret provider details",
                    },
                },
                {},
            )

    service = JobService(
        FailedJobScheduler(),
        StateStore(tmp_path / "state.db"),
        Policy(),
        "api-key",
        recorder,
    )
    result = service.status("job-failed")
    recorder.finish(result["job"]["status"])
    events = store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    observed = next(event for event in events if event["event_type"] == "job_observed")
    assert observed["outcome"] == "failed"
    assert observed["details"]["source"] == "upstream"
    assert observed["details"]["code"] == "storage_unavailable"
    assert "secret provider details" not in str(observed["details"])


def test_repeated_logical_submit_is_correlated_without_merging_operations(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    key = "550e8400-e29b-41d4-a716-446655440099"
    ids = []
    for _ in range(2):
        recorder = DiagnosticRecorder(
            store, OperationContext("submit", scope_hash="scope")
        )
        recorder.start()
        recorder.bind(idempotency_key=key, job_id="job-repeat")
        recorder.finish("accepted")
        ids.append(recorder.context.operation_id)
    history = store.query("idempotency_key", key, scope_hash="scope")
    assert {event["operation_id"] for event in history["events"]} == set(ids)
    for operation_id in ids:
        selected = store.query("operation_id", operation_id, scope_hash=None)
        assert [event["operation_sequence"] for event in selected["events"]] == [1, 2]


def test_rejected_foreign_idempotency_key_does_not_create_history_link(tmp_path):
    from contextlib import nullcontext

    import pytest

    from royaltechno.job_service import JobService, LocalError

    store = HistoryStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(
        store, OperationContext("submit", scope_hash="requester-scope")
    )

    class ForeignState:
        def submission_lock(self, key):
            return nullcontext()

        def get_submission(self, key):
            return {
                "key_fingerprint": "another-key",
                "ambiguity_pending": False,
                "job_id": "foreign-job",
            }

    service = JobService.__new__(JobService)
    service.recorder = recorder
    service.state = ForeignState()
    service.key_hash = "requester-key"
    service.scheduler = None
    service.policy = None
    recorder.start()
    with pytest.raises(LocalError, match="different API key"):
        service.submit(
            {"model": "m", "input": {"prompt": "p"}},
            "550e8400-e29b-41d4-a716-446655440099",
        )
    recorder.finish("error")
    assert (
        store.query("job_id", "foreign-job", scope_hash="requester-scope")["events"]
        == []
    )


@pytest.mark.parametrize(
    ("operation", "failure"),
    [
        (
            "status",
            APIError({"error": {"code": "job_not_found", "message": "secret"}}, 404),
        ),
        (
            "wait",
            APIError({"error": {"code": "job_not_found", "message": "secret"}}, 404),
        ),
        ("cancel", RuntimeError("secret transport data")),
    ],
)
def test_failed_job_observation_is_scoped_without_claiming_ownership(
    tmp_path, monkeypatch, capsys, operation, failure
):
    from royaltechno.cli import main

    state_dir = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state_dir))
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "scoped-api-key")
    monkeypatch.setattr("royaltechno.cli.load_policy", lambda *_: Policy())
    monkeypatch.setattr(
        "royaltechno.cli.StateStore", lambda: StateStore(tmp_path / "work.db")
    )
    monkeypatch.setattr(
        "royaltechno.cli.RoyalTechnoAPI",
        lambda *_args, **_kwargs: SimpleNamespace(close=lambda: None),
    )

    class FailingScheduler:
        def __init__(self, *_args, **_kwargs):
            pass

        def request(self, *_args, **_kwargs):
            raise failure

        def close(self):
            pass

    monkeypatch.setattr("royaltechno.cli.Scheduler", FailingScheduler)
    argv = [operation, "job-observation-x"]
    if operation == "wait":
        argv += ["--timeout", "0.1"]
    assert main(argv) == 1
    output = json.loads(capsys.readouterr().out)
    store = HistoryStore(state_dir / "history.sqlite3")
    scope = scope_for_key("scoped-api-key")
    by_job = store.query("job_id", "job-observation-x", scope_hash=scope)
    by_operation = store.query("operation_id", output["operation_id"], scope_hash=None)
    assert by_job["events"]
    assert all(event["job_id"] == "job-observation-x" for event in by_job["events"])
    assert all(
        any(
            candidate["operation_id"] == output["operation_id"]
            and candidate["event_type"] == event["event_type"]
            for candidate in by_job["events"]
        )
        for event in by_operation["events"]
    )
    assert store.identifiers(scope, job_id="job-observation-x") == (None, None)
    assert "secret" not in str(by_job["events"])
