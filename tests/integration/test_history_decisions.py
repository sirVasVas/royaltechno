from __future__ import annotations

from types import SimpleNamespace

import pytest

from royaltechno.api_v1 import APIError
from royaltechno.diagnostics import DiagnosticRecorder, OperationContext
from royaltechno.history import HistoryStore
from royaltechno.job_service import JobService
from royaltechno.policy import Policy
from royaltechno.scheduler import Scheduler
from royaltechno.state import StateStore


def test_retry_schedule_is_recorded_without_raw_error_text(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("status"))
    recorder.start()
    scheduler = Scheduler.__new__(Scheduler)
    scheduler.recorder = recorder
    scheduler.policy = SimpleNamespace(max_attempts=3, statuses=(429, 503))
    calls = [0]

    def request_once(*args, **kwargs):
        calls[0] += 1
        if calls[0] == 1:
            raise APIError({"code": "server_busy", "message": "secret=do-not-log"}, 503)
        return "ok"

    scheduler._request_once = request_once
    assert scheduler.request("GET", "/jobs/job-a") == "ok"
    recorder.finish("data")
    result = store.query("operation_id", recorder.context.operation_id, scope_hash=None)
    events = result["events"]
    assert [event["event_type"] for event in events].count("retry_scheduled") == 1
    assert all("do-not-log" not in str(event["details"]) for event in events)


def test_deferral_decision_categories_are_allowlisted(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("submit"))
    recorder.start()
    recorder.emit(
        "deferred",
        "admission",
        "deferred",
        details={
            "reason": "queue_capacity",
            "resume_condition": "capacity_available",
            "condition": "capacity_available",
            "limit_name": "queue_cap",
            "limit_value": 20,
            "observed_value": 20,
            "delay_sec": 4.5,
        },
    )
    recorder.finish("deferred")
    events = store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    details = events[1]["details"]
    assert details["reason"] == "queue_capacity"
    assert details["limit_name"] == "queue_cap"
    assert details["delay_sec"] == 4.5


def test_job_service_records_post_retry_schedule_and_next_attempt(
    tmp_path, monkeypatch
):
    delays = []
    store = HistoryStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("submit"))
    recorder.start()
    sleep_history = []

    def sleep_and_inspect(delay):
        delays.append(delay)
        persisted = store.query(
            "operation_id", recorder.context.operation_id, scope_hash=None
        )["events"]
        sleep_history.append(
            [event for event in persisted if event["event_type"] == "retry_scheduled"]
        )

    monkeypatch.setattr("royaltechno.job_service.time.sleep", sleep_and_inspect)

    class MockScheduler:
        def __init__(self):
            self.posts = 0
            self.post_sequences = []
            self.recorder = None

        def request(self, method, path, **kwargs):
            self.recorder.context.request_sequence += 1
            request_sequence = self.recorder.context.request_sequence
            if path == "/models":
                return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
            if path == "/account":
                return 200, {"data": {"limits": {"wallet_concurrency": 8}}}, {}
            self.posts += 1
            self.post_sequences.append(request_sequence)
            if self.posts == 1:
                raise APIError({"error": {"code": "too_many_requests"}}, 429)
            if self.posts == 2:
                raise APIError({"error": {"code": "server_busy"}}, 503)
            return 201, {"id": "job-a", "status": "queued"}, {}

    scheduler = MockScheduler()
    scheduler.recorder = recorder
    service = JobService(
        scheduler,
        StateStore(tmp_path / "state.db"),
        Policy(jitter_pct=0, max_attempts=3),
        "api-key",
        recorder,
    )
    result = service.submit({"model": "m", "input": {"prompt": "safe test"}})
    assert result["job_id"] == "job-a"
    assert scheduler.posts == 3
    assert delays == [2.0, 4.0]
    recorder.finish("accepted")
    events = store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    retries = [event for event in events if event["event_type"] == "retry_scheduled"]
    assert [len(events) for events in sleep_history] == [1, 2]
    assert [event["details"]["delay_sec"] for event in retries] == [2.0, 4.0]
    assert [event["attempt"] for event in retries] == [2, 3]
    assert [event["request_sequence"] for event in retries] == scheduler.post_sequences[
        :2
    ]
    assert [event["details"]["reason"] for event in retries] == [
        "rate_limit",
        "retry_backoff",
    ]
    assert all("safe test" not in str(event["details"]) for event in events)


@pytest.mark.parametrize("revalidation", ["failed", "capacity_lost"])
def test_retry_schedule_persists_when_revalidation_prevents_next_post(
    tmp_path, monkeypatch, revalidation
):
    store = HistoryStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("submit"))
    recorder.start()
    sleep_events = []

    def inspect_sleep(delay):
        persisted = store.query(
            "operation_id", recorder.context.operation_id, scope_hash=None
        )["events"]
        sleep_events.extend(
            event for event in persisted if event["event_type"] == "retry_scheduled"
        )

    monkeypatch.setattr("royaltechno.job_service.time.sleep", inspect_sleep)

    class MockScheduler:
        def __init__(self):
            self.models_calls = 0
            self.posts = 0
            self.post_sequence = None

        def request(self, method, path, **kwargs):
            recorder.context.request_sequence += 1
            request_sequence = recorder.context.request_sequence
            if path == "/models":
                self.models_calls += 1
                if revalidation == "failed" and self.models_calls == 2:
                    raise APIError({"error": {"code": "server_busy"}}, 503)
                return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
            if path == "/account":
                return 200, {"data": {"limits": {"wallet_concurrency": 8}}}, {}
            self.posts += 1
            self.post_sequence = request_sequence
            raise APIError({"error": {"code": "too_many_requests"}}, 429)

    scheduler = MockScheduler()
    state = StateStore(tmp_path / "state.db")
    if revalidation == "capacity_lost":
        # Simulate another active reservation appearing during the wait.
        fit_checks = 0

        def lose_capacity_after_wait(*_args, **_kwargs):
            nonlocal fit_checks
            fit_checks += 1
            return fit_checks == 1

        monkeypatch.setattr(state, "retry_fits_capacity", lose_capacity_after_wait)
    service = JobService(
        scheduler, state, Policy(jitter_pct=0, max_attempts=3), "api-key", recorder
    )
    result = service.submit({"model": "m", "input": {"prompt": "safe test"}})
    assert result["outcome"] == "deferred"
    assert scheduler.posts == 1
    assert len(sleep_events) == 1
    recorder.finish("deferred")
    events = store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    retry = next(event for event in events if event["event_type"] == "retry_scheduled")
    assert retry["details"]["retry_decision"] == "retry"
    assert retry["attempt"] == 2
    assert retry["request_sequence"] == scheduler.post_sequence
    assert all("safe test" not in str(event["details"]) for event in events)


def test_scheduler_deferrals_record_configured_rate_and_poll_bounds(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    recorder = DiagnosticRecorder(store, OperationContext("status"))
    recorder.start()
    scheduler = Scheduler.__new__(Scheduler)
    scheduler.recorder = recorder
    scheduler._diagnostic_wait_reason = None
    scheduler._record_wait(
        "rate_limit", 1.25, limit_name="requests_per_sec", limit_value=4
    )
    scheduler._diagnostic_wait_reason = None
    scheduler._record_wait(
        "poll_interval", 5, limit_name="poll_interval_sec", limit_value=5
    )
    recorder.finish("data")
    events = store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    deferred = [event for event in events if event["event_type"] == "deferred"]
    assert [
        (event["details"]["limit_name"], event["details"]["limit_value"])
        for event in deferred
    ] == [("requests_per_sec", 4), ("poll_interval_sec", 5)]
