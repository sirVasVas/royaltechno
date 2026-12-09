from __future__ import annotations

import os
import time
import uuid
from threading import Event, Thread

import httpx

from royaltechno.api_v1 import APIError
from royaltechno.diagnostics import DiagnosticRecorder, OperationContext
from royaltechno.history import HistoryStore
from royaltechno.job_service import JobService, LocalError
from royaltechno.policy import Policy
from royaltechno.state import StateStore, key_fingerprint

LIVE_ACCOUNT = {
    "data": {
        "limits": {
            "recommended_max_in_flight": 10,
            "wallet_concurrency": 10,
        }
    }
}


class RetryScheduler:
    def __init__(self):
        self.calls = []
        self.posts = 0

    def request(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        if path == "/models":
            return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
        if path == "/account":
            return (
                200,
                {
                    "data": {
                        "limits": {
                            "requests_per_sec": 25,
                            "recommended_max_in_flight": 20,
                            "wallet_concurrency": 20,
                        }
                    }
                },
                {},
            )
        self.posts += 1
        if self.posts == 1:
            error = APIError(
                {"error": {"code": "too_many_requests", "message": "slow down"}}, 429
            )
            raise error
        if self.posts == 2:
            error = APIError({"error": {"code": "server_busy", "message": "busy"}}, 503)
            raise error
        return 201, {"id": "job-1", "model": "m", "status": "queued"}, httpx.Headers()


def test_retry_delay_and_same_uuid(monkeypatch, tmp_path):
    delays = []
    monkeypatch.setattr("royaltechno.job_service.time.sleep", delays.append)
    scheduler = RetryScheduler()
    state = StateStore(tmp_path / "state.db")
    recorder = DiagnosticRecorder(
        HistoryStore(tmp_path / "history.sqlite3"), OperationContext("submit")
    )
    recorder.start()
    service = JobService(
        scheduler,
        state,
        Policy(jitter_pct=0, max_attempts=3),
        "api-key",
        recorder,
    )
    result = service.submit({"model": "m", "input": {"prompt": "test"}})
    posts = [call for call in scheduler.calls if call[1] == "/jobs"]
    assert result["job_id"] == "job-1"
    assert delays == [2.0, 4.0]
    assert len(posts) == 3
    keys = [call[2]["headers"]["Idempotency-Key"] for call in posts]
    assert len(set(keys)) == 1
    assert len([call for call in scheduler.calls if call[1] == "/models"]) == 3
    assert len([call for call in scheduler.calls if call[1] == "/account"]) == 3
    recorder.finish("accepted")
    events = recorder.store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    retries = [event for event in events if event["event_type"] == "retry_scheduled"]
    assert [event["details"]["delay_sec"] for event in retries] == [2.0, 4.0]
    assert [event["attempt"] for event in retries] == [2, 3]
    assert [event["details"]["reason"] for event in retries] == [
        "rate_limit",
        "retry_backoff",
    ]


def test_queue_full_is_deferred_without_retry(tmp_path):
    class FullQueue(RetryScheduler):
        def request(self, method, path, **kwargs):
            if path == "/jobs":
                self.posts += 1
                raise APIError(
                    {"error": {"code": "queue_full", "message": "full"}}, 429
                )
            return super().request(method, path, **kwargs)

    scheduler = FullQueue()
    state = StateStore(tmp_path / "state.db")
    service = JobService(
        scheduler,
        state,
        Policy(),
        "api-key",
    )
    result = service.submit({"model": "m", "input": {"prompt": "test"}})
    assert result["outcome"] == "deferred"
    assert scheduler.posts == 1
    assert not state.has_active_reservation(result["idempotency_key"])


def test_queue_full_service_emits_safe_capacity_deferral(tmp_path):
    class FullQueue(RetryScheduler):
        def request(self, method, path, **kwargs):
            if path == "/jobs":
                self.posts += 1
                error = APIError(
                    {"error": {"code": "queue_full", "message": "secret"}}, 429
                )
                error.retry_after = "4"
                raise error
            return super().request(method, path, **kwargs)

    recorder = DiagnosticRecorder(
        HistoryStore(tmp_path / "history.sqlite3"), OperationContext("submit")
    )
    recorder.start()
    state = StateStore(tmp_path / "state.db")
    service = JobService(FullQueue(), state, Policy(), "api-key", recorder)
    result = service.submit({"model": "m", "input": {"prompt": "test"}})
    assert result["outcome"] == "deferred"
    assert "_diagnostic" not in result
    recorder.finish("deferred")
    events = recorder.store.query(
        "operation_id", recorder.context.operation_id, scope_hash=None
    )["events"]
    details = next(
        event["details"] for event in events if event["event_type"] == "deferred"
    )
    assert details["reason"] == "queue_capacity"
    assert details["resume_condition"] == "capacity_available"
    assert details["delay_sec"] >= 0
    assert "secret" not in str(details)


def test_queue_barrier_deferrals_release_reservations_but_keep_ambiguity(tmp_path):
    class QueueFullThenBlocked(RetryScheduler):
        def request(self, method, path, **kwargs):
            if path == "/models":
                return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
            if path == "/account":
                return (
                    200,
                    {
                        "data": {
                            "account_id": "acct",
                            "limits": {
                                "recommended_max_in_flight": 20,
                                "wallet_concurrency": 20,
                            },
                        }
                    },
                    {},
                )
            if path == "/jobs":
                self.posts += 1
                if self.posts == 1:
                    error = APIError(
                        {"error": {"code": "queue_full", "message": "full"}}, 429
                    )
                    error.retry_after = "60"
                    raise error
                raise AssertionError("Queue barrier should prevent later POSTs")
            raise AssertionError(f"Unexpected request: {method} {path}")

    state = StateStore(tmp_path / "queue-reservations.db")
    scheduler = QueueFullThenBlocked()
    service = JobService(scheduler, state, Policy(max_active_per_key=3), "api-key")
    first = service.submit({"model": "m", "input": {"prompt": "first"}})
    second = service.submit({"model": "m", "input": {"prompt": "second"}})
    third = service.submit({"model": "m", "input": {"prompt": "third"}})

    assert [first["outcome"], second["outcome"], third["outcome"]] == [
        "deferred",
        "deferred",
        "deferred",
    ]
    assert scheduler.posts == 1
    assert all(
        not state.has_active_reservation(result["idempotency_key"])
        for result in (first, second, third)
    )

    class AmbiguousThenQueueFull(RetryScheduler):
        def request(self, method, path, **kwargs):
            if path == "/models":
                return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
            if path == "/account":
                return (
                    200,
                    {
                        "data": {
                            "limits": {
                                "recommended_max_in_flight": 20,
                                "wallet_concurrency": 20,
                            }
                        }
                    },
                    {},
                )
            if path == "/jobs":
                self.posts += 1
                if self.posts == 1:
                    raise APIError({"code": "transport_error", "message": "lost"})
                error = APIError(
                    {"error": {"code": "queue_full", "message": "full"}}, 429
                )
                raise error
            raise AssertionError(f"Unexpected request: {method} {path}")

    ambiguous_scheduler = AmbiguousThenQueueFull()
    ambiguous_state = StateStore(tmp_path / "ambiguous-queue.db")
    ambiguous_service = JobService(
        ambiguous_scheduler, ambiguous_state, Policy(), "api-key"
    )
    body = {"model": "m", "input": {"prompt": "ambiguous"}}
    ambiguous = ambiguous_service.submit(body)
    key = ambiguous["idempotency_key"]
    assert ambiguous["outcome"] == "ambiguous"

    deferred = ambiguous_service.submit(body, key)
    submission = ambiguous_state.get_submission(key)
    assert deferred["outcome"] == "deferred"
    assert submission["ambiguity_pending"] == 1
    assert ambiguous_state.has_active_reservation(key)

    blocked_scheduler = AmbiguousThenQueueFull()
    blocked_state = StateStore(tmp_path / "ambiguous-barrier.db")
    blocked_service = JobService(blocked_scheduler, blocked_state, Policy(), "api-key")
    blocked = blocked_service.submit(body)
    blocked_key = blocked["idempotency_key"]
    assert blocked["outcome"] == "ambiguous"
    key_hash = key_fingerprint("api-key")
    failed_at = time.time()
    blocked_state.note_queue_full(
        key_hash, "another-submission", failed_at, failed_at + 60
    )

    locally_deferred = blocked_service.submit(body, blocked_key)
    assert locally_deferred["outcome"] == "deferred"
    assert blocked_state.get_submission(blocked_key)["ambiguity_pending"] == 1
    assert blocked_state.has_active_reservation(blocked_key)
    assert blocked_scheduler.posts == 1


def test_correctable_4xx_is_returned_without_retry(tmp_path):
    class InvalidInput(RetryScheduler):
        def request(self, method, path, **kwargs):
            if path == "/jobs":
                self.posts += 1
                raise APIError(
                    {
                        "error": {
                            "code": "invalid_input",
                            "message": "fix input",
                        }
                    },
                    400,
                )
            return super().request(method, path, **kwargs)

    scheduler = InvalidInput()
    service = JobService(
        scheduler,
        StateStore(tmp_path / "state.db"),
        Policy(),
        "api-key",
    )
    result = service.submit({"model": "m", "input": {"prompt": "test"}})
    assert result["outcome"] == "error"
    assert result["idempotency_key"]
    assert scheduler.posts == 1


def test_malformed_success_response_exposes_uuid_for_recovery(tmp_path):
    class MalformedSuccessOnce(RetryScheduler):
        def request(self, method, path, **kwargs):
            if path == "/models":
                return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
            if path == "/account":
                return (
                    200,
                    {
                        "data": {
                            "limits": {
                                "recommended_max_in_flight": 20,
                                "wallet_concurrency": 20,
                            }
                        }
                    },
                    {},
                )
            if path == "/jobs":
                self.calls.append((method, path, kwargs))
                self.posts += 1
                if self.posts == 1:
                    return 201, {"status": "queued"}, httpx.Headers()
                return 201, {"id": "recovered-job", "status": "queued"}, httpx.Headers()
            raise AssertionError(f"Unexpected request: {method} {path}")

    scheduler = MalformedSuccessOnce()
    state = StateStore(tmp_path / "malformed-success.db")
    service = JobService(scheduler, state, Policy(), "api-key")
    body = {"model": "m", "input": {"prompt": "test"}}

    try:
        service.submit(body)
    except LocalError as exc:
        assert exc.code == "invalid_api_response"
        idem_key = exc.data["idempotency_key"]
    else:
        raise AssertionError("Malformed 201 response should require recovery")

    submission = state.get_submission(idem_key)
    assert submission["state"] == "ambiguous"
    assert submission["ambiguity_pending"] == 1

    recovered = service.submit(body, idem_key)
    post_keys = [
        call[2]["headers"]["Idempotency-Key"]
        for call in scheduler.calls
        if call[1] == "/jobs"
    ]
    assert recovered["job_id"] == "recovered-job"
    assert post_keys == [idem_key, idem_key]


def test_definitive_rejection_releases_capacity_for_corrected_submission(tmp_path):
    class RejectOnce(RetryScheduler):
        def request(self, method, path, **kwargs):
            if path == "/models":
                return (
                    200,
                    {"data": [{"api_name": "m", "media_type": "image"}]},
                    {},
                )
            if path == "/account":
                return (
                    200,
                    {
                        "data": {
                            "limits": {
                                "recommended_max_in_flight": 20,
                                "wallet_concurrency": 20,
                            }
                        }
                    },
                    {},
                )
            if path == "/jobs":
                self.posts += 1
                if self.posts == 1:
                    raise APIError(
                        {"error": {"code": "invalid_input", "message": "fix input"}},
                        400,
                    )
                return 201, {"id": "job-2", "status": "queued"}, httpx.Headers()
            raise AssertionError(f"Unexpected request: {method} {path}")

    scheduler = RejectOnce()
    state = StateStore(tmp_path / "state.db")
    service = JobService(
        scheduler,
        state,
        Policy(max_active_per_key=1),
        "api-key",
    )
    rejected = service.submit({"model": "m", "input": {"prompt": "invalid"}})
    rejected_key = rejected["idempotency_key"]
    corrected = service.submit({"model": "m", "input": {"prompt": "corrected"}})

    assert rejected["outcome"] == "error"
    assert not state.has_active_reservation(rejected_key)
    assert corrected["outcome"] == "job_state"
    assert corrected["job_id"] == "job-2"
    assert state.has_active_reservation(corrected["idempotency_key"])
    assert scheduler.posts == 2


def test_retry_after_is_a_floor_and_policy_can_disable_retries(monkeypatch, tmp_path):
    delays = []

    class RetryAfter(RetryScheduler):
        def request(self, method, path, **kwargs):
            if path == "/jobs":
                self.posts += 1
                if self.posts == 1:
                    error = APIError(
                        {"error": {"code": "too_many_requests", "message": "wait"}},
                        429,
                    )
                    error.retry_after = "7"
                    raise error
                return 201, {"id": "job-1", "status": "queued"}, httpx.Headers()
            return super().request(method, path, **kwargs)

    scheduler = RetryAfter()
    monkeypatch.setattr("royaltechno.job_service.time.sleep", delays.append)
    result = JobService(
        scheduler,
        StateStore(tmp_path / "retry-after.db"),
        Policy(jitter_pct=0),
        "api-key",
    ).submit({"model": "m", "input": {"prompt": "test"}})
    assert result["job_id"] == "job-1"
    assert delays == [7.0]
    assert scheduler.posts == 2

    disabled = RetryScheduler()
    result = JobService(
        disabled,
        StateStore(tmp_path / "disabled.db"),
        Policy(statuses=()),
        "api-key",
    ).submit({"model": "m", "input": {"prompt": "test"}})
    assert result["outcome"] == "error"
    assert disabled.posts == 1


def test_model_unavailable_distinguishes_correction_from_recovery(tmp_path):
    class ModelUnavailable(RetryScheduler):
        def __init__(self, with_param):
            super().__init__()
            self.with_param = with_param

        def request(self, method, path, **kwargs):
            if path == "/jobs":
                self.posts += 1
                details = {"code": "model_unavailable", "message": "unavailable"}
                if self.with_param:
                    details["param"] = "input.mode"
                error = APIError({"error": details}, 503)
                error.retry_after = "12"
                raise error
            return super().request(method, path, **kwargs)

    body = {"model": "m", "input": {"prompt": "test"}}
    needs_correction = ModelUnavailable(with_param=True)
    rejected = JobService(
        needs_correction,
        StateStore(tmp_path / "param.db"),
        Policy(),
        "api-key",
    ).submit(body)
    assert rejected["outcome"] == "error"
    assert rejected["error"]["param"] == "input.mode"
    assert needs_correction.posts == 1

    temporarily_down = ModelUnavailable(with_param=False)
    recovery_state = StateStore(tmp_path / "recovery.db")
    deferred = JobService(
        temporarily_down,
        recovery_state,
        Policy(),
        "api-key",
    ).submit(body)
    assert deferred["outcome"] == "deferred"
    assert deferred["condition"] == "model_available"
    assert deferred["not_before"]
    assert deferred["idempotency_key"]
    assert temporarily_down.posts == 1
    key = deferred["idempotency_key"]
    assert not recovery_state.has_active_reservation(key)

    replay = JobService(
        temporarily_down,
        recovery_state,
        Policy(),
        "api-key",
    ).submit(body, key)
    assert replay["outcome"] == "deferred"
    assert replay["not_before"] == deferred["not_before"]
    assert replay["error"] == deferred["error"]
    assert temporarily_down.posts == 1


def test_definitive_retry_refusal_refresh_failure_releases_capacity(tmp_path):
    class BusyThenRefreshFailure(RetryScheduler):
        def __init__(self):
            super().__init__()
            self.model_reads = 0

        def request(self, method, path, **kwargs):
            if path == "/models":
                self.model_reads += 1
                if self.model_reads == 2:
                    raise APIError(
                        {"error": {"code": "server_busy", "message": "refresh"}},
                        503,
                    )
            if path == "/jobs":
                self.posts += 1
                if self.posts == 1:
                    error = APIError(
                        {"error": {"code": "server_busy", "message": "retry"}},
                        503,
                    )
                    error.retry_after = "0"
                    raise error
                return 201, {"id": "job-next", "status": "queued"}, httpx.Headers()
            return super().request(method, path, **kwargs)

    state = StateStore(tmp_path / "refresh-refusal.db")
    scheduler = BusyThenRefreshFailure()
    service = JobService(
        scheduler,
        state,
        Policy(max_active_per_key=1, backoff_base_sec=0, jitter_pct=0),
        "api-key",
    )

    deferred = service.submit({"model": "m", "input": {"prompt": "first"}})
    key = deferred["idempotency_key"]
    assert deferred["outcome"] == "deferred"
    assert deferred["condition"] == "current_limits"
    assert not state.has_active_reservation(key)

    next_result = service.submit({"model": "m", "input": {"prompt": "second"}})

    assert next_result["outcome"] == "job_state"
    assert next_result["job_id"] == "job-next"
    assert scheduler.posts == 2


def test_retry_refresh_failure_preserves_earlier_ambiguous_reservation(tmp_path):
    class AmbiguousThenBusyRefreshFailure(RetryScheduler):
        def __init__(self):
            super().__init__()
            self.model_reads = 0

        def request(self, method, path, **kwargs):
            if path == "/models":
                self.model_reads += 1
                if self.model_reads == 3:
                    raise APIError(
                        {"error": {"code": "server_busy", "message": "refresh"}},
                        503,
                    )
            if path == "/jobs":
                self.posts += 1
                if self.posts == 1:
                    raise APIError({"code": "http_error", "message": "lost"})
                error = APIError(
                    {"error": {"code": "server_busy", "message": "retry"}}, 503
                )
                error.retry_after = "0"
                raise error
            return super().request(method, path, **kwargs)

    state = StateStore(tmp_path / "ambiguous-refresh-failure.db")
    scheduler = AmbiguousThenBusyRefreshFailure()
    service = JobService(
        scheduler,
        state,
        Policy(max_active_per_key=1, backoff_base_sec=0, jitter_pct=0),
        "api-key",
    )
    body = {"model": "m", "input": {"prompt": "test"}}

    first = service.submit(body)
    assert first["outcome"] == "ambiguous"
    replay = service.submit(body, first["idempotency_key"])

    submission = state.get_submission(first["idempotency_key"])
    assert replay["outcome"] == "deferred"
    assert submission["ambiguity_pending"] == 1
    assert state.has_active_reservation(first["idempotency_key"])


def test_dispatch_guard_rechecks_new_stricter_active_capacity_policy(tmp_path):
    class GatedScheduler:
        supports_dispatch_hook = True

        def __init__(self, state):
            self.state = state
            self.entered_post = Event()
            self.release_post = Event()
            self.posts = 0
            self.key_hash = key_fingerprint("api-key")

        def effective_policy_limit(self, name, current):
            candidates = [current]
            for value in self.state.active_policy_values(self.key_hash):
                candidate = value.get(name)
                if type(candidate) is int and candidate > 0:
                    candidates.append(candidate)
            return min(candidates)

        def request(self, method, path, **kwargs):
            if path == "/models":
                return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            if path == "/jobs":
                self.entered_post.set()
                assert self.release_post.wait(2)
                kwargs["dispatch_guard"]()
                kwargs["on_dispatch"]()
                self.posts += 1
                return 201, {"id": "job-new", "status": "queued"}, httpx.Headers()
            raise AssertionError(f"Unexpected request: {method} {path}")

    state = StateStore(tmp_path / "dispatch-capacity.db")
    key_hash = key_fingerprint("api-key")
    state.create_submission(
        str(uuid.uuid4()),
        key_hash,
        "preexisting",
        {"model": "m", "input": {"prompt": "existing"}},
        time.time(),
        "image",
        account_scope="unknown-account",
        family_scope="unknown-family",
        key_limit=10,
        account_limit=10,
        family_limit=10,
    )
    scheduler = GatedScheduler(state)
    service = JobService(scheduler, state, Policy(max_active_per_key=10), "api-key")
    results = []
    errors = []

    def submit():
        try:
            results.append(service.submit({"model": "m", "input": {"prompt": "new"}}))
        except Exception as exc:  # surfaced to the test thread
            errors.append(exc)

    worker = Thread(target=submit)
    worker.start()
    assert scheduler.entered_post.wait(2)
    state.register_policy(
        "new-strict-policy",
        os.getpid(),
        key_hash,
        "unknown-account",
        {"max_active_per_key": 1},
        time.time(),
    )
    scheduler.release_post.set()
    worker.join(timeout=2)

    assert not worker.is_alive()
    assert errors == []
    assert results[0]["outcome"] == "deferred"
    assert scheduler.posts == 0
    assert not state.has_active_reservation(results[0]["idempotency_key"])


def test_changed_live_limits_defer_retry_with_same_uuid(monkeypatch, tmp_path):
    class LoweredLimit(RetryScheduler):
        def __init__(self):
            super().__init__()
            self.account_reads = 0

        def request(self, method, path, **kwargs):
            if path == "/account":
                self.account_reads += 1
                cap = 2 if self.account_reads == 1 else 1
                return (
                    200,
                    {
                        "data": {
                            "account_id": "acct",
                            "limits": {
                                "recommended_max_in_flight": cap,
                                "wallet_concurrency": cap,
                            },
                        }
                    },
                    {},
                )
            if path == "/jobs":
                self.posts += 1
                raise APIError(
                    {"error": {"code": "too_many_requests", "message": "wait"}}, 429
                )
            return super().request(method, path, **kwargs)

    state = StateStore(tmp_path / "limits.db")
    state.create_submission(
        "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83",
        key_fingerprint("api-key"),
        "other-request",
        {"model": "m", "input": {}},
        time.time(),
        "image",
        account_scope="acct",
        family_scope="image",
    )
    scheduler = LoweredLimit()
    monkeypatch.setattr("royaltechno.job_service.time.sleep", lambda _: None)
    result = JobService(scheduler, state, Policy(jitter_pct=0), "api-key").submit(
        {"model": "m", "input": {"prompt": "test"}}
    )
    assert result["outcome"] == "deferred"
    assert result["condition"] == "capacity_available"
    assert result["idempotency_key"]
    assert scheduler.posts == 1


def test_nested_account_limits_control_submission_admission(tmp_path):
    class NestedLimits(RetryScheduler):
        def __init__(self, limiting_field):
            super().__init__()
            self.limiting_field = limiting_field

        def request(self, method, path, **kwargs):
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {"api_name": "m", "family": "veo", "media_type": "video"}
                        ]
                    },
                    {},
                )
            if path == "/account":
                limits = {
                    "wallet_concurrency": 10,
                    "recommended_max_in_flight": 10,
                    "concurrency_per_family": {"veo": 10},
                    "filter_brake": {"threads_now": 10},
                }
                if self.limiting_field == "wallet_concurrency":
                    limits["wallet_concurrency"] = 1
                elif self.limiting_field == "recommended_max_in_flight":
                    limits["recommended_max_in_flight"] = 1
                elif self.limiting_field == "concurrency_per_family":
                    limits["concurrency_per_family"]["veo"] = 1
                else:
                    limits["filter_brake"]["threads_now"] = 1
                return (
                    200,
                    {
                        "data": {
                            "account_id": "acct",
                            "limits": limits,
                        }
                    },
                    {},
                )
            if path == "/jobs":
                self.posts += 1
                return (
                    201,
                    {"id": f"job-{self.posts}", "status": "queued"},
                    httpx.Headers(),
                )
            raise AssertionError(f"Unexpected request: {method} {path}")

    body = {"model": "m", "input": {"prompt": "test"}}
    for limiting_field in (
        "wallet_concurrency",
        "recommended_max_in_flight",
        "concurrency_per_family",
        "filter_brake",
    ):
        scheduler = NestedLimits(limiting_field)
        service = JobService(
            scheduler,
            StateStore(tmp_path / f"nested-{limiting_field}.db"),
            Policy(),
            "api-key",
        )
        first = service.submit(body)
        second = service.submit(body)
        assert first["outcome"] == "job_state"
        assert second["outcome"] == "deferred"
        assert scheduler.posts == 1
