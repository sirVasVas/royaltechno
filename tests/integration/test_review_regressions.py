from __future__ import annotations

import hashlib
import json
import sqlite3
import time

import httpx
import pytest

import royaltechno.job_service as job_service_module
import royaltechno.scheduler as scheduler_module
import royaltechno.state as state_module
from royaltechno.api_v1 import APIError, RoyalTechnoAPI
from royaltechno.job_service import DispatchCapacityBlocked, JobService
from royaltechno.policy import Policy
from royaltechno.scheduler import (
    PollNotDue,
    Scheduler,
    WaitDeadline,
)
from royaltechno.state import (
    StateError,
    StateStore,
    SubmissionDeferredError,
    key_fingerprint,
)
from royaltechno.state import (
    boot_session_id as get_boot_session_id,
)


class NoopScheduler:
    def __init__(self):
        self.calls = []

    def request(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        raise AssertionError("Unexpected HTTP request")


def _request_fingerprint(body):
    encoded = json.dumps(
        {"api_version": "v1", "body": body},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(encoded.encode()).hexdigest()


def test_clock_regression_requires_reconciliation_before_post(tmp_path, monkeypatch):
    state = StateStore(tmp_path / "clock-regression.db")
    key = "82feea68-3603-4f4d-bbf1-c9dbb27ae20b"
    body = {"model": "m", "input": {"prompt": "test"}}
    wall_started = time.time()
    monotonic_started = time.monotonic()
    state.create_submission(
        key,
        key_fingerprint("api-key"),
        _request_fingerprint(body),
        body,
        wall_started,
    )
    state.mark_submission_dispatch(key, wall_started, monotonic_started)
    state.resolve_submission_attempt(key, preserve_ambiguity=True)
    wall_now = wall_started + 22 * 3600
    monotonic_now = monotonic_started + 25 * 3600
    monkeypatch.setattr(job_service_module.time, "time", lambda: wall_now)
    monkeypatch.setattr(job_service_module.time, "monotonic", lambda: monotonic_now)

    scheduler = NoopScheduler()
    result = JobService(scheduler, state, Policy(), "api-key").submit(body, key)

    assert result["outcome"] == "reconciliation_required"
    assert result["idempotency_key"] == key
    assert scheduler.calls == []
    assert state.get_submission(key)["clock_unreliable"] == 1

    class RecoveryScheduler:
        def request(self, method, path, **kwargs):
            assert (method, path) == ("GET", "/jobs/recovered")
            assert "headers" not in kwargs
            return (
                200,
                {
                    "id": "recovered",
                    "model": "m",
                    "status": "succeeded",
                },
                {},
            )

    recovered = JobService(RecoveryScheduler(), state, Policy(), "api-key").reconcile(
        key, job_id="recovered"
    )
    assert recovered["job"]["status"] == "succeeded"
    assert state.get_submission(key)["reconciliation_json"] is not None


def test_boot_session_change_blocks_replay_and_allows_reconciliation(
    tmp_path, monkeypatch
):
    state = StateStore(tmp_path / "boot-session.db")
    key = "82feea68-3603-4f4d-bbf1-c9dbb27ae20b"
    body = {"model": "m", "input": {"prompt": "test"}}
    wall_started = time.time()
    monotonic_started = time.monotonic()
    monkeypatch.setattr(state_module, "boot_session_id", lambda: "boot-before")
    state.create_submission(
        key,
        key_fingerprint("api-key"),
        _request_fingerprint(body),
        body,
        wall_started,
    )
    state.mark_submission_dispatch(key, wall_started, monotonic_started)
    state.resolve_submission_attempt(key, preserve_ambiguity=True)
    monkeypatch.setattr(state_module, "boot_session_id", lambda: "boot-after")
    monkeypatch.setattr(job_service_module.time, "time", lambda: wall_started + 86460)
    monkeypatch.setattr(
        job_service_module.time, "monotonic", lambda: monotonic_started + 120
    )

    scheduler = NoopScheduler()
    result = JobService(scheduler, state, Policy(), "api-key").submit(body, key)

    assert result["outcome"] == "reconciliation_required"
    assert scheduler.calls == []
    assert state.get_submission(key)["clock_unreliable"] == 1

    class RecoveryScheduler:
        def request(self, method, path, **kwargs):
            assert (method, path) == ("GET", "/jobs/recovered")
            assert "headers" not in kwargs
            return (
                200,
                {"id": "recovered", "model": "m", "status": "succeeded"},
                {},
            )

    recovered = JobService(RecoveryScheduler(), state, Policy(), "api-key").reconcile(
        key, job_id="recovered"
    )
    assert recovered["job"]["status"] == "succeeded"


def test_unavailable_boot_identity_fails_closed(monkeypatch):
    get_boot_session_id.cache_clear()
    monkeypatch.setattr(state_module.platform, "system", lambda: "Darwin")
    monkeypatch.setattr(
        state_module.subprocess,
        "run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(PermissionError()),
    )

    assert get_boot_session_id() is None


def test_accepted_post_response_survives_dispatch_ticket_cleanup_error(tmp_path):
    state = StateStore(tmp_path / "post-cleanup.db")
    api_calls = []
    api = RoyalTechnoAPI(
        "api-key",
        transport=httpx.MockTransport(
            lambda request: (
                api_calls.append(request)
                or httpx.Response(201, json={"id": "job-accepted", "status": "queued"})
            )
        ),
    )
    scheduler = Scheduler(api, state, Policy(), "api-key")
    monkeypatch_error = StateError("SQLite cleanup failed")
    state.remove_dispatch = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        monkeypatch_error
    )

    response = scheduler.request("POST", "/jobs", json_body={"model": "m"})

    assert response[0] == 201
    assert response[1]["id"] == "job-accepted"
    assert len(api_calls) == 1
    api.close()
    scheduler.close()


def test_retry_removes_a_ticket_when_initial_cleanup_fails_once(tmp_path):
    state = StateStore(tmp_path / "retry-ticket-cleanup.db")
    api_calls = []

    def handler(request):
        api_calls.append(request)
        if len(api_calls) == 1:
            return httpx.Response(
                503,
                json={"error": {"code": "server_busy", "message": "busy"}},
            )
        return httpx.Response(200, json={"data": []})

    api = RoyalTechnoAPI("api-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(max_attempts=2), "api-key")
    scheduler._record_backoff = lambda *_args, **_kwargs: None
    remove_dispatch = state.remove_dispatch
    cleanup_calls = 0

    def fail_cleanup_once(ticket, *, deadline=None, busy_timeout_ms=None):
        nonlocal cleanup_calls
        cleanup_calls += 1
        if cleanup_calls == 1:
            raise StateError("temporary SQLite cleanup failure")
        remove_dispatch(ticket, deadline=deadline, busy_timeout_ms=busy_timeout_ms)

    state.remove_dispatch = fail_cleanup_once
    result = scheduler.request("GET", "/models")

    assert result[0] == 200
    assert len(api_calls) == 2
    assert cleanup_calls >= 2
    assert state.dispatch_is_next(1) is False
    scheduler.close()
    api.close()


def test_job_snapshots_are_key_scoped_and_poll_schedule_is_job_wide(tmp_path):
    state = StateStore(tmp_path / "shared-job-poll.db")
    first_key = key_fingerprint("first-key")
    second_key = key_fingerprint("second-key")
    now = time.time()
    state.save_job(
        "same-job",
        first_key,
        {"id": "same-job", "status": "processing"},
        '"first-etag"',
        "image",
        now,
    )
    state.save_job(
        "same-job",
        second_key,
        {"id": "same-job", "status": "succeeded"},
        '"second-etag"',
        "video",
        now,
    )
    state.record_poll_send("same-job", first_key, "image", now, 5)

    assert state.find_job("same-job", first_key)["snapshot"]["status"] == "processing"
    assert state.find_job("same-job", first_key)["etag"] == '"first-etag"'
    assert state.find_job("same-job", second_key)["snapshot"]["status"] == "succeeded"
    assert state.get_poll_schedule("same-job", second_key)["next_allowed"] == now + 5

    api_calls = []
    api = RoyalTechnoAPI(
        "second-key",
        transport=httpx.MockTransport(
            lambda request: (
                api_calls.append(request)
                or httpx.Response(200, json={"id": "same-job", "status": "succeeded"})
            )
        ),
    )
    scheduler = Scheduler(api, state, Policy(), "second-key")
    with pytest.raises(PollNotDue):
        scheduler.request("GET", "/jobs/same-job", poll_media="image")
    assert api_calls == []
    scheduler.close()
    api.close()


def test_existing_poll_schedule_obeys_a_stricter_current_interval(tmp_path):
    state = StateStore(tmp_path / "poll-policy-change.db")
    sent_at = time.time() - 6
    state.record_poll_send("job-1", "key-hash", "image", sent_at, 5)
    api_calls = []
    api = RoyalTechnoAPI(
        "api-key",
        transport=httpx.MockTransport(
            lambda request: (
                api_calls.append(request)
                or httpx.Response(200, json={"id": "job-1", "status": "processing"})
            )
        ),
    )
    scheduler = Scheduler(api, state, Policy(image_sec=20), "api-key")

    try:
        with pytest.raises(PollNotDue) as caught:
            scheduler.request("GET", "/jobs/job-1", poll_media="image")
    finally:
        scheduler.close()
        api.close()

    assert caught.value.delay >= 13.5
    assert api_calls == []


def test_dispatch_guard_rechecks_latest_live_capacity(tmp_path):
    state = StateStore(tmp_path / "queued-live-capacity.db")
    key_hash = key_fingerprint("api-key")
    body = {"model": "m", "input": {"prompt": "test"}}
    for key in ("submission-one", "submission-two"):
        state.create_submission(
            key,
            key_hash,
            _request_fingerprint(body),
            body,
            time.time(),
            "image",
            account_scope="account-1",
            family_scope="veo",
            key_limit=10,
            account_limit=10,
            family_limit=10,
        )

    class QueuedScheduler:
        supports_dispatch_hook = True

        def __init__(self):
            self.posts = 0

        def request(self, method, path, **kwargs):
            # A different process refreshes the account while this request waits.
            state.save_key_context(
                key_hash,
                {"account_identity": "account-1", "recommended_max_in_flight": 1},
                time.time(),
                "account-1",
            )
            kwargs["dispatch_guard"]()
            kwargs["on_dispatch"]()
            self.posts += 1
            return 201, {"id": "job-1", "status": "queued"}, {}

    scheduler = QueuedScheduler()
    service = JobService(scheduler, state, Policy(), "api-key")
    admission = service._dispatch_admission(
        "account-1",
        "veo",
        {"key_limit": 10, "account_limit": 10, "family_limit": 10, "video_limit": None},
    )

    with pytest.raises(DispatchCapacityBlocked):
        service._dispatch_submission_post("submission-one", body, {}, admission)

    assert scheduler.posts == 0


def test_live_ip_rate_limits_are_shared_across_keys(tmp_path):
    state = StateStore(tmp_path / "live-ip-budget.db")
    state.save_key_context(
        key_fingerprint("first-key"),
        {"ip_requests_per_sec": 1, "ip_burst": 1},
        time.time(),
        "account-one",
    )

    first_wait = state.consume_rate_tokens(
        key_fingerprint("first-key"),
        1000.0,
        key_rate=25,
        key_burst=100,
        ip_rate=25,
        ip_burst=100,
    )
    second_wait = state.consume_rate_tokens(
        key_fingerprint("second-key"),
        1000.025,
        key_rate=25,
        key_burst=100,
        ip_rate=25,
        ip_burst=100,
    )

    assert first_wait == 0
    assert 0.9 <= second_wait <= 1.0


def test_unknown_account_uses_other_keys_wallet_and_family_limits(tmp_path):
    state = StateStore(tmp_path / "unknown-account-capacity.db")
    body = {"model": "m", "input": {"prompt": "test"}}
    first_hash = key_fingerprint("first-key")
    second_hash = key_fingerprint("second-key")
    for key, key_hash in (("first", first_hash), ("second", second_hash)):
        state.create_submission(
            key,
            key_hash,
            _request_fingerprint(body),
            body,
            time.time(),
            "image",
            account_scope="unknown-account",
            family_scope="veo",
            key_limit=10,
            account_limit=10,
            family_limit=10,
        )
    state.save_key_context(
        first_hash,
        {
            "wallet_concurrency": 1,
            "concurrency_per_family": {"veo": 1},
            "key_in_flight_cap": 10,
        },
        time.time(),
    )

    class QueuedScheduler:
        supports_dispatch_hook = True

        def __init__(self):
            self.posts = 0

        def request(self, method, path, **kwargs):
            kwargs["dispatch_guard"]()
            kwargs["on_dispatch"]()
            self.posts += 1
            return 201, {"id": "job-1", "status": "queued"}, {}

    scheduler = QueuedScheduler()
    service = JobService(scheduler, state, Policy(), "second-key")
    admission = service._dispatch_admission(
        "unknown-account",
        "veo",
        {"key_limit": 10, "account_limit": 10, "family_limit": 10, "video_limit": None},
    )
    with pytest.raises(DispatchCapacityBlocked):
        service._dispatch_submission_post("second", body, {}, admission)
    assert scheduler.posts == 0


def test_unknown_account_keeps_other_keys_key_limit_scoped(tmp_path):
    state = StateStore(tmp_path / "unknown-account-key-limit.db")
    body = {"model": "m", "input": {"prompt": "test"}}
    first_hash = key_fingerprint("first-key")
    second_hash = key_fingerprint("second-key")
    for key, key_hash in (("first", first_hash), ("second", second_hash)):
        state.create_submission(
            key,
            key_hash,
            _request_fingerprint(body),
            body,
            time.time(),
            "image",
            account_scope="unknown-account",
            family_scope="veo",
            key_limit=10,
            account_limit=10,
            family_limit=10,
        )
    state.save_key_context(
        first_hash,
        {
            "wallet_concurrency": 10,
            "concurrency_per_family": {"veo": 10},
            "key_in_flight_cap": 1,
        },
        time.time(),
    )

    class QueuedScheduler:
        supports_dispatch_hook = True

        def request(self, method, path, **kwargs):
            kwargs["dispatch_guard"]()
            kwargs["on_dispatch"]()
            return 201, {"id": "job-2", "status": "queued"}, {}

    service = JobService(QueuedScheduler(), state, Policy(), "second-key")
    admission = service._dispatch_admission(
        "unknown-account",
        "veo",
        {"key_limit": 10, "account_limit": 10, "family_limit": 10, "video_limit": None},
    )
    result = service._dispatch_submission_post("second", body, {}, admission)
    assert result[1]["id"] == "job-2"


@pytest.mark.parametrize(
    ("first_scope", "second_scope"),
    [("acct-known", "unknown-account"), ("unknown-account", "acct-known")],
)
def test_account_capacity_counts_mixed_known_and_unknown_scopes(
    tmp_path, first_scope, second_scope
):
    state = StateStore(tmp_path / f"mixed-account-{first_scope}.db")
    body = {"model": "m", "input": {"prompt": "test"}}
    state.create_submission(
        "first",
        key_fingerprint("first-key"),
        _request_fingerprint(body),
        body,
        time.time(),
        "image",
        account_scope=first_scope,
        family_scope="veo",
        key_limit=10,
        account_limit=1,
        family_limit=10,
    )

    with pytest.raises(SubmissionDeferredError, match="account capacity"):
        state.create_submission(
            "second",
            key_fingerprint("second-key"),
            _request_fingerprint(body),
            body,
            time.time(),
            "image",
            account_scope=second_scope,
            family_scope="veo",
            key_limit=10,
            account_limit=1,
            family_limit=10,
        )


@pytest.mark.parametrize("recovered_job_id", [None, "recovered-job"])
def test_reconciled_original_uuid_can_clear_confirmed_queue_barrier(
    tmp_path, recovered_job_id
):
    state = StateStore(tmp_path / f"reconciled-queue-barrier-{recovered_job_id}.db")
    key_hash = key_fingerprint("api-key")
    original = "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83"
    new_submission = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    body = {"model": "m", "input": {"prompt": "test"}}
    state.create_submission(
        original,
        key_hash,
        _request_fingerprint(body),
        body,
        time.time(),
    )
    now = time.time()
    state.record_queue_full_dispatch(
        key_hash,
        original,
        now - 1,
        now - 1,
        preserve_ambiguity=True,
    )
    with state.transaction() as db:
        db.execute(
            """UPDATE submissions SET first_attempt_at=?, first_attempt_monotonic=?,
                clock_unreliable=1 WHERE idempotency_key=?""",
            (now - 25 * 3600, time.monotonic() - 25 * 3600, original),
        )
    snapshot = (
        {"id": recovered_job_id, "model": "m", "status": "processing"}
        if recovered_job_id
        else None
    )
    resolution = None if recovered_job_id else "not_created"
    result = {
        "outcome": "reconciled",
        "idempotency_key": original,
        "job_id": recovered_job_id,
        "job": snapshot,
        "reconciliation": {"resolution": resolution},
    }
    state.commit_reconciliation(
        original,
        key_hash=key_hash,
        job_id=recovered_job_id,
        resolution=resolution,
        confirmation_ref="support-confirmation" if resolution else None,
        result=result,
        snapshot=snapshot,
        media_type="image" if snapshot else None,
        now=time.time(),
    )
    if recovered_job_id is None:
        # A replay can change the row state after reconciliation; the durable
        # reconciliation record remains the source of truth for closure.
        with state.transaction() as db:
            db.execute(
                "UPDATE submissions SET state='retry_deferred' WHERE idempotency_key=?",
                (original,),
            )
        replay = JobService(NoopScheduler(), state, Policy(), "api-key").submit(
            body, original
        )
        assert replay == result
        assert state.get_submission(original)["state"] == "retry_deferred"
    with state.transaction() as db:
        db.execute(
            "UPDATE queue_barriers SET evidence_json=? WHERE key_fingerprint=?",
            ('{"capacity_confirmed":true}', key_hash),
        )

    assert (
        state.check_queue_barrier_for_dispatch(key_hash, new_submission, time.time())
        is None
    )
    assert state.get_queue_barrier(key_hash) is None


def test_retry_after_pause_uses_monotonic_time_after_wall_clock_jump(
    tmp_path, monkeypatch
):
    state = StateStore(tmp_path / "monotonic-pause.db")
    api = RoyalTechnoAPI(
        "api-key",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
    )
    scheduler = Scheduler(api, state, Policy(), "api-key")
    wall_now = time.time()
    mono_now = time.monotonic()
    monkeypatch.setattr(scheduler_module.time, "time", lambda: wall_now)
    monkeypatch.setattr(scheduler_module.time, "monotonic", lambda: mono_now)
    error = APIError(
        {"error": {"code": "too_many_requests", "message": "slow down"}},
        429,
    )
    error.retry_after = "60"
    scheduler._record_backoff(error, "/models")

    monkeypatch.setattr(scheduler_module.time, "time", lambda: wall_now + 120)
    try:
        assert scheduler._rate_wait("/account") == pytest.approx(60)
    finally:
        scheduler.close()
        api.close()


def test_server_busy_retry_after_uses_monotonic_pause(tmp_path, monkeypatch):
    state = StateStore(tmp_path / "server-busy-pause.db")
    api = RoyalTechnoAPI(
        "api-key",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
    )
    scheduler = Scheduler(api, state, Policy(), "api-key")
    wall = {"value": time.time()}
    mono = {"value": time.monotonic()}
    monkeypatch.setattr(scheduler_module.time, "time", lambda: wall["value"])
    monkeypatch.setattr(scheduler_module.time, "monotonic", lambda: mono["value"])
    error = APIError({"error": {"code": "server_busy", "message": "busy"}}, 503)
    error.retry_after = "60"
    scheduler._record_backoff(error, "/models")
    wall["value"] += 120

    try:
        assert scheduler._rate_wait("/account") == pytest.approx(60)
        mono["value"] += 60
        wall["value"] -= 120
        assert scheduler._rate_wait("/models") == 0
    finally:
        scheduler.close()
        api.close()


def test_expired_backoff_fallback_does_not_restart_during_token_wait(
    tmp_path, monkeypatch
):
    state = StateStore(tmp_path / "expired-backoff-fallback.db")
    policy = Policy(
        key_rps=1,
        key_burst=1,
        ip_rps=1,
        ip_burst=1,
        backoff_base_sec=60,
        backoff_max_sec=60,
        jitter_pct=0,
    )
    api = RoyalTechnoAPI(
        "api-key",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
    )
    scheduler = Scheduler(api, state, policy, "api-key")
    wall = {"value": 10_000.0}
    mono = {"value": 100.0}
    monkeypatch.setattr(scheduler_module.time, "time", lambda: wall["value"])
    monkeypatch.setattr(scheduler_module.time, "monotonic", lambda: mono["value"])
    error = APIError({"error": {"code": "server_busy", "message": "busy"}}, 503)
    error.retry_after = "60"
    scheduler._record_backoff(error, "/models")

    # Leave only 0.1 token immediately before the retry pause expires.
    mono["value"] = 159.1
    state.consume_rate_tokens(
        scheduler.key_hash,
        wall["value"],
        key_rate=1,
        key_burst=1,
        ip_rate=1,
        ip_burst=1,
    )
    mono["value"] = 160.0
    wall["value"] -= 120
    try:
        assert scheduler._rate_wait("/models") == pytest.approx(0.1)
        assert scheduler.backoff_until("/models") == 0
    finally:
        scheduler.close()
        api.close()


def test_rate_bucket_refill_uses_monotonic_elapsed_time(tmp_path, monkeypatch):
    state = StateStore(tmp_path / "monotonic-rate-bucket.db")
    wall = {"value": 10_000.0}
    mono = {"value": 100.0}
    monkeypatch.setattr(state_module.time, "time", lambda: wall["value"])
    monkeypatch.setattr(state_module.time, "monotonic", lambda: mono["value"])
    key_hash = key_fingerprint("api-key")
    kwargs = {
        "key_rate": 1,
        "key_burst": 1,
        "ip_rate": 1,
        "ip_burst": 1,
    }

    assert state.consume_rate_tokens(key_hash, wall["value"], **kwargs) == 0
    wall["value"] += 120
    assert state.consume_rate_tokens(key_hash, wall["value"], **kwargs) == 1


def test_queue_and_model_retry_gates_ignore_wall_clock_jumps(tmp_path, monkeypatch):
    state = StateStore(tmp_path / "elapsed-replay-gates.db")
    key = "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83"
    key_hash = key_fingerprint("api-key")
    body = {"model": "m", "input": {"prompt": "test"}}
    state.create_submission(
        key,
        key_hash,
        _request_fingerprint(body),
        body,
        time.time(),
        account_scope="unknown-account",
        family_scope="veo",
    )
    wall = {"value": 10_000.0}
    mono = {"value": 100.0}
    monkeypatch.setattr(job_service_module.time, "time", lambda: wall["value"])
    monkeypatch.setattr(state_module.time, "time", lambda: wall["value"])
    monkeypatch.setattr(job_service_module.time, "monotonic", lambda: mono["value"])
    monkeypatch.setattr(state_module.time, "monotonic", lambda: mono["value"])
    monkeypatch.setattr(state_module, "elapsed_clock_id", lambda: "boot-test")

    failed_at = wall["value"]
    state.note_queue_full(key_hash, key, failed_at, failed_at + 60)
    with state.transaction() as db:
        db.execute(
            "UPDATE queue_barriers SET evidence_json=? WHERE key_fingerprint=?",
            ('{"capacity_confirmed":true}', key_hash),
        )
    wall["value"] += 120
    assert state.check_queue_barrier_for_dispatch(key_hash, key, wall["value"])

    state.defer_model_unavailable(
        key,
        wall["value"] + 60,
        {"code": "model_unavailable", "message": "offline"},
        preserve_ambiguity=False,
    )
    retry_started = JobService(NoopScheduler(), state, Policy(), "api-key").submit(
        body, key
    )
    assert retry_started["outcome"] == "deferred"
    assert retry_started["condition"] == "model_available"
    wall["value"] += 120
    replay = JobService(NoopScheduler(), state, Policy(), "api-key").submit(body, key)
    assert replay["outcome"] == "deferred"
    assert replay["condition"] == "model_available"
    assert replay["not_before"]


def test_elapsed_pause_is_retired_before_a_later_boot(tmp_path, monkeypatch):
    state = StateStore(tmp_path / "retired-pause.db")
    api = RoyalTechnoAPI(
        "api-key",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
    )
    scheduler = Scheduler(api, state, Policy(), "api-key")
    mono = {"value": 100.0}
    clock_id = {"value": "boot-one"}
    monkeypatch.setattr(scheduler_module.time, "monotonic", lambda: mono["value"])
    monkeypatch.setattr(scheduler_module, "elapsed_clock_id", lambda: clock_id["value"])
    error = APIError({"error": {"code": "too_many_requests", "message": "slow"}}, 429)
    error.retry_after = "60"
    scheduler._record_backoff(error, "/models")
    pause_key = f"key:{scheduler.key_hash}"
    mono["value"] += 61

    assert (
        scheduler._clocked_pause_wait(
            "retry_pauses",
            pause_key,
            scheduler._get("retry_pauses", {})[pause_key],
        )
        == 0
    )
    ip_pause = scheduler._get("retry_pauses", {})["ip:shared"]
    assert scheduler._clocked_pause_wait("retry_pauses", "ip:shared", ip_pause) == 0
    assert pause_key not in scheduler._get("retry_pauses", {})
    assert "ip:shared" not in scheduler._get("retry_pauses", {})
    assert f"retry_pauses:{pause_key}" not in scheduler._get("pause_clocks", {})

    clock_id["value"] = "boot-two"
    mono["value"] = 1.0
    other_api = RoyalTechnoAPI(
        "other-key",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
    )
    other = Scheduler(other_api, state, Policy(), "other-key")
    try:
        assert other._rate_wait("/account") == 0
    finally:
        other.close()
        other_api.close()
        scheduler.close()
        api.close()


def test_status_uses_monotonic_schedule_after_wall_clock_rollback(
    tmp_path, monkeypatch
):
    state = StateStore(tmp_path / "status-poll-clock.db")
    wall = {"value": 10_000.0}
    mono = {"value": 100.0}
    monkeypatch.setattr(job_service_module.time, "time", lambda: wall["value"])
    monkeypatch.setattr(scheduler_module.time, "time", lambda: wall["value"])
    monkeypatch.setattr(state_module.time, "time", lambda: wall["value"])
    monkeypatch.setattr(job_service_module.time, "monotonic", lambda: mono["value"])
    monkeypatch.setattr(scheduler_module.time, "monotonic", lambda: mono["value"])
    monkeypatch.setattr(state_module.time, "monotonic", lambda: mono["value"])
    key_hash = key_fingerprint("api-key")
    state.save_job(
        "job-clock",
        key_hash,
        {"id": "job-clock", "status": "processing"},
        'W/"old"',
        "image",
        wall["value"],
    )
    state.record_poll_send("job-clock", key_hash, "image", wall["value"], 5)
    mono["value"] = 106.0
    wall["value"] = 9_000.0
    calls = []

    class AsyncMockTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            calls.append(request)
            return httpx.Response(
                200,
                json={"id": "job-clock", "status": "succeeded"},
                headers={"ETag": 'W/"new"'},
            )

        async def aclose(self):
            return None

    api = RoyalTechnoAPI("api-key", async_transport_factory=AsyncMockTransport)
    scheduler = Scheduler(api, state, Policy(), "api-key")
    try:
        result = JobService(scheduler, state, Policy(), "api-key").wait(
            "job-clock", timeout=1
        )
    finally:
        scheduler.close()
        api.close()

    assert result["job"]["status"] == "succeeded"
    assert result["observation"] == "fresh"
    assert len(calls) == 1


def test_poll_schedule_uses_monotonic_time_and_rebases_after_restart(
    tmp_path, monkeypatch
):
    state = StateStore(tmp_path / "monotonic-poll.db")
    wall_now = time.time()
    mono = {"value": 100.0}
    monkeypatch.setattr(scheduler_module.time, "monotonic", lambda: mono["value"])
    monkeypatch.setattr(state_module.time, "monotonic", lambda: mono["value"])
    monkeypatch.setattr(scheduler_module.time, "time", lambda: wall_now)
    monkeypatch.setattr(state_module.time, "time", lambda: wall_now)
    boot = {"value": "boot-one"}
    monkeypatch.setattr(scheduler_module, "elapsed_clock_id", lambda: boot["value"])
    monkeypatch.setattr(state_module, "elapsed_clock_id", lambda: boot["value"])
    state.record_poll_send("job-1", "old-key", "image", wall_now, 5)

    api_calls = []
    api = RoyalTechnoAPI(
        "api-key",
        transport=httpx.MockTransport(
            lambda request: (
                api_calls.append(request)
                or httpx.Response(200, json={"id": "job-1", "status": "processing"})
            )
        ),
    )
    scheduler = Scheduler(api, state, Policy(), "api-key")
    try:
        # A forward wall-clock jump in the same boot does not end the interval.
        monkeypatch.setattr(scheduler_module.time, "time", lambda: wall_now + 120)
        with pytest.raises(PollNotDue) as same_boot:
            scheduler.request("GET", "/jobs/job-1", poll_media="image")
        assert same_boot.value.delay == pytest.approx(5)

        # A new boot invalidates the old monotonic timestamp; conservatively
        # start a fresh interval in the new session.
        boot["value"] = "boot-two"
        mono["value"] = 2.0
        with pytest.raises(PollNotDue) as restarted:
            scheduler.request("GET", "/jobs/job-1", poll_media="image")
        assert restarted.value.delay == pytest.approx(5)

        mono["value"] = 7.0
        scheduler.request("GET", "/jobs/job-1", poll_media="image")
    finally:
        scheduler.close()
        api.close()

    assert len(api_calls) == 1


def test_standalone_account_persists_live_rate_limits_for_scheduler(tmp_path):
    class AccountResponse:
        def __init__(self):
            self.scopes = []

        def request(self, method, path, **kwargs):
            assert (method, path) == ("GET", "/account")
            return (
                200,
                {
                    "data": {
                        "account_id": "account-1",
                        "limits": {"requests_per_sec": 1, "burst": 1},
                    }
                },
                {},
            )

        def set_account_scope(self, account_id):
            self.scopes.append(account_id)

    state = StateStore(tmp_path / "account-rate-context.db")
    account_response = AccountResponse()
    service = JobService(account_response, state, Policy(), "api-key")

    result = service.account()

    assert result["data"]["limits"] == {"requests_per_sec": 1, "burst": 1}
    assert account_response.scopes == ["account-1"]
    context = state.get_key_context(key_fingerprint("api-key"))
    assert context["limits"] == {"requests_per_sec": 1, "burst": 1}

    api = RoyalTechnoAPI(
        "api-key", transport=httpx.MockTransport(lambda _: httpx.Response(200, json={}))
    )
    scheduler = Scheduler(api, state, Policy(), "api-key")
    try:
        assert scheduler._rate_wait("/models") == 0
        assert scheduler._rate_wait("/models") >= 0.9
    finally:
        scheduler.close()
        api.close()


def test_submission_first_429_retry_uses_retry_after_without_backoff_floor(
    tmp_path, monkeypatch
):
    class RetryAfterScheduler:
        def __init__(self):
            self.calls = []
            self.post_count = 0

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
                                "recommended_max_in_flight": 10,
                                "wallet_concurrency": 10,
                            }
                        }
                    },
                    {},
                )
            self.post_count += 1
            if self.post_count == 1:
                error = APIError(
                    {"error": {"code": "too_many_requests", "message": "slow"}},
                    429,
                )
                error.retry_after = "1"
                raise error
            return 201, {"id": "job-1", "model": "m", "status": "queued"}, {}

    delays = []
    monkeypatch.setattr(job_service_module.time, "sleep", delays.append)
    scheduler = RetryAfterScheduler()
    service = JobService(
        scheduler,
        StateStore(tmp_path / "submission-retry-after.db"),
        Policy(backoff_base_sec=2, backoff_max_sec=2, jitter_pct=0),
        "api-key",
    )

    result = service.submit({"model": "m", "input": {"prompt": "test"}})

    assert result["job_id"] == "job-1"
    assert delays == [1]


def test_scheduler_first_429_retry_uses_retry_after_without_backoff_floor(tmp_path):
    request_times = []

    def handler(request):
        request_times.append(time.monotonic())
        if len(request_times) == 1:
            return httpx.Response(
                429,
                json={"error": {"code": "too_many_requests", "message": "slow"}},
                headers={"Retry-After": "1"},
            )
        return httpx.Response(200, json={"data": []})

    state = StateStore(tmp_path / "read-retry-after.db")
    api = RoyalTechnoAPI("api-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(
        api,
        state,
        Policy(
            backoff_base_sec=2,
            backoff_max_sec=2,
            jitter_pct=0,
            max_attempts=2,
        ),
        "api-key",
    )
    try:
        response = scheduler.request("GET", "/models")
    finally:
        scheduler.close()
        api.close()

    assert response[0] == 200
    assert len(request_times) == 2
    assert 0.9 <= request_times[1] - request_times[0] < 1.8


def test_existing_single_key_cache_migrates_to_scoped_schema(tmp_path):
    db_path = tmp_path / "legacy-state.db"
    legacy = sqlite3.connect(db_path)
    legacy.executescript("""
        CREATE TABLE jobs (
            job_id TEXT PRIMARY KEY,
            key_fingerprint TEXT NOT NULL,
            snapshot_json TEXT NOT NULL,
            etag TEXT,
            media_type TEXT,
            observed_at REAL NOT NULL
        );
        INSERT INTO jobs VALUES (
            'legacy-job', 'legacy-key', '{"id":"legacy-job","status":"processing"}',
            '"legacy-etag"', 'image', 10
        );
        CREATE TABLE poll_schedule (
            job_id TEXT NOT NULL,
            key_fingerprint TEXT NOT NULL,
            media_type TEXT,
            last_sent REAL NOT NULL,
            next_allowed REAL NOT NULL,
            PRIMARY KEY(job_id, key_fingerprint)
        );
        INSERT INTO poll_schedule VALUES ('legacy-job', 'legacy-key', 'image', 10, 15);
    """)
    legacy.close()

    state = StateStore(db_path)

    assert state.find_job("legacy-job", "legacy-key")["etag"] == '"legacy-etag"'
    assert state.get_poll_schedule("legacy-job")["next_allowed"] == 15
    state.save_job(
        "legacy-job",
        "second-key",
        {"id": "legacy-job", "status": "queued"},
        '"second-etag"',
        "video",
        11,
    )
    assert (
        state.find_job("legacy-job", "legacy-key")["snapshot"]["status"] == "processing"
    )
    assert state.find_job("legacy-job", "second-key")["snapshot"]["status"] == "queued"


def test_wait_deadline_bounds_poll_schedule_write_after_admission(tmp_path):
    state = StateStore(tmp_path / "poll-write-deadline.db")
    blocker = sqlite3.connect(state.path, timeout=1, isolation_level=None)
    api_calls = []
    api = RoyalTechnoAPI(
        "api-key",
        transport=httpx.MockTransport(
            lambda request: (
                api_calls.append(request)
                or httpx.Response(200, json={"id": "job-1", "status": "processing"})
            )
        ),
    )
    scheduler = Scheduler(api, state, Policy(), "api-key")
    state.enqueue_dispatch = lambda *args, **kwargs: 1
    state.dispatch_is_next = lambda _ticket: True
    state.process_ids = lambda: set()
    state.remove_dispatch = lambda *_args, **_kwargs: None
    scheduler._rate_wait = lambda _path, **_kwargs: 0
    blocker.execute("BEGIN IMMEDIATE")
    deadline = time.monotonic() + 0.1

    try:
        with pytest.raises(WaitDeadline):
            scheduler.request(
                "GET", "/jobs/job-1", poll_media="image", deadline=deadline
            )
    finally:
        blocker.rollback()
        blocker.close()
        scheduler.close()
        api.close()

    assert api_calls == []


def test_reconciliation_waits_for_poll_window_then_fetches_fresh_snapshot(
    tmp_path, monkeypatch
):
    state = StateStore(tmp_path / "reconcile-polling.db")
    key = "82feea68-3603-4f4d-bbf1-c9dbb27ae20b"
    key_hash = key_fingerprint("api-key")
    body = {"model": "m", "input": {"prompt": "test"}}
    state.create_submission(
        key, key_hash, _request_fingerprint(body), body, time.time()
    )
    wall_now = time.time()
    monotonic_now = time.monotonic()
    with state.transaction() as db:
        expired = wall_now - 25 * 3600
        db.execute(
            "UPDATE submissions SET first_attempt_at=?, first_attempt_monotonic=?, "
            "clock_high_water_at=?, clock_monotonic_high_water=?, attempts=1, "
            "ambiguity_pending=1, state='ambiguous' WHERE idempotency_key=?",
            (
                expired,
                monotonic_now - 25 * 3600,
                wall_now,
                monotonic_now,
                key,
            ),
        )
    snapshot = {"id": "recovered-job", "model": "m", "status": "processing"}
    state.save_job("recovered-job", key_hash, snapshot, '"etag"', "image", wall_now)
    state.record_poll_send("recovered-job", key_hash, "image", wall_now, 5)

    class FreshAfterPollWindow:
        def __init__(self):
            self.calls = []

        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if len(self.calls) == 1:
                raise PollNotDue(5, snapshot)
            return (
                200,
                {
                    "id": "recovered-job",
                    "model": "m",
                    "status": "succeeded",
                },
                {},
            )

    slept = []
    monkeypatch.setattr(job_service_module.time, "sleep", slept.append)
    scheduler = FreshAfterPollWindow()

    result = JobService(scheduler, state, Policy(), "api-key").reconcile(
        key, job_id="recovered-job"
    )

    assert result["job"]["status"] == "succeeded"
    assert result["observation"] == "fresh"
    assert len(scheduler.calls) == 2
    assert all(call[2]["poll_media"] == "image" for call in scheduler.calls)
    assert slept == [5]
