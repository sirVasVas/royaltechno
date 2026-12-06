from __future__ import annotations

import asyncio
import multiprocessing
import sqlite3
import time
from threading import Event, Thread

import httpx
import pytest

from royaltechno.api_v1 import APIError, RoyalTechnoAPI
from royaltechno.job_service import JobService, LocalError
from royaltechno.policy import Policy
from royaltechno.scheduler import DispatchWindowExpired, PollNotDue, Scheduler
from royaltechno.state import StateStore, key_fingerprint


class LifecycleScheduler:
    def __init__(self, media):
        self.media = media
        self.calls = []
        self.read_count = 0

    def request(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        if path == "/models":
            return 200, {"data": [{"api_name": "m", "media_type": self.media}]}, {}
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
            return 201, {"id": "job-1", "status": "queued"}, httpx.Headers()
        self.read_count += 1
        status = "processing" if self.read_count == 1 else "succeeded"
        return 200, {"id": "job-1", "status": status, "cost_usd_cents": 0}, {}


def _read_result_after_restart(state_path, media, result_queue):
    state = StateStore(state_path)
    scheduler = LifecycleScheduler(media)
    service = JobService(scheduler, state, Policy(), "api-key")
    for expected in ("processing", "succeeded"):
        with state.transaction() as db:
            db.execute(
                "UPDATE jobs SET observed_at=? WHERE job_id='job-1'",
                (time.time() - 60,),
            )
        result = service.status("job-1")
        assert result["job"]["status"] == expected
    result_queue.put((result, scheduler.calls))


class PollScheduler:
    def __init__(self, response=None):
        self.calls = []
        self.response = response

    def request(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        if isinstance(self.response, Exception):
            raise self.response
        return self.response


@pytest.mark.parametrize(
    "media,interval",
    [("image", 5), ("audio", 5), ("video", 10)],
)
def test_status_waits_for_shared_media_interval(tmp_path, media, interval):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    state.save_job(
        "job-1",
        key_hash,
        {"id": "job-1", "status": "processing", "media_type": media},
        'W/"etag"',
        media,
        time.time(),
    )
    snapshot = state.find_job("job-1", key_hash)["snapshot"]
    scheduler = PollScheduler(PollNotDue(interval, snapshot))
    service = JobService(scheduler, state, Policy(), "api-key")
    cached = service.status("job-1")
    assert cached["observation"] == "cached"
    assert len(scheduler.calls) == 1
    assert service._poll_interval(media) == interval


def test_wait_deadline_expires_before_first_get(tmp_path):
    state = StateStore(tmp_path / "state.db")
    state.save_job(
        "job-1",
        key_fingerprint("api-key"),
        {"id": "job-1", "status": "processing"},
        None,
        "image",
        time.time(),
    )
    cached = state.find_job("job-1", key_fingerprint("api-key"))["snapshot"]
    scheduler = PollScheduler(PollNotDue(5, cached))
    service = JobService(scheduler, state, Policy(), "api-key")
    with pytest.raises(LocalError, match="Wait deadline expired") as caught:
        service.wait("job-1", 0.02)
    assert caught.value.code == "wait_deadline_exceeded"
    assert len(scheduler.calls) == 1


def test_wait_deadline_bounds_sqlite_dispatch_admission(tmp_path):
    state = StateStore(tmp_path / "sqlite-dispatch-deadline.db")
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
    service = JobService(scheduler, state, Policy(), "api-key")
    blocker.execute("BEGIN IMMEDIATE")
    started = time.monotonic()
    try:
        with pytest.raises(LocalError) as caught:
            service.wait("job-1", 0.03)
    finally:
        elapsed = time.monotonic() - started
        blocker.rollback()
        blocker.close()
        scheduler.close()
        api.close()

    assert caught.value.code == "wait_deadline_exceeded"
    assert elapsed < 0.15
    assert api_calls == []


@pytest.mark.parametrize("terminal", ["succeeded", "failed", "canceled"])
def test_wait_returns_recent_cached_terminal_snapshot_without_polling(
    tmp_path, terminal
):
    state = StateStore(tmp_path / f"cached-terminal-{terminal}.db")
    state.save_job(
        "job-1",
        key_fingerprint("api-key"),
        {"id": "job-1", "status": terminal},
        'W/"terminal"',
        "image",
        time.time(),
    )
    scheduler = PollScheduler()
    service = JobService(scheduler, state, Policy(), "api-key")

    result = service.wait("job-1", 0.02)

    assert result["job"]["status"] == terminal
    assert result["observation"] == "cached"
    assert scheduler.calls == []


def test_conditional_304_keeps_snapshot_and_records_observation(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    state.save_job(
        "job-1",
        key_hash,
        {"id": "job-1", "status": "processing", "cost_usd_cents": 0},
        'W/"etag"',
        "image",
        time.time() - 10,
    )
    scheduler = PollScheduler((304, {}, {"ETag": 'W/"etag"'}))
    service = JobService(scheduler, state, Policy(), "api-key")
    result = service.status("job-1")
    assert result["observation"] == "not_modified"
    assert result["job"]["cost_usd_cents"] == 0
    assert scheduler.calls[0][2]["headers"] == {"If-None-Match": 'W/"etag"'}


def test_unknown_job_first_poll_persists_snapshot_and_paces_next_poll(tmp_path):
    state = StateStore(tmp_path / "state.db")
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(
            200,
            json={"id": "remote-job", "status": "processing", "media_type": "video"},
            headers={"ETag": 'W/"remote"'},
        )

    api = RoyalTechnoAPI("api-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(), "api-key")
    service = JobService(scheduler, state, Policy(), "api-key")
    try:
        first = service.status("remote-job")
        second = service.status("remote-job")
        cached = state.find_job("remote-job", key_fingerprint("api-key"))
        schedule = state.get_poll_schedule("remote-job", key_fingerprint("api-key"))
    finally:
        scheduler.close()
        api.close()

    assert first["observation"] == "fresh"
    assert second["observation"] == "cached"
    assert len(calls) == 1
    assert cached["snapshot"]["status"] == "processing"
    assert cached["etag"] == 'W/"remote"'
    assert cached["media_type"] == "video"
    assert schedule["media_type"] == "unknown"


def test_unknown_job_first_poll_304_is_paced_without_snapshot(tmp_path):
    state = StateStore(tmp_path / "state.db")
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(304, headers={"ETag": 'W/"remote"'})

    api = RoyalTechnoAPI("api-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(), "api-key")
    service = JobService(scheduler, state, Policy(), "api-key")
    try:
        for _ in range(2):
            with pytest.raises(LocalError) as caught:
                service.status("remote-job")
            assert caught.value.code == "unexpected_not_modified"
        schedule = state.get_poll_schedule("remote-job", key_fingerprint("api-key"))
    finally:
        scheduler.close()
        api.close()

    assert len(calls) == 1
    assert schedule["media_type"] == "unknown"


def test_invalid_job_state_is_not_persisted_by_scheduler(tmp_path):
    state = StateStore(tmp_path / "invalid-poll-state.db")
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(
            200,
            json={"id": "job-1"},
            headers={"ETag": 'W/"malformed"'},
        )

    api = RoyalTechnoAPI("api-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(), "api-key")
    service = JobService(scheduler, state, Policy(), "api-key")
    try:
        with pytest.raises(LocalError) as caught:
            service.status("job-1")
        cached = state.find_job("job-1", key_fingerprint("api-key"))
    finally:
        scheduler.close()
        api.close()

    assert caught.value.code == "invalid_api_response"
    assert len(calls) == 1
    assert cached is None


def test_wait_unknown_processing_job_does_not_repeat_unpaced_get(tmp_path):
    state = StateStore(tmp_path / "state.db")
    calls = []

    class AsyncMockTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            calls.append(request)
            return httpx.Response(
                200, json={"id": "remote-job", "status": "processing"}
            )

        async def aclose(self):
            return None

    api = RoyalTechnoAPI(
        "api-key",
        async_transport_factory=AsyncMockTransport,
    )
    scheduler = Scheduler(api, state, Policy(), "api-key")
    service = JobService(scheduler, state, Policy(), "api-key")
    try:
        with pytest.raises(LocalError) as caught:
            service.wait("remote-job", 0.05)
        schedule = state.get_poll_schedule("remote-job", key_fingerprint("api-key"))
        cached = state.find_job("remote-job", key_fingerprint("api-key"))
    finally:
        scheduler.close()
        api.close()

    assert caught.value.code == "wait_deadline_exceeded"
    assert len(calls) == 1
    assert schedule["media_type"] == "unknown"
    assert cached["snapshot"]["status"] == "processing"


def test_wait_deadline_cancels_slow_drip_http_response(tmp_path):
    state = StateStore(tmp_path / "state.db")
    calls = []

    class SlowAsyncStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            for chunk in (b'{"id":"job-1",', b'"status":"succeeded"}'):
                await asyncio.sleep(0.08)
                yield chunk

        async def aclose(self):
            return None

    class SlowAsyncTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            calls.append(request)
            return httpx.Response(
                200,
                headers={"Content-Type": "application/json"},
                stream=SlowAsyncStream(),
            )

        async def aclose(self):
            return None

    api = RoyalTechnoAPI(
        "api-key",
        async_transport_factory=SlowAsyncTransport,
    )
    scheduler = Scheduler(api, state, Policy(), "api-key")
    service = JobService(scheduler, state, Policy(), "api-key")
    started = time.monotonic()
    try:
        with pytest.raises(LocalError) as caught:
            service.wait("job-1", 0.12)
    finally:
        scheduler.close()
        api.close()

    elapsed = time.monotonic() - started
    assert caught.value.code == "wait_deadline_exceeded"
    assert elapsed < 0.35
    assert len(calls) == 1


@pytest.mark.parametrize(
    ("read", "path", "status_code", "error_code"),
    [
        ("models", "/models", 429, "too_many_requests"),
        ("account", "/account", 503, "server_busy"),
        ("status", "/jobs/job-1", 503, "storage_unavailable"),
    ],
)
def test_read_operations_retry_eligible_transient_failures(
    tmp_path, read, path, status_code, error_code
):
    state = StateStore(tmp_path / f"{read}.db")
    calls = []
    call_times = []

    def handler(request):
        calls.append(request)
        call_times.append(time.monotonic())
        if len(calls) == 1:
            return httpx.Response(
                status_code,
                json={"error": {"code": error_code, "message": "retry"}},
                headers={"Retry-After": "0"},
            )
        if path == "/models":
            return httpx.Response(200, json={"data": []})
        if path == "/account":
            return httpx.Response(200, json={"data": {}})
        return httpx.Response(200, json={"id": "job-1", "status": "processing"})

    api = RoyalTechnoAPI("api-key", transport=httpx.MockTransport(handler))
    policy = Policy(
        backoff_base_sec=0,
        backoff_max_sec=0,
        jitter_pct=0,
        image_sec=0.05,
        audio_sec=0.05,
        video_sec=0.05,
        chain_sec=0.05,
    )
    scheduler = Scheduler(api, state, policy, "api-key")
    service = JobService(scheduler, state, policy, "api-key")
    try:
        if read == "models":
            result = service.models()
            assert result["data"] == []
        elif read == "account":
            result = service.account()
            assert result["data"] == {}
        else:
            result = service.status("job-1")
            assert result["job"]["status"] == "processing"
    finally:
        scheduler.close()
        api.close()

    assert len(calls) == 2
    assert calls[0].url.path == calls[1].url.path
    if read == "status":
        assert call_times[1] - call_times[0] >= 0.04


@pytest.mark.parametrize("media", ["image", "audio", "video"])
def test_submission_and_result_survive_a_service_restart(tmp_path, media):
    state_path = tmp_path / "state.db"
    state = StateStore(state_path)
    scheduler = LifecycleScheduler(media)
    service = JobService(scheduler, state, Policy(), "api-key")
    submitted = service.submit({"model": "m", "input": {"prompt": "test"}})
    assert submitted["job"]["status"] == "queued"
    post_calls = [call for call in scheduler.calls if call[1] == "/jobs"]
    assert len(post_calls) == 1

    # A new OS process models a later CLI invocation with shared durable state.
    context = multiprocessing.get_context("fork")
    results = context.Queue()
    reader = context.Process(
        target=_read_result_after_restart,
        args=(str(state_path), media, results),
    )
    reader.start()
    result, read_calls = results.get(timeout=5)
    reader.join(timeout=5)
    assert reader.exitcode == 0
    assert result["job"]["status"] == "succeeded"
    assert result["job"]["cost_usd_cents"] == 0
    assert len([call for call in read_calls if call[1].startswith("/jobs/")]) == 2
    assert len([call for call in scheduler.calls if call[1] == "/jobs"]) == 1


@pytest.mark.parametrize("with_snapshot", [False, True])
def test_wait_distinguishes_http_timeout_and_retains_cached_snapshot(
    tmp_path, with_snapshot
):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    if with_snapshot:
        state.save_job(
            "job-1",
            key_hash,
            {"id": "job-1", "status": "processing", "cost_usd_cents": 0},
            'W/"etag"',
            "image",
            time.time() - 60,
        )

    class TimeoutScheduler(PollScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            raise APIError({"code": "http_timeout", "message": "timeout"})

    service = JobService(TimeoutScheduler(), state, Policy(), "api-key")
    with pytest.raises(LocalError) as caught:
        service.wait("job-1", 1)
    assert caught.value.code == "http_timeout"
    assert len(service.scheduler.calls) == 1


def test_unknown_cancel_uses_api_and_terminal_cancel_is_idempotent(tmp_path):
    state = StateStore(tmp_path / "state.db")

    class CancelScheduler(PollScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/jobs/job-1/cancel":
                return 200, {"id": "job-1", "status": "canceled"}, {}
            raise APIError({"code": "not_found", "message": "missing"}, 404)

    scheduler = CancelScheduler()
    service = JobService(scheduler, state, Policy(), "api-key")
    canceled = service.cancel("job-1")
    again = service.cancel("job-1")
    assert canceled["job"]["status"] == "canceled"
    assert again["observation"] == "cached"
    assert len(scheduler.calls) == 1
    with pytest.raises(APIError):
        service.cancel("unknown")


@pytest.mark.parametrize("with_snapshot", [False, True])
def test_wait_deadline_expires_while_waiting_for_dispatch_admission(
    tmp_path, with_snapshot
):
    state = StateStore(tmp_path / "state.db")
    if with_snapshot:
        state.save_job(
            "job-1",
            key_fingerprint("api-key"),
            {"id": "job-1", "status": "processing"},
            'W/"etag"',
            "image",
            time.time() - 60,
        )
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json={"id": "job-1", "status": "processing"})

    api = RoyalTechnoAPI("api-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(), "api-key")
    acquired, release = Event(), Event()

    def hold_dispatch():
        with scheduler.dispatch_lock():
            acquired.set()
            release.wait(2)

    holder = Thread(target=hold_dispatch)
    holder.start()
    assert acquired.wait(2)
    service = JobService(scheduler, state, Policy(), "api-key")
    try:
        with pytest.raises(LocalError) as caught:
            service.wait("job-1", 0.03)
        assert caught.value.code == "wait_deadline_exceeded"
    finally:
        release.set()
        holder.join(timeout=2)
        scheduler.close()
        api.close()
    assert not calls


def test_post_dispatch_requires_full_remaining_idempotency_budget(tmp_path):
    state = StateStore(tmp_path / "state.db")
    policy = Policy(timeout_sec=0.1)
    key = "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83"
    body = {"model": "m", "input": {"prompt": "test"}}
    now = time.time()
    monotonic_now = time.monotonic()
    state.create_submission(
        key, key_fingerprint("api-key"), "request-hash", body, now, "image"
    )
    remaining = policy.timeout_sec + 0.3
    with state.transaction() as db:
        db.execute(
            "UPDATE submissions SET first_attempt_at=?, first_attempt_monotonic=?, "
            "clock_high_water_at=?, clock_monotonic_high_water=?, attempts=1, "
            "ambiguity_pending=1 WHERE idempotency_key=?",
            (
                now - (24 * 3600 - remaining),
                monotonic_now - (24 * 3600 - remaining),
                now,
                monotonic_now,
                key,
            ),
        )

    calls = []
    api = RoyalTechnoAPI(
        "api-key",
        timeout=policy.timeout_sec,
        transport=httpx.MockTransport(
            lambda request: (
                calls.append(request)
                or httpx.Response(
                    201, json={"id": "should-not-send", "status": "queued"}
                )
            )
        ),
    )
    scheduler = Scheduler(api, state, policy, "api-key")
    service = JobService(scheduler, state, policy, "api-key")
    errors = []
    worker = Thread(
        target=lambda: _capture_error(
            errors,
            lambda: service._dispatch_submission_post(key, body, {}),
        )
    )
    try:
        with scheduler.dispatch_lock():
            worker.start()
            queue_deadline = time.monotonic() + 2
            while time.monotonic() < queue_deadline:
                with state.connect() as db:
                    queued = db.execute(
                        "SELECT COUNT(*) FROM dispatch_queue "
                        "WHERE operation='POST /jobs'"
                    ).fetchone()[0]
                if queued:
                    break
                time.sleep(0.005)
            assert queued == 1
            time.sleep(0.35)
        worker.join(timeout=2)
    finally:
        scheduler.close()
        api.close()

    assert not worker.is_alive()
    assert len(errors) == 1 and isinstance(errors[0], DispatchWindowExpired)
    assert calls == []


def _capture_error(errors, operation):
    try:
        operation()
    except Exception as exc:
        errors.append(exc)
