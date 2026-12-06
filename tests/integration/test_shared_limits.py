from __future__ import annotations

import json
import multiprocessing
import time
from queue import Queue
from threading import Thread
from types import SimpleNamespace

import httpx

from royaltechno.api_v1 import APIError, RoyalTechnoAPI
from royaltechno.job_service import JobService
from royaltechno.policy import Policy
from royaltechno.scheduler import PollNotDue, Scheduler
from royaltechno.state import StateStore


class _QueuedAPI:
    def __init__(self, process_name, events):
        self.process_name = process_name
        self.events = events
        self._client = SimpleNamespace(timeout=30)

    def request(self, method, path, *, json_body=None, headers=None):
        self.events.put((self.process_name, time.monotonic()))
        time.sleep(0.005)
        return 200, {"ok": True}, httpx.Headers()


def _dispatch_worker(
    db_path, policy_values, process_name, api_key, events, ready, start, done, finish
):
    state = StateStore(db_path)
    scheduler = Scheduler(
        _QueuedAPI(process_name, events), state, Policy(**policy_values), api_key
    )
    ready.put(process_name)
    start.wait(5)
    scheduler.request("GET", "/models")
    scheduler.request("GET", "/account")
    done.put(process_name)
    finish.wait(5)
    scheduler.close()


def test_processes_share_strictest_rate_and_fifo_dispatch(tmp_path):
    db_path = str(tmp_path / "state.sqlite3")
    StateStore(db_path)
    context = multiprocessing.get_context("fork")
    events = context.Queue()
    ready = context.Queue()
    start = context.Event()
    finish = context.Event()
    done = context.Queue()
    policies = [
        {
            "key_rps": 20,
            "key_burst": 100,
            "ip_rps": 20,
            "ip_burst": 1,
        },
        {
            "key_rps": 20,
            "key_burst": 100,
            "ip_rps": 5,
            "ip_burst": 1,
        },
    ]
    processes = [
        context.Process(
            target=_dispatch_worker,
            args=(
                db_path,
                policy,
                f"worker-{index}",
                f"api-key-{index}",
                events,
                ready,
                start,
                done,
                finish,
            ),
        )
        for index, policy in enumerate(policies)
    ]
    for process in processes:
        process.start()
    assert {ready.get(timeout=5), ready.get(timeout=5)} == {"worker-0", "worker-1"}
    start.set()
    sent = [events.get(timeout=5) for _ in range(4)]
    assert {done.get(timeout=5), done.get(timeout=5)} == {"worker-0", "worker-1"}
    finish.set()
    for process in processes:
        process.join(timeout=5)
        assert process.exitcode == 0
    timestamps = sorted(value for _, value in sent)
    assert min(b - a for a, b in zip(timestamps, timestamps[1:])) >= 0.17, sent
    state = StateStore(db_path)
    assert state.active_policy_values("not-the-key") == []


def test_unknown_account_uses_strictest_active_account_policy(tmp_path):
    class SubmitAPI:
        def __init__(self):
            self._client = SimpleNamespace(timeout=30)
            self.posts = 0

        def request(self, method, path, *, json_body=None, headers=None):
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
                return (
                    201,
                    {"id": f"job-{self.posts}", "status": "queued"},
                    httpx.Headers(),
                )
            raise AssertionError(f"Unexpected request: {method} {path}")

    state = StateStore(tmp_path / "unknown-account-policies.db")
    strict_api, loose_api = SubmitAPI(), SubmitAPI()
    strict_scheduler = Scheduler(
        strict_api, state, Policy(max_active_per_account=1), "strict-key"
    )
    loose_scheduler = Scheduler(
        loose_api, state, Policy(max_active_per_account=10), "loose-key"
    )
    strict_service = JobService(
        strict_scheduler, state, Policy(max_active_per_account=1), "strict-key"
    )
    loose_service = JobService(
        loose_scheduler, state, Policy(max_active_per_account=10), "loose-key"
    )
    try:
        first = strict_service.submit({"model": "m", "input": {"prompt": "first"}})
        second = loose_service.submit({"model": "m", "input": {"prompt": "second"}})
    finally:
        strict_scheduler.close()
        loose_scheduler.close()

    assert first["outcome"] == "job_state"
    assert second["outcome"] == "deferred"
    assert second["condition"] == "capacity_available"
    assert strict_api.posts == 1
    assert loose_api.posts == 0


def test_ip_rate_uses_strictest_policy_across_unrelated_keys(tmp_path):
    state = StateStore(tmp_path / "state.sqlite3")
    events = Queue()
    strict_api = _QueuedAPI("strict-key", events)
    loose_api = _QueuedAPI("loose-key", events)
    strict = Scheduler(
        strict_api,
        state,
        Policy(key_rps=20, key_burst=10, ip_rps=2, ip_burst=1),
        "strict-api-key",
    )
    loose = Scheduler(
        loose_api,
        state,
        Policy(key_rps=20, key_burst=10, ip_rps=20, ip_burst=1),
        "unrelated-api-key",
    )
    try:
        strict.request("GET", "/models")
        first_sent = events.get(timeout=1)[1]
        loose.request("GET", "/account")
        second_sent = events.get(timeout=1)[1]
    finally:
        strict.close()
        loose.close()

    assert second_sent - first_sent >= 0.45


def test_retry_after_pause_is_shared_between_schedulers(tmp_path):
    state = StateStore(tmp_path / "state.sqlite3")
    policy = Policy(backoff_base_sec=0, backoff_max_sec=0, jitter_pct=0)
    first_api = RoyalTechnoAPI(
        "same-key",
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})),
    )
    second_api = RoyalTechnoAPI(
        "same-key",
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})),
    )
    first = Scheduler(first_api, state, policy, "same-key")
    second = Scheduler(second_api, state, policy, "same-key")
    error = APIError({"error": {"code": "too_many_requests", "message": "wait"}}, 429)
    error.retry_after = "0.25"
    first._record_backoff(error, "/models")
    started = time.monotonic()
    try:
        response = second.request("GET", "/models")
    finally:
        first.close()
        second.close()
        first_api.close()
        second_api.close()

    assert response[0] == 200
    assert time.monotonic() - started >= 0.2


def test_paused_ticket_yields_to_unrelated_dispatch(tmp_path):
    state = StateStore(tmp_path / "state.sqlite3")
    events = Queue()
    paused_api = _QueuedAPI("paused-key", events)
    ready_api = _QueuedAPI("ready-key", events)
    paused = Scheduler(paused_api, state, Policy(), "paused-key")
    ready = Scheduler(ready_api, state, Policy(), "ready-key")
    pause_key = f"{paused.key_hash}:/models"
    paused._store_clocked_pause("endpoint_pauses", pause_key, 0.4)
    worker = Thread(target=lambda: paused.request("GET", "/models"))
    worker.start()
    time.sleep(0.04)
    started = time.monotonic()
    try:
        ready.request("GET", "/account")
        ready_elapsed = time.monotonic() - started
        ready_event = events.get(timeout=1)
    finally:
        worker.join(timeout=2)
        paused.close()
        ready.close()

    assert not worker.is_alive()
    assert ready_event[0] == "ready-key"
    assert ready_elapsed < 0.25


def test_unattributed_rate_limit_preserves_retry_after_across_exhaustion(tmp_path):
    state = StateStore(tmp_path / "state.sqlite3")
    policy = Policy(max_attempts=1, backoff_base_sec=0, jitter_pct=0)
    first_api = RoyalTechnoAPI(
        "limited-key",
        transport=httpx.MockTransport(
            lambda _: httpx.Response(
                429,
                json={"error": {"code": "too_many_requests", "message": "wait"}},
                headers={"Retry-After": "0.3"},
            )
        ),
    )
    second_api = _QueuedAPI("other-key", Queue())
    limited = Scheduler(first_api, state, policy, "limited-key")
    other_key = Scheduler(second_api, state, policy, "other-key")
    try:
        try:
            limited.request("GET", "/models")
        except APIError as exc:
            assert exc.details["code"] == "too_many_requests"
        else:
            raise AssertionError("Expected the retry budget to be exhausted")
        with state.connect() as db:
            pauses = json.loads(
                db.execute(
                    "SELECT value_json FROM kv WHERE key='retry_pauses'"
                ).fetchone()[0]
            )
        started = time.monotonic()
        other_key.request("GET", "/account")
        elapsed = time.monotonic() - started
    finally:
        limited.close()
        other_key.close()
        first_api.close()

    assert f"key:{limited.key_hash}" in pauses
    assert "ip:shared" in pauses
    assert elapsed >= 0.25


def test_server_throttle_pause_is_saved_when_automatic_retries_are_disabled(
    tmp_path,
):
    state = StateStore(tmp_path / "disabled-retries.sqlite3")
    calls = []

    def handler(request):
        calls.append(request.url.path)
        if request.url.path.endswith("/models"):
            return httpx.Response(
                429,
                json={"error": {"code": "too_many_requests", "message": "wait"}},
                headers={"Retry-After": "0.3"},
            )
        return httpx.Response(200, json={"data": {}})

    api = RoyalTechnoAPI("disabled-retry-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(statuses=()), "disabled-retry-key")
    started = time.monotonic()
    try:
        try:
            scheduler.request("GET", "/models")
        except APIError as exc:
            assert exc.details["code"] == "too_many_requests"
        else:
            raise AssertionError("Expected the API throttle response")
        pauses = scheduler._get("retry_pauses", {})
        scheduler.request("GET", "/account")
        elapsed = time.monotonic() - started
    finally:
        scheduler.close()
        api.close()

    assert calls == ["/v1/models", "/v1/account"]
    assert f"key:{scheduler.key_hash}" in pauses
    assert "ip:shared" in pauses
    assert elapsed >= 0.25


def test_poll_retry_does_not_spend_rate_tokens_before_interval(tmp_path):
    state = StateStore(tmp_path / "poll-rate-budget.sqlite3")
    calls = []

    def handler(request):
        calls.append(time.monotonic())
        if len(calls) == 1:
            return httpx.Response(
                503,
                json={"error": {"code": "storage_unavailable", "message": "retry"}},
                headers={"Retry-After": "0"},
            )
        return httpx.Response(200, json={"id": "job-1", "status": "processing"})

    policy = Policy(
        key_rps=1,
        key_burst=2,
        ip_rps=1,
        ip_burst=2,
        image_sec=0.1,
        backoff_base_sec=0,
        backoff_max_sec=0,
        jitter_pct=0,
        max_attempts=2,
    )
    api = RoyalTechnoAPI("poll-rate-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, policy, "poll-rate-key")
    started = time.monotonic()
    try:
        response = scheduler.request("GET", "/jobs/job-1", poll_media="image")
        elapsed = time.monotonic() - started
        with state.connect() as db:
            key_tokens = db.execute(
                "SELECT tokens FROM rate_buckets WHERE scope='key'"
            ).fetchone()[0]
    finally:
        scheduler.close()
        api.close()

    assert response[0] == 200
    assert len(calls) == 2
    assert calls[1] - calls[0] >= 0.09
    assert elapsed < 0.5
    assert key_tokens > 0.05


def test_scheduler_persists_poll_before_releasing_dispatch_lock(tmp_path):
    state = StateStore(tmp_path / "state.sqlite3")
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(
            200,
            json={"id": "job-1", "status": "processing"},
            headers={"ETag": 'W/"v1"'},
        )

    api = RoyalTechnoAPI("test-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(), "test-key")
    result = scheduler.request("GET", "/jobs/job-1", poll_media="image")
    assert result[0] == 200
    saved = state.find_job("job-1", scheduler.key_hash)
    assert saved and saved["etag"] == 'W/"v1"'
    assert (
        state.get_poll_schedule("job-1", scheduler.key_hash)["next_allowed"]
        > time.time()
    )
    try:
        scheduler.request("GET", "/jobs/job-1", poll_media="image")
    except PollNotDue as exc:
        assert exc.snapshot["status"] == "processing"
    else:
        raise AssertionError("the second process must observe the shared interval")
    assert len(calls) == 1
    scheduler.close()
    api.close()


def test_304_without_snapshot_still_records_next_allowed_get(tmp_path):
    state = StateStore(tmp_path / "state.sqlite3")
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(304)

    api = RoyalTechnoAPI("test-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(), "test-key")
    scheduler.request("GET", "/jobs/unknown", poll_media="image")
    try:
        scheduler.request("GET", "/jobs/unknown", poll_media="image")
    except PollNotDue as exc:
        assert exc.snapshot is None
    else:
        raise AssertionError("304 without a snapshot must retain the poll interval")
    assert len(calls) == 1
    scheduler.close()
    api.close()


def test_active_local_policies_use_strictest_values_until_close(tmp_path):
    state = StateStore(tmp_path / "state.sqlite3")
    api1 = RoyalTechnoAPI(
        "test-key",
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})),
    )
    api2 = RoyalTechnoAPI(
        "test-key",
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})),
    )
    first = Scheduler(
        api1,
        state,
        Policy(max_active_per_key=15, max_active_per_account=9, image_sec=5),
        "test-key",
    )
    second = Scheduler(
        api2,
        state,
        Policy(max_active_per_key=4, max_active_per_account=3, image_sec=12),
        "test-key",
    )
    assert first.effective_policy_limit("max_active_per_key", 20) == 4
    assert first.effective_policy_limit("max_active_per_account", 20) == 3
    assert first.poll_interval("image") == 12
    second.close()
    assert first.effective_policy_limit("max_active_per_key", 20) == 15
    assert first.effective_policy_limit("max_active_per_account", 20) == 9
    assert first.poll_interval("image") == 5
    first.close()
    api1.close()
    api2.close()


def test_stale_dispatch_owner_is_recovered(tmp_path):
    state = StateStore(tmp_path / "state.sqlite3")
    state.enqueue_dispatch(
        99999999, "old-key", "GET /models", "old", "/models", time.time()
    )
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json={"data": []})

    api = RoyalTechnoAPI("test-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(), "test-key")
    scheduler.request("GET", "/models")
    assert len(calls) == 1
    assert state.dispatch_is_next(1) is False
    scheduler.close()
    api.close()


def test_too_many_failed_requests_pauses_endpoint_for_documented_window(tmp_path):
    state = StateStore(tmp_path / "state.sqlite3")
    api = RoyalTechnoAPI(
        "test-key",
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})),
    )
    scheduler = Scheduler(api, state, Policy(), "test-key")
    error = APIError(
        {"error": {"code": "too_many_failed_requests", "message": "pause"}}, 429
    )
    before = time.time()
    scheduler._record_backoff(error, "/jobs")
    pause = scheduler._get("endpoint_pauses", {})[f"{scheduler.key_hash}:/jobs"]
    assert 119 <= pause - before <= 121

    error.retry_after = "180"
    before = time.time()
    scheduler._record_backoff(error, "/jobs")
    pause = scheduler._get("endpoint_pauses", {})[f"{scheduler.key_hash}:/jobs"]
    assert pause - before >= 179
    scheduler.close()
    api.close()
