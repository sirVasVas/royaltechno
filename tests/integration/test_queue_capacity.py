from __future__ import annotations

import time
from datetime import UTC, datetime
from queue import Queue
from threading import Event, Thread

import httpx

from royaltechno.api_v1 import APIError, RoyalTechnoAPI
from royaltechno.job_service import JobService
from royaltechno.policy import Policy
from royaltechno.scheduler import Scheduler
from royaltechno.state import StateStore, key_fingerprint


def _submission(state, key, fingerprint):
    state.create_submission(
        key,
        fingerprint,
        f"request-{key}",
        {"model": "m", "input": {}},
        time.time(),
    )


def _bind_confirmed_creation_key(state, key, job_id):
    state.update_submission(key, job_id=job_id)
    with state.transaction() as db:
        db.execute(
            "UPDATE submissions SET creation_key_verified=1 WHERE idempotency_key=?",
            (key,),
        )


def test_queue_full_requires_linked_terminal_observation_after_failure(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    failed_at = time.time() - 2
    original = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    rejected = "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83"
    _submission(state, original, key_hash)
    _submission(state, rejected, key_hash)
    _bind_confirmed_creation_key(state, original, "old-job")
    state.note_queue_full(key_hash, rejected, failed_at, failed_at + 5)

    completed = datetime.fromtimestamp(failed_at + 1, UTC).isoformat()
    state.save_job(
        "old-job",
        key_hash,
        {"id": "old-job", "status": "succeeded", "completed_at": completed},
        'W/"v1"',
        "image",
        time.time(),
    )
    barrier = state.get_queue_barrier(key_hash)
    assert barrier["submission_key"] == rejected
    assert '"capacity_confirmed":true' in barrier["evidence_json"]
    assert barrier["not_before"] > time.time()


def test_old_terminal_snapshot_does_not_confirm_capacity(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    accepted = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    rejected = "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83"
    _submission(state, accepted, key_hash)
    _submission(state, rejected, key_hash)
    _bind_confirmed_creation_key(state, accepted, "old-job")
    failed_at = time.time() - 10
    state.note_queue_full(key_hash, rejected, failed_at, failed_at - 5)
    completed = datetime.fromtimestamp(failed_at - 1, UTC).isoformat()
    state.save_job(
        "old-job",
        key_hash,
        {"id": "old-job", "status": "failed", "completed_at": completed},
        None,
        "image",
        time.time(),
    )
    barrier = state.get_queue_barrier(key_hash)
    assert '"capacity_confirmed"' not in barrier["evidence_json"]


def test_missing_completed_at_needs_post_failure_active_then_terminal(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    accepted = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    rejected = "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83"
    _submission(state, accepted, key_hash)
    _submission(state, rejected, key_hash)
    _bind_confirmed_creation_key(state, accepted, "job-accepted")
    failed_at = time.time() - 3
    state.note_queue_full(key_hash, rejected, failed_at, failed_at - 1)

    state.save_job(
        "job-accepted",
        key_hash,
        {"id": "job-accepted", "status": "processing", "completed_at": None},
        'W/"active"',
        "image",
        failed_at + 1,
    )
    assert (
        '"capacity_confirmed"' not in state.get_queue_barrier(key_hash)["evidence_json"]
    )
    assert state.record_not_modified(
        "job-accepted", key_hash, 'W/"active"', failed_at + 2
    )
    state.save_job(
        "job-accepted",
        key_hash,
        {"id": "job-accepted", "status": "succeeded", "completed_at": None},
        'W/"done"',
        "image",
        failed_at + 3,
    )
    evidence = state.get_queue_barrier(key_hash)["evidence_json"]
    assert '"capacity_confirmed":true' in evidence


def test_terminal_for_another_key_does_not_confirm_queue_capacity(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    other_hash = key_fingerprint("another-key")
    rejected = "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83"
    other = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    _submission(state, rejected, key_hash)
    _submission(state, other, other_hash)
    _bind_confirmed_creation_key(state, other, "job-other")
    failed_at = time.time() - 2
    state.note_queue_full(key_hash, rejected, failed_at, failed_at - 1)
    state.save_job(
        "job-other",
        other_hash,
        {"id": "job-other", "status": "succeeded", "completed_at": None},
        None,
        "image",
        failed_at + 1,
    )
    evidence = state.get_queue_barrier(key_hash)["evidence_json"]
    assert '"capacity_confirmed"' not in evidence


def test_repeated_queue_full_resets_capacity_evidence(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    rejected = "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83"
    _submission(state, rejected, key_hash)
    first_failure = time.time() - 2
    state.note_queue_full(key_hash, rejected, first_failure, first_failure)
    with state.transaction() as db:
        db.execute(
            "UPDATE queue_barriers SET evidence_json=? WHERE key_fingerprint=?",
            ('{"capacity_confirmed":true}', key_hash),
        )
    second_failure = time.time()
    state.note_queue_full(key_hash, rejected, second_failure, second_failure + 5)
    barrier = state.get_queue_barrier(key_hash)
    assert barrier["failed_at"] == second_failure
    assert barrier["evidence_json"] == "{}"


def test_queue_full_retry_waits_for_capacity_proof_and_reuses_uuid(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    accepted = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    state.create_submission(
        accepted,
        key_hash,
        "accepted-request",
        {"model": "m", "input": {"prompt": "accepted"}},
        time.time(),
        "image",
        account_scope="acct",
        family_scope="image",
        key_limit=20,
        account_limit=20,
        family_limit=20,
    )
    _bind_confirmed_creation_key(state, accepted, "old-job")

    class QueueFullScheduler:
        def __init__(self):
            self.posts = 0
            self.keys = []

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
                self.keys.append(kwargs["headers"]["Idempotency-Key"])
                if self.posts == 1:
                    error = APIError(
                        {"error": {"code": "queue_full", "message": "full"}}, 429
                    )
                    error.retry_after = "0"
                    raise error
                return (
                    201,
                    {"id": "new-job", "model": "m", "status": "queued"},
                    httpx.Headers(),
                )
            raise AssertionError(f"Unexpected request: {method} {path}")

    scheduler = QueueFullScheduler()
    service = JobService(scheduler, state, Policy(), "api-key")
    body = {"model": "m", "input": {"prompt": "new"}}
    first = service.submit(body)
    key = first["idempotency_key"]
    assert first["outcome"] == "deferred"
    assert scheduler.posts == 1

    early_retry = service.submit(body, key)
    assert early_retry["outcome"] == "deferred"
    assert scheduler.posts == 1

    failed_at = state.get_queue_barrier(key_hash)["failed_at"]
    completed = datetime.fromtimestamp(failed_at + 1, UTC).isoformat()
    state.save_job(
        "old-job",
        key_hash,
        {"id": "old-job", "status": "succeeded", "completed_at": completed},
        'W/"done"',
        "image",
        time.time(),
    )

    recovered = service.submit(body, key)
    assert recovered["outcome"] == "job_state"
    assert recovered["idempotency_key"] == key
    assert scheduler.posts == 2
    assert scheduler.keys == [key, key]


def test_concurrent_submission_observes_queue_full_before_post_dispatch(tmp_path):
    state = StateStore(tmp_path / "state.db")
    first_post_entered, release_first_post = Event(), Event()
    post_calls = []

    def handler(request):
        path = request.url.path.removeprefix("/v1")
        if path == "/models":
            return httpx.Response(
                200,
                json={"data": [{"api_name": "m", "media_type": "image"}]},
            )
        if path == "/account":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "account_id": "acct",
                        "limits": {
                            "recommended_max_in_flight": 20,
                            "wallet_concurrency": 20,
                        },
                    }
                },
            )
        if path == "/jobs":
            post_calls.append(request)
            first_post_entered.set()
            assert release_first_post.wait(3)
            return httpx.Response(
                429,
                json={"error": {"code": "queue_full", "message": "full"}},
                headers={"Retry-After": "60"},
            )
        raise AssertionError(f"Unexpected request: {request.method} {path}")

    api = RoyalTechnoAPI("api-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(), "api-key")
    services = [JobService(scheduler, state, Policy(), "api-key") for _ in range(2)]
    results = Queue()

    def submit(service, prompt):
        try:
            results.put(service.submit({"model": "m", "input": {"prompt": prompt}}))
        except Exception as exc:
            results.put(exc)

    first = Thread(target=submit, args=(services[0], "first"))
    second = Thread(target=submit, args=(services[1], "second"))
    try:
        first.start()
        assert first_post_entered.wait(3)
        second.start()
        enqueue_deadline = time.monotonic() + 3
        while time.monotonic() < enqueue_deadline:
            with state.connect() as db:
                queued = db.execute(
                    "SELECT COUNT(*) FROM dispatch_queue WHERE operation='GET /models'"
                ).fetchone()[0]
            if queued:
                break
            time.sleep(0.005)
        assert queued == 1
        release_first_post.set()
        first.join(timeout=3)
        second.join(timeout=3)
    finally:
        release_first_post.set()
        scheduler.close()
        api.close()

    outcomes = [results.get_nowait(), results.get_nowait()]
    assert all(not isinstance(outcome, Exception) for outcome in outcomes)
    assert all(outcome["outcome"] == "deferred" for outcome in outcomes)
    assert len(post_calls) == 1


def test_automatic_retry_observes_queue_full_barrier_at_dispatch(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key_hash = key_fingerprint("api-key")
    model_reads = 0
    post_calls = []

    def handler(request):
        nonlocal model_reads
        path = request.url.path.removeprefix("/v1")
        if path == "/models":
            model_reads += 1
            if model_reads == 2:
                failed_at = time.time()
                state.note_queue_full(
                    key_hash,
                    "4cf90084-2c2d-4c79-9a7f-8b09e20e7e83",
                    failed_at,
                    failed_at + 60,
                )
            return httpx.Response(
                200,
                json={"data": [{"api_name": "m", "media_type": "image"}]},
            )
        if path == "/account":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "account_id": "acct",
                        "limits": {
                            "recommended_max_in_flight": 20,
                            "wallet_concurrency": 20,
                        },
                    }
                },
            )
        if path == "/jobs":
            post_calls.append(request)
            if len(post_calls) == 1:
                return httpx.Response(
                    429,
                    json={"error": {"code": "too_many_requests", "message": "retry"}},
                    headers={"Retry-After": "0"},
                )
            return httpx.Response(201, json={"id": "unexpected", "status": "queued"})
        raise AssertionError(f"Unexpected request: {request.method} {path}")

    api = RoyalTechnoAPI("api-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(backoff_base_sec=0), "api-key")
    service = JobService(scheduler, state, Policy(backoff_base_sec=0), "api-key")
    try:
        result = service.submit({"model": "m", "input": {"prompt": "test"}})
    finally:
        scheduler.close()
        api.close()

    assert result["outcome"] == "deferred"
    assert result["condition"] == "capacity_available"
    assert len(post_calls) == 1
