from __future__ import annotations

import time

import httpx
import pytest

from royaltechno.api_v1 import APIError, RoyalTechnoAPI
from royaltechno.job_service import JobService, LocalError
from royaltechno.policy import Policy
from royaltechno.scheduler import Scheduler
from royaltechno.state import StateError, StateStore, key_fingerprint

LIVE_ACCOUNT = {
    "data": {
        "limits": {
            "recommended_max_in_flight": 20,
            "wallet_concurrency": 20,
        }
    }
}


class FakeScheduler:
    def __init__(self):
        self.calls = []

    def request(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        if path == "/models":
            return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
        if path == "/account":
            return 200, LIVE_ACCOUNT, {}
        if path == "/jobs":
            return 201, {"id": "j1", "model": "m", "status": "queued"}, {}
        return 200, {"id": "j1", "model": "m", "status": "succeeded"}, {}


def _mark_ambiguous_and_expired(state, key):
    expired_at = time.time() - 25 * 3600
    expired_monotonic = time.monotonic() - 25 * 3600
    with state.transaction() as db:
        db.execute(
            "UPDATE submissions SET created_at=?, first_attempt_at=?, "
            "first_attempt_monotonic=?, attempts=1, "
            "ambiguity_pending=1, state='ambiguous' WHERE idempotency_key=?",
            (expired_at, expired_at, expired_monotonic, key),
        )


def test_idempotency_stable_and_bound(tmp_path):
    state = StateStore(tmp_path / "state.db")
    scheduler = FakeScheduler()
    service = JobService(scheduler, state, Policy(), "key")
    body = {"model": "m", "input": {"prompt": "x"}}
    result = service.submit(body)
    assert result["job_id"] == "j1"
    again = service.submit(body, result["idempotency_key"])
    assert again["observation"] == "cached"
    assert len([c for c in scheduler.calls if c[1] == "/jobs"]) == 1
    with pytest.raises(LocalError, match="different input"):
        service.submit(
            {"model": "m", "input": {"prompt": "changed"}}, result["idempotency_key"]
        )


def test_idempotent_replay_returns_latest_confirmed_job_snapshot(tmp_path):
    state = StateStore(tmp_path / "state.db")
    scheduler = FakeScheduler()
    service = JobService(scheduler, state, Policy(), "key")
    body = {"model": "m", "input": {"prompt": "x"}}

    submitted = service.submit(body)
    with state.transaction() as db:
        db.execute(
            "UPDATE jobs SET observed_at=? WHERE job_id='j1'", (time.time() - 60,)
        )
    polled = service.status("j1")
    replayed = service.submit(body, submitted["idempotency_key"])

    assert submitted["job"]["status"] == "queued"
    assert polled["job"]["status"] == "succeeded"
    assert replayed["job"]["status"] == "succeeded"
    assert replayed["observation"] == "cached"
    assert len([call for call in scheduler.calls if call[1] == "/jobs"]) == 1


def test_unknown_key_and_secret_fingerprint_are_local(tmp_path):
    state = StateStore(tmp_path / "state.db")
    fake = FakeScheduler()
    service = JobService(fake, state, Policy(), "key")
    with pytest.raises(LocalError, match="Unknown idempotency"):
        service.reconcile(
            "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0",
            resolution="not_created",
            confirmation_ref="ref",
        )
    assert fake.calls == []
    assert state.path.exists()
    assert key_fingerprint("secret") not in state.path.read_bytes().decode("latin1")


def test_unknown_explicit_submit_key_is_local(tmp_path):
    state = StateStore(tmp_path / "state.db")
    fake = FakeScheduler()
    service = JobService(fake, state, Policy(), "key")
    with pytest.raises(LocalError, match="Unknown idempotency"):
        service.submit(
            {"model": "m", "input": {"prompt": "test"}},
            "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0",
        )
    assert fake.calls == []


def test_submission_key_cannot_be_reused_under_another_secret(tmp_path):
    state = StateStore(tmp_path / "state.db")
    fake = FakeScheduler()
    first = JobService(fake, state, Policy(), "first-key")
    result = first.submit({"model": "m", "input": {"prompt": "test"}})
    calls_before = len(fake.calls)
    other = JobService(fake, state, Policy(), "second-key")
    with pytest.raises(LocalError, match="different API key"):
        other.submit(
            {"model": "m", "input": {"prompt": "test"}},
            result["idempotency_key"],
        )
    assert len(fake.calls) == calls_before


def test_submit_model_must_exist_before_post(tmp_path):
    state = StateStore(tmp_path / "state.db")
    fake = FakeScheduler()
    service = JobService(fake, state, Policy(), "key")
    with pytest.raises(LocalError, match="not present in the live catalog"):
        service.submit({"model": "missing", "input": {"prompt": "test"}})
    assert [call[1] for call in fake.calls] == ["/models", "/account"]


def test_unusable_live_account_limits_defer_before_paid_post(tmp_path):
    class MalformedAccount(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
            if path == "/account":
                return 200, {}, {}
            raise AssertionError(f"Unexpected paid request: {method} {path}")

    scheduler = MalformedAccount()
    state = StateStore(tmp_path / "malformed-account.db")
    service = JobService(scheduler, state, Policy(), "key")

    result = service.submit({"model": "m", "input": {"prompt": "test"}})

    assert result["outcome"] == "deferred"
    assert result["condition"] == "current_data"
    assert result["error"]["code"] == "account_unavailable"
    assert not [call for call in scheduler.calls if call[1] == "/jobs"]
    assert not state.has_active_reservation(result["idempotency_key"])


def test_non_json_live_account_response_never_reaches_paid_post(tmp_path):
    calls = []

    def handler(request):
        calls.append(request.url.path)
        if request.url.path.endswith("/models"):
            return httpx.Response(
                200, json={"data": [{"api_name": "m", "media_type": "image"}]}
            )
        if request.url.path.endswith("/account"):
            return httpx.Response(200, content=b"not-json")
        raise AssertionError(f"Unexpected paid request: {request.url.path}")

    state = StateStore(tmp_path / "non-json-account.db")
    api = RoyalTechnoAPI("test-key", transport=httpx.MockTransport(handler))
    scheduler = Scheduler(api, state, Policy(), "test-key")
    service = JobService(scheduler, state, Policy(), "test-key")
    try:
        result = service.submit({"model": "m", "input": {"prompt": "test"}})
    finally:
        scheduler.close()
        api.close()

    assert result["outcome"] == "deferred"
    assert result["error"]["code"] == "account_unavailable"
    assert calls == ["/v1/models", "/v1/account"]


def test_local_input_errors_happen_before_http(tmp_path):
    state = StateStore(tmp_path / "state.db")
    fake = FakeScheduler()
    service = JobService(fake, state, Policy(), "key")
    with pytest.raises(LocalError):
        service.submit({"model": "m", "input": {"route": "internal"}})
    assert fake.calls == []


def test_catalog_resolution_and_schema_are_checked_before_post(tmp_path):
    class Catalog(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {
                                "api_name": "m",
                                "media_type": "image",
                                "resolutions": ["high"],
                                "input_schema": {
                                    "required": ["prompt"],
                                    "properties": {
                                        "prompt": {"type": "string"},
                                        "resolution": {"type": "string"},
                                    },
                                    "additionalProperties": False,
                                },
                            }
                        ]
                    },
                    {},
                )
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            return super().request(method, path, **kwargs)

    scheduler = Catalog()
    service = JobService(scheduler, StateStore(tmp_path / "state.db"), Policy(), "key")
    with pytest.raises(LocalError, match="resolution is not available"):
        service.submit({"model": "m", "input": {"prompt": "test", "resolution": "low"}})
    assert [call[1] for call in scheduler.calls] == ["/models", "/account"]


def test_missing_v1_required_prompt_is_rejected_without_post(tmp_path):
    state = StateStore(tmp_path / "state.db")
    scheduler = FakeScheduler()
    service = JobService(scheduler, state, Policy(), "key")

    with pytest.raises(LocalError) as caught:
        service.submit({"model": "m", "input": {"resolution": "auto"}})

    assert caught.value.data == {"field": "input.prompt"}
    assert scheduler.calls == []


def test_submission_with_id_but_no_valid_state_remains_ambiguous(tmp_path):
    class MalformedSuccess(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            if path == "/jobs":
                return 201, {"id": "j-malformed"}, {}
            raise AssertionError(f"Unexpected request: {method} {path}")

    scheduler = MalformedSuccess()
    state = StateStore(tmp_path / "malformed-job-state.db")
    service = JobService(scheduler, state, Policy(), "key")

    with pytest.raises(LocalError) as caught:
        service.submit({"model": "m", "input": {"prompt": "test"}})

    key = caught.value.data["idempotency_key"]
    submission = state.get_submission(key)
    assert caught.value.code == "invalid_api_response"
    assert submission["ambiguity_pending"] == 1
    assert submission["state"] == "ambiguous"
    assert state.find_job("j-malformed", key_fingerprint("key")) is None


def test_accepted_job_save_failure_includes_recovery_identifiers(tmp_path):
    class FailingSaveState(StateStore):
        def save_job(self, *args, **kwargs):
            raise StateError("state write failed")

    state = FailingSaveState(tmp_path / "accepted-save-failure.db")
    service = JobService(FakeScheduler(), state, Policy(), "key")

    with pytest.raises(LocalError) as caught:
        service.submit({"model": "m", "input": {"prompt": "test"}})

    assert caught.value.code == "state_unavailable"
    assert caught.value.data["job_id"] == "j1"
    assert caught.value.data["idempotency_key"]
    assert (
        state.get_submission(caught.value.data["idempotency_key"])["ambiguity_pending"]
        == 1
    )


@pytest.mark.parametrize("operation", ["status", "cancel", "reconcile"])
def test_invalid_job_state_is_not_cached_or_confirmed(tmp_path, operation):
    class MalformedJob(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/jobs/j1" or path == "/jobs/j1/cancel":
                return 200, {"id": "j1"}, {}
            return super().request(method, path, **kwargs)

    state = StateStore(tmp_path / f"invalid-{operation}.db")
    scheduler = MalformedJob()
    service = JobService(scheduler, state, Policy(), "key")
    if operation == "reconcile":
        key = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
        state.create_submission(
            key,
            key_fingerprint("key"),
            "hash",
            {"model": "m", "input": {"prompt": "test"}},
            time.time(),
        )
        _mark_ambiguous_and_expired(state, key)

    with pytest.raises(LocalError) as caught:
        if operation == "status":
            service.status("j1")
        elif operation == "cancel":
            service.cancel("j1")
        else:
            service.reconcile(key, job_id="j1")

    assert caught.value.code == "invalid_api_response"
    assert state.find_job("j1", key_fingerprint("key")) is None
    if operation == "reconcile":
        assert state.get_submission(key)["reconciliation_json"] is None


def test_duplicate_catalog_rows_select_requested_resolution(tmp_path):
    class ResolutionCatalog(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {
                                "api_name": "m",
                                "model_id": "m-auto",
                                "resolution": "auto",
                                "resolutions": ["auto", "2k"],
                                "media_type": "image",
                                "prompt_max": 3,
                            },
                            {
                                "api_name": "m",
                                "model_id": "m-2k",
                                "resolution": "2k",
                                "resolutions": ["auto", "2k"],
                                "media_type": "image",
                                "prompt_max": 20,
                            },
                        ]
                    },
                    {},
                )
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            if path == "/jobs":
                return 201, {"id": "j-selected", "status": "queued"}, {}
            raise AssertionError(f"Unexpected request: {method} {path}")

    scheduler = ResolutionCatalog()
    service = JobService(scheduler, StateStore(tmp_path / "state.db"), Policy(), "key")
    result = service.submit(
        {"model": "m", "input": {"prompt": "longer than auto", "resolution": "2k"}}
    )

    assert result["job_id"] == "j-selected"
    assert len([call for call in scheduler.calls if call[1] == "/jobs"]) == 1


def test_reference_video_capability_uses_v1_singular_field(tmp_path):
    class NoReferenceVideo(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {
                                "api_name": "m",
                                "media_type": "video",
                                "ref_video_max": 0,
                            }
                        ]
                    },
                    {},
                )
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            return super().request(method, path, **kwargs)

    scheduler = NoReferenceVideo()
    service = JobService(scheduler, StateStore(tmp_path / "state.db"), Policy(), "key")
    with pytest.raises(LocalError) as caught:
        service.submit(
            {
                "model": "m",
                "input": {
                    "prompt": "edit this video",
                    "reference_video_url": "https://example.test/video.mp4",
                },
            }
        )

    assert caught.value.data == {"field": "input.reference_video_url"}
    assert not [call for call in scheduler.calls if call[1] == "/jobs"]


@pytest.mark.parametrize(
    ("input_value", "message"),
    [
        ({"prompt": "four", "resolution": "auto"}, "Prompt exceeds"),
        ({"prompt": "ok", "aspect_ratio": "portrait"}, "Aspect ratio"),
        ({"prompt": "ok", "count": 3}, "Count exceeds"),
    ],
)
def test_live_model_capabilities_block_incompatible_parameters(
    tmp_path, input_value, message
):
    class Capabilities(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {
                                "api_name": "m",
                                "media_type": "image",
                                "resolutions": ["auto"],
                                "aspect_ratios": ["square"],
                                "prompt_max": 3,
                                "count_max": 2,
                            }
                        ]
                    },
                    {},
                )
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            return super().request(method, path, **kwargs)

    scheduler = Capabilities()
    service = JobService(scheduler, StateStore(tmp_path / "state.db"), Policy(), "key")
    with pytest.raises(LocalError, match=message):
        service.submit({"model": "m", "input": input_value})
    assert not [call for call in scheduler.calls if call[1] == "/jobs"]


def test_duration_sec_string_is_rejected_before_http(tmp_path):
    state = StateStore(tmp_path / "duration-type.db")
    scheduler = FakeScheduler()
    service = JobService(scheduler, state, Policy(), "key")

    with pytest.raises(LocalError) as caught:
        service.submit({"model": "m", "input": {"prompt": "test", "duration_sec": "5"}})

    assert caught.value.data == {"field": "input.duration_sec"}
    assert scheduler.calls == []


@pytest.mark.parametrize(
    "input_value",
    [
        {
            "prompt": "edit this video",
            "reference_video_url": "https://example.test/video.mp4",
            "start_image_url": "https://example.test/start.png",
        },
        {
            "prompt": "edit this video",
            "end_image_url": "https://example.test/end.png",
        },
        {
            "prompt": "generate image",
            "reference_image_urls": ["https://example.test/ref.png"],
            "start_image_url": "https://example.test/start.png",
        },
    ],
)
def test_incompatible_media_input_combinations_are_rejected_before_post(
    tmp_path, input_value
):
    class VideoModel(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {
                                "api_name": "m",
                                "media_type": "video",
                                "start_image_supported": True,
                                "end_image_supported": True,
                            }
                        ]
                    },
                    {},
                )
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            return super().request(method, path, **kwargs)

    scheduler = VideoModel()
    service = JobService(
        scheduler, StateStore(tmp_path / "combination.db"), Policy(), "key"
    )

    with pytest.raises(LocalError) as caught:
        service.submit({"model": "m", "input": input_value})

    assert caught.value.code == "incompatible_model_parameter"
    assert not [call for call in scheduler.calls if call[1] == "/jobs"]


def test_language_must_be_advertised_by_selected_model(tmp_path):
    class AudioModel(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {
                                "api_name": "m",
                                "media_type": "audio",
                                "languages": ["en", "uk"],
                            }
                        ]
                    },
                    {},
                )
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            return super().request(method, path, **kwargs)

    scheduler = AudioModel()
    service = JobService(
        scheduler, StateStore(tmp_path / "language.db"), Policy(), "key"
    )

    with pytest.raises(LocalError) as caught:
        service.submit({"model": "m", "input": {"prompt": "speak", "language": "fr"}})

    assert caught.value.data == {"field": "input.language"}
    assert not [call for call in scheduler.calls if call[1] == "/jobs"]


@pytest.mark.parametrize(
    ("shorthand", "expected"),
    [
        (
            "https://example.test/one.png",
            ["https://example.test/one.png"],
        ),
        (
            "https://example.test/one.png, https://example.test/two.png",
            ["https://example.test/one.png", "https://example.test/two.png"],
        ),
        (
            '["https://example.test/one.png", "https://example.test/two.png"]',
            ["https://example.test/one.png", "https://example.test/two.png"],
        ),
    ],
)
def test_reference_image_shorthands_preserve_all_urls(tmp_path, shorthand, expected):
    class ReferenceImageModel(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {
                                "api_name": "m",
                                "media_type": "image",
                                "ref_images_max": 3,
                            }
                        ]
                    },
                    {},
                )
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            if path == "/jobs":
                return 201, {"id": "j-ref", "status": "queued"}, {}
            raise AssertionError(f"Unexpected request: {method} {path}")

    scheduler = ReferenceImageModel()
    service = JobService(
        scheduler, StateStore(tmp_path / "ref-image.db"), Policy(), "key"
    )
    body = {
        "model": "m",
        "input": {
            "prompt": "transform this",
            "reference_image_urls": shorthand,
        },
    }

    result = service.submit(body)

    post = next(call for call in scheduler.calls if call[1] == "/jobs")
    assert result["job_id"] == "j-ref"
    assert post[2]["json_body"]["input"]["reference_image_urls"] == expected


def test_reference_image_shorthand_counts_each_reference_against_model_limit(tmp_path):
    class TwoReferenceModel(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {
                                "api_name": "m",
                                "media_type": "image",
                                "ref_images_max": 2,
                            }
                        ]
                    },
                    {},
                )
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            raise AssertionError(f"Reference limit should reject before {path}")

    scheduler = TwoReferenceModel()
    service = JobService(
        scheduler, StateStore(tmp_path / "ref-count.db"), Policy(), "key"
    )

    with pytest.raises(LocalError) as caught:
        service.submit(
            {
                "model": "m",
                "input": {
                    "prompt": "compose",
                    "reference_image_urls": (
                        "https://one.test/a.png,https://two.test/b.png,"
                        "https://three.test/c.png"
                    ),
                },
            }
        )

    assert caught.value.data == {"field": "input.reference_image_urls"}
    assert not [call for call in scheduler.calls if call[1] == "/jobs"]


def test_language_region_suffix_matches_advertised_base_language(tmp_path):
    class AudioModel(FakeScheduler):
        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                return (
                    200,
                    {
                        "data": [
                            {
                                "api_name": "m",
                                "media_type": "audio",
                                "languages": ["pt"],
                            }
                        ]
                    },
                    {},
                )
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            if path == "/jobs":
                return 201, {"id": "j-pt", "status": "queued"}, {}
            raise AssertionError(f"Unexpected request: {method} {path}")

    scheduler = AudioModel()
    service = JobService(
        scheduler, StateStore(tmp_path / "language-region.db"), Policy(), "key"
    )
    result = service.submit(
        {"model": "m", "input": {"prompt": "fala", "language": "pt-BR"}}
    )

    assert result["job_id"] == "j-pt"
    assert [call[1] for call in scheduler.calls].count("/jobs") == 1


def test_live_data_outage_returns_reusable_deferred_uuid(tmp_path):
    class RecoveringCatalog(FakeScheduler):
        def __init__(self):
            super().__init__()
            self.model_reads = 0

        def request(self, method, path, **kwargs):
            self.calls.append((method, path, kwargs))
            if path == "/models":
                self.model_reads += 1
                if self.model_reads == 1:
                    from royaltechno.api_v1 import APIError

                    raise APIError({"code": "upstream_unavailable"}, 503)
                return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
            if path == "/account":
                return 200, LIVE_ACCOUNT, {}
            return 201, {"id": "j1", "model": "m", "status": "queued"}, {}

    state = StateStore(tmp_path / "state.db")
    scheduler = RecoveringCatalog()
    service = JobService(scheduler, state, Policy(), "key")
    body = {"model": "m", "input": {"prompt": "test"}}
    deferred = service.submit(body)
    assert deferred["outcome"] == "deferred"
    assert deferred["idempotency_key"]
    assert not [call for call in scheduler.calls if call[1] == "/jobs"]
    resumed = service.submit(body, deferred["idempotency_key"])
    assert resumed["job_id"] == "j1"
    assert len([call for call in scheduler.calls if call[1] == "/jobs"]) == 1


def test_reconcile_by_job_id_is_unconditional_and_idempotent(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    key_hash = key_fingerprint("key")
    state.create_submission(
        key,
        key_hash,
        "hash",
        {"model": "m", "input": {"prompt": "test"}},
        time.time(),
    )
    _mark_ambiguous_and_expired(state, key)
    fake = FakeScheduler()
    service = JobService(fake, state, Policy(), "key")
    result = service.reconcile(key, job_id="j1")
    again = service.reconcile(key, job_id="j1")
    assert result == again
    assert result["reconciliation"]["reservation"] == "released"
    assert fake.calls == [("GET", "/jobs/j1", {"poll_media": "unknown"})]


def test_reconciled_job_id_does_not_prove_creation_key_for_queue_capacity(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    key_hash = key_fingerprint("key")
    state.create_submission(
        key,
        key_hash,
        "hash",
        {"model": "m", "input": {"prompt": "test"}},
        time.time(),
        "video",
    )
    _mark_ambiguous_and_expired(state, key)
    barrier_failed_at = time.time() - 3
    state.note_queue_full(
        key_hash, "queue-full-submission", barrier_failed_at, barrier_failed_at
    )
    service = JobService(FakeScheduler(), state, Policy(), "key")

    reconciled = service.reconcile(key, job_id="j1")
    assert reconciled["job"]["status"] == "succeeded"
    assert state.get_submission(key)["creation_key_verified"] == 0

    state.save_job(
        "j1",
        key_hash,
        {"id": "j1", "model": "m", "status": "processing"},
        None,
        "video",
        barrier_failed_at + 1,
    )
    state.save_job(
        "j1",
        key_hash,
        {"id": "j1", "model": "m", "status": "succeeded"},
        None,
        "video",
        barrier_failed_at + 2,
    )

    barrier = state.get_queue_barrier(key_hash)
    assert "capacity_confirmed" not in barrier["evidence_json"]


def test_expired_definitive_queue_full_uuid_remains_retriable(tmp_path):
    class QueueFullOnce(FakeScheduler):
        def __init__(self):
            super().__init__()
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
                    error.retry_after = "0"
                    raise error
                return 201, {"id": "recovered", "status": "queued"}, {}
            raise AssertionError(f"Unexpected request: {method} {path}")

    state = StateStore(tmp_path / "queue-full-expired.db")
    scheduler = QueueFullOnce()
    service = JobService(scheduler, state, Policy(), "key")
    body = {"model": "m", "input": {"prompt": "test"}}
    first = service.submit(body)
    key = first["idempotency_key"]
    with state.transaction() as db:
        db.execute(
            "UPDATE submissions SET first_attempt_at=?, first_attempt_monotonic=?, "
            "attempts=1 "
            "WHERE idempotency_key=?",
            (time.time() - 25 * 3600, time.monotonic() - 25 * 3600, key),
        )

    replay = service.submit(body, key)
    assert replay["outcome"] == "deferred"
    assert replay["outcome"] != "reconciliation_required"
    with pytest.raises(LocalError) as caught:
        service.reconcile(
            key, resolution="not_created", confirmation_ref="support-confirmation"
        )
    assert caught.value.code == "reconciliation_not_due"

    with state.transaction() as db:
        db.execute(
            "UPDATE queue_barriers SET not_before=?, evidence_json=? "
            "WHERE key_fingerprint=?",
            (
                time.time() - 1,
                '{"capacity_confirmed":true}',
                key_fingerprint("key"),
            ),
        )
    recovered = service.submit(body, key)

    assert recovered["job_id"] == "recovered"
    assert scheduler.posts == 2
    assert state.get_submission(key)["ambiguity_pending"] == 0


def test_reconcile_confirmation_releases_once_without_http(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    state.create_submission(
        key,
        key_fingerprint("key"),
        "hash",
        {"model": "m", "input": {"prompt": "test"}},
        time.time(),
    )
    _mark_ambiguous_and_expired(state, key)
    fake = FakeScheduler()
    service = JobService(fake, state, Policy(), "key")
    result = service.reconcile(
        key, resolution="not_created", confirmation_ref="https://support/ref"
    )
    again = service.reconcile(
        key, resolution="not_created", confirmation_ref="https://support/ref"
    )
    assert result == again
    assert result["reconciliation"]["reservation"] == "released"
    assert fake.calls == []


def test_active_job_cannot_be_confirmed_as_not_created(tmp_path):
    state = StateStore(tmp_path / "state.db")
    key = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    key_hash = key_fingerprint("key")
    state.create_submission(
        key,
        key_hash,
        "hash",
        {"model": "m", "input": {"prompt": "test"}},
        time.time(),
        "video",
    )
    _mark_ambiguous_and_expired(state, key)
    state.save_job(
        "active-job",
        key_hash,
        {"id": "active-job", "model": "m", "status": "processing"},
        None,
        "video",
        time.time(),
        key,
    )
    service = JobService(FakeScheduler(), state, Policy(), "key")

    with pytest.raises(LocalError) as caught:
        service.reconcile(
            key, resolution="not_created", confirmation_ref="support-confirmation"
        )

    assert caught.value.code == "reconciliation_not_due"
    assert state.get_submission(key)["job_id"] == "active-job"
    assert state.has_active_reservation(key)
    assert state.get_submission(key)["reconciliation_json"] is None


def test_reconciliation_transaction_rechecks_ambiguity_before_release(tmp_path):
    from royaltechno.state import StateConflictError

    state = StateStore(tmp_path / "state.db")
    key = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
    key_hash = key_fingerprint("key")
    state.create_submission(
        key,
        key_hash,
        "hash",
        {"model": "m", "input": {"prompt": "test"}},
        time.time(),
        "video",
    )
    _mark_ambiguous_and_expired(state, key)
    state.update_submission(key, job_id="job-already-bound")

    with pytest.raises(StateConflictError, match="expired ambiguous"):
        state.commit_reconciliation(
            key,
            key_hash=key_hash,
            job_id=None,
            resolution="not_created",
            confirmation_ref="support-confirmation",
            result={"outcome": "reconciled"},
            now=time.time(),
        )

    assert state.has_active_reservation(key)
    assert state.get_submission(key)["reconciliation_json"] is None
