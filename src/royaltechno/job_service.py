"""Application operations built on the v1 API, scheduler, and durable state."""

from __future__ import annotations

import hashlib
import json
import math
import random
import time
import uuid
from datetime import UTC, datetime
from functools import wraps
from typing import Any
from urllib.parse import quote

from .api_v1 import APIError, is_job_snapshot
from .policy import Policy
from .scheduler import (
    DispatchWindowExpired,
    PollNotDue,
    QueueCapacityBlocked,
    Scheduler,
    WaitDeadline,
    new_idempotency_key,
)
from .state import (
    StateConflictError,
    StateError,
    StateStore,
    SubmissionDeferredError,
    key_fingerprint,
)


class LocalError(ValueError):
    def __init__(self, code: str, message: str, data: dict[str, Any] | None = None):
        super().__init__(message)
        self.code, self.data = code, data

    def as_dict(self):
        result = {"code": self.code, "message": str(self)}
        if self.data is not None:
            result["data"] = self.data
        return result


class DispatchCapacityBlocked(Exception):
    """The active shared policy changed after initial submission admission."""


def _record_operation(stage: str):
    def decorate(function):
        @wraps(function)
        def wrapped(self, *args, **kwargs):
            try:
                result = function(self, *args, **kwargs)
            except Exception as exc:
                if self.recorder is not None:
                    code = getattr(exc, "code", None)
                    source = (
                        "upstream"
                        if isinstance(exc, APIError)
                        else "local"
                        if isinstance(exc, LocalError)
                        else "transport"
                    )
                    details = {
                        "source": source,
                        "code": code
                        or (
                            exc.details.get("code")
                            if isinstance(exc, APIError)
                            else "unknown"
                        ),
                        "retry_decision": "stop",
                    }
                    status_code = getattr(exc, "status_code", None)
                    if status_code is not None:
                        details["http_status"] = status_code
                    self.recorder.emit(
                        "validation_result",
                        stage,
                        "error",
                        level="error",
                        details=details,
                    )
                raise
            if self.recorder is not None:
                if isinstance(result, dict):
                    idempotency_key = result.get("idempotency_key")
                    job_id = result.get("job_id")
                    if idempotency_key or job_id:
                        self.recorder.bind(
                            idempotency_key=idempotency_key, job_id=job_id
                        )
                    diagnostic = result.pop("_diagnostic", None)
                    outcome = result.get("outcome", "error")
                    if stage == "state" and "outcome" not in result:
                        outcome = "data"
                    job = result.get("job")
                    if outcome == "job_state" and isinstance(job, dict):
                        outcome = job.get("status", "unknown")
                    if outcome not in {
                        "data",
                        "accepted",
                        "queued",
                        "processing",
                        "succeeded",
                        "failed",
                        "canceled",
                        "deferred",
                        "unchanged",
                        "ambiguous",
                        "wait_timeout",
                        "error",
                        "reconciled",
                        "started",
                    }:
                        outcome = "error"
                    event_type = (
                        "deferred"
                        if outcome == "deferred"
                        else "job_observed"
                        if stage in {"poll", "cancel", "reconcile"}
                        else "request_result"
                        if stage == "state" or stage == "input"
                        else "validation_result"
                    )
                    details = {"source": "upstream" if stage == "state" else "local"}
                    if isinstance(diagnostic, dict):
                        details.update(diagnostic)
                    condition = result.get("condition")
                    if condition in {"capacity_available", "model_available"}:
                        details["condition"] = condition
                        details["resume_condition"] = condition
                        details["reason"] = (
                            "queue_capacity"
                            if condition == "capacity_available"
                            else "model_unavailable"
                        )
                    resume_at = result.get("not_before")
                    if isinstance(resume_at, str):
                        details["resume_at"] = resume_at
                    error = result.get("error")
                    if not isinstance(error, dict) and isinstance(job, dict):
                        error = job.get("error")
                        if isinstance(error, dict):
                            details["source"] = "upstream"
                    if isinstance(error, dict):
                        details["code"] = error.get("code")
                    if event_type == "job_observed":
                        details["message"] = "job state observed"
                        observation = result.get("observation")
                        if observation in {
                            "cached",
                            "not_modified",
                            "fresh",
                            "unchanged",
                        }:
                            details["observation"] = observation
                    elif event_type == "validation_result":
                        details["message"] = "input accepted"
                    elif event_type == "request_result":
                        details["message"] = "request completed"
                    if idempotency_key or job_id:
                        self.recorder.emit(
                            "submission_bound",
                            "admission",
                            outcome,
                            details={"source": "local"},
                        )
                    self.recorder.emit(event_type, stage, outcome, details=details)
            return result

        return wrapped

    return decorate


_V1_INPUT_FIELDS = frozenset(
    {
        "prompt",
        "aspect_ratio",
        "count",
        "duration_sec",
        "edit_video_url",
        "end_image_url",
        "language",
        "reference_image_urls",
        "reference_video_url",
        "resolution",
        "route",
        "start_image_url",
        "trim_end_sec",
        "trim_start_sec",
        "voice",
        "voice_settings",
    }
)


class JobService:
    def __init__(
        self,
        scheduler: Scheduler,
        state: StateStore,
        policy: Policy,
        api_key: str,
        recorder=None,
    ):
        self.scheduler, self.state, self.policy = scheduler, state, policy
        self.key_hash = key_fingerprint(api_key)
        self.recorder = recorder

    @_record_operation("state")
    def models(self):
        return self.scheduler.request("GET", "/models")[1]

    @_record_operation("state")
    def account(self):
        payload = self.scheduler.request("GET", "/account")[1]
        account_data = (
            payload.get("data", payload) if isinstance(payload, dict) else None
        )
        if not isinstance(account_data, dict):
            return payload
        identity = account_data.get("account_id", account_data.get("id"))
        raw_limits = account_data.get("limits")
        if isinstance(raw_limits, dict):
            normalized = _account_limits(account_data)
            numeric_fields = (
                "requests_per_sec",
                "burst",
                "ip_requests_per_sec",
                "ip_burst",
                "queue_cap",
                "key_in_flight_cap",
                "recommended_max_in_flight",
                "wallet_concurrency",
            )
            limits = {
                name: normalized[name]
                for name in numeric_fields
                if type(normalized.get(name)) is int and normalized[name] > 0
            }
            family = normalized.get("concurrency_per_family")
            if isinstance(family, dict):
                valid_family = {
                    name: value
                    for name, value in family.items()
                    if type(value) is int and value > 0
                }
                if valid_family:
                    limits["concurrency_per_family"] = valid_family
            brake = normalized.get("filter_brake")
            if isinstance(brake, dict):
                limits["filter_brake"] = brake
            if limits:
                self.state.save_key_context(
                    self.key_hash,
                    limits,
                    time.time(),
                    str(identity) if identity is not None else None,
                )
        elif identity is not None:
            self.state.save_key_context(
                self.key_hash, checked_at=time.time(), account_identity=str(identity)
            )
        if identity is not None and hasattr(self.scheduler, "set_account_scope"):
            self.scheduler.set_account_scope(str(identity))
        return payload

    @_record_operation("input")
    def submit(self, body: dict[str, Any], idem_key: str | None = None):
        _validate_input(body)
        if self.recorder is not None:
            self.recorder.emit(
                "validation_result",
                "input",
                "data",
                details={"source": "local", "message": "input accepted"},
            )
        key = idem_key or new_idempotency_key()
        if self.recorder is not None:
            try:
                parsed_key = uuid.UUID(key)
            except (ValueError, AttributeError):
                parsed_key = None
            if parsed_key is not None and parsed_key.version == 4:
                self.recorder.context.idempotency_key = key
        with self.state.submission_lock(key):
            return self._submit_locked(body, key, allow_create=idem_key is None)

    def _submit_locked(self, body: dict[str, Any], key: str, *, allow_create: bool):
        try:
            parsed = uuid.UUID(key)
        except (ValueError, AttributeError) as exc:
            raise LocalError(
                "invalid_idempotency_key", "Idempotency key must be a UUID v4"
            ) from exc
        if parsed.version != 4:
            raise LocalError(
                "invalid_idempotency_key", "Idempotency key must be a UUID v4"
            )
        request_hash = _digest({"api_version": "v1", "body": body})
        existing = self.state.get_submission(key)
        if existing is None and not allow_create:
            raise LocalError(
                "unknown_idempotency_key",
                "Unknown idempotency key for this API key and local state",
            )
        media_type = existing.get("media_type") if existing else None
        admission = None
        if existing:
            if existing["key_fingerprint"] != self.key_hash:
                raise LocalError(
                    "idempotency_key_context_mismatch",
                    "Idempotency key belongs to a different API key",
                )
            if existing["request_fingerprint"] != request_hash:
                raise LocalError(
                    "idempotency_key_request_mismatch",
                    "Idempotency key is bound to different input",
                )
            if existing.get("reconciliation_json") and not existing.get("job_id"):
                reconciliation = json.loads(existing["reconciliation_json"])
                if reconciliation.get("job_id") is None and isinstance(
                    reconciliation.get("result"), dict
                ):
                    return reconciliation["result"]
            if existing["ambiguity_pending"]:
                clock_unreliable = self.state.observe_submission_clock(
                    key, time.time(), time.monotonic()
                )
                existing = self.state.get_submission(key) or existing
                if clock_unreliable:
                    return _reconciliation_required(key)
            if existing["job_id"]:
                snapshot = (
                    json.loads(existing["snapshot_json"])
                    if existing["snapshot_json"]
                    else None
                )
                latest = self.state.find_job(existing["job_id"], self.key_hash)
                if latest:
                    snapshot = latest["snapshot"]
                if snapshot:
                    _require_job_snapshot(snapshot, existing["job_id"])
                    return {
                        "outcome": "job_state",
                        "job_id": existing["job_id"],
                        "job": snapshot,
                        "observation": "cached",
                        "idempotency_key": key,
                    }
            elif existing["ambiguity_pending"] and self._idempotency_window_exhausted(
                existing
            ):
                return _reconciliation_required(key)
            retry_delay, retry_not_before = self.state.submission_retry_remaining(key)
            if retry_delay > 0:
                retry_error = (
                    json.loads(existing["retry_error_json"])
                    if existing.get("retry_error_json")
                    else {
                        "code": "model_unavailable",
                        "message": "The selected model is temporarily unavailable",
                    }
                )
                return {
                    "outcome": "deferred",
                    "idempotency_key": key,
                    "condition": "model_available",
                    "not_before": _rfc3339(
                        retry_not_before or time.time() + retry_delay
                    ),
                    "error": retry_error,
                }
        else:
            try:
                model, account = self._validate_live(body)
            except APIError as exc:
                if (
                    exc.status_code is None
                    or exc.status_code == 429
                    or exc.status_code >= 500
                ):
                    return self._defer_for_live_data(
                        key, request_hash, body, existing, exc
                    )
                raise
            except LocalError as exc:
                if exc.code == "account_unavailable":
                    return self._defer_for_live_data(
                        key, request_hash, body, existing, exc
                    )
                raise
            media_type, family, account_identity, limits = self._reservation_limits(
                model, account
            )
            admission = self._dispatch_admission(account_identity, family, limits)
            try:
                self.state.create_submission(
                    key,
                    self.key_hash,
                    request_hash,
                    body,
                    time.time(),
                    media_type,
                    account_scope=account_identity,
                    family_scope=family,
                    **limits,
                )
            except SubmissionDeferredError as exc:
                if existing is None:
                    self.state.create_deferred_submission(
                        key, self.key_hash, request_hash, body, time.time()
                    )
                return {
                    "outcome": "deferred",
                    "idempotency_key": key,
                    "condition": "capacity_available",
                    "error": {
                        "code": "capacity_unavailable",
                        "message": str(exc),
                    },
                }
        if existing and not existing["job_id"]:
            try:
                model, account = self._validate_live(body)
            except APIError as exc:
                if (
                    exc.status_code is None
                    or exc.status_code == 429
                    or exc.status_code >= 500
                ):
                    return self._defer_for_live_data(
                        key, request_hash, body, existing, exc
                    )
                raise
            except LocalError as exc:
                if exc.code == "account_unavailable":
                    return self._defer_for_live_data(
                        key, request_hash, body, existing, exc
                    )
                raise
            media_type, family, account_identity, limits = self._reservation_limits(
                model, account
            )
            admission = self._dispatch_admission(account_identity, family, limits)
            if existing["state"] in {"deferred", "rejected", "retry_deferred"} and not (
                self.state.has_active_reservation(key)
            ):
                try:
                    self.state.activate_deferred_submission(
                        key,
                        media_type=media_type,
                        account_scope=account_identity,
                        family_scope=family,
                        **limits,
                    )
                except SubmissionDeferredError as exc:
                    return self._capacity_deferred(key, exc, limits)
            elif not self.state.retry_fits_capacity(
                key,
                account_scope=account_identity,
                family_scope=family,
                **limits,
            ):
                self.state.defer_submission_if_resolved(key)
                return self._capacity_deferred(key, limits=limits)
        attempts = (existing["attempts"] if existing else 0) + 1
        while True:
            dispatch_context: dict[str, bool] = {}
            try:
                status, snapshot, headers = self._dispatch_submission_post(
                    key, body, dispatch_context, admission
                )
                break
            except DispatchWindowExpired:
                self.state.update_submission(key, state="retry_deferred")
                return _reconciliation_required(key)
            except QueueCapacityBlocked as exc:
                self.state.defer_queue_blocked_submission(key)
                return _queue_barrier_deferred(key, exc.barrier)
            except DispatchCapacityBlocked:
                self.state.defer_queue_blocked_submission(key)
                return self._capacity_deferred(key, limits=limits)
            except APIError as exc:
                code = str(exc.details.get("code", ""))
                prior_ambiguity = dispatch_context.get("prior_ambiguity", False)
                if code == "queue_full":
                    if "queue_barrier_not_before" not in dispatch_context:
                        self._record_queue_full_dispatch(key, exc, dispatch_context)
                    not_before = dispatch_context["queue_barrier_not_before"]
                    result = {
                        "outcome": "deferred",
                        "error": exc.as_dict(),
                        "condition": "capacity_available",
                        "idempotency_key": key,
                        "not_before": _rfc3339(not_before),
                        "_diagnostic": _defer_diagnostic(
                            "queue_capacity", "capacity_available", not_before
                        ),
                    }
                    return result
                retryable = (
                    exc.status_code in self.policy.statuses
                    and exc.status_code == 429
                    and code == "too_many_requests"
                ) or (
                    exc.status_code in self.policy.statuses
                    and exc.status_code == 503
                    and code in {"server_busy", "storage_unavailable"}
                )
                if exc.status_code == 503 and code == "model_unavailable":
                    if exc.details.get("param"):
                        self.state.reject_submission(
                            key, preserve_ambiguity=prior_ambiguity
                        )
                        return {
                            "outcome": "error",
                            "error": exc.as_dict(),
                            "idempotency_key": key,
                        }
                    not_before = time.time() + _retry_after_seconds(
                        exc.retry_after, default=60
                    )
                    self.state.defer_model_unavailable(
                        key,
                        not_before,
                        exc.as_dict(),
                        preserve_ambiguity=prior_ambiguity,
                    )
                    return {
                        "outcome": "deferred",
                        "error": exc.as_dict(),
                        "condition": "model_available",
                        "idempotency_key": key,
                        "not_before": _rfc3339(not_before),
                    }
                if exc.status_code is None:
                    self.state.update_submission(key, state="ambiguous")
                    return {
                        "outcome": "ambiguous",
                        "idempotency_key": key,
                        "error": {
                            "code": "ambiguous_submission",
                            "message": "Submission outcome is unknown; retry with the "
                            "same idempotency key",
                        },
                    }
                if not retryable or attempts >= self.policy.max_attempts:
                    self.state.reject_submission(
                        key,
                        preserve_ambiguity=prior_ambiguity
                        or exc.status_code >= 500
                        and code not in {"server_busy", "storage_unavailable"},
                    )
                    return {
                        "outcome": "error",
                        "error": exc.as_dict(),
                        "idempotency_key": key,
                    }
                self.state.resolve_submission_attempt(
                    key, preserve_ambiguity=prior_ambiguity
                )
                delay = min(
                    self.policy.backoff_max_sec,
                    self.policy.backoff_base_sec * (2 ** max(0, attempts - 1)),
                )
                retry_after = _retry_after_seconds(exc.retry_after, default=0)
                if (
                    attempts == 1
                    and exc.status_code == 429
                    and exc.retry_after is not None
                ):
                    delay = retry_after
                else:
                    jitter = delay * self.policy.jitter_pct / 100
                    delay = max(delay + random.uniform(-jitter, jitter), retry_after)
                self.state.update_submission(key, state="retry_wait", attempts=attempts)
                if self.recorder is not None:
                    # The attempt number is planned. The request sequence ties
                    # this decision to the response that triggered it; only a
                    # later dispatch event can confirm that another POST began.
                    self.recorder.emit(
                        "retry_scheduled",
                        "dispatch",
                        "deferred",
                        level="warning",
                        details={
                            "source": "upstream",
                            "code": code,
                            "retry_decision": "retry",
                            "reason": "rate_limit"
                            if exc.status_code == 429
                            else "retry_backoff",
                            "delay_sec": delay,
                        },
                        request_sequence=self.recorder.context.request_sequence or None,
                        attempt=attempts + 1,
                    )
                time.sleep(delay)
                try:
                    model, account = self._validate_live(body)
                except (APIError, LocalError) as refresh_error:
                    self.state.defer_submission_if_resolved(key)
                    return {
                        "outcome": "deferred",
                        "error": _error_dict(refresh_error),
                        "idempotency_key": key,
                        "condition": "current_limits",
                    }
                _, family, account_identity, limits = self._reservation_limits(
                    model, account
                )
                admission = self._dispatch_admission(account_identity, family, limits)
                if not self.state.retry_fits_capacity(
                    key,
                    account_scope=account_identity,
                    family_scope=family,
                    **limits,
                ):
                    self.state.defer_submission_if_resolved(key)
                    return self._capacity_deferred(key, limits=limits)
                attempts += 1
        if not is_job_snapshot(snapshot):
            self.state.update_submission(key, state="ambiguous")
            raise LocalError(
                "invalid_api_response",
                "API accepted the request with an invalid job state; recover it "
                "using the same idempotency key",
                {"idempotency_key": key},
            )
        job_id = snapshot.get("id")
        if not isinstance(job_id, str) or not job_id:
            self.state.update_submission(key, state="ambiguous")
            raise LocalError(
                "invalid_api_response",
                "API accepted the request without a job ID; the submission is "
                "ambiguous and must be recovered using its idempotency key",
                {"idempotency_key": key},
            )
        try:
            self.state.save_job(
                job_id,
                self.key_hash,
                snapshot,
                headers.get("ETag"),
                media_type,
                time.time(),
                key,
            )
        except StateError as exc:
            raise LocalError(
                "state_unavailable",
                "API accepted the job, but its state could not be saved locally; "
                "recover it using these identifiers",
                {"idempotency_key": key, "job_id": job_id},
            ) from exc
        return {
            "outcome": "job_state",
            "job_id": job_id,
            "job": snapshot,
            "observation": "fresh",
            "idempotency_key": key,
        }

    def _idempotency_window_exhausted(self, submission: dict[str, Any]) -> bool:
        if not submission.get("ambiguity_pending"):
            return False
        if submission.get("clock_unreliable"):
            return True
        started_at = submission.get("first_attempt_monotonic")
        if started_at is None:
            return True
        elapsed = time.monotonic() - started_at
        return elapsed < 0 or elapsed + self.policy.timeout_sec >= 24 * 3600

    def _dispatch_submission_post(
        self,
        key: str,
        body: dict[str, Any],
        dispatch_context: dict[str, bool],
        admission: dict[str, Any] | None = None,
    ):
        submission = self.state.get_submission(key)
        if submission is None:
            raise LocalError(
                "unknown_idempotency_key", "Submission binding disappeared before POST"
            )
        started_at = (
            submission.get("first_attempt_monotonic")
            if submission.get("ambiguity_pending")
            else None
        )
        deadline = None
        if started_at is not None:
            remaining = started_at + 24 * 3600 - time.monotonic()
            if remaining <= self.policy.timeout_sec:
                raise DispatchWindowExpired
            deadline = time.monotonic() + remaining

        request_options = {
            "json_body": body,
            "headers": {"Idempotency-Key": key},
        }

        def mark_dispatch() -> None:
            dispatch_context["prior_ambiguity"] = self.state.mark_submission_dispatch(
                key, time.time(), time.monotonic()
            )
            if dispatch_context["prior_ambiguity"] is None:
                raise DispatchWindowExpired

        def guard_dispatch() -> None:
            if self.state.observe_submission_clock(key, time.time(), time.monotonic()):
                raise DispatchWindowExpired
            barrier = self.state.check_queue_barrier_for_dispatch(
                self.key_hash, key, time.time()
            )
            if barrier:
                raise QueueCapacityBlocked(barrier)
            if admission is not None:
                limits = admission["limits"]
                # Another CLI process may have refreshed this account while the
                # request was waiting for its dispatch ticket. Tighten the
                # preflight ceiling with the newest shared live limits.
                for live in self.state.live_capacity_limits(
                    self.key_hash, admission["account_scope"]
                ):
                    key_caps = []
                    if live.get("_key_fingerprint") == self.key_hash:
                        key_caps = [
                            value
                            for name in (
                                "key_in_flight_cap",
                                "queue_cap",
                                "recommended_max_in_flight",
                            )
                            if type(value := live.get(name)) is int and value > 0
                        ]
                    if key_caps:
                        limits["key_limit"] = min(limits["key_limit"], *key_caps)
                    recommendation = live.get("recommended_max_in_flight")
                    wallet = live.get("wallet_concurrency")
                    live_account_cap = (
                        wallet if type(wallet) is int and wallet > 0 else recommendation
                    )
                    if live.get("_key_fingerprint") != self.key_hash and not (
                        type(wallet) is int and wallet > 0
                    ):
                        live_account_cap = None
                    if type(live_account_cap) is int and live_account_cap > 0:
                        limits["account_limit"] = min(
                            limits["account_limit"], live_account_cap
                        )
                    family_caps = live.get("concurrency_per_family")
                    if isinstance(family_caps, dict):
                        family_cap = family_caps.get(admission["family_scope"])
                        if type(family_cap) is int and family_cap > 0:
                            limits["family_limit"] = min(
                                limits["family_limit"], family_cap
                            )
                    brake = live.get("filter_brake")
                    video_cap = (
                        brake.get("threads_now") if isinstance(brake, dict) else None
                    )
                    if type(video_cap) is int and video_cap > 0:
                        limits["video_limit"] = (
                            video_cap
                            if limits["video_limit"] is None
                            else min(limits["video_limit"], video_cap)
                        )
                if not self.state.retry_fits_capacity(
                    key,
                    account_scope=admission["account_scope"],
                    family_scope=admission["family_scope"],
                    key_limit=self._shared_limit(
                        "max_active_per_key", limits["key_limit"]
                    ),
                    account_limit=self._shared_limit(
                        "max_active_per_account", limits["account_limit"]
                    ),
                    family_limit=self._shared_limit(
                        "max_active_per_family", limits["family_limit"]
                    ),
                    video_limit=limits["video_limit"],
                ):
                    raise DispatchCapacityBlocked

        def note_queue_full(error: APIError) -> None:
            self._record_queue_full_dispatch(key, error, dispatch_context)

        if getattr(self.scheduler, "supports_dispatch_hook", False):
            request_options.update(
                deadline=deadline,
                minimum_budget=self.policy.timeout_sec,
                on_dispatch=mark_dispatch,
                dispatch_guard=guard_dispatch,
                on_queue_full=note_queue_full,
            )
        else:
            # Test/custom transports without scheduler hooks conservatively record
            # the attempt before handing it the request.
            guard_dispatch()
            mark_dispatch()
        return self.scheduler.request("POST", "/jobs", **request_options)

    def _record_queue_full_dispatch(
        self, key: str, error: APIError, dispatch_context: dict[str, Any]
    ) -> None:
        prior_ambiguity = dispatch_context.get("prior_ambiguity", False)
        failed_at = time.time()
        requested_not_before = failed_at + _retry_after_seconds(
            error.retry_after, default=60
        )
        dispatch_context["queue_barrier_not_before"] = (
            self.state.record_queue_full_dispatch(
                self.key_hash,
                key,
                failed_at,
                requested_not_before,
                preserve_ambiguity=prior_ambiguity,
            )
        )

    def _validate_live(self, body: dict[str, Any]):
        # Require both catalog and account data before a paid dispatch.
        catalog = self.models()
        account = self.account()
        model = _find_model(catalog, body["model"], body["input"])
        if model is None:
            raise LocalError(
                "model_unavailable",
                "Model is not present in the live catalog",
                {"field": "model"},
            )
        _validate_model_input(model, body["input"])
        if not isinstance(account, dict):
            raise LocalError(
                "account_unavailable", "Could not confirm current account limits"
            )
        account_data = account.get("data", account)
        if not isinstance(account_data, dict):
            raise LocalError(
                "account_unavailable", "Could not confirm current account limits"
            )
        raw_limits = account_data.get("limits")
        if not isinstance(raw_limits, dict) or not _has_usable_account_limits(
            raw_limits
        ):
            raise LocalError(
                "account_unavailable", "Could not confirm current account limits"
            )
        account_limits = _account_limits(account_data)
        limits = {
            name: account_limits.get(name)
            for name in (
                "requests_per_sec",
                "burst",
                "ip_requests_per_sec",
                "ip_burst",
                "queue_cap",
                "key_in_flight_cap",
                "recommended_max_in_flight",
                "concurrency_per_family",
                "wallet_concurrency",
                "filter_brake",
            )
            if account_limits.get(name) is not None
        }
        identity = account_data.get("account_id", account_data.get("id"))
        self.state.save_key_context(
            self.key_hash,
            limits,
            time.time(),
            str(identity) if identity is not None else None,
        )
        if identity is not None and hasattr(self.scheduler, "set_account_scope"):
            self.scheduler.set_account_scope(str(identity))
        return model, account

    @staticmethod
    def _dispatch_admission(account_scope, family_scope, limits):
        return {
            "account_scope": account_scope,
            "family_scope": family_scope,
            "limits": dict(limits),
        }

    def _reservation_limits(self, model: dict[str, Any], account: dict[str, Any]):
        account_data = account.get("data", account)
        account_limits = _account_limits(account_data)
        media_type = str(model.get("media_type", model.get("type", "unknown"))).lower()
        family = str(model.get("family", "unknown-family"))
        key_limit = min(
            self.policy.max_active_per_key,
            _positive_int(account_limits.get("key_in_flight_cap"), 20),
            _positive_int(account_limits.get("queue_cap"), 20),
            _positive_int(account_limits.get("recommended_max_in_flight"), 20),
        )
        key_limit = self._shared_limit("max_active_per_key", key_limit)
        family_limits = account_limits.get("concurrency_per_family", {})
        family_limit = (
            family_limits.get(family)
            if isinstance(family_limits, dict)
            else family_limits
            if type(family_limits) is int
            else None
        )
        if type(family_limit) is not int or family_limit < 1:
            family_limit = key_limit
        if self.policy.max_active_per_family is not None:
            family_limit = min(family_limit, self.policy.max_active_per_family)
        family_limit = self._shared_limit("max_active_per_family", family_limit)
        brake = account_limits.get("filter_brake", {})
        video_limit = brake.get("threads_now") if isinstance(brake, dict) else None
        identity = account_data.get("account_id", account_data.get("id"))
        account_limit = _positive_int(
            account_limits.get("wallet_concurrency"),
            _positive_int(account_limits.get("recommended_max_in_flight"), 20),
        )
        if self.policy.max_active_per_account is not None:
            account_limit = min(account_limit, self.policy.max_active_per_account)
        account_limit = self._shared_limit("max_active_per_account", account_limit)
        return (
            media_type,
            family,
            str(identity or "unknown-account"),
            {
                "key_limit": key_limit,
                "account_limit": account_limit,
                "family_limit": family_limit,
                "video_limit": video_limit if type(video_limit) is int else None,
            },
        )

    def _defer_for_live_data(self, key, request_hash, body, existing, error):
        if existing is None:
            self.state.create_deferred_submission(
                key, self.key_hash, request_hash, body, time.time()
            )
        details = error.as_dict()
        return {
            "outcome": "deferred",
            "idempotency_key": key,
            "condition": "current_data",
            "error": details,
        }

    def _capacity_deferred(self, key, error=None, limits=None):
        caps = [
            value
            for value in (limits or {}).values()
            if type(value) is int and value > 0
        ]
        return {
            "outcome": "deferred",
            "idempotency_key": key,
            "condition": "capacity_available",
            "_diagnostic": {
                "source": "local",
                "reason": "queue_capacity",
                "resume_condition": "capacity_available",
                **(
                    {"limit_name": "in_flight_cap", "limit_value": min(caps)}
                    if caps
                    else {}
                ),
            },
            "error": {
                "code": "capacity_unavailable",
                "message": str(error or "Updated live limits do not allow submission"),
            },
        }

    @_record_operation("poll")
    def status(self, job_id: str, *, wait_timeout: float | None = None):
        _require_job_id(job_id)
        cached = self.state.find_job(job_id, self.key_hash)
        if cached:
            _require_job_snapshot(cached["snapshot"], job_id)
        if cached and cached["snapshot"].get("status") in {
            "succeeded",
            "failed",
            "canceled",
        }:
            return {
                "outcome": "job_state",
                "job_id": job_id,
                "job": cached["snapshot"],
                "observation": "cached",
            }
        etag = cached["etag"] if cached else None
        deadline = time.monotonic() + wait_timeout if wait_timeout is not None else None
        try:
            status, snapshot, headers = self.scheduler.request(
                "GET",
                f"/jobs/{quote(job_id, safe='')}",
                headers={"If-None-Match": etag} if etag else None,
                deadline=deadline,
                # Unknown IDs still need a shared conservative polling schedule.
                poll_media=(cached.get("media_type") if cached else None) or "unknown",
            )
        except PollNotDue as exc:
            current = self.state.find_job(job_id, self.key_hash)
            snapshot = current["snapshot"] if current else exc.snapshot
            if wait_timeout is None:
                if snapshot is None:
                    raise LocalError(
                        "unexpected_not_modified",
                        "Job polling interval has not elapsed and no snapshot "
                        "is available",
                    ) from exc
                return {
                    "outcome": "job_state",
                    "job_id": job_id,
                    "job": snapshot,
                    "observation": "cached",
                }
            if deadline is not None and time.monotonic() + exc.delay >= deadline:
                raise WaitDeadline from exc
            time.sleep(max(0.0, exc.delay))
            remaining = (
                max(0.001, deadline - time.monotonic()) if deadline else wait_timeout
            )
            return self.status(job_id, wait_timeout=remaining)
        except WaitDeadline:
            raise
        if status == 304:
            if not cached or cached["key_fingerprint"] != self.key_hash:
                raise LocalError(
                    "unexpected_not_modified",
                    "API returned 304 without a confirmed snapshot",
                    {"http_status": 304},
                )
            _require_job_snapshot(cached["snapshot"], job_id)
            if not getattr(self.scheduler, "persists_poll_result", False):
                self.state.record_not_modified(job_id, self.key_hash, etag, time.time())
            return {
                "outcome": "job_state",
                "job_id": job_id,
                "job": cached["snapshot"],
                "observation": "not_modified",
            }
        _require_job_snapshot(snapshot, job_id)
        media = _media_type(snapshot)
        if not getattr(self.scheduler, "persists_poll_result", False):
            self.state.save_job(
                job_id, self.key_hash, snapshot, headers.get("ETag"), media, time.time()
            )
        return {
            "outcome": "job_state",
            "job_id": job_id,
            "job": snapshot,
            "observation": "fresh",
        }

    @_record_operation("poll")
    def wait(self, job_id: str, timeout: float):
        _require_job_id(job_id)
        deadline = time.monotonic() + timeout
        while True:
            try:
                result = self.status(
                    job_id, wait_timeout=max(0.001, deadline - time.monotonic())
                )
            except WaitDeadline as exc:
                raise LocalError(
                    "wait_deadline_exceeded",
                    "Wait deadline expired before a terminal state was observed",
                ) from exc
            except APIError as exc:
                if time.monotonic() >= deadline:
                    raise LocalError(
                        "wait_deadline_exceeded",
                        "Wait deadline expired before a terminal state was observed",
                    ) from exc
                if exc.as_dict().get("code") == "http_timeout":
                    raise LocalError(
                        "http_timeout",
                        "HTTP request timed out before the wait deadline",
                    ) from exc
                raise
            status = result["job"].get("status")
            if status in {"succeeded", "failed", "canceled"}:
                return result
            if time.monotonic() >= deadline:
                raise LocalError(
                    "wait_deadline_exceeded",
                    "Wait deadline expired before a terminal state was observed",
                )

    @_record_operation("cancel")
    def cancel(self, job_id: str):
        _require_job_id(job_id)
        cached = self.state.find_job(job_id, self.key_hash)
        if cached:
            _require_job_snapshot(cached["snapshot"], job_id)
        if cached and cached["snapshot"].get("status") in {
            "succeeded",
            "failed",
            "canceled",
        }:
            _require_job_snapshot(cached["snapshot"], job_id)
            return {
                "outcome": "job_state",
                "job_id": job_id,
                "job": cached["snapshot"],
                "observation": "cached",
            }
        status, snapshot, headers = self.scheduler.request(
            "POST", f"/jobs/{quote(job_id, safe='')}/cancel"
        )
        _require_job_snapshot(snapshot, job_id)
        media = _media_type(snapshot)
        self.state.save_job(
            job_id, self.key_hash, snapshot, headers.get("ETag"), media, time.time()
        )
        return {
            "outcome": "job_state",
            "job_id": job_id,
            "job": snapshot,
            "observation": "fresh",
        }

    @_record_operation("reconcile")
    def reconcile(
        self,
        idem_key: str,
        *,
        job_id: str | None = None,
        resolution: str | None = None,
        confirmation_ref: str | None = None,
    ):
        row = self.state.get_submission(idem_key)
        if not row or row["key_fingerprint"] != self.key_hash:
            raise LocalError(
                "unknown_idempotency_key", "Unknown idempotency key for this API key"
            )
        if row["reconciliation_json"]:
            value = json.loads(row["reconciliation_json"])
            if (
                value.get("job_id") == job_id
                and value.get("resolution") == resolution
                and value.get("confirmation_ref") == confirmation_ref
            ):
                result = value["result"]
                if value.get("job_id"):
                    _require_job_snapshot(result.get("job"), value["job_id"])
                return result
            raise LocalError(
                "reconciliation_conflict",
                "Submission already has a different reconciliation",
            )
        if row["ambiguity_pending"]:
            self.state.observe_submission_clock(idem_key, time.time(), time.monotonic())
            row = self.state.get_submission(idem_key) or row
        first_attempt_monotonic = row.get("first_attempt_monotonic")
        elapsed = (
            time.monotonic() - first_attempt_monotonic
            if first_attempt_monotonic is not None
            else -1
        )
        clock_unreliable = bool(row.get("clock_unreliable")) or elapsed < 0
        if (
            row["job_id"] is not None
            or not row["ambiguity_pending"]
            or row["first_attempt_at"] is None
            or (not clock_unreliable and elapsed < 24 * 3600)
        ):
            raise LocalError(
                "reconciliation_not_due",
                "Reconciliation is available only for expired ambiguous submissions",
            )
        if (job_id is None) == (resolution is None):
            raise LocalError(
                "invalid_reconciliation",
                "Choose either job-id or a confirmation resolution",
            )
        if job_id:
            cached = self.state.find_job(job_id, self.key_hash)
            media = (
                row.get("media_type")
                or (cached.get("media_type") if cached else None)
                or "unknown"
            )
            while True:
                try:
                    status, snapshot, headers = self.scheduler.request(
                        "GET",
                        f"/jobs/{quote(job_id, safe='')}",
                        poll_media=media,
                    )
                    break
                except PollNotDue as exc:
                    time.sleep(max(0.0, exc.delay))
            if status == 304:
                raise LocalError(
                    "unexpected_not_modified",
                    "Reconciliation requires a fresh job snapshot",
                    {"http_status": 304},
                )
            _require_job_snapshot(snapshot, job_id)
            body = json.loads(row["request_json"])
            if snapshot.get("id") != job_id or snapshot.get("model") != body.get(
                "model"
            ):
                raise LocalError(
                    "reconciliation_mismatch",
                    "Recovered job does not match the submission",
                )
            result = {
                "outcome": "reconciled",
                "idempotency_key": idem_key,
                "job_id": job_id,
                "job": snapshot,
                "observation": "fresh",
                "reconciliation": {
                    "source": "job_status",
                    "reservation": "active"
                    if snapshot.get("status") in {"queued", "processing"}
                    else "released",
                },
            }
            try:
                return self.state.commit_reconciliation(
                    idem_key,
                    key_hash=self.key_hash,
                    job_id=job_id,
                    resolution=None,
                    confirmation_ref=None,
                    result=result,
                    snapshot=snapshot,
                    etag=headers.get("ETag"),
                    media_type=_media_type(snapshot),
                    now=time.time(),
                    monotonic_now=time.monotonic(),
                )
            except StateConflictError as exc:
                raise LocalError("reconciliation_conflict", str(exc)) from exc
        else:
            if resolution not in {"not_created", "completed"} or not confirmation_ref:
                raise LocalError(
                    "invalid_reconciliation",
                    "Resolution and confirmation reference are required",
                )
            result = {
                "outcome": "reconciled",
                "idempotency_key": idem_key,
                "reconciliation": {
                    "source": "royaltechno_confirmation",
                    "resolution": resolution,
                    "reservation": "released",
                },
            }
            try:
                return self.state.commit_reconciliation(
                    idem_key,
                    key_hash=self.key_hash,
                    job_id=None,
                    resolution=resolution,
                    confirmation_ref=confirmation_ref,
                    result=result,
                    now=time.time(),
                    monotonic_now=time.monotonic(),
                )
            except StateConflictError as exc:
                raise LocalError("reconciliation_conflict", str(exc)) from exc

    def _poll_interval(self, media: str | None) -> float:
        intervals = {
            "image": self.policy.image_sec,
            "audio": self.policy.audio_sec,
            "video": self.policy.video_sec,
            "chain": self.policy.chain_sec,
        }
        return intervals.get(media, max(intervals.values()))

    def _shared_poll_interval(self, media: str | None) -> float:
        configured = getattr(self.scheduler, "poll_interval", None)
        return configured(media) if callable(configured) else self._poll_interval(media)

    def _shared_limit(self, name: str, current: int) -> int:
        effective = getattr(self.scheduler, "effective_policy_limit", None)
        if callable(effective):
            return effective(name, current) or current
        return current


def _validate_input(body: Any) -> None:
    if not isinstance(body, dict) or set(body) != {"model", "input"}:
        raise LocalError(
            "invalid_input", "Input must contain only model and input fields"
        )
    if not isinstance(body["model"], str) or not body["model"].strip():
        raise LocalError(
            "invalid_input", "model must be a non-empty string", {"field": "model"}
        )
    if not isinstance(body["input"], dict):
        raise LocalError(
            "invalid_input", "input must be a JSON object", {"field": "input"}
        )
    if "route" in body["input"]:
        raise LocalError(
            "invalid_input", "input.route is reserved", {"field": "input.route"}
        )
    unknown_fields = set(body["input"]) - _V1_INPUT_FIELDS
    if unknown_fields:
        field = sorted(unknown_fields)[0]
        raise LocalError(
            "invalid_input",
            f"Input field is not supported by the v1 API: {field}",
            {"field": f"input.{field}"},
        )
    value = body["input"]
    string_fields = {
        "aspect_ratio",
        "edit_video_url",
        "end_image_url",
        "language",
        "reference_video_url",
        "resolution",
        "start_image_url",
        "voice",
    }
    for field in string_fields:
        if (
            field in value
            and value[field] is not None
            and not isinstance(value[field], str)
        ):
            raise LocalError(
                "invalid_input",
                f"input.{field} must be a string",
                {"field": f"input.{field}"},
            )
    duration = value.get("duration_sec")
    if duration is not None and type(duration) is not int:
        raise LocalError(
            "invalid_input",
            "input.duration_sec must be an integer or null",
            {"field": "input.duration_sec"},
        )
    count = value.get("count")
    if count is not None and (type(count) is not int or count < 1):
        raise LocalError(
            "invalid_input",
            "input.count must be a positive integer",
            {"field": "input.count"},
        )
    if type(duration) is int and duration < 1:
        raise LocalError(
            "invalid_input",
            "input.duration_sec must be a positive integer",
            {"field": "input.duration_sec"},
        )
    references = value.get("reference_image_urls")
    if isinstance(references, str):
        shorthand = references.strip()
        if shorthand.startswith("["):
            try:
                parsed_references = json.loads(shorthand)
            except json.JSONDecodeError as exc:
                raise LocalError(
                    "invalid_input",
                    "input.reference_image_urls contains invalid JSON",
                    {"field": "input.reference_image_urls"},
                ) from exc
            if not isinstance(parsed_references, list):
                raise LocalError(
                    "invalid_input",
                    "input.reference_image_urls JSON shorthand must be an array",
                    {"field": "input.reference_image_urls"},
                )
            references = parsed_references
        elif "," in shorthand:
            references = [part.strip() for part in shorthand.split(",")]
        else:
            references = [shorthand]
        value["reference_image_urls"] = references
    if references is not None and (
        not isinstance(references, list)
        or any(not isinstance(item, str) or not item.strip() for item in references)
    ):
        raise LocalError(
            "invalid_input",
            "input.reference_image_urls must be a URL or an array of non-empty strings",
            {"field": "input.reference_image_urls"},
        )
    for field in ("trim_start_sec", "trim_end_sec"):
        trim = value.get(field)
        if trim is not None and (
            type(trim) not in {int, float} or not math.isfinite(trim) or trim < 0
        ):
            raise LocalError(
                "invalid_input",
                f"input.{field} must be a non-negative number",
                {"field": f"input.{field}"},
            )
    voice_settings = value.get("voice_settings")
    if voice_settings is not None and not isinstance(voice_settings, dict):
        raise LocalError(
            "invalid_input",
            "input.voice_settings must be an object",
            {"field": "input.voice_settings"},
        )
    if isinstance(voice_settings, dict):
        ranges = {
            "stability": (0.0, 1.0),
            "similarity_boost": (0.0, 1.0),
            "style": (0.0, 1.0),
            "speed": (0.7, 1.2),
        }
        for field, setting in voice_settings.items():
            if field == "use_speaker_boost":
                valid = type(setting) is bool or setting is None
            elif field in ranges:
                minimum, maximum = ranges[field]
                valid = (
                    setting is None
                    or type(setting) in {int, float}
                    and math.isfinite(setting)
                    and minimum <= setting <= maximum
                )
            else:
                valid = False
            if not valid:
                raise LocalError(
                    "invalid_input",
                    f"input.voice_settings.{field} is not valid",
                    {"field": f"input.voice_settings.{field}"},
                )
    if "prompt" not in body["input"]:
        raise LocalError(
            "invalid_input",
            "Required input field is missing: prompt",
            {"field": "input.prompt"},
        )
    prompt = body["input"]["prompt"]
    if not isinstance(prompt, str) or not prompt.strip():
        raise LocalError(
            "invalid_input",
            "input.prompt must be a non-empty string",
            {"field": "input.prompt"},
        )
    reference_video = body["input"].get("reference_video_url")
    if reference_video is not None and (
        not isinstance(reference_video, str) or len(reference_video) > 2048
    ):
        raise LocalError(
            "invalid_input",
            "input.reference_video_url must be a string of at most 2048 characters",
            {"field": "input.reference_video_url"},
        )
    try:
        json.dumps(body, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise LocalError(
            "invalid_input", "Input must contain finite JSON values"
        ) from exc


def _digest(value: Any) -> str:
    canonical = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


def _find_model(catalog: dict[str, Any], model_name: str, input_value: dict[str, Any]):
    data = catalog.get("data", catalog)
    if isinstance(data, dict):
        data = data.get("models", [data])
    if not isinstance(data, list):
        return None
    matches = [
        item
        for item in data
        if isinstance(item, dict) and item.get("api_name") == model_name
    ]
    if not matches:
        return None

    resolution = input_value.get("resolution") or "auto"
    selected = [item for item in matches if item.get("resolution") == resolution]
    if len(selected) == 1:
        return selected[0]
    if len(selected) > 1:
        raise LocalError(
            "invalid_api_response",
            "Catalog contains duplicate rows for the selected model resolution",
        )

    if len(matches) == 1:
        item = matches[0]
        supported = item.get("resolutions")
        if "resolution" not in item or (
            isinstance(supported, list) and resolution in supported
        ):
            return item

    raise LocalError(
        "incompatible_model_parameter",
        "Selected resolution is not available for this model",
        {"field": "input.resolution"},
    )


def _validate_model_input(model: dict[str, Any], value: dict[str, Any]):
    media = str(model.get("media_type", model.get("type", ""))).lower()
    if media and media not in {"image", "audio", "video", "text"}:
        raise LocalError(
            "model_unavailable", "Model media type is unsupported", {"field": "model"}
        )
    capabilities = model.get("capabilities")
    capabilities = capabilities if isinstance(capabilities, dict) else {}
    language = value.get("language")
    languages = model.get("languages", capabilities.get("languages"))
    if (
        language is not None
        and isinstance(languages, list)
        and not _language_is_supported(language, languages)
    ):
        raise LocalError(
            "incompatible_model_parameter",
            "Selected language is not available for this model",
            {"field": "input.language"},
        )
    if (
        value.get("reference_video_url") is not None
        and value.get("start_image_url") is not None
    ):
        raise LocalError(
            "incompatible_model_parameter",
            "Reference video cannot be combined with a start image",
            {"field": "input.reference_video_url"},
        )
    if value.get("end_image_url") is not None and value.get("start_image_url") is None:
        raise LocalError(
            "incompatible_model_parameter",
            "End image requires a start image",
            {"field": "input.end_image_url"},
        )
    if value.get("reference_image_urls") and (
        value.get("start_image_url") is not None
        or value.get("end_image_url") is not None
        or value.get("count", 1) > 1
    ):
        raise LocalError(
            "incompatible_model_parameter",
            "Reference images cannot be combined with frame images or multiple outputs",
            {"field": "input.reference_image_urls"},
        )
    if isinstance(capabilities, dict):
        for key in ("suspended", "disabled"):
            if capabilities.get(key) is True:
                raise LocalError(
                    "model_unavailable",
                    "Model is currently unavailable",
                    {"field": "model"},
                )
    schema = model.get("input_schema", capabilities.get("input_schema"))
    if isinstance(schema, dict):
        required = schema.get("required", [])
        if isinstance(required, list):
            missing = [field for field in required if field not in value]
            if missing:
                field = str(missing[0])
                raise LocalError(
                    "invalid_input",
                    f"Required input field is missing: {field}",
                    {"field": f"input.{field}"},
                )
        properties = schema.get("properties", {})
        if isinstance(properties, dict):
            for name, field_schema in properties.items():
                if name not in value or not isinstance(field_schema, dict):
                    continue
                actual = value[name]
                expected = field_schema.get("type")
                valid_types = {
                    "string": lambda item: isinstance(item, str),
                    "integer": lambda item: type(item) is int,
                    "number": lambda item: type(item) in {int, float},
                    "boolean": lambda item: type(item) is bool,
                    "array": lambda item: isinstance(item, list),
                    "object": lambda item: isinstance(item, dict),
                }
                if expected in valid_types and not valid_types[expected](actual):
                    raise LocalError(
                        "invalid_input",
                        f"Input field has the wrong type: {name}",
                        {"field": f"input.{name}"},
                    )
                if "enum" in field_schema and actual not in field_schema["enum"]:
                    raise LocalError(
                        "incompatible_model_parameter",
                        f"Input field is not supported by this model: {name}",
                        {"field": f"input.{name}"},
                    )
                if isinstance(actual, str):
                    if len(actual) < field_schema.get("minLength", 0):
                        raise LocalError(
                            "invalid_input",
                            f"Input field is shorter than allowed: {name}",
                            {"field": f"input.{name}"},
                        )
                    maximum = field_schema.get("maxLength")
                    if type(maximum) is int and len(actual) > maximum:
                        raise LocalError(
                            "incompatible_model_parameter",
                            f"Input field exceeds the model limit: {name}",
                            {"field": f"input.{name}"},
                        )
                if type(actual) in {int, float}:
                    minimum = field_schema.get("minimum")
                    maximum = field_schema.get("maximum")
                    if minimum is not None and actual < minimum:
                        raise LocalError(
                            "invalid_input",
                            f"Input field is below the minimum: {name}",
                            {"field": f"input.{name}"},
                        )
                    if maximum is not None and actual > maximum:
                        raise LocalError(
                            "incompatible_model_parameter",
                            f"Input field exceeds the model limit: {name}",
                            {"field": f"input.{name}"},
                        )
        if schema.get("additionalProperties") is False and isinstance(properties, dict):
            unknown = set(value) - set(properties)
            if unknown:
                field = sorted(unknown)[0]
                raise LocalError(
                    "invalid_input",
                    f"Input field is not supported by this model: {field}",
                    {"field": f"input.{field}"},
                )
    resolution_values = model.get("resolutions", capabilities.get("resolutions"))
    resolution = value.get("resolution")
    if (
        resolution is not None
        and isinstance(resolution_values, list)
        and resolution not in resolution_values
    ):
        raise LocalError(
            "incompatible_model_parameter",
            "Selected resolution is not available for this model",
            {"field": "input.resolution"},
        )
    modes = model.get("modes", capabilities.get("modes"))
    mode = value.get("mode")
    if mode is not None and isinstance(modes, list) and mode not in modes:
        raise LocalError(
            "incompatible_model_parameter",
            "Selected mode is not available for this model",
            {"field": "input.mode"},
        )
    prompt_limit = model.get("prompt_max", capabilities.get("max_prompt_length"))
    prompt = value.get("prompt")
    if (
        type(prompt_limit) is int
        and isinstance(prompt, str)
        and len(prompt) > prompt_limit
    ):
        raise LocalError(
            "incompatible_model_parameter",
            "Prompt exceeds this model's current limit",
            {"field": "input.prompt"},
        )
    ratios = model.get("aspect_ratios")
    ratio = value.get("aspect_ratio")
    if ratio is not None and isinstance(ratios, list) and ratio not in ratios:
        raise LocalError(
            "incompatible_model_parameter",
            "Aspect ratio is not available for this model",
            {"field": "input.aspect_ratio"},
        )
    if ratio is not None and not isinstance(ratio, str):
        raise LocalError(
            "invalid_input",
            "aspect_ratio must be a string",
            {"field": "input.aspect_ratio"},
        )
    duration = value.get("duration_sec", value.get("duration_seconds"))
    duration_min, duration_max = model.get("duration_min"), model.get("duration_max")
    if type(duration) is int:
        if type(duration_min) is int and duration < duration_min:
            raise LocalError(
                "incompatible_model_parameter",
                "Duration is below this model's current limit",
                {"field": "input.duration_sec"},
            )
        if type(duration_max) is int and duration > duration_max:
            raise LocalError(
                "incompatible_model_parameter",
                "Duration exceeds this model's current limit",
                {"field": "input.duration_sec"},
            )
        duration_options = model.get("duration_options")
        if (
            model.get("duration_flexible") is False
            and isinstance(duration_options, list)
            and duration not in duration_options
        ):
            raise LocalError(
                "incompatible_model_parameter",
                "Duration is not one of this model's supported options",
                {"field": "input.duration_sec"},
            )
        end_max = model.get("end_image_duration_max")
        if value.get("end_image_url") and type(end_max) is int and duration > end_max:
            raise LocalError(
                "incompatible_model_parameter",
                "Duration exceeds the end-image limit for this model",
                {"field": "input.duration_sec"},
            )
    count = value.get("count")
    count_max = model.get("count_max")
    if count is not None and (type(count) is not int or count < 1):
        raise LocalError(
            "invalid_input",
            "count must be a positive integer",
            {"field": "input.count"},
        )
    if type(count) is int and type(count_max) is int and count > count_max:
        raise LocalError(
            "incompatible_model_parameter",
            "Count exceeds this model's current limit",
            {"field": "input.count"},
        )
    for field, capability in (
        ("start_image_url", "start_image_supported"),
        ("end_image_url", "end_image_supported"),
    ):
        if value.get(field) and model.get(capability) is False:
            raise LocalError(
                "incompatible_model_parameter",
                f"{field} is not supported by this model",
                {"field": f"input.{field}"},
            )
    if model.get("requires_start_image") is True and not value.get("start_image_url"):
        raise LocalError(
            "incompatible_model_parameter",
            "This model requires a start image",
            {"field": "input.start_image_url"},
        )
    max_references = model.get("ref_images_max")
    references = value.get("reference_image_urls", [])
    if (
        type(max_references) is int
        and isinstance(references, list)
        and len(references) > max_references
    ):
        raise LocalError(
            "incompatible_model_parameter",
            "Too many reference images for this model",
            {"field": "input.reference_image_urls"},
        )
    max_videos = model.get("ref_video_max")
    if (
        value.get("reference_video_url") is not None
        and type(max_videos) is int
        and max_videos < 1
    ):
        raise LocalError(
            "incompatible_model_parameter",
            "Reference video is not supported by this model",
            {"field": "input.reference_video_url"},
        )


def _media_type(snapshot: dict[str, Any]) -> str | None:
    value = snapshot.get("media_type", snapshot.get("type"))
    return value.lower() if isinstance(value, str) else None


def _require_job_snapshot(snapshot: Any, expected_id: str) -> None:
    if not is_job_snapshot(snapshot, expected_id):
        raise LocalError(
            "invalid_api_response",
            "API returned an invalid job state",
            {"job_id": expected_id},
        )


def _language_is_supported(language: str, advertised: list[Any]) -> bool:
    requested_base = language.replace("_", "-").split("-", 1)[0].casefold()
    return any(
        isinstance(candidate, str)
        and candidate.replace("_", "-").split("-", 1)[0].casefold() == requested_base
        for candidate in advertised
    )


def _retry_after_seconds(value: str | None, *, default: float) -> float:
    if not value:
        return default
    try:
        return max(0.0, float(value))
    except ValueError:
        try:
            target = datetime.strptime(value, "%a, %d %b %Y %H:%M:%S GMT").replace(
                tzinfo=UTC
            )
            return max(0.0, (target - datetime.now(UTC)).total_seconds())
        except ValueError:
            return default


def _rfc3339(value: float) -> str:
    return datetime.fromtimestamp(value, UTC).isoformat().replace("+00:00", "Z")


def _error_dict(exc: Exception) -> dict[str, Any]:
    return (
        exc.as_dict()
        if isinstance(exc, LocalError)
        else exc.as_dict()
        if isinstance(exc, APIError)
        else {
            "code": "refresh_failed",
            "message": "Could not refresh current account and model data",
        }
    )


def _positive_int(value, default):
    return value if type(value) is int and value > 0 else default


def _reconciliation_required(key: str) -> dict[str, Any]:
    return {
        "outcome": "reconciliation_required",
        "idempotency_key": key,
        "error": {
            "code": "reconciliation_required",
            "message": "Ambiguous submission is outside the idempotency window",
        },
    }


def _queue_barrier_deferred(key: str, barrier: dict[str, Any]) -> dict[str, Any]:
    return {
        "outcome": "deferred",
        "idempotency_key": key,
        "condition": "capacity_available",
        "not_before": _rfc3339(barrier["not_before"]),
        "_diagnostic": _defer_diagnostic(
            "queue_capacity", "capacity_available", barrier["not_before"]
        ),
        "error": {
            "code": "queue_full",
            "message": "Queue capacity must be confirmed before another submission",
        },
    }


def _defer_diagnostic(reason: str, condition: str, resume_at: float) -> dict[str, Any]:
    return {
        "source": "upstream",
        "reason": reason,
        "resume_condition": condition,
        "resume_at": _rfc3339(resume_at),
        "delay_sec": max(0.0, resume_at - time.time()),
    }


def _require_job_id(job_id: str) -> None:
    if (
        not isinstance(job_id, str)
        or not job_id
        or len(job_id) > 256
        or any(ord(char) < 32 or ord(char) == 127 for char in job_id)
    ):
        raise LocalError("invalid_job_id", "Job ID is invalid")


def _account_limits(account_data: dict[str, Any]) -> dict[str, Any]:
    """Normalize documented nested limits while retaining flat response support."""
    nested = account_data.get("limits")
    if isinstance(nested, dict):
        return {**account_data, **nested}
    return account_data


def _has_usable_account_limits(limits: dict[str, Any]) -> bool:
    capacity_fields = (
        "queue_cap",
        "key_in_flight_cap",
        "recommended_max_in_flight",
        "wallet_concurrency",
    )
    if any(
        type(limits.get(name)) is int and limits[name] > 0 for name in capacity_fields
    ):
        return True
    family = limits.get("concurrency_per_family")
    return isinstance(family, dict) and any(
        type(value) is int and value > 0 for value in family.values()
    )
