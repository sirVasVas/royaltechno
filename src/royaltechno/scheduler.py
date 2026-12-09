"""Cross-process HTTP admission, polling intervals, and retry timing."""

from __future__ import annotations

import fcntl
import json
import os
import random
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

from .api_v1 import APIError, RoyalTechnoAPI, is_job_snapshot
from .policy import Policy
from .state import (
    StateDeadlineExpired,
    StateError,
    StateStore,
    elapsed_clock_id,
    key_fingerprint,
)


class WaitDeadline(Exception):
    pass


class PollNotDue(Exception):
    def __init__(self, delay: float, snapshot: dict[str, Any] | None):
        super().__init__("Job polling interval has not elapsed")
        self.delay = delay
        self.snapshot = snapshot


class DispatchWindowExpired(Exception):
    """The request cannot fit its required timeout before dispatch expiry."""


class QueueCapacityBlocked(Exception):
    def __init__(self, barrier: dict[str, Any]):
        super().__init__("Queue capacity must be confirmed before submission")
        self.barrier = barrier


class Scheduler:
    """One fair dispatch queue and shared admission policy per local state."""

    persists_poll_result = True
    supports_dispatch_hook = True

    def __init__(
        self,
        api: RoyalTechnoAPI,
        state: StateStore,
        policy: Policy,
        api_key: str,
        recorder=None,
    ):
        self.api = api
        self.recorder = recorder
        self._diagnostic_wait_reason: str | None = None
        self.state = state
        self.policy = policy
        self.key_hash = key_fingerprint(api_key)
        directory = state.path.parent
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.lock_path = directory / "dispatch.lock"
        self.registration_id = str(uuid.uuid4())
        context = state.get_key_context(self.key_hash) or {}
        self.account_scope = str(
            context.get("account_identity") or f"unknown:{self.key_hash}"
        )
        self.state.register_policy(
            self.registration_id,
            os.getpid(),
            self.key_hash,
            self.account_scope,
            self._policy_values(),
            time.time(),
        )

    def _policy_values(self) -> dict[str, Any]:
        names = (
            "key_rps",
            "key_burst",
            "ip_rps",
            "ip_burst",
            "max_active_per_key",
            "max_active_per_account",
            "max_active_per_family",
            "image_sec",
            "audio_sec",
            "video_sec",
            "chain_sec",
            "timeout_sec",
            "max_attempts",
            "backoff_base_sec",
            "backoff_max_sec",
            "jitter_pct",
        )
        return {name: getattr(self.policy, name) for name in names}

    def close(self) -> None:
        self.state.unregister_policy(self.registration_id)

    def set_account_scope(self, account_scope: str) -> None:
        self.account_scope = account_scope
        self.state.update_policy_scope(self.registration_id, account_scope)

    def effective_policy_limit(self, name: str, current: int | None) -> int | None:
        candidates = [current] if current is not None else []
        for values in self.state.active_policy_values(self.key_hash):
            if (
                name == "max_active_per_key"
                and values.get("_key_fingerprint") != self.key_hash
            ):
                continue
            value = values.get(name)
            if type(value) is int and value > 0:
                candidates.append(value)
        return min(candidates) if candidates else None

    def poll_interval(self, media: str | None) -> float:
        names = (
            (f"{media}_sec",)
            if media in {"image", "audio", "video", "chain"}
            else ("image_sec", "audio_sec", "video_sec", "chain_sec")
        )
        values = [float(getattr(self.policy, name)) for name in names]
        values.extend(
            float(policy[name])
            for policy in self.state.active_policy_values(None)
            for name in names
            if name in policy
        )
        return max(values)

    @contextmanager
    def dispatch_lock(
        self,
        deadline: float | None = None,
        *,
        expired_error: type[Exception] = WaitDeadline,
    ) -> Iterator[None]:
        fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        acquired = False
        try:
            while not acquired:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    acquired = True
                except BlockingIOError:
                    if deadline is not None and time.monotonic() >= deadline:
                        raise expired_error
                    time.sleep(
                        min(
                            0.05,
                            max(0.0, deadline - time.monotonic())
                            if deadline is not None
                            else 0.05,
                        )
                    )
            yield
        finally:
            if acquired:
                fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def _recover_dead_processes(self) -> None:
        for pid in self.state.process_ids():
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                self.state.remove_process(pid)
            except PermissionError:
                continue

    def request(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        headers: dict[str, str] | None = None,
        deadline: float | None = None,
        poll_media: str | None = None,
        minimum_budget: float = 0,
        on_dispatch: Callable[[], None] | None = None,
        dispatch_guard: Callable[[], None] | None = None,
        on_queue_full: Callable[[APIError], None] | None = None,
    ):
        attempts = 0
        if self.recorder is not None:
            self.recorder.context.request_sequence += 1
            request_sequence = self.recorder.context.request_sequence
            self.recorder.context.attempt = 0
        else:
            request_sequence = None
        max_attempts = max(1, self.policy.max_attempts)
        while True:
            try:
                result = self._request_once(
                    method,
                    path,
                    json_body=json_body,
                    headers=headers,
                    deadline=deadline,
                    poll_media=poll_media,
                    minimum_budget=minimum_budget,
                    on_dispatch=on_dispatch,
                    dispatch_guard=dispatch_guard,
                    on_queue_full=on_queue_full,
                    wait_for_poll_due=attempts > 0,
                )
                if self.recorder is not None:
                    self.recorder.emit(
                        "request_result",
                        "dispatch",
                        "data",
                        details={"source": "upstream"},
                        request_sequence=request_sequence,
                        attempt=attempts + 1,
                    )
                return result
            except APIError as exc:
                code = str(exc.details.get("code", ""))
                retryable = method.upper() == "GET" and (
                    exc.status_code == 429
                    and code == "too_many_requests"
                    or exc.status_code == 503
                    and code in {"server_busy", "storage_unavailable"}
                )
                if (
                    not retryable
                    or exc.status_code not in self.policy.statuses
                    or attempts + 1 >= max_attempts
                ):
                    if self.recorder is not None:
                        self.recorder.emit(
                            "request_result",
                            "dispatch",
                            "error",
                            level="error",
                            details={
                                "source": "upstream",
                                "code": exc.details.get("code"),
                                "http_status": exc.status_code,
                                "retry_decision": "stop",
                            },
                            request_sequence=request_sequence,
                            attempt=attempts + 1,
                        )
                    raise
                attempts += 1
                if self.recorder is not None:
                    self.recorder.emit(
                        "retry_scheduled",
                        "dispatch",
                        "deferred",
                        level="warning",
                        details={
                            "source": "upstream",
                            "code": exc.details.get("code"),
                            "retry_decision": "retry",
                        },
                        request_sequence=request_sequence,
                        attempt=attempts,
                    )

    def _request_once(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        headers: dict[str, str] | None = None,
        deadline: float | None = None,
        poll_media: str | None = None,
        minimum_budget: float = 0,
        on_dispatch: Callable[[], None] | None = None,
        dispatch_guard: Callable[[], None] | None = None,
        on_queue_full: Callable[[APIError], None] | None = None,
        wait_for_poll_due: bool = False,
    ):
        if minimum_budget < 0:
            raise ValueError("minimum_budget must be non-negative")
        if (
            deadline is not None
            and minimum_budget > 0
            and time.monotonic() + minimum_budget > deadline
        ):
            raise DispatchWindowExpired
        latest_start = (
            deadline - minimum_budget
            if deadline is not None and minimum_budget > 0
            else deadline
        )
        expired_error = DispatchWindowExpired if minimum_budget > 0 else WaitDeadline

        def enqueue_ticket():
            try:
                return self.state.enqueue_dispatch(
                    os.getpid(),
                    self.key_hash,
                    f"{method.upper()} {path}",
                    self.account_scope,
                    path,
                    time.time(),
                    deadline=latest_start,
                )
            except StateDeadlineExpired as exc:
                raise expired_error from exc

        ticket = enqueue_ticket()
        response = None
        try:
            while True:
                wait = 0.02
                yield_ticket = False
                with self.dispatch_lock(latest_start, expired_error=expired_error):
                    self._recover_dead_processes()
                    if deadline is not None and time.monotonic() >= deadline:
                        raise expired_error
                    if (
                        minimum_budget > 0
                        and deadline is not None
                        and deadline - time.monotonic() < minimum_budget
                    ):
                        raise DispatchWindowExpired
                    if self.state.dispatch_is_next(ticket):
                        wait = 0.0
                        if dispatch_guard is not None:
                            dispatch_guard()
                        if poll_media is not None and method.upper() == "GET":
                            job_id = path.rsplit("/", 1)[-1]
                            cached = self.state.find_job(job_id, self.key_hash)
                            schedule = self.state.get_poll_schedule(job_id)
                            if schedule:
                                current_boot = elapsed_clock_id()
                                current_mono = time.monotonic()
                                interval = self.poll_interval(poll_media)
                                if (
                                    current_boot is not None
                                    and schedule.get("clock_boot_id") == current_boot
                                    and schedule.get("last_sent_monotonic") is not None
                                    and schedule.get("next_allowed_monotonic")
                                    is not None
                                ):
                                    next_allowed = max(
                                        float(schedule["next_allowed_monotonic"]),
                                        float(schedule["last_sent_monotonic"])
                                        + interval,
                                    )
                                    due_in = next_allowed - current_mono
                                else:
                                    # A prior boot's monotonic clock is unrelated to
                                    # this one. Wait a full interval after restart.
                                    wait_interval = max(
                                        interval,
                                        float(schedule.get("interval_sec") or 0),
                                    )
                                    self.state.rebase_poll_schedule(
                                        job_id, wait_interval, deadline=deadline
                                    )
                                    due_in = wait_interval
                            elif cached:
                                due_in = self.poll_interval(poll_media)
                                self.state.rebase_poll_schedule(
                                    job_id, due_in, deadline=deadline
                                )
                            else:
                                due_in = 0
                            if due_in > 0:
                                self._record_wait(
                                    "poll_interval",
                                    due_in,
                                    limit_name="poll_interval_sec",
                                    limit_value=self.poll_interval(poll_media),
                                )
                                if not wait_for_poll_due:
                                    snapshot = (
                                        cached["snapshot"]
                                        if cached
                                        and cached["key_fingerprint"] == self.key_hash
                                        else None
                                    )
                                    raise PollNotDue(due_in, snapshot)
                                wait = due_in
                        if wait <= 0:
                            wait = self._rate_wait(
                                path, deadline=latest_start, expired_error=expired_error
                            )
                        if wait <= 0:
                            if deadline is not None and time.monotonic() >= deadline:
                                raise expired_error
                            budget = self.policy.timeout_sec
                            if deadline is not None:
                                remaining = deadline - time.monotonic()
                                if remaining <= 0:
                                    raise expired_error
                                budget = min(budget, remaining)
                            if budget < minimum_budget:
                                raise DispatchWindowExpired
                            old_timeout = self.api._client.timeout
                            self.api._client.timeout = budget
                            try:
                                if poll_media is not None and method.upper() == "GET":
                                    try:
                                        self.state.record_poll_send(
                                            path.rsplit("/", 1)[-1],
                                            self.key_hash,
                                            poll_media,
                                            time.time(),
                                            self.poll_interval(poll_media),
                                            deadline=latest_start,
                                        )
                                    except StateDeadlineExpired as exc:
                                        raise expired_error from exc
                                if on_dispatch is not None:
                                    on_dispatch()
                                if self.recorder is not None:
                                    if self._diagnostic_wait_reason:
                                        self.recorder.emit(
                                            "resumed",
                                            "dispatch",
                                            "started",
                                            details={
                                                "source": "local",
                                                "reason": self._diagnostic_wait_reason,
                                            },
                                            request_sequence=self.recorder.context.request_sequence,
                                        )
                                        self._diagnostic_wait_reason = None
                                    self.recorder.emit(
                                        "dispatch_attempt",
                                        "dispatch",
                                        "started",
                                        details={"source": "upstream"},
                                        request_sequence=self.recorder.context.request_sequence,
                                        attempt=self.recorder.context.attempt + 1,
                                    )
                                    self.recorder.context.attempt += 1
                                if (
                                    minimum_budget > 0
                                    and deadline is not None
                                    and deadline - time.monotonic() < minimum_budget
                                ):
                                    raise DispatchWindowExpired
                                request_args = {
                                    "json_body": json_body,
                                    "headers": headers,
                                }
                                if deadline is not None:
                                    request_args["deadline"] = deadline
                                response = self.api.request(
                                    method, path, **request_args
                                )
                                if (
                                    deadline is not None
                                    and minimum_budget == 0
                                    and time.monotonic() >= deadline
                                ):
                                    raise expired_error
                                self._clear_backoff(path)
                            except APIError as exc:
                                if (
                                    method.upper() == "POST"
                                    and path == "/jobs"
                                    and exc.details.get("code") == "queue_full"
                                    and on_queue_full is not None
                                ):
                                    on_queue_full(exc)
                                self._record_backoff(exc, path)
                                raise
                            finally:
                                self.api._client.timeout = old_timeout
                            if poll_media is not None and method.upper() == "GET":
                                try:
                                    self._persist_poll(
                                        path,
                                        response,
                                        poll_media,
                                        (headers or {}).get("If-None-Match"),
                                        deadline=deadline,
                                    )
                                except StateDeadlineExpired as exc:
                                    raise expired_error from exc
                            return response
                        if (
                            latest_start is not None
                            and time.monotonic() + wait >= latest_start
                        ):
                            raise expired_error
                        yield_ticket = wait > 0
                if yield_ticket:
                    try:
                        self.state.remove_dispatch(ticket, deadline=latest_start)
                    except StateDeadlineExpired as exc:
                        raise expired_error from exc
                    ticket = None
                    time.sleep(wait)
                    if deadline is not None and time.monotonic() >= deadline:
                        raise expired_error
                    ticket = enqueue_ticket()
                else:
                    time.sleep(min(wait, 0.05))
        finally:
            if ticket is not None:
                active_error = sys.exc_info()[1]
                try:
                    self.state.remove_dispatch(ticket, deadline=latest_start)
                except StateError:
                    try:
                        self.state.remove_dispatch(ticket, busy_timeout_ms=0)
                    except StateError as cleanup_error:
                        if response is None and isinstance(active_error, APIError):
                            raise cleanup_error
                        if response is None and active_error is None:
                            raise cleanup_error

    def _persist_poll(
        self,
        path: str,
        response,
        media_type: str,
        requested_etag: str | None,
        *,
        deadline: float | None = None,
    ) -> None:
        status, snapshot, response_headers = response
        job_id = path.rsplit("/", 1)[-1]
        observed_at = time.time()
        if status == 304:
            self.state.record_not_modified(
                job_id,
                self.key_hash,
                response_headers.get("ETag") or requested_etag,
                observed_at,
                deadline=deadline,
            )
        elif is_job_snapshot(snapshot, job_id):
            actual_media = snapshot.get("media_type", snapshot.get("type"))
            if isinstance(actual_media, str) and actual_media.lower() in {
                "image",
                "audio",
                "video",
                "chain",
            }:
                stored_media = actual_media.lower()
            else:
                stored_media = media_type if media_type != "unknown" else None
            self.state.save_job(
                job_id,
                self.key_hash,
                snapshot,
                response_headers.get("ETag"),
                stored_media,
                observed_at,
                deadline=deadline,
            )

    def _rate_wait(
        self,
        path: str,
        *,
        deadline: float | None = None,
        expired_error: type[Exception] = WaitDeadline,
    ) -> float:
        scoped = self._get("retry_pauses", {})
        shared_wait = max(
            self._clocked_pause_wait(
                "retry_pauses",
                f"key:{self.key_hash}",
                scoped.get(f"key:{self.key_hash}", 0),
            ),
            self._clocked_pause_wait(
                "retry_pauses", "ip:shared", scoped.get("ip:shared", 0)
            ),
        )
        if shared_wait:
            self._record_wait(
                "rate_limit",
                shared_wait,
                limit_name="requests_per_sec",
                limit_value=min(self.policy.key_rps, self.policy.ip_rps),
            )
            return shared_wait
        endpoint_key = f"{self.key_hash}:{path}"
        pause = self._get("endpoint_pauses", {}).get(endpoint_key, 0)
        pause_wait = self._clocked_pause_wait("endpoint_pauses", endpoint_key, pause)
        if pause_wait:
            self._record_wait(
                "rate_limit",
                pause_wait,
                limit_name="requests_per_sec",
                limit_value=min(self.policy.key_rps, self.policy.ip_rps),
            )
            return pause_wait
        backoff_key = f"{self.key_hash}:{path}"
        backoff_deadlines = self._get("backoff_deadlines", {})
        backoff_wait = self._clocked_pause_wait(
            "backoff_deadlines",
            backoff_key,
            backoff_deadlines.get(backoff_key, self.backoff_until(path)),
        )
        if backoff_wait:
            self._record_wait("retry_backoff", backoff_wait)
            return backoff_wait
        # Retire the wall-clock compatibility record too. Otherwise the next
        # token-budget check can mistake it for an unanchored legacy pause.
        self._retire_backoff_deadline(path)
        context = self.state.get_key_context(self.key_hash) or {}
        live = context.get("limits") or {}
        key_rate = min(
            self.policy.key_rps,
            _valid_rate(live.get("requests_per_sec"), self.policy.key_rps),
        )
        ip_rate = min(
            self.policy.ip_rps,
            _valid_rate(live.get("ip_requests_per_sec"), self.policy.ip_rps),
        )
        try:
            rate_wait = self.state.consume_rate_tokens(
                self.key_hash,
                time.time(),
                key_rate=key_rate,
                key_burst=min(
                    self.policy.key_burst,
                    _valid_rate(live.get("burst"), self.policy.key_burst),
                ),
                ip_rate=ip_rate,
                ip_burst=min(
                    self.policy.ip_burst,
                    _valid_rate(live.get("ip_burst"), self.policy.ip_burst),
                ),
                deadline=deadline,
            )
        except StateDeadlineExpired as exc:
            raise expired_error from exc
        if rate_wait:
            self._record_wait(
                "rate_limit",
                rate_wait,
                limit_name="requests_per_sec",
                limit_value=min(key_rate, ip_rate),
            )
        return rate_wait

    def _record_wait(
        self,
        reason: str,
        delay: float,
        *,
        limit_name: str | None = None,
        limit_value: float | None = None,
    ) -> None:
        if not self.recorder or delay <= 0 or self._diagnostic_wait_reason == reason:
            return
        self._diagnostic_wait_reason = reason
        resume_condition = {
            "rate_limit": "rate_limit_elapsed",
            "poll_interval": "poll_interval_elapsed",
            "retry_backoff": "retry_deadline",
        }[reason]
        self.recorder.emit(
            "deferred",
            "dispatch" if reason != "poll_interval" else "poll",
            "deferred",
            details={
                "source": "local",
                "reason": reason,
                "delay_sec": delay,
                "resume_condition": resume_condition,
                "limit_name": limit_name,
                "limit_value": limit_value,
            },
            request_sequence=self.recorder.context.request_sequence,
        )

    def _record_backoff(self, error: APIError, path: str) -> None:
        code = str(error.details.get("code", ""))
        status = error.status_code
        if status == 429 and code == "too_many_failed_requests":
            key = f"{self.key_hash}:{path}"
            delay = _retry_after_seconds(error.retry_after)
            self._store_clocked_pause("endpoint_pauses", key, max(120.0, delay))
            return
        if status == 429 and code == "too_many_requests":
            retry_after = _retry_after_seconds(error.retry_after)
            delay = 0.0
            if status in self.policy.statuses:
                previous = self._get("backoff", {}).get(f"{self.key_hash}:{path}", {})
                attempt = int(previous.get("attempt", 0)) + 1
                if attempt == 1 and error.retry_after is not None:
                    delay = retry_after
                else:
                    base = min(
                        self.policy.backoff_max_sec,
                        self.policy.backoff_base_sec * (2 ** (attempt - 1)),
                    )
                    jitter = base * self.policy.jitter_pct / 100
                    delay = random.uniform(base - jitter, base + jitter)
                state = self._get("backoff", {})
                state[f"{self.key_hash}:{path}"] = {
                    "attempt": attempt,
                    "not_before": time.time() + max(delay, retry_after),
                }
                self._put("backoff", state)
                self._store_clocked_pause(
                    "backoff_deadlines",
                    f"{self.key_hash}:{path}",
                    max(delay, retry_after),
                )
            pause_delay = max(delay, retry_after)
            for scope in _rate_limit_scopes(error.details):
                pause_key = f"key:{self.key_hash}" if scope == "key" else "ip:shared"
                self._store_clocked_pause("retry_pauses", pause_key, pause_delay)
            return
        is_retryable_503 = status == 503 and code in {
            "server_busy",
            "storage_unavailable",
        }
        retry_after = _retry_after_seconds(error.retry_after)
        if is_retryable_503 and status not in self.policy.statuses:
            if retry_after:
                self._store_clocked_pause(
                    "retry_pauses", f"key:{self.key_hash}", retry_after
                )
            return
        if status not in self.policy.statuses or code in {
            "queue_full",
            "model_unavailable",
        }:
            return
        state = self._get("backoff", {})
        key = f"{self.key_hash}:{path}"
        attempt = int(state.get(key, {}).get("attempt", 0)) + 1
        base = min(
            self.policy.backoff_max_sec,
            self.policy.backoff_base_sec * (2 ** (attempt - 1)),
        )
        jitter = base * self.policy.jitter_pct / 100
        delay = random.uniform(base - jitter, base + jitter)
        not_before = time.time() + max(delay, retry_after)
        state[key] = {"attempt": attempt, "not_before": not_before}
        self._put("backoff", state)
        self._store_clocked_pause("backoff_deadlines", key, max(delay, retry_after))
        if is_retryable_503:
            self._store_clocked_pause(
                "retry_pauses", f"key:{self.key_hash}", max(delay, retry_after)
            )

    def backoff_until(self, path: str) -> float:
        value = self._get("backoff", {}).get(f"{self.key_hash}:{path}", {})
        return float(value.get("not_before", 0))

    def _clear_backoff(self, path: str) -> None:
        state = self._get("backoff", {})
        key = f"{self.key_hash}:{path}"
        if key in state:
            del state[key]
            self._put("backoff", state)
        deadlines = self._get("backoff_deadlines", {})
        if key in deadlines:
            del deadlines[key]
            self._put("backoff_deadlines", deadlines)
        clocks = self._get("pause_clocks", {})
        if clocks.pop(f"backoff_deadlines:{key}", None) is not None:
            self._put("pause_clocks", clocks)

    def _retire_backoff_deadline(self, path: str) -> None:
        """Clear only the expired deadline while retaining exponential attempt."""
        key = f"{self.key_hash}:{path}"
        state = self._get("backoff", {})
        record = state.get(key)
        if record and "not_before" in record:
            record.pop("not_before", None)
            state[key] = record
            self._put("backoff", state)
        deadlines = self._get("backoff_deadlines", {})
        if key in deadlines:
            del deadlines[key]
            self._put("backoff_deadlines", deadlines)
        clocks = self._get("pause_clocks", {})
        if clocks.pop(f"backoff_deadlines:{key}", None) is not None:
            self._put("pause_clocks", clocks)

    def _get(self, key: str, default):
        try:
            with self.state.connect() as db:
                row = db.execute(
                    "SELECT value_json FROM kv WHERE key=?", (key,)
                ).fetchone()
            return json.loads(row[0]) if row else default
        except Exception:
            return default

    def _clocked_pause_wait(self, group: str, key: str, wall_until: float) -> float:
        clocks = self._get("pause_clocks", {})
        entry = clocks.get(f"{group}:{key}")
        now_mono = time.monotonic()
        current_boot = elapsed_clock_id()
        if (
            entry
            and current_boot is not None
            and entry.get("boot_id") == current_boot
            and isinstance(entry.get("deadline_monotonic"), (int, float))
        ):
            remaining = max(0.0, float(entry["deadline_monotonic"]) - now_mono)
            if remaining == 0:
                self.state.retire_clocked_pause(
                    group,
                    key,
                    wall_until,
                    current_boot,
                    float(entry["deadline_monotonic"]),
                )
            return remaining
        if entry:
            # Reboot or unknown boot identity: restart the full recorded delay.
            remaining = max(0.0, float(entry.get("duration_sec", 0)))
        else:
            # Legacy pause records have no elapsed-time anchor. Preserve a
            # conservative floor rather than trusting a possibly jumped clock.
            remaining = (
                max(120.0, float(wall_until) - time.time()) if wall_until else 0.0
            )
        if remaining:
            clocks[f"{group}:{key}"] = {
                "boot_id": current_boot,
                "deadline_monotonic": now_mono + remaining,
                "duration_sec": remaining,
            }
            self._put("pause_clocks", clocks)
        elif entry:
            self.state.retire_clocked_pause(
                group,
                key,
                wall_until,
                str(entry.get("boot_id") or current_boot),
                float(entry.get("deadline_monotonic") or now_mono),
            )
        return remaining

    def _store_clocked_pause(self, group: str, key: str, duration: float) -> None:
        now_wall = time.time()
        now_mono = time.monotonic()
        current_boot = elapsed_clock_id()
        clocks = self._get("pause_clocks", {})
        clock_key = f"{group}:{key}"
        previous = clocks.get(clock_key, {})
        previous_remaining = 0.0
        if (
            previous.get("boot_id") == current_boot
            and previous.get("deadline_monotonic") is not None
        ):
            previous_remaining = max(
                0.0, float(previous["deadline_monotonic"]) - now_mono
            )
        delay = max(duration, previous_remaining)
        clocks[clock_key] = {
            "boot_id": current_boot,
            "deadline_monotonic": now_mono + delay,
            "duration_sec": delay,
        }
        pauses = self._get(group, {})
        pauses[key] = max(float(pauses.get(key, 0)), now_wall + delay)
        self._put(group, pauses)
        self._put("pause_clocks", clocks)

    def _put(self, key: str, value) -> None:
        with self.state.transaction() as db:
            db.execute(
                """INSERT INTO kv(key,value_json) VALUES(?,?)
                ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json""",
                (key, json.dumps(value, separators=(",", ":"))),
            )


def new_idempotency_key() -> str:
    return str(uuid.uuid4())


def _retry_after_seconds(value: str | None) -> float:
    if not value:
        return 0.0
    try:
        return max(0.0, float(value))
    except ValueError:
        try:
            target = parsedate_to_datetime(value)
            if target.tzinfo is None:
                target = target.replace(tzinfo=UTC)
            return max(0.0, (target - datetime.now(UTC)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return 0.0


def _rate_limit_scopes(details: dict[str, Any]) -> tuple[str, ...]:
    data = details.get("data")
    candidates = (
        details.get("scope"),
        details.get("limit_scope"),
        details.get("source"),
        data.get("scope") if isinstance(data, dict) else None,
        data.get("limit_scope") if isinstance(data, dict) else None,
        data.get("source") if isinstance(data, dict) else None,
    )
    for candidate in candidates:
        if not isinstance(candidate, str):
            continue
        normalized = candidate.strip().lower().replace("-", "_")
        if normalized in {"key", "api_key", "key_scope"}:
            return ("key",)
        if normalized in {"ip", "ip_address", "ip_scope"}:
            return ("ip",)
    # Generic too_many_requests errors do not identify their limiter.
    return ("key", "ip")


def _valid_rate(value, default: int) -> int:
    return value if type(value) is int and value > 0 else default
