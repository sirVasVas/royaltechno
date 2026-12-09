"""Best-effort, privacy-filtered operation diagnostics."""

from __future__ import annotations

import json
import math
import re
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from .history import HistoryStore, now_us

OPERATIONS = {
    "submit",
    "status",
    "wait",
    "cancel",
    "reconcile",
    "models",
    "account",
    "unknown",
}
LEVELS = {"info", "warning", "error"}
EVENTS = {
    "operation_started",
    "validation_result",
    "submission_bound",
    "dispatch_attempt",
    "request_result",
    "deferred",
    "resumed",
    "retry_scheduled",
    "job_observed",
    "operation_finished",
}
STAGES = {
    "arguments",
    "configuration",
    "input",
    "admission",
    "dispatch",
    "poll",
    "cancel",
    "reconcile",
    "state",
    "complete",
}
OUTCOMES = {
    "data",
    "started",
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
}
SAFE_CODES = {
    "invalid_arguments",
    "invalid_input",
    "missing_api_key",
    "invalid_idempotency_key",
    "idempotency_key_context_mismatch",
    "idempotency_key_request_mismatch",
    "account_unavailable",
    "capacity_unavailable",
    "queue_full",
    "too_many_requests",
    "server_busy",
    "storage_unavailable",
    "http_timeout",
    "ambiguous_submission",
    "job_not_found",
    "invalid_job_state",
    "unknown",
}
_SAFE_FIELDS = {
    "source",
    "code",
    "message",
    "http_status",
    "retry_decision",
    "delay_sec",
    "resume_at",
    "resume_condition",
    "limit_name",
    "limit_value",
    "observed_value",
    "duration_ms",
    "history_incomplete",
    "logging_failure_code",
    "reason",
    "condition",
    "attempt",
    "observation",
}
_SAFE_CONDITIONS = {
    "capacity_available",
    "model_available",
    "rate_limit_elapsed",
    "poll_interval_elapsed",
    "retry_deadline",
    "current_data",
}
_SAFE_REASONS = {
    "queue_capacity",
    "rate_limit",
    "poll_interval",
    "retry_backoff",
    "model_unavailable",
    "unknown",
}
_SAFE_LIMITS = {
    "requests_per_sec",
    "request_burst",
    "queue_cap",
    "in_flight_cap",
    "poll_interval_sec",
    "retry_attempts",
}
_SAFE_RETRY = {"retry", "stop", "wait", "unknown"}
_SAFE_OBSERVATIONS = {"cached", "not_modified", "fresh", "unchanged"}
_SAFE_LOGGING_CODES = {"write_failed", "cleanup_failed", "sanitization_failed"}
_SAFE_MESSAGES = {
    "operation started",
    "operation completed",
    "input accepted",
    "input rejected",
    "request dispatched",
    "request completed",
    "job state observed",
    "operation deferred",
    "operation failed",
    "operation timed out",
    "history storage unavailable",
}


def sanitize_details(details: dict[str, Any] | None) -> dict[str, Any]:
    result: dict[str, Any] = {}
    if not isinstance(details, dict):
        return result
    for key, value in details.items():
        if (
            key in _SAFE_FIELDS
            and isinstance(value, str)
            and len(value.encode("utf-8")) > 8192
        ):
            return {
                "history_incomplete": True,
                "logging_failure_code": "sanitization_failed",
            }
    for key, value in details.items():
        if key not in _SAFE_FIELDS:
            continue
        if key == "message":
            if isinstance(value, str) and value in _SAFE_MESSAGES:
                result[key] = value
            continue
        if key == "code":
            result[key] = (
                value if isinstance(value, str) and value in SAFE_CODES else "unknown"
            )
            continue
        if (
            key == "source"
            and value is not None
            and (
                not isinstance(value, str)
                or value not in {"local", "upstream", "transport"}
            )
        ):
            continue
        if key in {"condition", "resume_condition"}:
            result[key] = (
                value
                if value is None
                or (isinstance(value, str) and value in _SAFE_CONDITIONS)
                else "unknown"
            )
            continue
        if key == "reason":
            result[key] = (
                value
                if value is None or (isinstance(value, str) and value in _SAFE_REASONS)
                else "unknown"
            )
            continue
        if key == "limit_name":
            if isinstance(value, str) and value in _SAFE_LIMITS:
                result[key] = value
            continue
        if key == "retry_decision":
            result[key] = (
                value if isinstance(value, str) and value in _SAFE_RETRY else "unknown"
            )
            continue
        if key == "observation":
            result[key] = (
                value
                if isinstance(value, str) and value in _SAFE_OBSERVATIONS
                else "unknown"
            )
            continue
        if key == "logging_failure_code":
            if value is None or (
                isinstance(value, str) and value in _SAFE_LOGGING_CODES
            ):
                result[key] = value
            continue
        if key == "resume_at":
            if value is None or (
                isinstance(value, str)
                and re.fullmatch(
                    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z", value
                )
            ):
                result[key] = value
            continue
        if key == "http_status":
            if type(value) is int and 100 <= value <= 599:
                result[key] = value
            continue
        if key in {
            "delay_sec",
            "limit_value",
            "observed_value",
            "duration_ms",
            "attempt",
        }:
            if value is None:
                result[key] = None
                continue
            if key == "attempt":
                if type(value) is int and value >= 1:
                    result[key] = value
                continue
            if type(value) is int and value >= (1 if key == "attempt" else 0):
                result[key] = value
            elif isinstance(value, float) and math.isfinite(value) and value >= 0:
                result[key] = value
            continue
        if key in {"history_incomplete"} and type(value) is not bool:
            continue
        if value is None or isinstance(value, (str, bool, int)):
            result[key] = value
        elif isinstance(value, float) and math.isfinite(value):
            result[key] = value
    try:
        encoded = json.dumps(result, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError):
        return {}
    if len(encoded.encode()) > 8192:
        return {
            "history_incomplete": True,
            "logging_failure_code": "sanitization_failed",
        }
    return result


@dataclass
class OperationContext:
    operation: str
    operation_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    scope_hash: str | None = None
    idempotency_key: str | None = None
    job_id: str | None = None
    request_sequence: int = 0
    attempt: int = 0
    operation_sequence: int = 0
    started_monotonic: float = field(default_factory=time.monotonic)
    history_incomplete: bool = False
    logging_failure_code: str | None = None
    finished: bool = False
    _warnings: list[dict[str, str]] = field(default_factory=list)
    _warning_keys: set[str] = field(default_factory=set)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def warning(self, code: str) -> None:
        code = (
            code
            if code
            in {
                "history_write_failed",
                "history_cleanup_failed",
                "history_sanitization_failed",
            }
            else "history_write_failed"
        )
        with self._lock:
            self.history_incomplete = True
            self.logging_failure_code = {
                "history_write_failed": "write_failed",
                "history_cleanup_failed": "cleanup_failed",
                "history_sanitization_failed": "sanitization_failed",
            }[code]
            if code not in self._warning_keys and len(self._warnings) < 4:
                self._warning_keys.add(code)
                message = "History storage unavailable"
                self._warnings.append({"code": code, "message": message})

    def diagnostics(self) -> dict[str, Any] | None:
        with self._lock:
            return (
                {
                    "history_incomplete": self.history_incomplete,
                    "warnings": list(self._warnings),
                }
                if self._warnings
                else None
            )


class DiagnosticRecorder:
    def __init__(self, store: HistoryStore | None, context: OperationContext):
        self.store, self.context = store, context

    def emit(
        self,
        event_type: str,
        stage: str,
        outcome: str,
        *,
        level: str = "info",
        details: dict[str, Any] | None = None,
        request_sequence: int | None = None,
        attempt: int | None = None,
    ) -> None:
        ctx = self.context
        ctx.operation_sequence += 1
        if self.store is None:
            return
        if (
            event_type not in EVENTS
            or stage not in STAGES
            or outcome not in OUTCOMES
            or level not in LEVELS
        ):
            details = {"code": "unknown", "source": "local"}
        safe = sanitize_details(details)
        if safe.get("logging_failure_code") == "sanitization_failed":
            ctx.warning("history_sanitization_failed")
        event = {
            "schema_version": 1,
            "occurred_at_us": now_us(),
            "operation_id": ctx.operation_id,
            "operation": ctx.operation if ctx.operation in OPERATIONS else "unknown",
            "operation_sequence": ctx.operation_sequence,
            "scope_hash": ctx.scope_hash,
            "idempotency_key": ctx.idempotency_key,
            "job_id": ctx.job_id,
            "level": level,
            "event_type": event_type if event_type in EVENTS else "request_result",
            "stage": stage if stage in STAGES else "state",
            "outcome": outcome if outcome in OUTCOMES else "error",
            "request_sequence": request_sequence,
            "attempt": attempt,
            "details": safe,
        }
        if ctx.history_incomplete and event_type == "operation_finished":
            event["details"].update(
                history_incomplete=True, logging_failure_code=ctx.logging_failure_code
            )
        try:
            self.store.insert(event)
        except Exception:
            ctx.warning("history_write_failed")
            if event_type == "operation_finished":
                event["details"].update(
                    history_incomplete=True,
                    logging_failure_code=ctx.logging_failure_code,
                )

    def start(self) -> None:
        self.emit(
            "operation_started",
            "arguments",
            "started",
            details={"message": "operation started"},
        )

    def bind(
        self, *, idempotency_key: str | None = None, job_id: str | None = None
    ) -> None:
        ctx = self.context
        if idempotency_key:
            ctx.idempotency_key = idempotency_key
        if job_id:
            ctx.job_id = job_id
        if (
            self.store is not None
            and ctx.scope_hash
            and (ctx.idempotency_key or ctx.job_id)
        ):
            try:
                self.store.link(
                    ctx.operation_id, ctx.scope_hash, ctx.idempotency_key, ctx.job_id
                )
            except Exception:
                ctx.warning("history_write_failed")

    def finish(self, outcome: str, stage: str = "complete") -> None:
        if self.context.finished:
            return
        self.context.finished = True
        details = {
            "message": "operation completed",
            "history_incomplete": self.context.history_incomplete,
            "logging_failure_code": self.context.logging_failure_code,
        }
        self.emit("operation_finished", stage, outcome, details=details)


class NullRecorder(DiagnosticRecorder):
    def __init__(self, context: OperationContext | None = None):
        super().__init__(None, context or OperationContext("unknown"))


class HistoryMaintenance:
    """Daemon cleanup worker with its own store connections and bounded stop."""

    def __init__(
        self, store: HistoryStore, context: OperationContext, interval_sec: float = 3600
    ):
        self.store, self.context = store, context
        self.interval_sec = max(60.0, interval_sec)
        self._stop = threading.Event()
        self._cleanup()
        self._thread = threading.Thread(
            target=self._run, name="royaltechno-history-cleanup", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(self.interval_sec):
            self._cleanup()

    def _cleanup(self) -> None:
        try:
            self.store.cleanup()
        except Exception:
            self.context.warning("history_cleanup_failed")

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=0.1)
