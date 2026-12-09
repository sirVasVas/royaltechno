"""Command line interface for RoyalTechno API v1."""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .api_v1 import APIError, RoyalTechnoAPI
from .diagnostics import DiagnosticRecorder, HistoryMaintenance, OperationContext
from .history import (
    HistoryError,
    HistoryStore,
    parse_timestamp,
    scope_for_key,
    validate_cursor,
)
from .job_service import JobService, LocalError
from .policy import PolicyError, load_policy
from .scheduler import Scheduler
from .state import StateError, StateStore, key_fingerprint

_active_recorder: DiagnosticRecorder | None = None


class _CLIArgumentError(ValueError):
    pass


class _CLIArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise _CLIArgumentError(message)


def build_parser() -> argparse.ArgumentParser:
    parser = _CLIArgumentParser(
        prog="royaltechno", description="RoyalTechno API v1 command line client"
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("models", help="list current models")
    sub.add_parser("account", help="show current account and limits")
    submit = sub.add_parser("submit", help="submit a generation job")
    submit.add_argument(
        "--input",
        required=True,
        metavar="FILE",
        help="JSON request file, or - for stdin",
    )
    submit.add_argument(
        "--idempotency-key", help="reuse a UUID v4 from an earlier submission"
    )
    status = sub.add_parser("status", help="read the current job status")
    status.add_argument("job_id")
    wait = sub.add_parser("wait", help="wait for a terminal job status")
    wait.add_argument("job_id")
    wait.add_argument("--timeout", required=True, type=_positive_float)
    cancel = sub.add_parser("cancel", help="cancel a job")
    cancel.add_argument("job_id")
    reconcile = sub.add_parser("reconcile", help="reconcile an ambiguous submission")
    reconcile.add_argument("idempotency_key")
    form = reconcile.add_mutually_exclusive_group(required=True)
    form.add_argument("--job-id")
    form.add_argument("--resolution", choices=("not_created", "completed"))
    reconcile.add_argument("--confirmation-ref")
    history = sub.add_parser("history", help="read local diagnostic history")
    selector = history.add_mutually_exclusive_group(required=True)
    selector.add_argument("--operation-id")
    selector.add_argument("--idempotency-key")
    selector.add_argument("--job-id")
    history.add_argument("--since")
    history.add_argument("--until")
    history.add_argument("--limit", type=int, default=100)
    history.add_argument("--cursor")
    return parser


def main(argv: list[str] | None = None) -> int:
    global _active_recorder
    _active_recorder = None
    parser = build_parser()
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    try:
        args = parser.parse_args(raw_argv)
    except _CLIArgumentError as exc:
        operation = next(
            (
                token
                for token in raw_argv
                if token
                in {
                    "models",
                    "account",
                    "submit",
                    "status",
                    "wait",
                    "cancel",
                    "reconcile",
                    "history",
                }
            ),
            "unknown",
        )
        if operation != "history":
            _active_recorder = _new_recorder(operation, None)
            _active_recorder.start()
            _record_cli_failure("arguments", "invalid_arguments")
        return _emit(
            operation,
            "error",
            error={"code": "invalid_arguments", "message": str(exc)},
        )
    except SystemExit as exc:
        return int(exc.code)
    operation = args.command
    if operation == "history":
        return _history_command(args)
    api_key = os.environ.get("ROYALTECHNO_API_KEY")
    _active_recorder = _new_recorder(operation, api_key)
    job_id = getattr(args, "job_id", None)
    if job_id:
        # A requested identifier is useful as scoped observation context even
        # when this key has never successfully observed or submitted the job.
        if (
            isinstance(job_id, str)
            and 0 < len(job_id) <= 256
            and not any(ord(char) < 32 or ord(char) == 127 for char in job_id)
        ):
            _active_recorder.context.job_id = job_id
        if _active_recorder.store is not None and _active_recorder.context.scope_hash:
            try:
                idem, _ = _active_recorder.store.identifiers(
                    _active_recorder.context.scope_hash, job_id=job_id
                )
                if idem:
                    _active_recorder.context.job_id = job_id
                    _active_recorder.context.idempotency_key = idem
            except Exception:
                _active_recorder.context.warning("history_write_failed")
    _active_recorder.start()
    state = None
    try:
        policy = load_policy(Path.cwd())
    except PolicyError as exc:
        _record_cli_failure("configuration", "unknown")
        return _emit(operation, "error", error=exc.as_dict())
    if not api_key:
        _record_cli_failure("configuration", "missing_api_key")
        return _emit(
            operation,
            "error",
            error={
                "code": "missing_api_key",
                "message": "ROYALTECHNO_API_KEY is required",
            },
        )
    try:
        state = StateStore()
        api = RoyalTechnoAPI(api_key, policy.timeout_sec)
        scheduler = Scheduler(api, state, policy, api_key, _active_recorder)
        service = JobService(scheduler, state, policy, api_key, _active_recorder)
        try:
            if operation == "models":
                return _emit(operation, "data", data=service.models())
            if operation == "account":
                return _emit(operation, "data", data=service.account())
            if operation == "submit":
                raw = (
                    sys.stdin.read()
                    if args.input == "-"
                    else Path(args.input).read_text(encoding="utf-8")
                )
                body = json.loads(raw)
                result = service.submit(body, args.idempotency_key)
                return _emit_result(operation, result)
            if operation == "status":
                return _emit_result(operation, service.status(args.job_id))
            if operation == "wait":
                return _emit_result(operation, service.wait(args.job_id, args.timeout))
            if operation == "cancel":
                return _emit_result(operation, service.cancel(args.job_id))
            if operation == "reconcile":
                if args.resolution and not args.confirmation_ref:
                    _record_cli_failure("reconcile", "unknown")
                    raise LocalError(
                        "invalid_reconciliation",
                        "--confirmation-ref is required with --resolution",
                    )
                result = service.reconcile(
                    args.idempotency_key,
                    job_id=args.job_id,
                    resolution=args.resolution,
                    confirmation_ref=args.confirmation_ref,
                )
                return _emit_result(operation, result)
        finally:
            try:
                scheduler.close()
            except Exception:
                # Cleanup must not replace an operation result already emitted.
                pass
            try:
                api.close()
            except Exception:
                pass
    except json.JSONDecodeError as exc:
        _record_cli_failure("input", "invalid_input")
        return _emit(
            operation,
            "error",
            error={
                "code": "invalid_input",
                "message": f"Invalid JSON: {exc.msg}",
                "data": {"line": exc.lineno, "column": exc.colno},
            },
        )
    except OSError as exc:
        _record_cli_failure("input", "unknown")
        return _emit(
            operation, "error", error={"code": "local_io_error", "message": str(exc)}
        )
    except (LocalError, StateError) as exc:
        error = (
            exc.as_dict()
            if isinstance(exc, LocalError)
            else {"code": "state_unavailable", "message": str(exc)}
        )
        if (
            isinstance(exc, LocalError)
            and exc.code == "unexpected_not_modified"
            and isinstance(error.get("data"), dict)
            and "http_status" in error["data"]
        ):
            error["http_status"] = error["data"].pop("http_status")
            if not error["data"]:
                error.pop("data")
        if (
            isinstance(exc, LocalError)
            and exc.code
            in {
                "wait_deadline_exceeded",
                "http_timeout",
            }
            and operation == "wait"
        ):
            extra = _job_context(state, args.job_id, api_key)
            outcome = (
                "wait_timeout" if exc.code == "wait_deadline_exceeded" else "error"
            )
            return _emit(operation, outcome, error=error, **extra)
        extra = _job_context_for_operation(state, args, operation, api_key)
        if (
            operation == "submit"
            and isinstance(exc, LocalError)
            and isinstance(exc.data, dict)
        ):
            extra.update(
                {
                    name: exc.data[name]
                    for name in ("job_id", "idempotency_key")
                    if name in exc.data
                }
            )
        return _emit(operation, "error", error=error, **extra)
    except APIError as exc:
        if exc.details.get("code") == "queue_full":
            return _emit(
                operation,
                "deferred",
                error=exc.as_dict(),
                condition="capacity_available",
            )
        extra = _job_context_for_operation(state, args, operation, api_key)
        return _emit(operation, "error", error=exc.as_dict(), **extra)
    except Exception:
        # Transport exception text can include request data.
        return _emit(
            operation,
            "error",
            error={"code": "internal_error", "message": "Command failed"},
        )
    return _emit(
        "unknown",
        "error",
        error={"code": "unknown_operation", "message": "Unknown command"},
    )


def _emit_result(operation: str, result: dict[str, Any]) -> int:
    outcome = result.pop("outcome", "error")
    return _emit(operation, outcome, **result)


def _emit(operation: str, outcome: str, **fields: Any) -> int:
    if _active_recorder is not None:
        maintenance = getattr(_active_recorder, "maintenance", None)
        if maintenance is not None:
            maintenance.close()
        diagnostic_outcome = outcome
        if outcome == "job_state":
            job = fields.get("job")
            observed = job.get("status") if isinstance(job, dict) else None
            diagnostic_outcome = (
                observed
                if observed
                in {"queued", "processing", "succeeded", "failed", "canceled"}
                else "error"
            )
        _active_recorder.finish(diagnostic_outcome)
        fields.setdefault("operation_id", _active_recorder.context.operation_id)
        diagnostics = _active_recorder.context.diagnostics()
        if diagnostics:
            fields.setdefault("diagnostics", diagnostics)
    document = {"operation": operation, "outcome": outcome, **fields}
    print(
        json.dumps(document, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    )
    return 0 if outcome in {"data", "job_state", "reconciled"} else 1


def _job_context_for_operation(
    state: StateStore | None, args: argparse.Namespace, operation: str, api_key: str
) -> dict[str, Any]:
    if operation not in {"status", "wait", "cancel"}:
        return {}
    job_id = getattr(args, "job_id", None)
    if not job_id:
        return {}
    return _job_context(state, job_id, api_key)


def _job_context(state: StateStore | None, job_id: str, api_key: str) -> dict[str, Any]:
    context: dict[str, Any] = {"job_id": job_id}
    if state is None:
        return context
    try:
        cached = state.find_job(job_id, key_fingerprint(api_key))
    except StateError:
        return context
    if cached:
        context.update(job=cached["snapshot"], observation="cached")
    return context


def _positive_float(value: str) -> float:
    result = float(value)
    if result <= 0 or result == float("inf") or result != result:
        raise argparse.ArgumentTypeError("must be a finite positive number")
    return result


def _record_cli_failure(stage: str, code: str) -> None:
    if _active_recorder is not None:
        _active_recorder.emit(
            "validation_result",
            stage,
            "error",
            level="error",
            details={"source": "local", "code": code, "retry_decision": "stop"},
        )


def _new_recorder(operation: str, api_key: str | None) -> DiagnosticRecorder:
    context = OperationContext(
        operation
        if operation
        in {"submit", "status", "wait", "cancel", "reconcile", "models", "account"}
        else "unknown",
        scope_hash=scope_for_key(api_key) if api_key else None,
    )
    try:
        store = HistoryStore()
        recorder = DiagnosticRecorder(store, context)
        recorder.maintenance = HistoryMaintenance(store, context)
        return recorder
    except Exception:
        recorder = DiagnosticRecorder(None, context)
        context.warning("history_write_failed")
        return recorder


def _history_command(args: argparse.Namespace) -> int:
    selector = (
        "operation_id"
        if args.operation_id
        else ("idempotency_key" if args.idempotency_key else "job_id")
    )
    value = args.operation_id or args.idempotency_key or args.job_id
    try:
        if args.limit < 1 or args.limit > 1000:
            raise ValueError("invalid_arguments")
        if selector == "operation_id":
            parsed = uuid.UUID(value)
            if parsed.version != 4:
                raise ValueError("invalid_arguments")
            value = str(parsed)
        elif selector == "idempotency_key":
            parsed = uuid.UUID(value)
            if parsed.version != 4:
                raise ValueError("invalid_arguments")
            value = str(parsed)
        elif (
            not value
            or len(value) > 256
            or any(ord(char) < 32 or ord(char) == 127 for char in value)
        ):
            raise ValueError("invalid_arguments")
        since = parse_timestamp(args.since) if args.since else None
        until = parse_timestamp(args.until) if args.until else None
        if since is not None and until is not None and since >= until:
            raise ValueError("invalid_arguments")
        api_key = os.environ.get("ROYALTECHNO_API_KEY")
        if selector != "operation_id" and not api_key:
            raise ValueError("missing_api_key")
        from .history import RETENTION_US, history_path, now_us

        scope = scope_for_key(api_key) if api_key else None
        validate_cursor(
            args.cursor,
            selector,
            value,
            scope_hash=scope,
            since_us=since,
            until_us=until,
            limit=args.limit,
        )
        target = history_path()
        cleanup_warning = None
        if not target.exists():
            data = {
                "schema_version": 1,
                "events": [],
                "next_cursor": None,
                "retention_hours": 120,
                "retention_cutoff": datetime.fromtimestamp(
                    (now_us() - RETENTION_US) / 1_000_000, UTC
                )
                .isoformat(timespec="microseconds")
                .replace("+00:00", "Z"),
                "completeness": "unknown",
                "completeness_reasons": ["no_retained_events"],
            }
        else:
            store = HistoryStore(target)
            # Query before cleanup so an available expired prefix can be
            # reported as retention evidence for this snapshot.
            data = store.query(
                selector,
                value,
                scope_hash=scope,
                since_us=since,
                until_us=until,
                limit=args.limit,
                cursor=args.cursor,
            )
            try:
                store.cleanup()
            except HistoryError:
                cleanup_warning = {
                    "history_incomplete": True,
                    "warnings": [
                        {
                            "code": "history_cleanup_failed",
                            "message": "History storage unavailable",
                        }
                    ],
                }
        return _emit(
            "history",
            "data",
            data=data,
            **({"diagnostics": cleanup_warning} if cleanup_warning else {}),
        )
    except ValueError as exc:
        code = (
            str(exc)
            if str(exc) in {"missing_api_key", "invalid_cursor"}
            else "invalid_arguments"
        )
        return _emit(
            "history",
            "error",
            error={"code": code, "message": "Invalid history request"},
        )
    except HistoryError:
        return _emit(
            "history",
            "error",
            error={
                "code": "history_unavailable",
                "message": "History storage unavailable",
            },
        )


if __name__ == "__main__":
    raise SystemExit(main())
