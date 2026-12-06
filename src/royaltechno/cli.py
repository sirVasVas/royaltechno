"""Command line interface for RoyalTechno API v1."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from .api_v1 import APIError, RoyalTechnoAPI
from .job_service import JobService, LocalError
from .policy import PolicyError, load_policy
from .scheduler import Scheduler
from .state import StateError, StateStore, key_fingerprint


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
    return parser


def main(argv: list[str] | None = None) -> int:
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
                }
            ),
            "unknown",
        )
        return _emit(
            operation,
            "error",
            error={"code": "invalid_arguments", "message": str(exc)},
        )
    except SystemExit as exc:
        return int(exc.code)
    operation = args.command
    state = None
    try:
        policy = load_policy(Path.cwd())
    except PolicyError as exc:
        return _emit(operation, "error", error=exc.as_dict())
    api_key = os.environ.get("ROYALTECHNO_API_KEY")
    if not api_key:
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
        scheduler = Scheduler(api, state, policy, api_key)
        service = JobService(scheduler, state, policy, api_key)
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


if __name__ == "__main__":
    raise SystemExit(main())
