from __future__ import annotations

import math

from royaltechno.diagnostics import (
    DiagnosticRecorder,
    OperationContext,
    sanitize_details,
)


def test_sanitizer_allowlists_fields_and_safe_codes():
    result = sanitize_details(
        {
            "source": "upstream",
            "code": "password=secret",
            "http_status": 503,
            "message": "https://example.test/?token=secret",
            "prompt": "secret prompt",
            "duration_ms": 4.0,
        }
    )
    assert result == {
        "source": "upstream",
        "code": "unknown",
        "http_status": 503,
        "duration_ms": 4.0,
    }


def test_sanitizer_rejects_non_finite_and_oversized_values():
    assert "observed_value" not in sanitize_details({"observed_value": math.inf})
    assert (
        sanitize_details({"reason": "x" * 9000})["logging_failure_code"]
        == "sanitization_failed"
    )


def test_recorder_never_raises_on_store_failure():
    class BrokenStore:
        def __init__(self):
            self.calls = 0

        def insert(self, event):
            self.calls += 1
            raise OSError("private data")

    store = BrokenStore()
    context = OperationContext("submit")
    recorder = DiagnosticRecorder(store, context)
    recorder.start()
    recorder.finish("error")
    assert context.history_incomplete
    assert context.diagnostics()["warnings"] == [
        {"code": "history_write_failed", "message": "History storage unavailable"}
    ]
    assert store.calls == 2


def test_transient_write_failure_is_persisted_on_final_event():
    class FailOnceStore:
        def __init__(self):
            self.events = []

        def insert(self, event):
            if event["event_type"] == "validation_result":
                raise OSError("raw exception must not escape")
            self.events.append(event)

    store = FailOnceStore()
    context = OperationContext("submit")
    recorder = DiagnosticRecorder(store, context)
    recorder.start()
    recorder.emit("validation_result", "input", "data")
    recorder.finish("accepted")
    assert store.events[-1]["event_type"] == "operation_finished"
    assert store.events[-1]["details"]["history_incomplete"] is True
    assert store.events[-1]["details"]["logging_failure_code"] == "write_failed"


def test_warning_aggregation_is_bounded_and_deduplicated():
    context = OperationContext("status")
    for _ in range(10):
        context.warning("history_write_failed")
    assert context.diagnostics()["warnings"] == [
        {"code": "history_write_failed", "message": "History storage unavailable"}
    ]
