from __future__ import annotations

import os
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from multiprocessing import get_context
from threading import Event
from uuid import uuid4

from royaltechno.diagnostics import DiagnosticRecorder, OperationContext
from royaltechno.history import HistoryStore


def _write_operation(path: str, index: int) -> tuple[str, list[dict[str, str]]]:
    store = HistoryStore(path)
    recorder = DiagnosticRecorder(
        store, OperationContext("submit", scope_hash=f"scope-{index}")
    )
    recorder.start()
    recorder.finish("accepted")
    warnings = (recorder.context.diagnostics() or {}).get("warnings", [])
    return recorder.context.operation_id, warnings


def _crash_after_start(path: str, operation_id: str) -> None:
    store = HistoryStore(path)
    recorder = DiagnosticRecorder(
        store, OperationContext("submit", operation_id=operation_id)
    )
    recorder.start()
    os._exit(0)


def _write_incomplete_operation(path: str) -> tuple[str, str]:
    store = HistoryStore(path)
    recorder = DiagnosticRecorder(
        store, OperationContext("status", scope_hash="scoped-key", job_id="job-x")
    )
    recorder.start()
    recorder.context.warning("history_write_failed")
    recorder.finish("error")
    return recorder.context.operation_id, recorder.context.scope_hash


def _read_and_cleanup(path: str, ready: Event) -> None:
    store = HistoryStore(path)
    ready.set()
    for index in range(20):
        if index == 0:
            store.cleanup()
        store.query("job_id", "no-job", scope_hash="no-scope")
        time.sleep(0.005)


def test_twenty_processes_commit_isolated_operation_histories(tmp_path):
    path = tmp_path / "history.sqlite3"
    HistoryStore(path)
    ready = Event()
    with ThreadPoolExecutor(max_workers=1) as readers:
        reader = readers.submit(_read_and_cleanup, str(path), ready)
        assert ready.wait(5)
        with ProcessPoolExecutor(
            max_workers=20, mp_context=get_context("spawn")
        ) as executor:
            worker_results = list(
                executor.map(_write_operation, [str(path)] * 20, range(20))
            )
        reader.result(timeout=10)
    operation_ids = [operation_id for operation_id, _ in worker_results]
    worker_warnings = [warnings for _, warnings in worker_results]
    assert worker_warnings == [[] for _ in operation_ids]
    reader = HistoryStore(path)
    for operation_id in operation_ids:
        result = reader.query("operation_id", operation_id, scope_hash=None)
        assert [row["event_type"] for row in result["events"]] == [
            "operation_started",
            "operation_finished",
        ]
    assert reader.query("job_id", "not-a-job", scope_hash="scope-1")["events"] == []


def test_committed_event_survives_process_crash_without_false_job_failure(tmp_path):
    path = tmp_path / "history.sqlite3"
    HistoryStore(path)
    operation_id = str(uuid4())
    process = get_context("spawn").Process(
        target=_crash_after_start, args=(str(path), operation_id)
    )
    process.start()
    process.join(timeout=10)
    assert process.exitcode == 0
    result = HistoryStore(path).query("operation_id", operation_id, scope_hash=None)
    assert [row["event_type"] for row in result["events"]] == ["operation_started"]
    assert result["completeness"] == "unknown"
    assert result["completeness_reasons"] == ["missing_finish"]


def test_persisted_incomplete_marker_is_seen_across_processes(tmp_path):
    path = tmp_path / "history.sqlite3"
    HistoryStore(path)
    with ProcessPoolExecutor(max_workers=1, mp_context=get_context("spawn")) as pool:
        operation_id, scope = pool.submit(
            _write_incomplete_operation, str(path)
        ).result(timeout=10)
    reader = HistoryStore(path)
    for selector, value in (("operation_id", operation_id), ("job_id", "job-x")):
        result = reader.query(
            selector, value, scope_hash=None if selector == "operation_id" else scope
        )
        assert result["completeness"] == "partial"
        assert result["completeness_reasons"] == ["logging_failure"]
