from __future__ import annotations

import fcntl
import os
import sqlite3
import time
from multiprocessing import get_context

import pytest

from royaltechno.history import HistoryError, HistoryStore


def event(sequence=1, **changes):
    value = {
        "schema_version": 1,
        "occurred_at_us": 1_800_000_000_000_000 + sequence,
        "operation_id": "550e8400-e29b-41d4-a716-446655440000",
        "operation": "submit",
        "operation_sequence": sequence,
        "scope_hash": None,
        "idempotency_key": None,
        "job_id": None,
        "level": "info",
        "event_type": "validation_result",
        "stage": "input",
        "outcome": "data",
        "request_sequence": None,
        "attempt": None,
        "details": {},
    }
    value.update(changes)
    return value


def _hold_initialization_lock(path, ready, release):
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        ready.set()
        release.wait(10)
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def test_committed_event_is_durable_and_ordered(tmp_path):
    path = tmp_path / "history.sqlite3"
    store = HistoryStore(path)
    store.insert(event(2))
    store.insert(event(1))
    assert (
        HistoryStore(path).query(
            "operation_id", event()["operation_id"], scope_hash=None
        )["events"][0]["operation_sequence"]
        == 1
    )
    assert path.stat().st_mode & 0o777 == 0o600


def test_unknown_schema_is_rejected_without_recreation(tmp_path):
    path = tmp_path / "history.sqlite3"
    db = sqlite3.connect(path)
    db.execute("PRAGMA user_version=9")
    db.execute("CREATE TABLE retained(value TEXT)")
    db.execute("INSERT INTO retained VALUES ('keep')")
    db.commit()
    db.close()
    with pytest.raises(HistoryError):
        HistoryStore(path)
    with sqlite3.connect(path) as check:
        assert check.execute("SELECT value FROM retained").fetchone()[0] == "keep"


def test_corrupt_store_is_not_replaced(tmp_path):
    path = tmp_path / "history.sqlite3"
    path.write_bytes(b"not a sqlite database")
    original = path.read_bytes()
    with pytest.raises(HistoryError):
        HistoryStore(path)
    assert path.read_bytes() == original


def test_symlink_store_is_rejected(tmp_path):
    path = tmp_path / "history.sqlite3"
    target = tmp_path / "target.sqlite3"
    target.touch()
    path.symlink_to(target)
    with pytest.raises(HistoryError):
        HistoryStore(path)
    assert target.stat().st_size == 0


def test_oversized_details_are_rejected(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    with pytest.raises(HistoryError):
        store.insert(event(details={"reason": "x" * 9000}))


def test_write_contention_wait_is_bounded_to_fifty_ms(tmp_path):
    path = tmp_path / "history.sqlite3"
    store = HistoryStore(path)
    locker = sqlite3.connect(path, timeout=1)
    locker.execute("BEGIN EXCLUSIVE")
    started = time.monotonic()
    try:
        with pytest.raises(HistoryError):
            store.insert(event())
    finally:
        locker.rollback()
        locker.close()
    assert time.monotonic() - started < 0.5
    assert store.busy_timeout_ms == 50


def test_initialization_lock_wait_is_bounded_across_processes(tmp_path):
    path = tmp_path / "history.sqlite3"
    path.touch(mode=0o600)
    lock_path = f"{path}.init.lock"
    context = get_context("spawn")
    ready, release = context.Event(), context.Event()
    process = context.Process(
        target=_hold_initialization_lock, args=(lock_path, ready, release)
    )
    process.start()
    try:
        assert ready.wait(5)
        started = time.monotonic()
        with pytest.raises(HistoryError, match="History storage unavailable"):
            HistoryStore(path)
        elapsed = time.monotonic() - started
        assert 0.04 <= elapsed < 0.5
    finally:
        release.set()
        process.join(timeout=5)
        if process.is_alive():
            process.terminate()
            process.join(timeout=5)
    assert process.exitcode == 0
    assert HistoryStore(path).path == path


def test_initialized_store_open_skips_initialization_lock(tmp_path, monkeypatch):
    path = tmp_path / "history.sqlite3"
    HistoryStore(path)

    def unexpected_lock_wait(*_args, **_kwargs):
        raise AssertionError("initialized schema must use the fast open path")

    monkeypatch.setattr(
        HistoryStore, "_acquire_initialization_lock", unexpected_lock_wait
    )
    assert HistoryStore(path).path == path


def test_completeness_uses_markers_and_only_proven_interior_gaps(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    operation_id = event()["operation_id"]
    store.insert(event(1, event_type="operation_started", outcome="started"))
    store.insert(
        event(
            3,
            event_type="operation_finished",
            outcome="accepted",
            details={"history_incomplete": False},
        )
    )
    result = store.query("operation_id", operation_id, scope_hash=None)
    assert result["completeness"] == "partial"
    assert "logging_failure" in result["completeness_reasons"]


def test_incomplete_marker_applies_to_job_and_idempotency_selectors(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    scope = "scope"
    job_id = "job-a"
    idem = "idem-a"
    store.insert(
        event(
            1,
            scope_hash=scope,
            job_id=job_id,
            idempotency_key=idem,
            details={"history_incomplete": True},
        )
    )
    for selector, value in (("job_id", job_id), ("idempotency_key", idem)):
        result = store.query(selector, value, scope_hash=scope)
        assert result["completeness"] == "partial"
        assert result["completeness_reasons"] == ["logging_failure"]


def test_empty_time_filtered_snapshot_is_unknown_without_retained_events(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    store.insert(event(1))
    result = store.query(
        "operation_id",
        event()["operation_id"],
        scope_hash=None,
        since_us=2_000_000_000_000_000,
    )
    assert result["completeness"] == "unknown"
    assert result["completeness_reasons"] == ["no_retained_events"]


def test_expired_prefix_is_retention_evidence_not_a_proven_gap(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    operation_id = event()["operation_id"]
    expired = event(1, occurred_at_us=1)
    retained = event(
        2, event_type="operation_finished", details={"history_incomplete": False}
    )
    store.insert(expired)
    store.insert(retained)
    result = store.query("operation_id", operation_id, scope_hash=None)
    assert result["completeness"] == "partial"
    assert "retention_window" in result["completeness_reasons"]
    assert "logging_failure" not in result["completeness_reasons"]


def test_large_history_returns_bounded_keyset_page(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    operation_id = event()["operation_id"]
    for sequence in range(1, 1501):
        store.insert(event(sequence))
    first = store.query("operation_id", operation_id, scope_hash=None, limit=7)
    assert len(first["events"]) == 7
    assert first["next_cursor"]
    second = store.query(
        "operation_id",
        operation_id,
        scope_hash=None,
        limit=7,
        cursor=first["next_cursor"],
    )
    assert len(second["events"]) == 7
    assert second["events"][0]["operation_sequence"] == 8


@pytest.mark.parametrize(
    ("final_marker", "expected", "reason"),
    [
        ("absent", "unknown", "missing_finish"),
        (None, "unknown", "missing_finish"),
        ("false", "unknown", "missing_finish"),
        (True, "partial", "logging_failure"),
        (False, "full", None),
    ],
)
def test_full_requires_explicit_boolean_false_final_marker(
    tmp_path, final_marker, expected, reason
):
    store = HistoryStore(tmp_path / "history.sqlite3")
    operation_id = event()["operation_id"]
    store.insert(event(1, event_type="operation_started", outcome="started"))
    details = {} if final_marker == "absent" else {"history_incomplete": final_marker}
    store.insert(
        event(2, event_type="operation_finished", outcome="accepted", details=details)
    )
    result = store.query("operation_id", operation_id, scope_hash=None)
    assert result["completeness"] == expected
    if reason is None:
        assert result["completeness_reasons"] == []
    else:
        assert reason in result["completeness_reasons"]
