from __future__ import annotations

import threading

from royaltechno.diagnostics import HistoryMaintenance, OperationContext
from royaltechno.history import RETENTION_US, HistoryStore


def event(seq, occurred):
    return {
        "schema_version": 1,
        "occurred_at_us": occurred,
        "operation_id": "550e8400-e29b-41d4-a716-446655440000",
        "operation": "submit",
        "operation_sequence": seq,
        "scope_hash": "scope",
        "idempotency_key": "key",
        "job_id": "job",
        "level": "info",
        "event_type": "operation_started" if seq == 1 else "operation_finished",
        "stage": "arguments" if seq == 1 else "complete",
        "outcome": "started" if seq == 1 else "succeeded",
        "request_sequence": None,
        "attempt": None,
        "details": {"history_incomplete": False} if seq == 2 else {},
    }


def test_cleanup_removes_exactly_expired_events_and_orphan_links(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    now = 2_000_000_000_000_000
    expired = event(1, now - 121 * 3_600_000_000)
    expired["operation_id"] = "550e8400-e29b-41d4-a716-446655440004"
    store.insert(expired)
    store.link(expired["operation_id"], "scope", "expired-key", "expired-job", now)
    ages_us = (
        119 * 3_600_000_000,
        120 * 3_600_000_000 - 1,
        120 * 3_600_000_000,
        121 * 3_600_000_000,
    )
    for seq, age_us in enumerate(ages_us, 1):
        store.insert(event(seq, now - age_us))
    assert store.cleanup(now) == 3
    result = store.query("operation_id", event(1, now)["operation_id"], scope_hash=None)
    assert [item["operation_sequence"] for item in result["events"]] == [2, 1]
    assert store.identifiers("scope", idempotency_key="expired-key") == (None, None)


def test_completeness_and_cursor_snapshot(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    now = 2_000_000_000_000_000
    for seq in range(1, 4):
        item = event(seq, now + seq)
        item["event_type"] = (
            "operation_finished"
            if seq == 3
            else ("operation_started" if seq == 1 else "job_observed")
        )
        item["details"] = {"history_incomplete": False} if seq == 3 else {}
        store.insert(item)
    first = store.query(
        "operation_id", event(1, now)["operation_id"], scope_hash=None, limit=2
    )
    assert first["completeness"] == "full"
    assert first["next_cursor"]
    second = store.query(
        "operation_id",
        event(1, now)["operation_id"],
        scope_hash=None,
        limit=2,
        cursor=first["next_cursor"],
    )
    assert [e["operation_sequence"] for e in second["events"]] == [3]
    assert second["next_cursor"] is None
    assert RETENTION_US == 120 * 60 * 60 * 1_000_000


def test_maintenance_runs_startup_cleanup_and_reports_failure():
    completed = threading.Event()

    class BrokenStore:
        def cleanup(self):
            completed.set()
            raise OSError("raw store error")

    context = OperationContext("models")
    maintenance = HistoryMaintenance(BrokenStore(), context, interval_sec=3600)
    assert completed.wait(1)
    maintenance.close()
    assert context.diagnostics()["warnings"][0]["code"] == "history_cleanup_failed"


def test_missing_finish_is_unknown_and_proven_sequence_gap_is_partial(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    now = 2_000_000_000_000_000
    missing = "550e8400-e29b-41d4-a716-446655440001"
    start = event(1, now)
    start["operation_id"] = missing
    store.insert(start)
    result = store.query("operation_id", missing, scope_hash=None)
    assert result["completeness"] == "unknown"
    assert result["completeness_reasons"] == ["missing_finish"]

    gap = "550e8400-e29b-41d4-a716-446655440002"
    first = event(1, now + 1)
    first["operation_id"] = gap
    final = event(3, now + 3)
    final["operation_id"] = gap
    final["event_type"] = "operation_finished"
    final["details"] = {"history_incomplete": False}
    store.insert(first)
    store.insert(final)
    result = store.query("operation_id", gap, scope_hash=None)
    assert result["completeness"] == "partial"
    assert "logging_failure" in result["completeness_reasons"]


def test_time_filter_is_partial_only_when_it_excludes_retained_events(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    op = "550e8400-e29b-41d4-a716-446655440003"
    now = 2_000_000_000_000_000
    for sequence in range(1, 3):
        item = event(sequence, now + sequence)
        item["operation_id"] = op
        item["event_type"] = (
            "operation_started" if sequence == 1 else "operation_finished"
        )
        item["details"] = {"history_incomplete": False} if sequence == 2 else {}
        store.insert(item)
    filtered = store.query("operation_id", op, scope_hash=None, since_us=now + 2)
    assert filtered["completeness"] == "partial"
    assert filtered["completeness_reasons"] == ["time_filter"]
    unfiltered = store.query("operation_id", op, scope_hash=None)
    assert unfiltered["completeness"] == "full"


def test_empty_selected_snapshot_is_unknown_even_when_base_events_exist(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    op = event(1, 2_000_000_000_000_000)["operation_id"]
    store.insert(event(1, 2_000_000_000_000_000))
    result = store.query(
        "operation_id", op, scope_hash=None, since_us=3_000_000_000_000_000
    )
    assert result["completeness"] == "unknown"
    assert result["completeness_reasons"] == ["no_retained_events"]


def test_retention_boundary_is_reported_without_inventing_a_sequence_gap(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    op = event(1, 1)["operation_id"]
    store.insert(event(1, 1))
    store.insert(event(2, 2_000_000_000_000_000))
    result = store.query("operation_id", op, scope_hash=None)
    assert result["completeness"] == "partial"
    assert "retention_window" in result["completeness_reasons"]
    assert "logging_failure" not in result["completeness_reasons"]


def test_incomplete_marker_is_partial_for_both_lifetime_selectors(tmp_path):
    store = HistoryStore(tmp_path / "history.sqlite3")
    item = event(1, 2_000_000_000_000_000)
    item["details"] = {"history_incomplete": True}
    store.insert(item)
    for selector, value in (("job_id", "job"), ("idempotency_key", "key")):
        result = store.query(selector, value, scope_hash="scope")
        assert result["completeness"] == "partial"
        assert result["completeness_reasons"] == ["logging_failure"]
