"""Private, bounded-retention SQLite store for diagnostic history."""

from __future__ import annotations

import base64
import errno
import fcntl
import hashlib
import json
import os
import re
import sqlite3
import stat
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .state import key_fingerprint, state_directory

SCHEMA_VERSION = 1
RETENTION_US = 120 * 60 * 60 * 1_000_000
_SQLITE_INT_MAX = (1 << 63) - 1
_EVENT_COLUMNS = (
    "schema_version",
    "occurred_at_us",
    "operation_id",
    "operation",
    "operation_sequence",
    "scope_hash",
    "idempotency_key",
    "job_id",
    "level",
    "event_type",
    "stage",
    "outcome",
    "request_sequence",
    "attempt",
    "details_json",
)


class HistoryError(RuntimeError):
    """Safe, non-sensitive history storage or query failure."""


def now_us() -> int:
    return time.time_ns() // 1_000


def history_path() -> Path:
    return state_directory() / "history.sqlite3"


class HistoryStore:
    def __init__(self, path: str | Path | None = None, *, busy_timeout_ms: int = 50):
        self.path = Path(path) if path is not None else history_path()
        self.busy_timeout_ms = min(max(int(busy_timeout_ms), 0), 50)
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            os.chmod(self.path.parent, 0o700)
            if self.path.is_symlink():
                raise HistoryError("History storage unavailable")
            existed = self.path.exists()
            if existed and not stat.S_ISREG(self.path.lstat().st_mode):
                raise HistoryError("History storage unavailable")
            fd = os.open(
                self.path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600
            )
            os.close(fd)
            os.chmod(self.path, 0o600)
            if not self._is_initialized():
                init_lock = Path(f"{self.path}.init.lock")
                lock_fd = os.open(
                    init_lock,
                    os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0),
                    0o600,
                )
                try:
                    os.chmod(init_lock, 0o600)
                    self._acquire_initialization_lock(lock_fd)
                    if not self._is_initialized():
                        self._initialize()
                finally:
                    try:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    except OSError:
                        pass
                    os.close(lock_fd)
        except HistoryError:
            raise
        except (OSError, sqlite3.Error) as exc:
            raise HistoryError("History storage unavailable") from exc

    def _is_initialized(self) -> bool:
        db = None
        try:
            db = self._connect()
            version = int(db.execute("PRAGMA user_version").fetchone()[0])
            journal_mode = str(db.execute("PRAGMA journal_mode").fetchone()[0]).lower()
            if version != SCHEMA_VERSION or journal_mode != "wal":
                return False
            events_columns = {row[1] for row in db.execute("PRAGMA table_info(events)")}
            links_columns = {
                row[1] for row in db.execute("PRAGMA table_info(correlation_links)")
            }
            return {
                "event_id",
                "operation_id",
                "operation_sequence",
                "details_json",
            }.issubset(events_columns) and {
                "operation_id",
                "scope_hash",
                "idempotency_key",
                "job_id",
            }.issubset(links_columns)
        except sqlite3.Error:
            return False
        finally:
            if db is not None:
                db.close()

    def _acquire_initialization_lock(self, lock_fd: int) -> None:
        deadline = time.monotonic() + self.busy_timeout_ms / 1000
        while True:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            except OSError as exc:
                if exc.errno not in {errno.EACCES, errno.EAGAIN}:
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise HistoryError("History storage unavailable") from exc
                time.sleep(min(0.005, remaining))

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=self.busy_timeout_ms / 1000)
        db.row_factory = sqlite3.Row
        db.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms}")
        return db

    def _initialize(self) -> None:
        with self._connect() as db:
            journal_mode = str(db.execute("PRAGMA journal_mode").fetchone()[0]).lower()
            if journal_mode != "wal":
                db.execute("PRAGMA journal_mode=WAL")
            version = int(db.execute("PRAGMA user_version").fetchone()[0])
            if version > SCHEMA_VERSION:
                raise HistoryError("History storage unavailable")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    schema_version INTEGER NOT NULL,
                    occurred_at_us INTEGER NOT NULL,
                    operation_id TEXT NOT NULL,
                    operation TEXT NOT NULL,
                    operation_sequence INTEGER NOT NULL,
                    scope_hash TEXT,
                    idempotency_key TEXT,
                    job_id TEXT,
                    level TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    request_sequence INTEGER,
                    attempt INTEGER,
                    details_json TEXT NOT NULL,
                    UNIQUE(operation_id, operation_sequence)
                );
                CREATE INDEX IF NOT EXISTS events_operation_order
                    ON events(operation_id, occurred_at_us, event_id);
                CREATE INDEX IF NOT EXISTS events_idem_scope
                    ON events(scope_hash, idempotency_key, occurred_at_us, event_id);
                CREATE INDEX IF NOT EXISTS events_job_scope
                    ON events(scope_hash, job_id, occurred_at_us, event_id);
                CREATE INDEX IF NOT EXISTS events_occurred ON events(occurred_at_us);
                CREATE TABLE IF NOT EXISTS correlation_links (
                    operation_id TEXT NOT NULL,
                    scope_hash TEXT NOT NULL,
                    idempotency_key TEXT,
                    job_id TEXT,
                    updated_at_us INTEGER NOT NULL,
                    UNIQUE(operation_id, scope_hash, idempotency_key, job_id)
                );
                CREATE INDEX IF NOT EXISTS links_scope_idempotency
                    ON correlation_links(scope_hash, idempotency_key)
                    WHERE idempotency_key IS NOT NULL;
                CREATE INDEX IF NOT EXISTS links_scope_job
                    ON correlation_links(scope_hash, job_id)
                    WHERE job_id IS NOT NULL;
            """)
            db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        os.chmod(self.path, 0o600)
        for suffix in ("-journal", "-wal", "-shm"):
            side = Path(f"{self.path}{suffix}")
            if side.exists():
                os.chmod(side, 0o600)

    def insert(self, event: dict[str, Any]) -> int:
        values = [event.get(name) for name in _EVENT_COLUMNS]
        values[-1] = json.dumps(
            event.get("details") or {},
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        )
        if len(values[-1].encode("utf-8")) > 8192:
            raise HistoryError("History storage unavailable")
        try:
            with self._connect() as db:
                cursor = db.execute(
                    "INSERT INTO events ("
                    + ",".join(_EVENT_COLUMNS)
                    + ") VALUES ("
                    + ",".join("?" for _ in _EVENT_COLUMNS)
                    + ")",
                    values,
                )
                db.commit()
                return int(cursor.lastrowid)
        except (sqlite3.Error, OSError, ValueError) as exc:
            raise HistoryError("History storage unavailable") from exc
        finally:
            for suffix in ("-journal", "-wal", "-shm"):
                side = Path(f"{self.path}{suffix}")
                if side.exists():
                    try:
                        os.chmod(side, 0o600)
                    except OSError:
                        pass

    def link(
        self,
        operation_id: str,
        scope_hash: str,
        idempotency_key: str | None,
        job_id: str | None,
        updated_at_us: int | None = None,
    ) -> None:
        try:
            with self._connect() as db:
                db.execute(
                    """INSERT INTO correlation_links
                    (operation_id, scope_hash, idempotency_key, job_id, updated_at_us)
                    VALUES (?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET
                    updated_at_us=excluded.updated_at_us""",
                    (
                        operation_id,
                        scope_hash,
                        idempotency_key,
                        job_id,
                        updated_at_us or now_us(),
                    ),
                )
        except sqlite3.Error as exc:
            raise HistoryError("History storage unavailable") from exc
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            raise HistoryError("History storage unavailable") from exc

    def identifiers(
        self,
        scope_hash: str,
        *,
        job_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> tuple[str | None, str | None]:
        column, value = (
            ("job_id", job_id)
            if job_id is not None
            else ("idempotency_key", idempotency_key)
        )
        if value is None or column not in {"job_id", "idempotency_key"}:
            return None, None
        try:
            with self._connect() as db:
                row = db.execute(
                    f"""SELECT idempotency_key, job_id FROM correlation_links
                    WHERE scope_hash=? AND {column}=?
                    ORDER BY updated_at_us DESC LIMIT 1""",
                    (scope_hash, value),
                ).fetchone()
            return (row[0], row[1]) if row else (None, None)
        except sqlite3.Error as exc:
            raise HistoryError("History storage unavailable") from exc

    def cleanup(self, current_us: int | None = None) -> int:
        cutoff = (current_us or now_us()) - RETENTION_US
        try:
            with self._connect() as db:
                db.execute("BEGIN IMMEDIATE")
                cursor = db.execute(
                    "DELETE FROM events WHERE occurred_at_us <= ?", (cutoff,)
                )
                db.execute(
                    """DELETE FROM correlation_links WHERE NOT EXISTS
                    (SELECT 1 FROM events e
                     WHERE e.operation_id=correlation_links.operation_id)"""
                )
                db.commit()
                return cursor.rowcount
        except sqlite3.Error as exc:
            raise HistoryError("History storage unavailable") from exc

    def query(
        self,
        selector: str,
        value: str,
        *,
        scope_hash: str | None,
        since_us: int | None = None,
        until_us: int | None = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        cutoff = now_us() - RETENTION_US
        filters = {
            "selector": selector,
            "value": value,
            "scope": scope_hash,
            "since": since_us,
            "until": until_us,
            "limit": limit,
        }
        fingerprint = _cursor_fingerprint(filters)
        token = _decode_cursor(cursor) if cursor else None
        if token and (token.get("fingerprint") != fingerprint or token.get("v") != 1):
            raise ValueError("invalid_cursor")
        try:
            with self._connect() as db:
                db.execute("BEGIN")
                snapshot_id = (
                    int(
                        db.execute(
                            "SELECT COALESCE(MAX(event_id),0) FROM events"
                        ).fetchone()[0]
                    )
                    if token is None
                    else token["max_id"]
                )
                clauses = ["event_id <= ?", "occurred_at_us > ?"]
                params: list[Any] = [snapshot_id, cutoff]
                if selector == "operation_id":
                    clauses.append("operation_id=?")
                    params.append(value)
                elif selector == "job_id":
                    clauses.append(
                        "(job_id=? OR operation_id IN ("
                        "SELECT operation_id FROM correlation_links "
                        "WHERE scope_hash=? AND job_id=?))"
                    )
                    params.extend([value, scope_hash, value])
                elif selector == "idempotency_key":
                    clauses.append(
                        "(idempotency_key=? OR operation_id IN ("
                        "SELECT operation_id FROM correlation_links "
                        "WHERE scope_hash=? AND idempotency_key=?))"
                    )
                    params.extend([value, scope_hash, value])
                else:
                    raise ValueError("invalid_selector")
                if selector != "operation_id":
                    clauses.append("scope_hash=?")
                    params.append(scope_hash)
                base_clauses = list(clauses)
                base_params = list(params)
                retained_count = int(
                    db.execute(
                        "SELECT COUNT(*) FROM events WHERE "
                        + " AND ".join(base_clauses),
                        base_params,
                    ).fetchone()[0]
                )
                expired_clauses = [c for c in base_clauses if c != "occurred_at_us > ?"]
                expired_params = [p for i, p in enumerate(base_params) if i != 1]
                expired_count = int(
                    db.execute(
                        "SELECT COUNT(*) FROM events WHERE "
                        + " AND ".join(expired_clauses)
                        + " AND occurred_at_us <= ?",
                        [*expired_params, cutoff],
                    ).fetchone()[0]
                )
                if since_us is not None:
                    clauses.append("occurred_at_us>=?")
                    params.append(since_us)
                if until_us is not None:
                    clauses.append("occurred_at_us<?")
                    params.append(until_us)
                selected_count = int(
                    db.execute(
                        "SELECT COUNT(*) FROM events WHERE " + " AND ".join(clauses),
                        params,
                    ).fetchone()[0]
                )
                completeness, reasons = _completeness_aggregate(
                    db,
                    base_clauses,
                    base_params,
                    selector,
                    time_excluded=retained_count > selected_count,
                    expired_count=expired_count,
                    selected_count=selected_count,
                )
                page_clauses = list(clauses)
                page_params = list(params)
                if token:
                    page_clauses.append(
                        "(occurred_at_us > ? OR (occurred_at_us=? AND event_id>?))"
                    )
                    page_params.extend(
                        [token["last_time"], token["last_time"], token["last_id"]]
                    )
                page_rows = db.execute(
                    "SELECT * FROM events WHERE "
                    + " AND ".join(page_clauses)
                    + " ORDER BY occurred_at_us,event_id LIMIT ?",
                    [*page_params, limit + 1],
                ).fetchall()
                has_more = len(page_rows) > limit
                page_rows = page_rows[:limit]
                next_cursor = None
                if page_rows and has_more:
                    last = page_rows[-1]
                    next_cursor = _encode_cursor(
                        {
                            "v": 1,
                            "fingerprint": fingerprint,
                            "max_id": snapshot_id,
                            "last_time": last["occurred_at_us"],
                            "last_id": last["event_id"],
                        }
                    )
                return {
                    "schema_version": 1,
                    "events": [_export(r) for r in page_rows],
                    "next_cursor": next_cursor,
                    "retention_hours": 120,
                    "retention_cutoff": _rfc3339(cutoff),
                    "completeness": completeness,
                    "completeness_reasons": reasons,
                }
        except HistoryError:
            raise
        except sqlite3.Error as exc:
            raise HistoryError("History storage unavailable") from exc
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            raise HistoryError("History storage unavailable") from exc


def _export(row: sqlite3.Row) -> dict[str, Any]:
    result = {
        key: row[key] for key in row.keys() if key not in {"details_json", "scope_hash"}
    }
    result["occurred_at"] = _rfc3339(result.pop("occurred_at_us"))
    result["details"] = json.loads(row["details_json"])
    return result


def _completeness_aggregate(
    db: sqlite3.Connection,
    clauses: list[str],
    params: list[Any],
    selector: str,
    *,
    time_excluded: bool,
    expired_count: int,
    selected_count: int,
):
    if not selected_count:
        return "unknown", ["no_retained_events"]
    groups = db.execute(
        "SELECT operation_id, COUNT(*) AS n, "
        "COUNT(DISTINCT operation_sequence) AS distinct_n, "
        "MIN(operation_sequence) AS first_seq, "
        "MAX(operation_sequence) AS last_seq, "
        "SUM(CASE WHEN json_extract(details_json, "
        "'$.history_incomplete')=1 THEN 1 ELSE 0 END) AS incomplete_n, "
        "SUM(CASE WHEN event_type='operation_started' "
        "AND operation_sequence=1 THEN 1 ELSE 0 END) AS start_n, "
        "SUM(CASE WHEN event_type='operation_finished' "
        "AND operation_sequence=(SELECT MAX(e2.operation_sequence) "
        "FROM events e2 WHERE e2.operation_id=events.operation_id) "
        "THEN 1 ELSE 0 END) AS finish_n, "
        "SUM(CASE WHEN event_type='operation_finished' "
        "AND operation_sequence=(SELECT MAX(e2.operation_sequence) "
        "FROM events e2 WHERE e2.operation_id=events.operation_id) "
        "AND json_type(details_json,'$.history_incomplete')='false' "
        "THEN 1 ELSE 0 END) AS finish_confirmed_n, "
        "SUM(CASE WHEN event_type='operation_finished' "
        "AND operation_sequence=(SELECT MAX(e2.operation_sequence) "
        "FROM events e2 WHERE e2.operation_id=events.operation_id) "
        "AND json_type(details_json,'$.history_incomplete')='true' "
        "THEN 1 ELSE 0 END) AS finish_failed_n "
        "FROM events WHERE " + " AND ".join(clauses) + " GROUP BY operation_id",
        params,
    )
    reasons: list[str] = []
    logging_failure = False
    missing_start = False
    missing_finish = False
    missing_confirmation = False
    for row in groups:
        first, last = int(row["first_seq"]), int(row["last_seq"])
        # A missing prefix may be retention; only an interior discontinuity proves loss.
        interior_gap = int(row["distinct_n"]) < last - first + 1
        logging_failure |= bool(row["incomplete_n"]) or interior_gap
        missing_start |= not bool(row["start_n"])
        missing_finish |= not bool(row["finish_n"])
        missing_confirmation |= not (
            row["finish_confirmed_n"] or row["finish_failed_n"]
        )
    if logging_failure:
        reasons.append("logging_failure")
    if expired_count:
        reasons.append("retention_window")
    if time_excluded:
        reasons.append("time_filter")
    if selector == "operation_id":
        if missing_start:
            reasons.append("missing_start")
        if missing_finish:
            reasons.append("missing_finish")
        elif missing_confirmation:
            reasons.append("missing_finish")
        reasons = list(dict.fromkeys(reasons))
        if any(
            r in reasons for r in ("logging_failure", "retention_window", "time_filter")
        ):
            return "partial", reasons
        if reasons:
            return "unknown", reasons
        return "full", []
    if logging_failure or expired_count or time_excluded:
        return "partial", reasons
    return "unknown", ["lifecycle_not_proven"]


def _has_gap(rows):
    grouped: dict[str, list[int]] = {}
    for row in rows:
        grouped.setdefault(row["operation_id"], []).append(
            int(row["operation_sequence"])
        )
    for sequences in grouped.values():
        seqs = sorted(sequences)
        if len(seqs) != len(set(seqs)) or (
            seqs and seqs != list(range(seqs[0], seqs[-1] + 1))
        ):
            return True
    return False


def _encode_cursor(value):
    return (
        base64.urlsafe_b64encode(json.dumps(value, separators=(",", ":")).encode())
        .decode()
        .rstrip("=")
    )


def _decode_cursor(value):
    try:
        decoded = json.loads(base64.urlsafe_b64decode(value + "=" * (-len(value) % 4)))
        if (
            not isinstance(decoded, dict)
            or decoded.get("v") != 1
            or not isinstance(decoded.get("fingerprint"), str)
            or type(decoded.get("max_id")) is not int
            or type(decoded.get("last_time")) is not int
            or type(decoded.get("last_id")) is not int
            or decoded["max_id"] < 0
            or decoded["last_id"] < 0
            or decoded["last_time"] < 0
            or decoded["max_id"] > _SQLITE_INT_MAX
            or decoded["last_id"] > _SQLITE_INT_MAX
            or decoded["last_time"] > _SQLITE_INT_MAX
        ):
            raise ValueError
        return decoded
    except Exception as exc:
        raise ValueError("invalid_cursor") from exc


def parse_timestamp(value: str) -> int:
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})",
        value,
    ):
        raise ValueError("timestamp must be RFC3339 with a timezone")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("timestamp must be RFC3339 with a timezone") from exc
    if parsed.tzinfo is None:
        raise ValueError("timestamp must include a timezone")
    return int(parsed.astimezone(UTC).timestamp() * 1_000_000)


def validate_cursor(
    cursor: str | None,
    selector: str,
    value: str,
    *,
    scope_hash: str | None,
    since_us: int | None,
    until_us: int | None,
    limit: int,
) -> None:
    if cursor is None:
        return
    filters = {
        "selector": selector,
        "value": value,
        "scope": scope_hash,
        "since": since_us,
        "until": until_us,
        "limit": limit,
    }
    token = _decode_cursor(cursor)
    if token.get("fingerprint") != _cursor_fingerprint(filters):
        raise ValueError("invalid_cursor")


def _cursor_fingerprint(filters: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(filters, sort_keys=True).encode()).hexdigest()


def _rfc3339(value_us: int) -> str:
    return (
        datetime.fromtimestamp(value_us / 1_000_000, UTC)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )


def scope_for_key(api_key: str) -> str:
    return key_fingerprint(api_key)
