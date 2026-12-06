"""Durable, secret-free local state shared by CLI processes."""

from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
import platform
import re
import sqlite3
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any


class StateError(RuntimeError):
    pass


class StateConflictError(StateError):
    pass


class StateDeadlineExpired(StateError):
    pass


class SubmissionDeferredError(StateError):
    pass


def key_fingerprint(api_key: str) -> str:
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()


@lru_cache(maxsize=1)
def boot_session_id() -> str | None:
    """Return a stable identifier for this OS boot, or fail closed if unavailable."""
    system = platform.system()
    if system == "Linux":
        try:
            value = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            return f"linux:{value}" if value else None
        except OSError:
            return None
    if system == "Darwin":
        for name in ("kern.bootsessionuuid", "kern.boottime"):
            try:
                result = subprocess.run(
                    ["sysctl", "-n", name],
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=1,
                )
            except (OSError, subprocess.SubprocessError):
                continue
            if name == "kern.bootsessionuuid":
                value = result.stdout.strip()
                if re.fullmatch(r"[0-9a-fA-F-]{16,}", value):
                    return f"darwin:{value.lower()}"
            else:
                match = re.search(r"sec\s*=\s*(\d+).*?usec\s*=\s*(\d+)", result.stdout)
                if match:
                    return f"darwin:{match.group(1)}:{match.group(2)}"
        return None
    return None


_PROCESS_CLOCK_ID = f"process:{os.getpid()}:{time.monotonic_ns()}"


def elapsed_clock_id() -> str:
    """Use boot identity, or a process identity that cannot survive a restart."""
    return boot_session_id() or _PROCESS_CLOCK_ID


def state_directory() -> Path:
    configured = os.environ.get("ROYALTECHNO_STATE_DIR")
    return (
        Path(configured).expanduser()
        if configured
        else Path.home() / ".local/state/royaltechno"
    )


class StateStore:
    def __init__(self, path: str | Path | None = None, *, busy_timeout_ms: int = 3000):
        if path is None:
            directory = state_directory()
            try:
                directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            except OSError as exc:
                raise StateError("Cannot create local state directory") from exc
            path = directory / "state.sqlite3"
        self.path = Path(path)
        self.busy_timeout_ms = busy_timeout_ms
        try:
            self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with self.connect() as db:
                db.executescript("""
                    CREATE TABLE IF NOT EXISTS submissions (
                        idempotency_key TEXT PRIMARY KEY,
                        key_fingerprint TEXT NOT NULL,
                        request_fingerprint TEXT NOT NULL,
                        request_json TEXT NOT NULL,
                        created_at REAL NOT NULL,
                        first_attempt_at REAL,
                        first_attempt_monotonic REAL,
                        clock_high_water_at REAL,
                        clock_monotonic_high_water REAL,
                        clock_boot_id TEXT,
                        clock_unreliable INTEGER NOT NULL DEFAULT 0,
                        ambiguity_pending INTEGER NOT NULL DEFAULT 0,
                        creation_key_verified INTEGER NOT NULL DEFAULT 0,
                        retry_not_before REAL,
                        retry_clock_id TEXT,
                        retry_not_before_monotonic REAL,
                        retry_delay_sec REAL,
                        retry_error_json TEXT,
                        state TEXT NOT NULL,
                        attempts INTEGER NOT NULL DEFAULT 0,
                        job_id TEXT UNIQUE,
                        snapshot_json TEXT,
                        etag TEXT,
                        media_type TEXT,
                        reconciliation_json TEXT
                    );
                    CREATE TABLE IF NOT EXISTS jobs (
                        job_id TEXT NOT NULL,
                        key_fingerprint TEXT NOT NULL,
                        snapshot_json TEXT NOT NULL,
                        etag TEXT,
                        media_type TEXT,
                        observed_at REAL NOT NULL,
                        PRIMARY KEY(job_id, key_fingerprint)
                    );
                    CREATE TABLE IF NOT EXISTS job_cost_history (
                        observation_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        job_id TEXT NOT NULL,
                        reported_cost_json TEXT NOT NULL,
                        observed_at REAL NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS key_contexts (
                        key_fingerprint TEXT PRIMARY KEY,
                        limits_json TEXT,
                        limits_checked_at REAL,
                        account_identity TEXT
                    );
                    CREATE TABLE IF NOT EXISTS reservations (
                        idempotency_key TEXT PRIMARY KEY,
                        key_fingerprint TEXT NOT NULL,
                        account_scope TEXT NOT NULL,
                        family_scope TEXT NOT NULL,
                        media_type TEXT,
                        active INTEGER NOT NULL DEFAULT 1
                    );
                    CREATE TABLE IF NOT EXISTS queue_barriers (
                        key_fingerprint TEXT PRIMARY KEY,
                        submission_key TEXT NOT NULL,
                        failed_at REAL NOT NULL,
                        not_before REAL NOT NULL,
                        clock_id TEXT,
                        not_before_monotonic REAL,
                        delay_sec REAL,
                        evidence_json TEXT NOT NULL DEFAULT '{}'
                    );
                    CREATE TABLE IF NOT EXISTS kv (
                        key TEXT PRIMARY KEY,
                        value_json TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS active_policies (
                        registration_id TEXT PRIMARY KEY,
                        pid INTEGER NOT NULL,
                        key_fingerprint TEXT NOT NULL,
                        account_scope TEXT NOT NULL,
                        values_json TEXT NOT NULL,
                        registered_at REAL NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS active_policies_key
                        ON active_policies(key_fingerprint);
                    CREATE INDEX IF NOT EXISTS active_policies_account
                        ON active_policies(account_scope);
                    CREATE TABLE IF NOT EXISTS dispatch_queue (
                        ticket INTEGER PRIMARY KEY AUTOINCREMENT,
                        pid INTEGER NOT NULL,
                        key_fingerprint TEXT NOT NULL,
                        operation TEXT NOT NULL,
                        context TEXT NOT NULL,
                        target TEXT NOT NULL,
                        enqueued_at REAL NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS rate_buckets (
                        scope TEXT NOT NULL,
                        scope_key TEXT NOT NULL,
                        tokens REAL NOT NULL,
                        updated_at REAL NOT NULL,
                        clock_id TEXT,
                        updated_monotonic REAL,
                        PRIMARY KEY(scope, scope_key)
                    );
                    CREATE TABLE IF NOT EXISTS poll_schedule (
                        job_id TEXT NOT NULL,
                        media_type TEXT,
                        last_sent REAL NOT NULL,
                        next_allowed REAL NOT NULL,
                        clock_boot_id TEXT,
                        last_sent_monotonic REAL,
                        next_allowed_monotonic REAL,
                        interval_sec REAL,
                        PRIMARY KEY(job_id)
                    );
                """)
                db.execute("BEGIN IMMEDIATE")
                try:
                    columns = {
                        row["name"]
                        for row in db.execute("PRAGMA table_info(submissions)")
                    }
                    if "clock_high_water_at" not in columns:
                        db.execute(
                            "ALTER TABLE submissions ADD COLUMN "
                            "clock_high_water_at REAL"
                        )
                        db.execute(
                            "UPDATE submissions SET clock_high_water_at="
                            "COALESCE(first_attempt_at, created_at)"
                        )
                        columns.add("clock_high_water_at")
                    if "first_attempt_monotonic" not in columns:
                        db.execute(
                            "ALTER TABLE submissions ADD COLUMN "
                            "first_attempt_monotonic REAL"
                        )
                        columns.add("first_attempt_monotonic")
                    if "clock_monotonic_high_water" not in columns:
                        db.execute(
                            "ALTER TABLE submissions ADD COLUMN "
                            "clock_monotonic_high_water REAL"
                        )
                    if "clock_boot_id" not in columns:
                        db.execute(
                            "ALTER TABLE submissions ADD COLUMN clock_boot_id TEXT"
                        )
                    if "clock_unreliable" not in columns:
                        db.execute(
                            "ALTER TABLE submissions ADD COLUMN clock_unreliable "
                            "INTEGER NOT NULL DEFAULT 0"
                        )
                    if "first_attempt_at" not in columns:
                        db.execute(
                            "ALTER TABLE submissions ADD COLUMN first_attempt_at REAL"
                        )
                        db.execute(
                            """UPDATE submissions
                            SET first_attempt_at=created_at
                            WHERE attempts > 0 AND first_attempt_at IS NULL"""
                        )
                        columns.add("first_attempt_at")
                    if "ambiguity_pending" not in columns:
                        db.execute(
                            """ALTER TABLE submissions ADD COLUMN ambiguity_pending
                            INTEGER NOT NULL DEFAULT 0"""
                        )
                        db.execute(
                            """UPDATE submissions SET ambiguity_pending=1
                            WHERE job_id IS NULL AND attempts > 0 AND (
                                state IN ('ambiguous', 'submitting', 'retry_wait',
                                          'retry_deferred')
                                OR (state='rejected' AND attempts > 1)
                            )"""
                        )
                        db.execute(
                            """UPDATE reservations SET active=0
                            WHERE idempotency_key IN (
                                SELECT idempotency_key FROM submissions
                                WHERE state='rejected' AND attempts <= 1
                                  AND ambiguity_pending=0 AND job_id IS NULL
                            )"""
                        )
                    if "creation_key_verified" not in columns:
                        db.execute(
                            """ALTER TABLE submissions ADD COLUMN
                            creation_key_verified INTEGER NOT NULL DEFAULT 0"""
                        )
                        db.execute(
                            """UPDATE submissions SET creation_key_verified=1
                            WHERE job_id IS NOT NULL AND reconciliation_json IS NULL"""
                        )
                    if "retry_not_before" not in columns:
                        db.execute(
                            "ALTER TABLE submissions ADD COLUMN retry_not_before REAL"
                        )
                    if "retry_error_json" not in columns:
                        db.execute(
                            "ALTER TABLE submissions ADD COLUMN retry_error_json TEXT"
                        )
                    for column, declaration in (
                        ("retry_clock_id", "TEXT"),
                        ("retry_not_before_monotonic", "REAL"),
                        ("retry_delay_sec", "REAL"),
                    ):
                        if column not in columns:
                            db.execute(
                                "ALTER TABLE submissions ADD COLUMN "
                                f"{column} {declaration}"
                            )
                    barrier_columns = {
                        row["name"]
                        for row in db.execute("PRAGMA table_info(queue_barriers)")
                    }
                    for column, declaration in (
                        ("clock_id", "TEXT"),
                        ("not_before_monotonic", "REAL"),
                        ("delay_sec", "REAL"),
                    ):
                        if column not in barrier_columns:
                            db.execute(
                                "ALTER TABLE queue_barriers ADD COLUMN "
                                f"{column} {declaration}"
                            )
                    db.execute(
                        "UPDATE submissions SET clock_unreliable=1 "
                        "WHERE ambiguity_pending=1 "
                        "AND (first_attempt_monotonic IS NULL OR clock_boot_id IS NULL)"
                    )
                    jobs_info = list(db.execute("PRAGMA table_info(jobs)"))
                    jobs_pk = [row["name"] for row in jobs_info if row["pk"]]
                    if jobs_pk != ["job_id", "key_fingerprint"]:
                        db.execute("""CREATE TABLE jobs_scoped (
                            job_id TEXT NOT NULL,
                            key_fingerprint TEXT NOT NULL,
                            snapshot_json TEXT NOT NULL,
                            etag TEXT,
                            media_type TEXT,
                            observed_at REAL NOT NULL,
                            PRIMARY KEY(job_id, key_fingerprint)
                        )""")
                        db.execute("""INSERT INTO jobs_scoped(
                            job_id,key_fingerprint,snapshot_json,etag,media_type,observed_at
                        ) SELECT job_id,key_fingerprint,snapshot_json,etag,media_type,
                            observed_at
                          FROM jobs""")
                        db.execute("DROP TABLE jobs")
                        db.execute("ALTER TABLE jobs_scoped RENAME TO jobs")
                    schedule_info = list(db.execute("PRAGMA table_info(poll_schedule)"))
                    schedule_pk = [row["name"] for row in schedule_info if row["pk"]]
                    if schedule_pk != ["job_id"]:
                        db.execute("""CREATE TABLE poll_schedule_shared (
                            job_id TEXT PRIMARY KEY,
                            media_type TEXT,
                            last_sent REAL NOT NULL,
                            next_allowed REAL NOT NULL
                        )""")
                        db.execute("""INSERT INTO poll_schedule_shared(
                            job_id,media_type,last_sent,next_allowed
                        ) SELECT job_id,MAX(media_type),MAX(last_sent),MAX(next_allowed)
                          FROM poll_schedule GROUP BY job_id""")
                        db.execute("DROP TABLE poll_schedule")
                        db.execute(
                            "ALTER TABLE poll_schedule_shared RENAME TO poll_schedule"
                        )
                    schedule_columns = {
                        row["name"]
                        for row in db.execute("PRAGMA table_info(poll_schedule)")
                    }
                    for column, declaration in (
                        ("clock_boot_id", "TEXT"),
                        ("last_sent_monotonic", "REAL"),
                        ("next_allowed_monotonic", "REAL"),
                        ("interval_sec", "REAL"),
                    ):
                        if column not in schedule_columns:
                            db.execute(
                                "ALTER TABLE poll_schedule ADD COLUMN "
                                f"{column} {declaration}"
                            )
                    rate_columns = {
                        row["name"]
                        for row in db.execute("PRAGMA table_info(rate_buckets)")
                    }
                    for column, declaration in (
                        ("clock_id", "TEXT"),
                        ("updated_monotonic", "REAL"),
                    ):
                        if column not in rate_columns:
                            db.execute(
                                "ALTER TABLE rate_buckets ADD COLUMN "
                                f"{column} {declaration}"
                            )
                    db.commit()
                except Exception:
                    db.rollback()
                    raise
        except sqlite3.Error as exc:
            raise StateError("Cannot initialize local state") from exc

    def connect(self, busy_timeout_ms: int | None = None) -> sqlite3.Connection:
        timeout_ms = (
            self.busy_timeout_ms
            if busy_timeout_ms is None
            else max(0, min(self.busy_timeout_ms, busy_timeout_ms))
        )
        db = sqlite3.connect(self.path, timeout=timeout_ms / 1000, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute(f"PRAGMA busy_timeout={int(timeout_ms)}")
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("PRAGMA synchronous=FULL")
        return db

    @contextmanager
    def submission_lock(self, idem_key: str) -> Iterator[None]:
        """Serialize submit/retry flows for one UUID across CLI processes."""
        digest = hashlib.sha256(idem_key.encode("utf-8")).hexdigest()
        lock_path = self.path.parent / f"submission-{digest}.lock"
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    @contextmanager
    def transaction(
        self, busy_timeout_ms: int | None = None, *, deadline: float | None = None
    ) -> Iterator[sqlite3.Connection]:
        timeout_ms = (
            self.busy_timeout_ms if busy_timeout_ms is None else busy_timeout_ms
        )
        if deadline is not None:
            remaining_ms = math.floor((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                raise StateDeadlineExpired("SQLite operation exceeded its deadline")
            timeout_ms = min(timeout_ms, remaining_ms)
        db = self.connect(timeout_ms)
        try:
            db.execute("BEGIN IMMEDIATE")
            if deadline is not None and time.monotonic() >= deadline:
                raise StateDeadlineExpired("SQLite operation exceeded its deadline")
            yield db
            db.commit()
            if deadline is not None and time.monotonic() >= deadline:
                raise StateDeadlineExpired("SQLite operation exceeded its deadline")
        except sqlite3.OperationalError as exc:
            db.rollback()
            if deadline is not None and time.monotonic() >= deadline:
                raise StateDeadlineExpired(
                    "SQLite operation exceeded its deadline"
                ) from exc
            raise
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def get_submission(self, idem_key: str) -> dict[str, Any] | None:
        try:
            with self.connect() as db:
                row = db.execute(
                    "SELECT * FROM submissions WHERE idempotency_key=?", (idem_key,)
                ).fetchone()
            return dict(row) if row else None
        except sqlite3.Error as exc:
            raise StateError("Cannot read local submission state") from exc

    @staticmethod
    def _active_account_reservations(db, account_scope: str) -> int:
        if account_scope == "unknown-account":
            query = "SELECT COUNT(*) FROM reservations WHERE active=1"
            params = ()
        else:
            query = (
                "SELECT COUNT(*) FROM reservations WHERE active=1 "
                "AND (account_scope=? OR account_scope='unknown-account')"
            )
            params = (account_scope,)
        return int(db.execute(query, params).fetchone()[0])

    def create_submission(
        self,
        idem_key: str,
        key_hash: str,
        request_hash: str,
        request: dict[str, Any],
        now: float,
        media_type: str | None = None,
        *,
        account_scope: str = "unknown-account",
        family_scope: str = "unknown-family",
        key_limit: int = 20,
        account_limit: int | None = None,
        family_limit: int | None = None,
        video_limit: int | None = None,
    ) -> None:
        try:
            with self.transaction() as db:
                counts = {
                    "key": db.execute(
                        """SELECT COUNT(*) FROM reservations
                        WHERE key_fingerprint=? AND active=1""",
                        (key_hash,),
                    ).fetchone()[0],
                    "account": self._active_account_reservations(db, account_scope),
                    "family": db.execute(
                        """SELECT COUNT(*) FROM reservations
                        WHERE family_scope=? AND active=1""",
                        (family_scope,),
                    ).fetchone()[0],
                    "video": db.execute(
                        """SELECT COUNT(*) FROM reservations
                        WHERE media_type='video' AND active=1"""
                    ).fetchone()[0],
                }
                if counts["key"] >= key_limit:
                    raise SubmissionDeferredError(
                        "Submission deferred: API key capacity is full"
                    )
                if account_limit is not None and counts["account"] >= account_limit:
                    raise SubmissionDeferredError(
                        "Submission deferred: account capacity is full"
                    )
                if family_limit is not None and counts["family"] >= family_limit:
                    raise SubmissionDeferredError(
                        "Submission deferred: model family capacity is full"
                    )
                if (
                    media_type == "video"
                    and video_limit is not None
                    and counts["video"] >= video_limit
                ):
                    raise SubmissionDeferredError(
                        "Submission deferred: video capacity is full"
                    )
                db.execute(
                    """INSERT INTO submissions (
                        idempotency_key, key_fingerprint, request_fingerprint,
                        request_json, created_at, clock_high_water_at, state, media_type
                    ) VALUES (?, ?, ?, ?, ?, ?, 'new', ?)""",
                    (
                        idem_key,
                        key_hash,
                        request_hash,
                        json.dumps(request, sort_keys=True, separators=(",", ":")),
                        now,
                        now,
                        media_type,
                    ),
                )
                db.execute(
                    """INSERT INTO reservations(
                        idempotency_key, key_fingerprint, account_scope,
                        family_scope, media_type, active
                    ) VALUES (?, ?, ?, ?, ?, 1)""",
                    (idem_key, key_hash, account_scope, family_scope, media_type),
                )
        except sqlite3.IntegrityError as exc:
            raise StateError("Idempotency key already exists") from exc
        except sqlite3.Error as exc:
            raise StateError("Cannot persist submission before dispatch") from exc

    def update_submission(self, idem_key: str, **fields: Any) -> None:
        allowed = {
            "state",
            "attempts",
            "job_id",
            "snapshot_json",
            "etag",
            "reconciliation_json",
        }
        if set(fields) - allowed:
            raise ValueError("Unsupported submission state field")
        values = {
            k: (
                json.dumps(v, separators=(",", ":"))
                if k.endswith("_json") and v is not None and not isinstance(v, str)
                else v
            )
            for k, v in fields.items()
        }
        assignments = ",".join(f"{key}=?" for key in values)
        try:
            with self.transaction() as db:
                db.execute(
                    f"UPDATE submissions SET {assignments} WHERE idempotency_key=?",
                    (*values.values(), idem_key),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot update submission state") from exc

    def mark_submission_dispatch(
        self,
        idem_key: str,
        dispatched_at: float,
        dispatched_monotonic: float,
    ) -> bool | None:
        """Persist possible acceptance immediately before sending a POST."""
        try:
            with self.transaction() as db:
                row = db.execute(
                    "SELECT ambiguity_pending, clock_high_water_at, "
                    "clock_monotonic_high_water, clock_boot_id, clock_unreliable "
                    "FROM submissions "
                    "WHERE idempotency_key=?",
                    (idem_key,),
                ).fetchone()
                if not row:
                    raise StateConflictError(
                        "Submission binding disappeared before dispatch"
                    )
                if row["ambiguity_pending"] and (
                    row["clock_unreliable"]
                    or boot_session_id() is None
                    or row["clock_boot_id"] != boot_session_id()
                    or self._clock_diverged(
                        row["clock_high_water_at"],
                        row["clock_monotonic_high_water"],
                        dispatched_at,
                        dispatched_monotonic,
                    )
                ):
                    db.execute(
                        "UPDATE submissions SET clock_unreliable=1 "
                        "WHERE idempotency_key=?",
                        (idem_key,),
                    )
                    return None
                db.execute(
                    """UPDATE submissions SET
                        first_attempt_at=CASE WHEN ambiguity_pending=1
                            THEN first_attempt_at ELSE ? END,
                        first_attempt_monotonic=CASE WHEN ambiguity_pending=1
                            THEN first_attempt_monotonic ELSE ? END,
                        clock_high_water_at=CASE WHEN ambiguity_pending=1
                            THEN MAX(COALESCE(clock_high_water_at, ?), ?) ELSE ? END,
                        clock_monotonic_high_water=CASE WHEN ambiguity_pending=1
                            THEN MAX(COALESCE(clock_monotonic_high_water, ?), ?)
                            ELSE ? END,
                        clock_boot_id=CASE WHEN ambiguity_pending=1
                            THEN clock_boot_id ELSE ? END,
                        clock_unreliable=CASE WHEN ambiguity_pending=1
                            THEN clock_unreliable ELSE 0 END,
                        attempts=attempts+1, state='submitting', retry_not_before=NULL,
                        retry_clock_id=NULL, retry_not_before_monotonic=NULL,
                        retry_delay_sec=NULL,
                        retry_error_json=NULL,
                        ambiguity_pending=1
                    WHERE idempotency_key=?""",
                    (
                        dispatched_at,
                        dispatched_monotonic,
                        dispatched_at,
                        dispatched_at,
                        dispatched_at,
                        dispatched_monotonic,
                        dispatched_monotonic,
                        dispatched_monotonic,
                        boot_session_id(),
                        idem_key,
                    ),
                )
                return bool(row["ambiguity_pending"])
        except sqlite3.Error as exc:
            raise StateError("Cannot record submission dispatch") from exc

    @staticmethod
    def _clock_diverged(
        wall_high_water: float | None,
        monotonic_high_water: float | None,
        wall_now: float,
        monotonic_now: float,
    ) -> bool:
        if wall_high_water is None or monotonic_high_water is None:
            return True
        wall_elapsed = wall_now - wall_high_water
        monotonic_elapsed = monotonic_now - monotonic_high_water
        return (
            wall_elapsed < 0
            or monotonic_elapsed < 0
            or abs(wall_elapsed - monotonic_elapsed) > 300
        )

    def observe_submission_clock(
        self, idem_key: str, now: float, monotonic_now: float
    ) -> bool:
        """Persist a wall-clock high-water mark; regressions make expiry uncertain."""
        try:
            with self.transaction() as db:
                row = db.execute(
                    "SELECT clock_high_water_at, clock_monotonic_high_water, "
                    "clock_boot_id, clock_unreliable, ambiguity_pending "
                    "FROM submissions "
                    "WHERE idempotency_key=?",
                    (idem_key,),
                ).fetchone()
                if row is None:
                    raise StateConflictError("Submission binding disappeared")
                unreliable = bool(row["ambiguity_pending"]) and (
                    bool(row["clock_unreliable"])
                    or boot_session_id() is None
                    or row["clock_boot_id"] != boot_session_id()
                    or (
                        self._clock_diverged(
                            row["clock_high_water_at"],
                            row["clock_monotonic_high_water"],
                            now,
                            monotonic_now,
                        )
                    )
                )
                if row["ambiguity_pending"]:
                    db.execute(
                        "UPDATE submissions SET "
                        "clock_high_water_at=MAX(COALESCE(clock_high_water_at, ?), ?), "
                        "clock_monotonic_high_water=MAX("
                        "COALESCE(clock_monotonic_high_water, ?), ?), "
                        "clock_boot_id=COALESCE(clock_boot_id, ?), "
                        "clock_unreliable=? "
                        "WHERE idempotency_key=?",
                        (
                            now,
                            now,
                            monotonic_now,
                            monotonic_now,
                            boot_session_id(),
                            int(unreliable),
                            idem_key,
                        ),
                    )
                else:
                    db.execute(
                        "UPDATE submissions SET clock_high_water_at=?, "
                        "clock_monotonic_high_water=?, "
                        "clock_boot_id=?, "
                        "clock_unreliable=0 WHERE idempotency_key=?",
                        (now, monotonic_now, boot_session_id(), idem_key),
                    )
                return unreliable
        except sqlite3.Error as exc:
            raise StateError("Cannot validate submission clock") from exc

    def resolve_submission_attempt(
        self, idem_key: str, *, preserve_ambiguity: bool
    ) -> None:
        """Record that this HTTP attempt had a response, retaining prior ambiguity."""
        try:
            with self.transaction() as db:
                db.execute(
                    """UPDATE submissions SET ambiguity_pending=?
                    WHERE idempotency_key=?""",
                    (int(preserve_ambiguity), idem_key),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot resolve submission attempt") from exc

    def reject_submission(self, idem_key: str, *, preserve_ambiguity: bool) -> None:
        """Atomically reject a submission and release only a resolved reservation."""
        try:
            with self.transaction() as db:
                db.execute(
                    """UPDATE submissions SET state='rejected', ambiguity_pending=?
                    WHERE idempotency_key=?""",
                    (int(preserve_ambiguity), idem_key),
                )
                if not preserve_ambiguity:
                    db.execute(
                        "UPDATE reservations SET active=0 WHERE idempotency_key=?",
                        (idem_key,),
                    )
        except sqlite3.Error as exc:
            raise StateError("Cannot reject submission") from exc

    def defer_model_unavailable(
        self,
        idem_key: str,
        not_before: float,
        error: dict[str, Any],
        *,
        preserve_ambiguity: bool,
    ) -> None:
        """Persist a model outage pause and release only a resolved reservation."""
        try:
            delay = max(0.0, not_before - time.time())
            clock_id = elapsed_clock_id()
            now_monotonic = time.monotonic()
            with self.transaction() as db:
                db.execute(
                    """UPDATE submissions SET state='retry_deferred',
                        ambiguity_pending=?, retry_not_before=?, retry_error_json=?,
                        retry_clock_id=?, retry_not_before_monotonic=?,
                        retry_delay_sec=?
                    WHERE idempotency_key=?""",
                    (
                        int(preserve_ambiguity),
                        not_before,
                        json.dumps(error, separators=(",", ":")),
                        clock_id,
                        now_monotonic + delay,
                        delay,
                        idem_key,
                    ),
                )
                if not preserve_ambiguity:
                    db.execute(
                        "UPDATE reservations SET active=0 WHERE idempotency_key=?",
                        (idem_key,),
                    )
        except sqlite3.Error as exc:
            raise StateError("Cannot defer submission during model outage") from exc

    def submission_retry_remaining(self, idem_key: str) -> tuple[float, float | None]:
        """Return a replay gate's remaining duration using elapsed time."""
        try:
            now_wall = time.time()
            now_monotonic = time.monotonic()
            clock_id = elapsed_clock_id()
            with self.transaction() as db:
                row = db.execute(
                    """SELECT retry_not_before, retry_clock_id,
                        retry_not_before_monotonic, retry_delay_sec
                    FROM submissions WHERE idempotency_key=?""",
                    (idem_key,),
                ).fetchone()
                if not row or row["retry_not_before"] is None:
                    return 0.0, None
                display_not_before = float(row["retry_not_before"])
                if (
                    row["retry_clock_id"] == clock_id
                    and row["retry_not_before_monotonic"] is not None
                ):
                    remaining = max(
                        0.0,
                        float(row["retry_not_before_monotonic"]) - now_monotonic,
                    )
                else:
                    remaining = max(
                        0.0,
                        float(
                            row["retry_delay_sec"]
                            if row["retry_delay_sec"] is not None
                            else max(60.0, row["retry_not_before"] - now_wall)
                        ),
                    )
                    db.execute(
                        """UPDATE submissions SET retry_clock_id=?,
                            retry_not_before_monotonic=?, retry_delay_sec=?,
                            retry_not_before=? WHERE idempotency_key=?""",
                        (
                            clock_id,
                            now_monotonic + remaining,
                            remaining,
                            now_wall + remaining,
                            idem_key,
                        ),
                    )
                    display_not_before = now_wall + remaining
                if remaining <= 0:
                    db.execute(
                        """UPDATE submissions SET retry_not_before=NULL,
                            retry_clock_id=NULL, retry_not_before_monotonic=NULL,
                            retry_delay_sec=NULL WHERE idempotency_key=?""",
                        (idem_key,),
                    )
                    display_not_before = None
                return remaining, display_not_before
        except sqlite3.Error as exc:
            raise StateError("Cannot inspect submission retry delay") from exc

    def defer_submission_if_resolved(
        self, idem_key: str, *, state: str = "retry_deferred"
    ) -> None:
        """Defer a resolved attempt and release its reservation atomically."""
        try:
            with self.transaction() as db:
                row = db.execute(
                    "SELECT ambiguity_pending FROM submissions WHERE idempotency_key=?",
                    (idem_key,),
                ).fetchone()
                if not row:
                    raise StateConflictError(
                        "Submission binding disappeared while deferring"
                    )
                db.execute(
                    "UPDATE submissions SET state=? WHERE idempotency_key=?",
                    (state, idem_key),
                )
                if not row["ambiguity_pending"]:
                    db.execute(
                        "UPDATE reservations SET active=0 WHERE idempotency_key=?",
                        (idem_key,),
                    )
        except StateConflictError:
            raise
        except sqlite3.Error as exc:
            raise StateError("Cannot defer submission") from exc

    def create_deferred_submission(
        self,
        idem_key: str,
        key_hash: str,
        request_hash: str,
        request: dict[str, Any],
        now: float,
    ) -> None:
        """Remember an input whose live catalog/account check must be retried."""
        try:
            with self.transaction() as db:
                db.execute(
                    """INSERT INTO submissions(
                        idempotency_key, key_fingerprint, request_fingerprint,
                        request_json, created_at, clock_high_water_at, state, attempts
                    ) VALUES (?, ?, ?, ?, ?, ?, 'deferred', 0)""",
                    (
                        idem_key,
                        key_hash,
                        request_hash,
                        json.dumps(request, sort_keys=True, separators=(",", ":")),
                        now,
                        now,
                    ),
                )
        except sqlite3.IntegrityError as exc:
            raise StateError("Idempotency key already exists") from exc
        except sqlite3.Error as exc:
            raise StateError("Cannot persist deferred submission") from exc

    def activate_deferred_submission(
        self,
        idem_key: str,
        *,
        media_type: str,
        account_scope: str,
        family_scope: str,
        key_limit: int,
        account_limit: int | None,
        family_limit: int | None,
        video_limit: int | None,
    ) -> None:
        try:
            with self.transaction() as db:
                row = db.execute(
                    "SELECT * FROM submissions WHERE idempotency_key=?",
                    (idem_key,),
                ).fetchone()
                if (
                    not row
                    or row["state"] not in {"deferred", "rejected"}
                    or row["job_id"]
                ):
                    raise StateConflictError("Submission cannot reacquire capacity")
                key_hash = row["key_fingerprint"]
                counts = {
                    "key": db.execute(
                        "SELECT COUNT(*) FROM reservations "
                        "WHERE key_fingerprint=? AND active=1",
                        (key_hash,),
                    ).fetchone()[0],
                    "account": self._active_account_reservations(db, account_scope),
                    "family": db.execute(
                        "SELECT COUNT(*) FROM reservations "
                        "WHERE family_scope=? AND active=1",
                        (family_scope,),
                    ).fetchone()[0],
                    "video": db.execute(
                        "SELECT COUNT(*) FROM reservations "
                        "WHERE media_type='video' AND active=1"
                    ).fetchone()[0],
                }
                if counts["key"] >= key_limit:
                    raise SubmissionDeferredError(
                        "Submission deferred: API key capacity is full"
                    )
                if account_limit is not None and counts["account"] >= account_limit:
                    raise SubmissionDeferredError(
                        "Submission deferred: account capacity is full"
                    )
                if family_limit is not None and counts["family"] >= family_limit:
                    raise SubmissionDeferredError(
                        "Submission deferred: model family capacity is full"
                    )
                if (
                    media_type == "video"
                    and video_limit is not None
                    and counts["video"] >= video_limit
                ):
                    raise SubmissionDeferredError(
                        "Submission deferred: video capacity is full"
                    )
                db.execute(
                    "UPDATE submissions SET media_type=?, state='new' "
                    "WHERE idempotency_key=?",
                    (media_type, idem_key),
                )
                db.execute(
                    """INSERT INTO reservations(
                        idempotency_key, key_fingerprint, account_scope,
                        family_scope, media_type, active
                    ) VALUES (?, ?, ?, ?, ?, 1)
                    ON CONFLICT(idempotency_key) DO UPDATE SET
                        key_fingerprint=excluded.key_fingerprint,
                        account_scope=excluded.account_scope,
                        family_scope=excluded.family_scope,
                        media_type=excluded.media_type,
                        active=1""",
                    (idem_key, key_hash, account_scope, family_scope, media_type),
                )
        except StateConflictError:
            raise
        except sqlite3.Error as exc:
            raise StateError("Cannot activate deferred submission") from exc

    def retry_fits_capacity(
        self,
        idem_key: str,
        *,
        account_scope: str,
        family_scope: str,
        key_limit: int,
        account_limit: int | None,
        family_limit: int | None,
        video_limit: int | None,
    ) -> bool:
        """Check updated live ceilings while counting the existing reservation."""
        try:
            with self.connect() as db:
                row = db.execute(
                    "SELECT key_fingerprint, media_type FROM reservations "
                    "WHERE idempotency_key=? AND active=1",
                    (idem_key,),
                ).fetchone()
                if not row:
                    return False
                key_hash = row["key_fingerprint"]
                key_count = db.execute(
                    "SELECT COUNT(*) FROM reservations "
                    "WHERE key_fingerprint=? AND active=1",
                    (key_hash,),
                ).fetchone()[0]
                account_count = self._active_account_reservations(db, account_scope)
                family_count = db.execute(
                    "SELECT COUNT(*) FROM reservations "
                    "WHERE family_scope=? AND active=1",
                    (family_scope,),
                ).fetchone()[0]
                video_count = db.execute(
                    "SELECT COUNT(*) FROM reservations "
                    "WHERE media_type='video' AND active=1"
                ).fetchone()[0]
            return not (
                key_count > key_limit
                or (account_limit is not None and account_count > account_limit)
                or (family_limit is not None and family_count > family_limit)
                or (
                    row["media_type"] == "video"
                    and video_limit is not None
                    and video_count > video_limit
                )
            )
        except sqlite3.Error as exc:
            raise StateError("Cannot check retry capacity") from exc

    def has_active_reservation(self, idem_key: str) -> bool:
        try:
            with self.connect() as db:
                row = db.execute(
                    "SELECT 1 FROM reservations WHERE idempotency_key=? AND active=1",
                    (idem_key,),
                ).fetchone()
            return row is not None
        except sqlite3.Error as exc:
            raise StateError("Cannot inspect submission reservation") from exc

    def find_job(self, job_id: str, key_hash: str) -> dict[str, Any] | None:
        try:
            with self.connect() as db:
                row = db.execute(
                    "SELECT * FROM jobs WHERE job_id=? AND key_fingerprint=?",
                    (job_id, key_hash),
                ).fetchone()
            if not row:
                return None
            result = dict(row)
            result["snapshot"] = json.loads(result.pop("snapshot_json"))
            return result
        except (sqlite3.Error, json.JSONDecodeError) as exc:
            raise StateError("Cannot read local job state") from exc

    def save_job(
        self,
        job_id: str,
        key_hash: str,
        snapshot: dict[str, Any],
        etag: str | None,
        media_type: str | None,
        observed_at: float,
        idem_key: str | None = None,
        *,
        deadline: float | None = None,
    ) -> None:
        encoded = json.dumps(snapshot, separators=(",", ":"), ensure_ascii=False)
        try:
            with self.transaction(deadline=deadline) as db:
                db.execute(
                    """INSERT INTO jobs (
                        job_id, key_fingerprint, snapshot_json, etag,
                        media_type, observed_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(job_id, key_fingerprint) DO UPDATE SET
                        snapshot_json=excluded.snapshot_json,
                        etag=excluded.etag,
                        media_type=COALESCE(excluded.media_type, jobs.media_type),
                        observed_at=excluded.observed_at""",
                    (job_id, key_hash, encoded, etag, media_type, observed_at),
                )
                self._record_capacity_evidence(
                    db, job_id, key_hash, snapshot, observed_at
                )
                if "cost_usd_cents" in snapshot:
                    db.execute(
                        """INSERT INTO job_cost_history(
                            job_id, reported_cost_json, observed_at
                        ) VALUES (?, ?, ?)""",
                        (
                            job_id,
                            json.dumps(snapshot["cost_usd_cents"]),
                            observed_at,
                        ),
                    )
                if idem_key:
                    db.execute(
                        """UPDATE submissions SET job_id=?, snapshot_json=?,
                            etag=?, state=?, ambiguity_pending=0,
                            creation_key_verified=1
                            WHERE idempotency_key=?""",
                        (
                            job_id,
                            encoded,
                            etag,
                            snapshot.get("status", "accepted"),
                            idem_key,
                        ),
                    )
                    if snapshot.get("status") in {"succeeded", "failed", "canceled"}:
                        db.execute(
                            "UPDATE reservations SET active=0 WHERE idempotency_key=?",
                            (idem_key,),
                        )
                if snapshot.get("status") in {"succeeded", "failed", "canceled"}:
                    db.execute(
                        """UPDATE reservations SET active=0 WHERE idempotency_key=(
                            SELECT idempotency_key FROM submissions
                            WHERE job_id=? AND key_fingerprint=?
                        )""",
                        (job_id, key_hash),
                    )
        except sqlite3.Error as exc:
            raise StateError("Cannot persist confirmed job snapshot") from exc

    @staticmethod
    def _record_capacity_evidence(db, job_id, key_hash, snapshot, observed_at):
        barrier = db.execute(
            "SELECT * FROM queue_barriers WHERE key_fingerprint=?", (key_hash,)
        ).fetchone()
        if not barrier or observed_at < barrier["failed_at"]:
            return
        linked = db.execute(
            """SELECT 1 FROM submissions WHERE job_id=? AND key_fingerprint=?
            AND creation_key_verified=1""",
            (job_id, key_hash),
        ).fetchone()
        if not linked:
            return
        status = snapshot.get("status")
        evidence = json.loads(barrier["evidence_json"] or "{}")
        active_ids = set(evidence.get("active_ids", []))
        if status in {"queued", "processing"}:
            active_ids.add(job_id)
            evidence["active_ids"] = sorted(active_ids)
            db.execute(
                "UPDATE queue_barriers SET evidence_json=? WHERE key_fingerprint=?",
                (json.dumps(evidence, separators=(",", ":")), key_hash),
            )
            return
        if status not in {"succeeded", "failed", "canceled"}:
            return
        completed_at = snapshot.get("completed_at")
        completed_epoch = None
        if isinstance(completed_at, str):
            try:
                value = datetime.fromisoformat(completed_at.replace("Z", "+00:00"))
                if value.tzinfo is None:
                    value = value.replace(tzinfo=UTC)
                completed_epoch = value.timestamp()
            except ValueError:
                pass
        proven = (
            completed_epoch is not None and completed_epoch > barrier["failed_at"]
        ) or (completed_at is None and job_id in active_ids)
        if proven:
            evidence["capacity_confirmed"] = True
            db.execute(
                "UPDATE queue_barriers SET evidence_json=? WHERE key_fingerprint=?",
                (json.dumps(evidence, separators=(",", ":")), key_hash),
            )

    def record_not_modified(
        self,
        job_id: str,
        key_hash: str,
        etag: str | None,
        observed_at: float,
        *,
        deadline: float | None = None,
    ) -> bool:
        try:
            with self.transaction(deadline=deadline) as db:
                row = db.execute(
                    """SELECT snapshot_json, etag, key_fingerprint
                    FROM jobs WHERE job_id=? AND key_fingerprint=?""",
                    (job_id, key_hash),
                ).fetchone()
                if not row or not etag or row["etag"] != etag:
                    return False
                snapshot = json.loads(row["snapshot_json"])
                if snapshot.get("status") not in {"queued", "processing"}:
                    return False
                db.execute(
                    "UPDATE jobs SET observed_at=? WHERE job_id=? "
                    "AND key_fingerprint=?",
                    (observed_at, job_id, key_hash),
                )
                self._record_capacity_evidence(
                    db, job_id, key_hash, snapshot, observed_at
                )
                return True
        except (sqlite3.Error, json.JSONDecodeError) as exc:
            raise StateError("Cannot record conditional job observation") from exc

    def get_poll_schedule(
        self, job_id: str, key_hash: str | None = None
    ) -> dict[str, Any] | None:
        try:
            with self.connect() as db:
                row = db.execute(
                    "SELECT * FROM poll_schedule WHERE job_id=?",
                    (job_id,),
                ).fetchone()
            return dict(row) if row else None
        except sqlite3.Error as exc:
            raise StateError("Cannot read job polling schedule") from exc

    def record_poll_send(
        self,
        job_id: str,
        key_hash: str,
        media_type: str | None,
        sent_at: float,
        interval: float,
        *,
        deadline: float | None = None,
    ) -> None:
        try:
            now_monotonic = time.monotonic()
            current_boot = elapsed_clock_id()
            with self.transaction(deadline=deadline) as db:
                db.execute(
                    """INSERT INTO poll_schedule(
                        job_id, media_type, last_sent, next_allowed, clock_boot_id,
                        last_sent_monotonic, next_allowed_monotonic, interval_sec
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(job_id) DO UPDATE SET
                        media_type=COALESCE(
                            excluded.media_type, poll_schedule.media_type
                        ),
                        last_sent=excluded.last_sent,
                        next_allowed=excluded.next_allowed,
                        clock_boot_id=excluded.clock_boot_id,
                        last_sent_monotonic=excluded.last_sent_monotonic,
                        next_allowed_monotonic=excluded.next_allowed_monotonic,
                        interval_sec=excluded.interval_sec""",
                    (
                        job_id,
                        media_type,
                        sent_at,
                        sent_at + interval,
                        current_boot,
                        now_monotonic,
                        now_monotonic + interval,
                        interval,
                    ),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot record job polling schedule") from exc

    def rebase_poll_schedule(
        self, job_id: str, interval: float, *, deadline: float | None = None
    ) -> None:
        """Conservatively restart an uncertain poll interval in this boot session."""
        try:
            now_wall = time.time()
            now_monotonic = time.monotonic()
            current_boot = elapsed_clock_id()
            with self.transaction(deadline=deadline) as db:
                db.execute(
                    """INSERT INTO poll_schedule(
                        job_id, media_type, last_sent, next_allowed, clock_boot_id,
                        last_sent_monotonic, next_allowed_monotonic, interval_sec
                    ) VALUES (?, NULL, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(job_id) DO UPDATE SET
                        clock_boot_id=excluded.clock_boot_id,
                        last_sent_monotonic=excluded.last_sent_monotonic,
                        next_allowed_monotonic=excluded.next_allowed_monotonic,
                        interval_sec=excluded.interval_sec,
                        last_sent=excluded.last_sent,
                        next_allowed=excluded.next_allowed""",
                    (
                        job_id,
                        now_wall,
                        now_wall + interval,
                        current_boot,
                        now_monotonic,
                        now_monotonic + interval,
                        interval,
                    ),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot rebase job polling schedule") from exc

    def live_capacity_limits(
        self, key_hash: str, account_scope: str
    ) -> list[dict[str, Any]]:
        """Read the newest shared live limits known for the dispatch scope."""
        try:
            with self.connect() as db:
                if account_scope and account_scope != "unknown-account":
                    rows = db.execute(
                        """SELECT key_fingerprint, limits_json FROM key_contexts
                        WHERE key_fingerprint=? OR account_identity=?""",
                        (key_hash, account_scope),
                    ).fetchall()
                else:
                    rows = db.execute(
                        """SELECT key_fingerprint, limits_json FROM key_contexts
                        WHERE key_fingerprint=? OR account_identity IS NULL
                          OR account_identity=''""",
                        (key_hash,),
                    ).fetchall()
            return [
                {**json.loads(row[1]), "_key_fingerprint": row[0]}
                for row in rows
                if row[1]
            ]
        except (sqlite3.Error, json.JSONDecodeError) as exc:
            raise StateError("Cannot read live capacity limits") from exc

    def retire_clocked_pause(
        self,
        group: str,
        key: str,
        wall_until: float,
        clock_id: str,
        deadline_monotonic: float,
    ) -> None:
        """Remove an expired pause without deleting a newer concurrent pause."""
        clock_key = f"{group}:{key}"
        try:
            with self.transaction() as db:
                clock_row = db.execute(
                    "SELECT value_json FROM kv WHERE key='pause_clocks'"
                ).fetchone()
                clocks = json.loads(clock_row[0]) if clock_row else {}
                current = clocks.get(clock_key)
                if (
                    not current
                    or current.get("boot_id") != clock_id
                    or current.get("deadline_monotonic") != deadline_monotonic
                ):
                    return
                del clocks[clock_key]
                db.execute(
                    """INSERT INTO kv(key,value_json) VALUES('pause_clocks', ?)
                    ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json""",
                    (json.dumps(clocks, separators=(",", ":")),),
                )
                pause_row = db.execute(
                    "SELECT value_json FROM kv WHERE key=?", (group,)
                ).fetchone()
                pauses = json.loads(pause_row[0]) if pause_row else {}
                if key in pauses and float(pauses[key]) == float(wall_until):
                    del pauses[key]
                    db.execute(
                        "INSERT INTO kv(key,value_json) VALUES(?, ?) "
                        "ON CONFLICT(key) DO UPDATE SET "
                        "value_json=excluded.value_json",
                        (group, json.dumps(pauses, separators=(",", ":"))),
                    )
        except (sqlite3.Error, json.JSONDecodeError) as exc:
            raise StateError("Cannot retire expired scheduler pause") from exc

    def save_key_context(
        self,
        key_hash: str,
        limits: dict[str, Any] | None = None,
        checked_at: float | None = None,
        account_identity: str | None = None,
    ) -> None:
        try:
            with self.transaction() as db:
                db.execute(
                    """INSERT INTO key_contexts (
                        key_fingerprint, limits_json, limits_checked_at,
                        account_identity
                    ) VALUES (?, ?, ?, ?)
                    ON CONFLICT(key_fingerprint) DO UPDATE SET
                        limits_json=COALESCE(
                            excluded.limits_json, key_contexts.limits_json
                        ),
                        limits_checked_at=COALESCE(
                            excluded.limits_checked_at,
                            key_contexts.limits_checked_at
                        ),
                        account_identity=COALESCE(
                            excluded.account_identity,
                            key_contexts.account_identity
                        )""",
                    (
                        key_hash,
                        json.dumps(limits, separators=(",", ":"))
                        if limits is not None
                        else None,
                        checked_at,
                        account_identity,
                    ),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot persist API key context") from exc

    def register_policy(
        self,
        registration_id: str,
        pid: int,
        key_hash: str,
        account_scope: str,
        values: dict[str, Any],
        now: float,
    ) -> None:
        try:
            with self.transaction() as db:
                db.execute(
                    """INSERT OR REPLACE INTO active_policies(
                        registration_id, pid, key_fingerprint, account_scope,
                        values_json, registered_at
                    ) VALUES (?, ?, ?, ?, ?, ?)""",
                    (
                        registration_id,
                        pid,
                        key_hash,
                        account_scope,
                        json.dumps(values, separators=(",", ":")),
                        now,
                    ),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot register active API policy") from exc

    def unregister_policy(self, registration_id: str) -> None:
        try:
            with self.transaction() as db:
                db.execute(
                    "DELETE FROM active_policies WHERE registration_id=?",
                    (registration_id,),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot unregister active API policy") from exc

    def update_policy_scope(self, registration_id: str, account_scope: str) -> None:
        try:
            with self.transaction() as db:
                db.execute(
                    "UPDATE active_policies SET account_scope=? "
                    "WHERE registration_id=?",
                    (account_scope, registration_id),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot update active policy scope") from exc

    def process_ids(self) -> set[int]:
        try:
            with self.connect() as db:
                rows = db.execute(
                    "SELECT pid FROM active_policies "
                    "UNION SELECT pid FROM dispatch_queue"
                ).fetchall()
            return {int(row[0]) for row in rows}
        except sqlite3.Error as exc:
            raise StateError("Cannot inspect scheduler process owners") from exc

    def remove_process(self, pid: int) -> None:
        try:
            with self.transaction() as db:
                db.execute("DELETE FROM active_policies WHERE pid=?", (pid,))
                db.execute("DELETE FROM dispatch_queue WHERE pid=?", (pid,))
        except sqlite3.Error as exc:
            raise StateError("Cannot recover scheduler process state") from exc

    def active_policy_values(self, key_hash: str | None) -> list[dict[str, Any]]:
        try:
            with self.connect() as db:
                if key_hash is None:
                    rows = db.execute(
                        """SELECT key_fingerprint, account_scope, values_json
                        FROM active_policies"""
                    ).fetchall()
                    return [
                        {
                            **json.loads(row[2]),
                            "_key_fingerprint": row[0],
                            "_account_scope": row[1],
                        }
                        for row in rows
                    ]
                key_context = db.execute(
                    "SELECT account_identity FROM key_contexts WHERE key_fingerprint=?",
                    (key_hash,),
                ).fetchone()
                account_scope = (
                    str(key_context[0]) if key_context and key_context[0] else None
                )
                rows = db.execute(
                    """SELECT key_fingerprint, account_scope, values_json
                    FROM active_policies
                    WHERE key_fingerprint=?
                    OR (? IS NOT NULL AND account_scope=?)
                    OR (? IS NULL AND account_scope LIKE 'unknown:%')""",
                    (key_hash, account_scope, account_scope, account_scope),
                ).fetchall()
            return [
                {
                    **json.loads(row[2]),
                    "_key_fingerprint": row[0],
                    "_account_scope": row[1],
                }
                for row in rows
            ]
        except (sqlite3.Error, json.JSONDecodeError) as exc:
            raise StateError("Cannot read active API policies") from exc

    def enqueue_dispatch(
        self,
        pid: int,
        key_hash: str,
        operation: str,
        context: str,
        target: str,
        now: float,
        deadline: float | None = None,
    ) -> int:
        busy_timeout_ms = None
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise StateDeadlineExpired("Dispatch deadline expired")
            busy_timeout_ms = min(
                self.busy_timeout_ms, max(1, math.ceil(remaining * 1000))
            )
        try:
            with self.transaction(busy_timeout_ms) as db:
                cursor = db.execute(
                    """INSERT INTO dispatch_queue(
                        pid, key_fingerprint, operation, context, target, enqueued_at
                    ) VALUES (?, ?, ?, ?, ?, ?)""",
                    (pid, key_hash, operation, context, target, now),
                )
                return int(cursor.lastrowid)
        except sqlite3.OperationalError as exc:
            if deadline is not None and "locked" in str(exc).lower():
                raise StateDeadlineExpired(
                    "Dispatch database admission timed out"
                ) from exc
            raise StateError("Cannot enqueue API request") from exc
        except sqlite3.Error as exc:
            raise StateError("Cannot enqueue API request") from exc

    def dispatch_is_next(self, ticket: int) -> bool:
        try:
            with self.connect() as db:
                row = db.execute(
                    "SELECT ticket FROM dispatch_queue ORDER BY ticket LIMIT 1"
                ).fetchone()
            return row is not None and row[0] == ticket
        except sqlite3.Error as exc:
            raise StateError("Cannot inspect API request queue") from exc

    def remove_dispatch(
        self,
        ticket: int,
        *,
        deadline: float | None = None,
        busy_timeout_ms: int | None = None,
    ) -> None:
        try:
            with self.transaction(busy_timeout_ms, deadline=deadline) as db:
                db.execute("DELETE FROM dispatch_queue WHERE ticket=?", (ticket,))
        except sqlite3.Error as exc:
            raise StateError("Cannot remove API request from queue") from exc

    def consume_rate_tokens(
        self,
        key_hash: str,
        now: float,
        *,
        key_rate: float,
        key_burst: int,
        ip_rate: float,
        ip_burst: int,
        deadline: float | None = None,
    ) -> float:
        """Atomically reserve one token in each shared request-rate bucket."""
        try:
            now_monotonic = time.monotonic()
            current_clock = elapsed_clock_id()
            with self.transaction(deadline=deadline) as db:
                key_context = db.execute(
                    "SELECT account_identity FROM key_contexts WHERE key_fingerprint=?",
                    (key_hash,),
                ).fetchone()
                account_scope = (
                    str(key_context[0]) if key_context and key_context[0] else None
                )
                rows = db.execute(
                    """SELECT values_json FROM active_policies
                    WHERE key_fingerprint=? OR (? IS NOT NULL AND account_scope=?)""",
                    (key_hash, account_scope, account_scope),
                ).fetchall()
                ip_rows = db.execute(
                    "SELECT values_json FROM active_policies"
                ).fetchall()
                live_rows = db.execute(
                    "SELECT limits_json FROM key_contexts WHERE limits_json IS NOT NULL"
                ).fetchall()
                policies = [json.loads(row[0]) for row in rows]
                ip_policies = [json.loads(row[0]) for row in ip_rows]
                live_limits = [json.loads(row[0]) for row in live_rows]
                if policies:
                    key_rate = min(
                        key_rate, *(float(value["key_rps"]) for value in policies)
                    )
                    key_burst = min(
                        key_burst, *(int(value["key_burst"]) for value in policies)
                    )
                if ip_policies:
                    ip_rate = min(
                        ip_rate, *(float(value["ip_rps"]) for value in ip_policies)
                    )
                    ip_burst = min(
                        ip_burst, *(int(value["ip_burst"]) for value in ip_policies)
                    )
                live_ip_rates = [
                    value["ip_requests_per_sec"]
                    for value in live_limits
                    if type(value.get("ip_requests_per_sec")) in (int, float)
                    and value["ip_requests_per_sec"] > 0
                ]
                live_ip_bursts = [
                    value["ip_burst"]
                    for value in live_limits
                    if type(value.get("ip_burst")) is int and value["ip_burst"] > 0
                ]
                if live_ip_rates:
                    ip_rate = min(ip_rate, *(float(value) for value in live_ip_rates))
                if live_ip_bursts:
                    ip_burst = min(ip_burst, *(int(value) for value in live_ip_bursts))
                waits = []
                bucket_values = []
                for scope, scope_key, rate, capacity in (
                    ("key", key_hash, key_rate, key_burst),
                    ("ip", "shared", ip_rate, ip_burst),
                ):
                    row = db.execute(
                        "SELECT tokens, clock_id, updated_monotonic FROM rate_buckets "
                        "WHERE scope=? AND scope_key=?",
                        (scope, scope_key),
                    ).fetchone()
                    tokens = float(row[0]) if row else float(capacity)
                    elapsed = (
                        max(0.0, now_monotonic - float(row[2]))
                        if row and row[1] == current_clock and row[2] is not None
                        else 0.0
                    )
                    tokens = min(float(capacity), tokens + elapsed * rate)
                    wait = max(0.0, (1.0 - tokens) / rate)
                    waits.append(wait)
                    bucket_values.append((scope, scope_key, tokens, rate))
                required_wait = max(waits)
                for scope, scope_key, tokens, rate in bucket_values:
                    if required_wait == 0:
                        tokens -= 1
                    db.execute(
                        """INSERT INTO rate_buckets(
                            scope, scope_key, tokens, updated_at, clock_id,
                            updated_monotonic
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT(scope, scope_key) DO UPDATE SET
                        tokens=excluded.tokens, updated_at=excluded.updated_at,
                        clock_id=excluded.clock_id,
                        updated_monotonic=excluded.updated_monotonic""",
                        (scope, scope_key, tokens, now, current_clock, now_monotonic),
                    )
                return required_wait
        except (sqlite3.Error, json.JSONDecodeError, KeyError) as exc:
            raise StateError("Cannot update request-rate budget") from exc

    def release_reservation(self, idem_key: str) -> None:
        try:
            with self.transaction() as db:
                db.execute(
                    "UPDATE reservations SET active=0 WHERE idempotency_key=?",
                    (idem_key,),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot release local capacity reservation") from exc

    def defer_queue_blocked_submission(self, idem_key: str) -> None:
        """Release capacity unless an earlier send is still ambiguous."""
        try:
            with self.transaction() as db:
                row = db.execute(
                    "SELECT ambiguity_pending FROM submissions WHERE idempotency_key=?",
                    (idem_key,),
                ).fetchone()
                if not row:
                    raise StateConflictError(
                        "Submission binding disappeared while blocked by queue capacity"
                    )
                db.execute(
                    "UPDATE submissions SET state='deferred' WHERE idempotency_key=?",
                    (idem_key,),
                )
                if not row["ambiguity_pending"]:
                    db.execute(
                        "UPDATE reservations SET active=0 WHERE idempotency_key=?",
                        (idem_key,),
                    )
        except StateConflictError:
            raise
        except sqlite3.Error as exc:
            raise StateError("Cannot defer queue-blocked submission") from exc

    def note_queue_full(
        self, key_hash: str, submission_key: str, failed_at: float, not_before: float
    ) -> float:
        try:
            mono_now = time.monotonic()
            clock_id = elapsed_clock_id()
            with self.transaction() as db:
                row = db.execute(
                    "SELECT * FROM queue_barriers WHERE key_fingerprint=?",
                    (key_hash,),
                ).fetchone()
                duration = max(0.0, not_before - failed_at)
                if row:
                    old_remaining = (
                        max(0.0, float(row["not_before_monotonic"]) - mono_now)
                        if row["clock_id"] == clock_id
                        and row["not_before_monotonic"] is not None
                        else max(
                            0.0,
                            float(
                                row["delay_sec"]
                                if row["delay_sec"] is not None
                                else row["not_before"] - row["failed_at"]
                            ),
                        )
                    )
                    duration = max(duration, old_remaining)
                effective = failed_at + duration
                db.execute(
                    """INSERT INTO queue_barriers(
                        key_fingerprint, submission_key, failed_at,
                        not_before, clock_id, not_before_monotonic, delay_sec,
                        evidence_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, '{}')
                    ON CONFLICT(key_fingerprint) DO UPDATE SET
                        submission_key=excluded.submission_key,
                        failed_at=excluded.failed_at,
                        not_before=excluded.not_before,
                        clock_id=excluded.clock_id,
                        not_before_monotonic=excluded.not_before_monotonic,
                        delay_sec=excluded.delay_sec,
                        evidence_json='{}'""",
                    (
                        key_hash,
                        submission_key,
                        failed_at,
                        effective,
                        clock_id,
                        mono_now + duration,
                        duration,
                    ),
                )
                return effective
        except sqlite3.Error as exc:
            raise StateError("Cannot save queue capacity barrier") from exc

    def record_queue_full_dispatch(
        self,
        key_hash: str,
        submission_key: str,
        failed_at: float,
        not_before: float,
        *,
        preserve_ambiguity: bool,
    ) -> float:
        """Atomically record the refusal, submission state, and shared barrier."""
        try:
            mono_now = time.monotonic()
            clock_id = elapsed_clock_id()
            with self.transaction() as db:
                db.execute(
                    """UPDATE submissions SET state='deferred', ambiguity_pending=?
                    WHERE idempotency_key=?""",
                    (int(preserve_ambiguity), submission_key),
                )
                if not preserve_ambiguity:
                    db.execute(
                        "UPDATE reservations SET active=0 WHERE idempotency_key=?",
                        (submission_key,),
                    )
                row = db.execute(
                    "SELECT * FROM queue_barriers WHERE key_fingerprint=?",
                    (key_hash,),
                ).fetchone()
                duration = max(0.0, not_before - failed_at)
                if row:
                    old_remaining = (
                        max(0.0, float(row["not_before_monotonic"]) - mono_now)
                        if row["clock_id"] == clock_id
                        and row["not_before_monotonic"] is not None
                        else max(
                            0.0,
                            float(
                                row["delay_sec"]
                                if row["delay_sec"] is not None
                                else row["not_before"] - row["failed_at"]
                            ),
                        )
                    )
                    duration = max(duration, old_remaining)
                effective = failed_at + duration
                db.execute(
                    """INSERT INTO queue_barriers(
                        key_fingerprint, submission_key, failed_at,
                        not_before, clock_id, not_before_monotonic, delay_sec,
                        evidence_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, '{}')
                    ON CONFLICT(key_fingerprint) DO UPDATE SET
                        submission_key=excluded.submission_key,
                        failed_at=excluded.failed_at,
                        not_before=excluded.not_before,
                        clock_id=excluded.clock_id,
                        not_before_monotonic=excluded.not_before_monotonic,
                        delay_sec=excluded.delay_sec,
                        evidence_json='{}'""",
                    (
                        key_hash,
                        submission_key,
                        failed_at,
                        effective,
                        clock_id,
                        mono_now + duration,
                        duration,
                    ),
                )
                return effective
        except sqlite3.Error as exc:
            raise StateError("Cannot persist queue-full dispatch barrier") from exc

    def check_queue_barrier_for_dispatch(
        self, key_hash: str, submission_key: str, now: float
    ) -> dict[str, Any] | None:
        """Check and consume a proven barrier atomically at dispatch admission."""
        try:
            mono_now = time.monotonic()
            clock_id = elapsed_clock_id()
            with self.transaction() as db:
                row = db.execute(
                    "SELECT * FROM queue_barriers WHERE key_fingerprint=?",
                    (key_hash,),
                ).fetchone()
                if not row:
                    return None
                barrier = dict(row)
                if (
                    barrier.get("clock_id") == clock_id
                    and barrier.get("not_before_monotonic") is not None
                ):
                    remaining = max(
                        0.0, float(barrier["not_before_monotonic"]) - mono_now
                    )
                else:
                    remaining = max(
                        0.0,
                        float(
                            barrier.get("delay_sec")
                            if barrier.get("delay_sec") is not None
                            else barrier["not_before"] - barrier["failed_at"]
                        ),
                    )
                    barrier["clock_id"] = clock_id
                    barrier["delay_sec"] = remaining
                    barrier["not_before_monotonic"] = mono_now + remaining
                    barrier["not_before"] = time.time() + remaining
                    db.execute(
                        """UPDATE queue_barriers SET clock_id=?, delay_sec=?,
                            not_before_monotonic=?, not_before=?
                        WHERE key_fingerprint=?""",
                        (
                            clock_id,
                            remaining,
                            mono_now + remaining,
                            barrier["not_before"],
                            key_hash,
                        ),
                    )
                evidence = json.loads(barrier["evidence_json"] or "{}")
                original = db.execute(
                    """SELECT state, ambiguity_pending, job_id, reconciliation_json
                    FROM submissions WHERE idempotency_key=?
                    AND key_fingerprint=?""",
                    (barrier["submission_key"], key_hash),
                ).fetchone()
                original_closed = False
                if original and original["reconciliation_json"]:
                    reconciliation = json.loads(original["reconciliation_json"])
                    if isinstance(reconciliation, dict):
                        result = reconciliation.get("result")
                        original_closed = (
                            isinstance(result, dict)
                            and result.get("outcome") == "reconciled"
                            and result.get("idempotency_key")
                            == barrier["submission_key"]
                            and reconciliation.get("job_id") == original["job_id"]
                            and (
                                reconciliation.get("job_id") is not None
                                or reconciliation.get("resolution")
                                in {"not_created", "completed"}
                            )
                        )
                if (
                    (barrier["submission_key"] == submission_key or original_closed)
                    and evidence.get("capacity_confirmed") is True
                    and remaining <= 0
                ):
                    db.execute(
                        "DELETE FROM queue_barriers WHERE key_fingerprint=?",
                        (key_hash,),
                    )
                    return None
                return barrier
        except (sqlite3.Error, json.JSONDecodeError) as exc:
            raise StateError("Cannot admit submission through queue barrier") from exc

    def get_queue_barrier(self, key_hash: str) -> dict[str, Any] | None:
        try:
            with self.connect() as db:
                row = db.execute(
                    "SELECT * FROM queue_barriers WHERE key_fingerprint=?",
                    (key_hash,),
                ).fetchone()
            return dict(row) if row else None
        except sqlite3.Error as exc:
            raise StateError("Cannot read queue capacity barrier") from exc

    def clear_queue_barrier(self, key_hash: str) -> None:
        try:
            with self.transaction() as db:
                db.execute(
                    "DELETE FROM queue_barriers WHERE key_fingerprint=?",
                    (key_hash,),
                )
        except sqlite3.Error as exc:
            raise StateError("Cannot clear queue capacity barrier") from exc

    def commit_reconciliation(
        self,
        idem_key: str,
        *,
        key_hash: str,
        job_id: str | None,
        resolution: str | None,
        confirmation_ref: str | None,
        result: dict[str, Any],
        snapshot: dict[str, Any] | None = None,
        etag: str | None = None,
        media_type: str | None = None,
        now: float,
        monotonic_now: float | None = None,
    ) -> dict[str, Any]:
        """Atomically record a reconciliation and its reservation transition."""
        try:
            with self.transaction() as db:
                row = db.execute(
                    "SELECT * FROM submissions WHERE idempotency_key=?", (idem_key,)
                ).fetchone()
                if not row:
                    raise StateConflictError("Unknown submission")
                if row["key_fingerprint"] != key_hash:
                    raise StateConflictError(
                        "Submission belongs to a different API key"
                    )
                if row["reconciliation_json"]:
                    previous = json.loads(row["reconciliation_json"])
                    if (
                        previous.get("job_id") == job_id
                        and previous.get("resolution") == resolution
                        and previous.get("confirmation_ref") == confirmation_ref
                    ):
                        return previous["result"]
                    raise StateConflictError(
                        "Submission already has a conflicting reconciliation"
                    )
                monotonic_now = (
                    time.monotonic() if monotonic_now is None else monotonic_now
                )
                first_monotonic = row["first_attempt_monotonic"]
                elapsed = (
                    monotonic_now - first_monotonic
                    if first_monotonic is not None
                    else -1
                )
                clock_unreliable = (
                    bool(row["clock_unreliable"])
                    or boot_session_id() is None
                    or row["clock_boot_id"] != boot_session_id()
                    or elapsed < 0
                    or self._clock_diverged(
                        row["clock_high_water_at"],
                        row["clock_monotonic_high_water"],
                        now,
                        monotonic_now,
                    )
                )
                if clock_unreliable and row["ambiguity_pending"]:
                    db.execute(
                        "UPDATE submissions SET clock_unreliable=1 "
                        "WHERE idempotency_key=?",
                        (idem_key,),
                    )
                if (
                    row["job_id"] is not None
                    or not row["ambiguity_pending"]
                    or row["first_attempt_at"] is None
                    or (not clock_unreliable and elapsed < 24 * 3600)
                ):
                    raise StateConflictError(
                        "Reconciliation requires an expired ambiguous submission"
                    )
                if job_id and snapshot:
                    collision = db.execute(
                        """SELECT idempotency_key FROM submissions
                        WHERE job_id=? AND idempotency_key<>?""",
                        (job_id, idem_key),
                    ).fetchone()
                    if collision:
                        raise StateConflictError(
                            "Job ID is already bound to another submission"
                        )
                    encoded = json.dumps(
                        snapshot, separators=(",", ":"), ensure_ascii=False
                    )
                    db.execute(
                        """INSERT INTO jobs(
                            job_id, key_fingerprint, snapshot_json, etag,
                            media_type, observed_at
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT(job_id, key_fingerprint) DO UPDATE SET
                            snapshot_json=excluded.snapshot_json,
                            etag=excluded.etag,
                            media_type=excluded.media_type,
                            observed_at=excluded.observed_at""",
                        (
                            job_id,
                            row["key_fingerprint"],
                            encoded,
                            etag,
                            media_type,
                            now,
                        ),
                    )
                    if "cost_usd_cents" in snapshot:
                        db.execute(
                            """INSERT INTO job_cost_history(
                                job_id, reported_cost_json, observed_at
                            ) VALUES (?, ?, ?)""",
                            (
                                job_id,
                                json.dumps(snapshot["cost_usd_cents"]),
                                now,
                            ),
                        )
                    db.execute(
                        """UPDATE submissions SET job_id=?, snapshot_json=?, etag=?,
                            state=?, ambiguity_pending=0, creation_key_verified=0
                        WHERE idempotency_key=?""",
                        (job_id, encoded, etag, snapshot.get("status"), idem_key),
                    )
                    if snapshot.get("status") in {"succeeded", "failed", "canceled"}:
                        db.execute(
                            "UPDATE reservations SET active=0 WHERE idempotency_key=?",
                            (idem_key,),
                        )
                else:
                    db.execute(
                        """UPDATE submissions SET state='reconciled',
                            ambiguity_pending=0
                        WHERE idempotency_key=?""",
                        (idem_key,),
                    )
                    db.execute(
                        "UPDATE reservations SET active=0 WHERE idempotency_key=?",
                        (idem_key,),
                    )
                saved = {
                    "job_id": job_id,
                    "resolution": resolution,
                    "confirmation_ref": confirmation_ref,
                    "result": result,
                }
                db.execute(
                    """UPDATE submissions SET reconciliation_json=?
                    WHERE idempotency_key=?""",
                    (json.dumps(saved, separators=(",", ":")), idem_key),
                )
                return result
        except StateConflictError:
            raise
        except sqlite3.Error as exc:
            raise StateError("Cannot commit submission reconciliation") from exc

    def get_key_context(self, key_hash: str) -> dict[str, Any] | None:
        try:
            with self.connect() as db:
                row = db.execute(
                    "SELECT * FROM key_contexts WHERE key_fingerprint=?", (key_hash,)
                ).fetchone()
            if not row:
                return None
            result = dict(row)
            result["limits"] = (
                json.loads(result.pop("limits_json"))
                if result.get("limits_json")
                else None
            )
            return result
        except (sqlite3.Error, json.JSONDecodeError) as exc:
            raise StateError("Cannot read API key context") from exc
