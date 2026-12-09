"""Helpers for exercising the installed CLI in isolated processes."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import pytest


@pytest.fixture
def cli_process(tmp_path: Path):
    state_dir = tmp_path / "state"
    state_dir.mkdir()

    def run(*args: str, cwd: Path | None = None, **env_overrides: str):
        env = os.environ.copy()
        env["ROYALTECHNO_STATE_DIR"] = str(state_dir)
        env.update(env_overrides)
        return subprocess.run(
            [sys.executable, "-m", "royaltechno.cli", *args],
            cwd=cwd or tmp_path,
            env=env,
            text=True,
            capture_output=True,
            check=False,
        )

    return run


@pytest.fixture
def history_event_factory():
    """Build local scoped events without live API identifiers or responses."""

    def make(operation_id=None, sequence=1, **overrides):
        event = {
            "schema_version": 1,
            "occurred_at_us": 1_800_000_000_000_000 + sequence,
            "operation_id": operation_id or str(uuid4()),
            "operation": "submit",
            "operation_sequence": sequence,
            "scope_hash": "test-scope",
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
        event.update(overrides)
        return event

    return make


@pytest.fixture
def scripted_job_lifecycle():
    """Small mocked lifecycle script used by history integration scenarios."""
    return [
        ("submit", "accepted"),
        ("status", "queued"),
        ("status", "processing"),
        ("status", "succeeded"),
    ]
