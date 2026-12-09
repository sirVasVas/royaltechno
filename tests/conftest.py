"""Shared deterministic fixtures for API contract tests."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest

import royaltechno.state as state_module


@pytest.fixture
def history_context(tmp_path, monkeypatch):
    """Use isolated durable history and deterministic wall/monotonic clocks."""
    from royaltechno.history import HistoryStore

    state_dir = tmp_path / "state"
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(state_dir))
    wall = [1_800_000_000.0]
    mono = [500.0]
    monkeypatch.setattr(time, "time", lambda: wall[0])
    monkeypatch.setattr(time, "monotonic", lambda: mono[0])
    return {
        "store": HistoryStore(),
        "wall": wall,
        "monotonic": mono,
        "operation_id": str(uuid4()),
    }


@pytest.fixture(autouse=True)
def stable_test_boot_session(monkeypatch):
    monkeypatch.setattr(state_module, "boot_session_id", lambda: "test-boot-session")


@pytest.fixture
def api_fixtures() -> dict[str, Any]:
    path = Path(__file__).parent / "contract/fixtures/royaltechno_v1.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture
def http_journal() -> list[httpx.Request]:
    return []


@pytest.fixture
def controlled_time():
    """Freeze wall-clock helpers for deterministic persistence assertions."""

    class Clock:
        value = 1_800_000_000.0

        def advance(self, seconds: float) -> None:
            self.value += seconds

    clock = Clock()
    with patch("time.time", side_effect=lambda: clock.value):
        yield clock


@pytest.fixture
def mock_transport(http_journal: list[httpx.Request]):
    """Return a strict MockTransport factory; unplanned calls fail loudly."""

    def build(handler):
        def recording_handler(request: httpx.Request) -> httpx.Response:
            http_journal.append(request)
            response = handler(request)
            if response is None:
                raise AssertionError(
                    f"Unplanned HTTP request: {request.method} {request.url}"
                )
            return response

        return httpx.MockTransport(recording_handler)

    return build
