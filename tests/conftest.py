"""Shared deterministic fixtures for API contract tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pytest

import royaltechno.state as state_module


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
