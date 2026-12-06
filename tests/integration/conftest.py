"""Helpers for exercising the installed CLI in isolated processes."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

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
