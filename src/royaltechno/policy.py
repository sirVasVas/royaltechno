"""Load and validate the per-working-directory API policy."""

from __future__ import annotations

import math
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class PolicyError(ValueError):
    def __init__(self, message: str, *, path: str, field: str | None = None):
        super().__init__(message)
        self.path = path
        self.field = field

    def as_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"path": self.path}
        if self.field:
            data["field"] = self.field
        return {"code": "invalid_policy", "message": str(self), "data": data}


@dataclass(frozen=True)
class Policy:
    version: str = "v1"
    timeout_sec: float = 30
    max_active_per_key: int = 20
    key_rps: int = 25
    key_burst: int = 100
    ip_rps: int = 50
    ip_burst: int = 200
    max_active_per_account: int | None = None
    max_active_per_family: int | None = None
    image_sec: float = 5
    audio_sec: float = 5
    video_sec: float = 10
    chain_sec: float = 30
    statuses: tuple[int, ...] = (429, 503)
    backoff_base_sec: float = 2
    backoff_max_sec: float = 60
    jitter_pct: float = 20
    max_attempts: int = 6


_LIMITS = {
    "max_active_per_key": (1, 20),
    "key_rps": (1, 25),
    "key_burst": (1, 100),
    "ip_rps": (1, 50),
    "ip_burst": (1, 200),
}
_SECTIONS = {
    "api": {"version", "timeout_sec"},
    "limits": set(_LIMITS) | {"max_active_per_account", "max_active_per_family"},
    "poll": {"image_sec", "audio_sec", "video_sec", "chain_sec"},
    "retry": {
        "statuses",
        "backoff_base_sec",
        "backoff_max_sec",
        "jitter_pct",
        "max_attempts",
    },
}


def load_policy(cwd: str | Path | None = None) -> Policy:
    path = Path(cwd or Path.cwd()) / "royaltechno.toml"
    if not path.exists():
        return Policy()
    try:
        with path.open("rb") as stream:
            raw = tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError, UnicodeDecodeError) as exc:
        raise PolicyError(f"Cannot read policy: {exc}", path=str(path)) from exc
    if not isinstance(raw, dict):
        raise PolicyError("Policy must be a TOML table", path=str(path))
    for section, values in raw.items():
        if section not in _SECTIONS or not isinstance(values, dict):
            raise PolicyError(
                f"Unknown policy section: {section}", path=str(path), field=section
            )
        unknown = set(values) - _SECTIONS[section]
        if unknown:
            name = sorted(unknown)[0]
            raise PolicyError(
                f"Unknown policy field: {section}.{name}",
                path=str(path),
                field=f"{section}.{name}",
            )
    api, limits, poll, retry = (
        raw.get(name, {}) for name in ("api", "limits", "poll", "retry")
    )
    values: dict[str, Any] = {}
    version = api.get("version", "v1")
    if version != "v1":
        raise PolicyError(
            "Only API version v1 is supported", path=str(path), field="api.version"
        )
    values["version"] = version
    values["timeout_sec"] = _number(
        api, "timeout_sec", 30, 0, None, path, exclusive_min=True
    )
    for key, (low, high) in _LIMITS.items():
        values[key] = _integer(limits, key, getattr(Policy(), key), low, high, path)
    for key in ("max_active_per_account", "max_active_per_family"):
        values[key] = _integer(limits, key, None, 1, None, path, optional=True)
    for key, minimum in (
        ("image_sec", 5),
        ("audio_sec", 5),
        ("video_sec", 10),
        ("chain_sec", 30),
    ):
        values[key] = _number(poll, key, getattr(Policy(), key), minimum, None, path)
    statuses = retry.get("statuses", [429, 503])
    if (
        not isinstance(statuses, list)
        or any(type(x) is not int or x not in (429, 503) for x in statuses)
        or len(set(statuses)) != len(statuses)
    ):
        raise PolicyError(
            "Must be a unique array containing only 429 and 503",
            path=str(path),
            field="retry.statuses",
        )
    values["statuses"] = tuple(statuses)
    values["backoff_base_sec"] = _number(retry, "backoff_base_sec", 2, 2, 60, path)
    values["backoff_max_sec"] = _number(
        retry, "backoff_max_sec", 60, values["backoff_base_sec"], 60, path
    )
    values["jitter_pct"] = _number(retry, "jitter_pct", 20, 0, 20, path)
    values["max_attempts"] = _integer(
        retry, "max_attempts", 6, 1, 6, path, section_name="retry"
    )
    return Policy(**values)


def _integer(
    section: dict[str, Any],
    key: str,
    default: int | None,
    low: int,
    high: int | None,
    path: Path,
    optional: bool = False,
    section_name: str = "limits",
) -> int | None:
    value = section.get(key, default)
    if optional and key not in section:
        return None
    if type(value) is not int or value < low or (high is not None and value > high):
        bound = f"{low}..{high}" if high is not None else f">= {low}"
        raise PolicyError(
            f"Must be an integer in {bound}",
            path=str(path),
            field=f"{section_name}.{key}",
        )
    return value


def _number(
    section: dict[str, Any],
    key: str,
    default: float,
    low: float,
    high: float | None,
    path: Path,
    exclusive_min: bool = False,
) -> float:
    value = section.get(key, default)
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
    ):
        valid = False
    else:
        valid = value > low if exclusive_min else value >= low
        valid = valid and (high is None or value <= high)
    if not valid:
        raise PolicyError(
            "Must be a finite number within the allowed range",
            path=str(path),
            field=f"{_section_for(key)}.{key}",
        )
    return float(value)


def _section_for(key: str) -> str:
    return (
        "api"
        if key == "timeout_sec"
        else "retry"
        if key.startswith(("backoff", "jitter"))
        else "poll"
    )
