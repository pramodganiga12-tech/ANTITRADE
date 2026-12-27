"""Validated local configuration; no secrets and no live execution switch."""
from __future__ import annotations

from dataclasses import asdict, fields
import json
import math
from pathlib import Path
import re
from typing import Any

from .models import Settings


def validate_settings(settings: Settings) -> Settings:
    if settings.mode != "shadow":
        raise ValueError("Only shadow mode is supported; this application has no live order API")
    if settings.host not in {"127.0.0.1", "localhost", "::1"}:
        raise ValueError("The local dashboard must bind to localhost")
    if not isinstance(settings.database_path, str) or not settings.database_path.strip():
        raise ValueError("database_path must be a nonempty local path")
    for name in ("enable_binance", "enable_delta"):
        if type(getattr(settings, name)) is not bool:
            raise ValueError(f"{name} must be true or false")
    ranges = {
        "port": (1024, 65535), "max_symbols": (1, 50),
        "stale_after_ms": (1000, 300000), "max_event_lag_ms": (0, 60000),
        "max_clock_skew_ms": (0, 10000), "feature_window_seconds": (10, 3600),
        "baseline_window_seconds": (60, 86400), "min_trades": (3, 20000),
        "min_window_seconds": (1, 3600), "queue_capacity": (100, 100000),
        "paper_max_positions": (1, 100), "retention_days": (1, 3650),
        "disk_stop_mb": (64, 100000), "database_max_mb": (64, 1000000),
    }
    for name, (lo, hi) in ranges.items():
        value = getattr(settings, name)
        if type(value) is not int or not lo <= value <= hi:
            raise ValueError(f"{name} must be an integer from {lo} to {hi}")
    for name, lo, hi, inclusive in [
        ("paper_initial_cash", 0, 1e9, False), ("paper_order_quote", 0, 1e7, False),
        ("paper_fee_bps", 0, 1000, True), ("paper_slippage_bps", 0, 1000, True),
        ("paper_participation", 0, 0.1, False), ("max_spread_bps", 0, 500, False),
    ]:
        value = getattr(settings, name)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError(f"{name} must be a finite number")
        if value > hi or (value < lo if inclusive else value <= lo):
            raise ValueError(f"{name} is outside its allowed range")
    if settings.baseline_window_seconds < settings.feature_window_seconds + settings.min_window_seconds:
        raise ValueError("baseline_window_seconds must cover feature_window_seconds plus min_window_seconds")
    if settings.min_window_seconds > settings.feature_window_seconds:
        raise ValueError("min_window_seconds cannot exceed feature_window_seconds")
    if settings.paper_order_quote > settings.paper_initial_cash:
        raise ValueError("paper_order_quote cannot exceed the starting paper balance")
    total = 0
    for venue in ("binance", "delta"):
        value = getattr(settings, f"{venue}_symbols")
        if not isinstance(value, list) or not all(isinstance(s, str) and re.fullmatch(r"[A-Z0-9_-]{3,40}", s) for s in value):
            raise ValueError(f"{venue}_symbols must be a list of uppercase exchange symbols")
        if len(set(value)) != len(value):
            raise ValueError(f"{venue}_symbols must not contain duplicates")
        if getattr(settings, f"enable_{venue}"):
            if not value:
                raise ValueError(f"{venue}_symbols must not be empty for an enabled collector")
            total += len(value)
    if total > settings.max_symbols:
        raise ValueError("Enabled streams exceed max_symbols; raise the measured resource budget explicitly")
    return settings


def load_settings(path: str | Path | None = None, *, offline: bool = False) -> Settings:
    data: dict[str, Any] = {}
    if path is not None:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Configuration must be a JSON object")
        unknown = set(data) - {f.name for f in fields(Settings)}
        if unknown:
            raise ValueError(f"Unknown configuration keys: {', '.join(sorted(unknown))}")
    settings = Settings(**data)
    if offline:
        settings.enable_binance = settings.enable_delta = False
    return validate_settings(settings)


def public_settings(settings: Settings) -> dict[str, Any]:
    result = asdict(settings)
    result.pop("database_path")
    return result
