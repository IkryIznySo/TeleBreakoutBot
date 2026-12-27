"""Time helpers. Internally everything is UTC epoch milliseconds; WIB is display-only."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

INTERVAL_MS: dict[str, int] = {
    "1m": 60_000,
    "3m": 3 * 60_000,
    "5m": 5 * 60_000,
    "15m": 15 * 60_000,
    "30m": 30 * 60_000,
    "1h": 60 * 60_000,
    "2h": 2 * 60 * 60_000,
    "4h": 4 * 60 * 60_000,
}

WIB = ZoneInfo("Asia/Jakarta")


def interval_to_ms(interval: str) -> int:
    try:
        return INTERVAL_MS[interval]
    except KeyError as exc:
        raise ValueError(f"unsupported interval {interval!r}") from exc


def now_ms() -> int:
    return int(time.time() * 1000)


def floor_to_interval(ts_ms: int, interval: str) -> int:
    step = interval_to_ms(interval)
    return ts_ms - (ts_ms % step)


def ms_to_utc(ts_ms: int) -> datetime:
    return datetime.fromtimestamp(ts_ms / 1000, tz=UTC)


def format_utc(ts_ms: int) -> str:
    return ms_to_utc(ts_ms).strftime("%Y-%m-%d %H:%M:%S UTC")


def format_display(ts_ms: int, tz: ZoneInfo = WIB, label: str = "WIB") -> str:
    return ms_to_utc(ts_ms).astimezone(tz).strftime(f"%Y-%m-%d %H:%M:%S {label}")
