"""In-process metrics registry.

Counters are kept in fixed time buckets so the heartbeat (Milestone 8) can report
"activity in the last 4 hours" from real counts. Persistence to the database is
added in Milestone 8; this module has no I/O.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from collections.abc import Callable
from typing import Any


class MetricsRegistry:
    def __init__(
        self,
        clock: Callable[[], float] = time.time,
        bucket_seconds: int = 60,
        retention_seconds: int = 6 * 3600,
    ) -> None:
        if bucket_seconds <= 0 or retention_seconds < bucket_seconds:
            raise ValueError("invalid bucket/retention configuration")
        self._clock = clock
        self._bucket = bucket_seconds
        self._retention = retention_seconds
        self._lock = threading.Lock()
        self._totals: dict[str, float] = {}
        self._buckets: dict[str, deque[list[float]]] = {}
        self._gauges: dict[str, float] = {}
        self._last_seen: dict[str, float] = {}
        self.started_at = clock()

    def _bucket_start(self, now: float) -> float:
        return now - (now % self._bucket)

    def inc(self, name: str, value: float = 1.0) -> None:
        now = self._clock()
        start = self._bucket_start(now)
        with self._lock:
            self._totals[name] = self._totals.get(name, 0.0) + value
            buckets = self._buckets.setdefault(name, deque())
            if buckets and buckets[-1][0] == start:
                buckets[-1][1] += value
            else:
                buckets.append([start, value])
            cutoff = now - self._retention
            while buckets and buckets[0][0] + self._bucket <= cutoff:
                buckets.popleft()
            self._last_seen[name] = now

    def mark(self, name: str) -> None:
        """Record that ``name`` happened just now (e.g. last successful scan)."""
        with self._lock:
            self._last_seen[name] = self._clock()

    def set_gauge(self, name: str, value: float) -> None:
        with self._lock:
            self._gauges[name] = value

    def total(self, name: str) -> float:
        with self._lock:
            return self._totals.get(name, 0.0)

    def window_sum(self, name: str, seconds: float) -> float:
        """Sum of a counter over the last ``seconds`` (bucket granularity)."""
        if seconds > self._retention:
            raise ValueError("window longer than retention")
        now = self._clock()
        cutoff = now - seconds
        with self._lock:
            buckets = self._buckets.get(name)
            if not buckets:
                return 0.0
            return sum(v for start, v in buckets if start + self._bucket > cutoff)

    def gauge(self, name: str) -> float | None:
        with self._lock:
            return self._gauges.get(name)

    def last_seen(self, name: str) -> float | None:
        with self._lock:
            return self._last_seen.get(name)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "totals": dict(self._totals),
                "gauges": dict(self._gauges),
                "last_seen": dict(self._last_seen),
                "uptime_s": self._clock() - self.started_at,
            }
