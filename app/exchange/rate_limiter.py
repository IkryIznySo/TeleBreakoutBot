"""REST request-weight limiter for Binance USD-M Futures.

Binance limits REQUEST_WEIGHT per IP per minute (default 2400) and escalates IP bans
(2 minutes up to 3 days) for repeat offenders, so we deliberately spend only a
configurable fraction of the limit and synchronise with the ``X-MBX-USED-WEIGHT-1M``
response header (which also counts weight spent by any other process on this IP).
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from app.utils.logger import get_logger

log = get_logger(__name__)

SleepFn = Callable[[float], Awaitable[Any]]


class WeightRateLimiter:
    def __init__(
        self,
        limit_per_minute: int = 2400,
        safety_fraction: float = 0.5,
        clock: Callable[[], float] = time.time,
        sleep: SleepFn = asyncio.sleep,
        window_s: float = 60.0,
    ) -> None:
        if limit_per_minute <= 0 or not 0 < safety_fraction <= 1:
            raise ValueError("invalid rate limiter configuration")
        self.limit = limit_per_minute
        self.budget = max(1, int(limit_per_minute * safety_fraction))
        self._clock = clock
        self._sleep = sleep
        self._window_s = window_s
        self._window: int | None = None
        self._used = 0
        self._blocked_until = 0.0
        self._block_reason = ""
        self._lock = asyncio.Lock()
        self.total_wait_s = 0.0

    def _roll(self, now: float) -> None:
        window = int(now // self._window_s)
        if window != self._window:
            self._window = window
            self._used = 0

    async def acquire(self, weight: int) -> None:
        """Wait until ``weight`` can be spent without exceeding the budget."""
        if weight <= 0:
            raise ValueError("weight must be positive")
        if weight > self.budget:
            raise ValueError(f"request weight {weight} exceeds per-minute budget {self.budget}")
        async with self._lock:
            while True:
                now = self._clock()
                if now < self._blocked_until:
                    wait = self._blocked_until - now
                    log.warning("rest_blocked_waiting", wait_s=round(wait, 2),
                                reason=self._block_reason)
                    self.total_wait_s += wait
                    await self._sleep(wait)
                    continue
                self._roll(now)
                if self._used + weight <= self.budget:
                    self._used += weight
                    return
                assert self._window is not None
                wait = max((self._window + 1) * self._window_s - now, 0.0) + 0.05
                log.info("rest_weight_budget_wait", wait_s=round(wait, 2), used=self._used,
                         budget=self.budget)
                self.total_wait_s += wait
                await self._sleep(wait)

    def sync_used_weight(self, used_weight: int) -> None:
        """Align local accounting with Binance's view of this IP's used weight."""
        self._roll(self._clock())
        if used_weight > self._used:
            self._used = used_weight

    def block_for(self, seconds: float, reason: str) -> None:
        until = self._clock() + max(seconds, 0.0)
        if until > self._blocked_until:
            self._blocked_until = until
            self._block_reason = reason

    @property
    def blocked(self) -> bool:
        return self._clock() < self._blocked_until

    def snapshot(self) -> dict[str, Any]:
        self._roll(self._clock())
        return {
            "budget_per_minute": self.budget,
            "limit_per_minute": self.limit,
            "used_this_minute": self._used,
            "blocked_for_s": max(self._blocked_until - self._clock(), 0.0),
            "block_reason": self._block_reason if self.blocked else "",
            "total_wait_s": round(self.total_wait_s, 3),
        }
