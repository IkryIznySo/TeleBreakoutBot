"""Data validation. Invalid data is rejected loudly (exception), never silently 'fixed'."""

from __future__ import annotations

from app.exchange.errors import InvalidDataError
from app.exchange.models import Candle
from app.utils.timeutils import INTERVAL_MS

# Relative tolerance for float comparisons on exchange-provided decimals.
_EPS = 1e-9


class CandleValidationError(InvalidDataError):
    def __init__(self, candle: Candle, reasons: list[str]) -> None:
        self.candle = candle
        self.reasons = reasons
        super().__init__(
            f"invalid candle {candle.symbol} {candle.interval} @ {candle.open_time}: "
            + "; ".join(reasons)
        )


def candle_problems(c: Candle) -> list[str]:
    reasons: list[str] = []
    step = INTERVAL_MS.get(c.interval)
    if step is None:
        reasons.append(f"unknown interval {c.interval!r}")
    else:
        if c.open_time % step != 0:
            reasons.append("open_time not aligned to interval")
        if c.close_time != c.open_time + step - 1:
            reasons.append("close_time != open_time + interval - 1")
    if not c.symbol:
        reasons.append("empty symbol")
    for name, value in (("open", c.open), ("high", c.high), ("low", c.low), ("close", c.close)):
        if value <= 0:
            reasons.append(f"{name} <= 0")
    tol = _EPS * max(abs(c.high), 1.0)
    if c.high + tol < max(c.open, c.close, c.low):
        reasons.append("high below open/close/low")
    if c.low - tol > min(c.open, c.close, c.high):
        reasons.append("low above open/close/high")
    for name, value in (
        ("volume", c.volume),
        ("quote_volume", c.quote_volume),
        ("taker_buy_volume", c.taker_buy_volume),
        ("taker_buy_quote_volume", c.taker_buy_quote_volume),
    ):
        if value < 0:
            reasons.append(f"{name} < 0")
    if c.trade_count < 0:
        reasons.append("trade_count < 0")
    if c.taker_buy_volume > c.volume * (1 + 1e-6) + _EPS:
        reasons.append("taker_buy_volume > volume")
    return reasons


def validate_candle(c: Candle) -> Candle:
    reasons = candle_problems(c)
    if reasons:
        raise CandleValidationError(c, reasons)
    return c
