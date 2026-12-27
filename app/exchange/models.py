"""Typed market-data models parsed from Binance responses."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

from app.exchange.errors import InvalidDataError


def _f(value: Any, field: str) -> float:
    try:
        out = float(value)
    except (TypeError, ValueError) as exc:
        raise InvalidDataError(f"field {field!r} is not numeric: {value!r}") from exc
    if not math.isfinite(out):
        raise InvalidDataError(f"field {field!r} is not finite: {value!r}")
    return out


def _i(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise InvalidDataError(f"field {field!r} is not an integer: {value!r}")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise InvalidDataError(f"field {field!r} is not an integer: {value!r}") from exc


@dataclass(frozen=True, slots=True)
class SymbolInfo:
    symbol: str
    pair: str
    contract_type: str
    status: str
    base_asset: str
    quote_asset: str
    margin_asset: str
    underlying_type: str
    onboard_date_ms: int
    tick_size: float | None

    @classmethod
    def from_exchange_info(cls, raw: dict[str, Any]) -> SymbolInfo:
        try:
            tick_size: float | None = None
            for flt in raw.get("filters", []) or []:
                if flt.get("filterType") == "PRICE_FILTER":
                    tick_size = _f(flt.get("tickSize"), "tickSize")
            return cls(
                symbol=str(raw["symbol"]),
                pair=str(raw.get("pair", raw["symbol"])),
                contract_type=str(raw.get("contractType", "")),
                status=str(raw.get("status", "")),
                base_asset=str(raw.get("baseAsset", "")),
                quote_asset=str(raw.get("quoteAsset", "")),
                margin_asset=str(raw.get("marginAsset", "")),
                underlying_type=str(raw.get("underlyingType", "")),
                onboard_date_ms=_i(raw.get("onboardDate", 0), "onboardDate"),
                tick_size=tick_size,
            )
        except KeyError as exc:
            raise InvalidDataError(f"exchangeInfo symbol missing field {exc}") from exc


@dataclass(frozen=True, slots=True)
class Candle:
    """One OHLCV candle. ``volume`` is base-asset volume, ``quote_volume`` is USDT."""

    symbol: str
    interval: str
    open_time: int
    close_time: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    quote_volume: float
    trade_count: int
    taker_buy_volume: float
    taker_buy_quote_volume: float
    is_closed: bool
    source: str  # "ws" or "rest"

    @classmethod
    def from_rest_row(cls, symbol: str, interval: str, row: list[Any], now_ms: int) -> Candle:
        """Parse a /fapi/v1/klines row. A REST candle is closed once its close_time has passed
        on the (server-synchronised) clock."""
        if not isinstance(row, list) or len(row) < 11:
            raise InvalidDataError(f"kline row has unexpected shape: {row!r}")
        close_time = _i(row[6], "close_time")
        return cls(
            symbol=symbol,
            interval=interval,
            open_time=_i(row[0], "open_time"),
            close_time=close_time,
            open=_f(row[1], "open"),
            high=_f(row[2], "high"),
            low=_f(row[3], "low"),
            close=_f(row[4], "close"),
            volume=_f(row[5], "volume"),
            quote_volume=_f(row[7], "quote_volume"),
            trade_count=_i(row[8], "trade_count"),
            taker_buy_volume=_f(row[9], "taker_buy_volume"),
            taker_buy_quote_volume=_f(row[10], "taker_buy_quote_volume"),
            is_closed=close_time < now_ms,
            source="rest",
        )

    @classmethod
    def from_ws_kline(cls, k: dict[str, Any]) -> Candle:
        """Parse the ``k`` object of a ``<symbol>@kline_<interval>`` event."""
        if not isinstance(k, dict):
            raise InvalidDataError(f"kline payload is not an object: {k!r}")
        try:
            closed = k["x"]
            if not isinstance(closed, bool):
                raise InvalidDataError(f"kline 'x' flag is not boolean: {closed!r}")
            return cls(
                symbol=str(k["s"]),
                interval=str(k["i"]),
                open_time=_i(k["t"], "t"),
                close_time=_i(k["T"], "T"),
                open=_f(k["o"], "o"),
                high=_f(k["h"], "h"),
                low=_f(k["l"], "l"),
                close=_f(k["c"], "c"),
                volume=_f(k["v"], "v"),
                quote_volume=_f(k["q"], "q"),
                trade_count=_i(k["n"], "n"),
                taker_buy_volume=_f(k["V"], "V"),
                taker_buy_quote_volume=_f(k["Q"], "Q"),
                is_closed=closed,
                source="ws",
            )
        except KeyError as exc:
            raise InvalidDataError(f"kline payload missing field {exc}") from exc
