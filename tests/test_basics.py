"""Unit tests: time utils, config, models, validators, metrics."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.config import Settings, load_settings
from app.exchange.errors import InvalidDataError
from app.exchange.models import Candle, SymbolInfo
from app.monitoring.metrics import MetricsRegistry
from app.utils.timeutils import floor_to_interval, format_display, interval_to_ms
from app.utils.validators import CandleValidationError, candle_problems, validate_candle
from tests.fakes.clock import FakeClock
from tests.fakes.fake_binance import kline_event, kline_row

T0 = 1_765_929_600_000  # 2025-12-17 00:00:00 UTC, aligned to 15m


# ---------------- timeutils ----------------

def test_interval_ms_and_floor() -> None:
    assert interval_to_ms("3m") == 180_000
    assert interval_to_ms("15m") == 900_000
    assert floor_to_interval(T0 + 200_000, "3m") == T0 + 180_000
    with pytest.raises(ValueError):
        interval_to_ms("7m")


def test_display_is_wib() -> None:
    assert format_display(T0) == "2025-12-17 07:00:00 WIB"


# ---------------- config ----------------

def test_config_defaults_match_decisions() -> None:
    s = load_settings()
    assert s.quote_asset == "USDT"
    assert s.contract_types == ["PERPETUAL"]
    assert s.min_quote_volume_24h == 0.0
    assert s.kline_intervals == ["3m", "15m"]
    assert s.binance_ws_base_url.endswith("/market")
    assert s.telegram_bot_token is None


def test_config_reads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MIB_KLINE_INTERVALS", '["3m","15m","1h"]')
    monkeypatch.setenv("MIB_TELEGRAM_BOT_TOKEN", "123:abc")
    s = Settings()
    assert s.kline_intervals == ["3m", "15m", "1h"]
    assert s.telegram_bot_token is not None
    assert "123:abc" not in repr(s)  # secrets are masked


def test_config_empty_token_is_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MIB_TELEGRAM_BOT_TOKEN", "")
    assert Settings().telegram_bot_token is None


@pytest.mark.parametrize(
    "overrides",
    [
        {"ws_streams_per_connection": 2000},
        {"ws_max_outgoing_msgs_per_sec": 10},
        {"ws_max_connection_age_s": 24 * 3600},
        {"kline_intervals": ["7m"]},
        {"display_timezone": "Mars/Base"},
        {"binance_ws_base_url": "https://wrong"},
        {"contract_types": []},
    ],
)
def test_config_rejects_unsafe_values(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        load_settings(**overrides)


# ---------------- models ----------------

def test_candle_from_rest_row_closed_flag() -> None:
    row = kline_row(T0, "3m")
    closed = Candle.from_rest_row("BTCUSDT", "3m", row, now_ms=T0 + 180_000)
    running = Candle.from_rest_row("BTCUSDT", "3m", row, now_ms=T0 + 60_000)
    assert closed.is_closed and not running.is_closed
    assert closed.volume == 10.5 and closed.quote_volume == 1050.0
    assert closed.source == "rest"


def test_candle_from_ws_kline() -> None:
    c = Candle.from_ws_kline(kline_event("ETHUSDT", "15m", T0)["k"])
    assert (c.symbol, c.interval, c.open_time, c.close_time) == ("ETHUSDT", "15m", T0,
                                                                  T0 + 900_000 - 1)
    assert c.is_closed and c.trade_count == 42


@pytest.mark.parametrize(
    "mutate",
    [
        lambda k: k.pop("v"),
        lambda k: k.__setitem__("c", "abc"),
        lambda k: k.__setitem__("x", "true"),
        lambda k: k.__setitem__("h", "nan"),
    ],
)
def test_ws_kline_rejects_malformed(mutate: object) -> None:
    k = kline_event("ETHUSDT", "3m", T0)["k"]
    mutate(k)  # type: ignore[operator]
    with pytest.raises(InvalidDataError):
        Candle.from_ws_kline(k)


def test_rest_row_rejects_short_row() -> None:
    with pytest.raises(InvalidDataError):
        Candle.from_rest_row("BTCUSDT", "3m", [1, 2, 3], now_ms=T0)


def test_symbol_info_tick_size() -> None:
    info = SymbolInfo.from_exchange_info({
        "symbol": "BTCUSDT", "contractType": "PERPETUAL", "status": "TRADING",
        "quoteAsset": "USDT", "underlyingType": "COIN",
        "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.10"}],
    })
    assert info.tick_size == pytest.approx(0.1)
    with pytest.raises(InvalidDataError):
        SymbolInfo.from_exchange_info({"pair": "X"})


# ---------------- validators ----------------

def _candle(**kw: object) -> Candle:
    base = Candle.from_ws_kline(kline_event("BTCUSDT", "3m", T0)["k"])
    data = {f: getattr(base, f) for f in base.__dataclass_fields__}
    data.update(kw)
    return Candle(**data)  # type: ignore[arg-type]


def test_valid_candle_passes() -> None:
    c = _candle()
    assert candle_problems(c) == []
    assert validate_candle(c) is c


@pytest.mark.parametrize(
    ("kw", "fragment"),
    [
        ({"open_time": T0 + 1}, "not aligned"),
        ({"close_time": T0 + 5}, "close_time"),
        ({"high": 100.5}, "high below"),
        ({"low": 101.5}, "low above"),
        ({"volume": -1.0}, "volume < 0"),
        ({"taker_buy_volume": 99.0}, "taker_buy_volume > volume"),
        ({"open": 0.0}, "open <= 0"),
        ({"interval": "7m"}, "unknown interval"),
    ],
)
def test_invalid_candles_rejected(kw: dict[str, object], fragment: str) -> None:
    with pytest.raises(CandleValidationError) as err:
        validate_candle(_candle(**kw))
    assert fragment in str(err.value)


# ---------------- metrics ----------------

def test_metrics_windows_and_retention() -> None:
    clock = FakeClock(start=0.0)
    m = MetricsRegistry(clock=clock.time, bucket_seconds=60, retention_seconds=3600)
    m.inc("x")
    clock.advance(30)
    m.inc("x", 2)
    clock.advance(600)
    m.inc("x", 4)
    assert m.total("x") == 7
    assert m.window_sum("x", 120) == 4
    assert m.window_sum("x", 3600) == 7
    clock.advance(3700)  # the bucket holding "4" now lies fully outside the 1h window
    m.inc("x")
    assert m.window_sum("x", 3600) == 1
    assert m.total("x") == 8  # totals are cumulative
    m.set_gauge("g", 3.5)
    m.mark("ok")
    snap = m.snapshot()
    assert snap["gauges"]["g"] == 3.5 and snap["last_seen"]["ok"] == clock.now
    with pytest.raises(ValueError):
        m.window_sum("x", 7200)
