"""REST client, rate limiter and symbol manager tests (against the in-process fake)."""

from __future__ import annotations

from typing import Any

import pytest

from app.exchange.binance_rest import BinanceRestClient, kline_weight
from app.exchange.errors import (
    BinanceAPIError,
    GeoRestrictedError,
    InvalidDataError,
    IPBannedError,
    RateLimitedError,
    TransientNetworkError,
)
from app.exchange.rate_limiter import WeightRateLimiter
from app.exchange.symbol_manager import (
    SymbolManager,
    UniverseDiff,
    UniverseFilter,
    build_kline_streams,
    evaluate_universe,
)
from app.monitoring.metrics import MetricsRegistry
from tests.fakes.clock import FakeClock
from tests.fakes.fake_binance import FakeBinance, kline_row, load_exchange_info

T0 = 1_765_929_600_000


async def _no_sleep(_: float) -> None:
    return None


def make_client(fake: FakeBinance, metrics: MetricsRegistry, **kw: Any) -> BinanceRestClient:
    clock = FakeClock()
    limiter = kw.pop("limiter", None) or WeightRateLimiter(2400, 0.5, clock=clock.time,
                                                          sleep=clock.sleep)
    return BinanceRestClient(fake.rest_url, limiter, metrics, sleep=_no_sleep,
                             max_retries=kw.pop("max_retries", 3), **kw)


# ---------------- rate limiter ----------------

async def test_limiter_spends_within_budget_without_waiting() -> None:
    clock = FakeClock(start=60.0)
    lim = WeightRateLimiter(100, 0.5, clock=clock.time, sleep=clock.sleep)
    for _ in range(5):
        await lim.acquire(10)
    assert clock.sleeps == []
    assert lim.snapshot()["used_this_minute"] == 50


async def test_limiter_waits_for_next_window_when_budget_exhausted() -> None:
    clock = FakeClock(start=120.0)
    lim = WeightRateLimiter(100, 0.5, clock=clock.time, sleep=clock.sleep)
    await lim.acquire(40)
    await lim.acquire(20)  # 60 > 50 -> must wait for the next minute
    assert clock.sleeps and clock.now >= 180.0
    assert lim.snapshot()["used_this_minute"] == 20


async def test_limiter_syncs_with_binance_header() -> None:
    clock = FakeClock(start=60.0)
    lim = WeightRateLimiter(100, 0.5, clock=clock.time, sleep=clock.sleep)
    lim.sync_used_weight(49)  # another process on this IP already spent weight
    await lim.acquire(5)
    assert clock.now >= 120.0


async def test_limiter_block_and_oversized_weight() -> None:
    clock = FakeClock(start=60.0)
    lim = WeightRateLimiter(100, 0.5, clock=clock.time, sleep=clock.sleep)
    lim.block_for(30, "test")
    assert lim.blocked
    await lim.acquire(1)
    assert clock.now >= 90.0
    with pytest.raises(ValueError):
        await lim.acquire(51)


def test_kline_weight_table() -> None:
    assert [kline_weight(n) for n in (1, 99, 100, 499, 500, 1000, 1001, 1500)] == [
        1, 1, 2, 2, 5, 5, 10, 10]
    with pytest.raises(ValueError):
        kline_weight(1501)


# ---------------- REST client ----------------

async def test_klines_parsed_validated_and_weight_synced(fake_binance: FakeBinance,
                                                       metrics: MetricsRegistry) -> None:
    fake_binance.used_weight = 321
    async with make_client(fake_binance, metrics) as rest:
        candles = await rest.klines("BTCUSDT", "3m", limit=20, start_time=T0,
                                    end_time=T0 + 19 * 180_000)
    assert len(candles) == 20
    assert candles[0].open_time == T0 and all(c.is_closed for c in candles)
    assert rest.limiter.snapshot()["used_this_minute"] >= 321
    assert metrics.gauge("rest.used_weight_1m") == 321


async def test_invalid_kline_rows_are_dropped_and_counted(fake_binance: FakeBinance,
                                                         metrics: MetricsRegistry) -> None:
    bad = kline_row(T0 + 180_000, "3m")
    bad[2] = "1.0"  # high below open/close
    fake_binance.script("klines", 200, [kline_row(T0, "3m"), bad, ["garbage"]])
    async with make_client(fake_binance, metrics) as rest:
        candles = await rest.klines("BTCUSDT", "3m", limit=3)
    assert [c.open_time for c in candles] == [T0]
    assert metrics.total("data.invalid") == 2


async def test_429_backs_off_then_retries(fake_binance: FakeBinance,
                                          metrics: MetricsRegistry) -> None:
    fake_binance.script("ping", 429, {"code": -1003, "msg": "Too many requests"},
                        {"Retry-After": "7"})
    clock = FakeClock()
    lim = WeightRateLimiter(2400, 0.5, clock=clock.time, sleep=clock.sleep)
    async with make_client(fake_binance, metrics, limiter=lim) as rest:
        await rest.ping()
    assert any(s >= 7 for s in clock.sleeps)  # waited out Retry-After before retrying
    assert metrics.total("rest.http_429") == 1 and metrics.total("rest.retries") == 1


async def test_429_exhausting_retries_raises(fake_binance: FakeBinance,
                                             metrics: MetricsRegistry) -> None:
    fake_binance.script("ping", 429, {"code": -1003, "msg": "x"}, times=3)
    async with make_client(fake_binance, metrics, max_retries=2) as rest:
        with pytest.raises(RateLimitedError):
            await rest.ping()


async def test_418_ban_is_not_retried(fake_binance: FakeBinance,
                                      metrics: MetricsRegistry) -> None:
    fake_binance.script("ping", 418, {"code": -1003, "msg": "banned"}, {"Retry-After": "300"})
    async with make_client(fake_binance, metrics) as rest:
        with pytest.raises(IPBannedError) as err:
            await rest.ping()
        assert err.value.retry_after == 300
        assert rest.limiter.blocked
    assert len([r for r in fake_binance.requests if r[0] == "ping"]) == 1


async def test_451_geo_restriction(fake_binance: FakeBinance, metrics: MetricsRegistry) -> None:
    fake_binance.script("exchangeInfo", 451, {"code": 0, "msg": "restricted location"})
    async with make_client(fake_binance, metrics) as rest:
        with pytest.raises(GeoRestrictedError):
            await rest.exchange_info()


async def test_5xx_retried_then_succeeds(fake_binance: FakeBinance,
                                         metrics: MetricsRegistry) -> None:
    fake_binance.script("time", 503, "Service Unavailable", times=2)
    async with make_client(fake_binance, metrics) as rest:
        assert await rest.server_time() > 0
    assert metrics.total("rest.retries") == 2


async def test_5xx_persistent_raises_transient(fake_binance: FakeBinance,
                                               metrics: MetricsRegistry) -> None:
    fake_binance.script("time", 500, "boom", times=4)
    async with make_client(fake_binance, metrics) as rest:
        with pytest.raises(TransientNetworkError):
            await rest.server_time()


async def test_4xx_not_retried(fake_binance: FakeBinance, metrics: MetricsRegistry) -> None:
    fake_binance.script("klines", 400, {"code": -1121, "msg": "Invalid symbol."})
    async with make_client(fake_binance, metrics) as rest:
        with pytest.raises(BinanceAPIError) as err:
            await rest.klines("NOPE", "3m", limit=5)
    assert err.value.code == -1121
    assert len([r for r in fake_binance.requests if r[0] == "klines"]) == 1


async def test_invalid_json_raises(fake_binance: FakeBinance, metrics: MetricsRegistry) -> None:
    fake_binance.script("exchangeInfo", 200, b"{not json")
    async with make_client(fake_binance, metrics) as rest:
        with pytest.raises(InvalidDataError):
            await rest.exchange_info()


async def test_network_failure_raises_after_retries(metrics: MetricsRegistry) -> None:
    clock = FakeClock()
    lim = WeightRateLimiter(2400, 0.5, clock=clock.time, sleep=clock.sleep)
    rest = BinanceRestClient("http://127.0.0.1:1", lim, metrics, sleep=_no_sleep,
                             max_retries=2, timeout_s=2)
    try:
        with pytest.raises(TransientNetworkError):
            await rest.ping()
    finally:
        await rest.close()
    assert metrics.total("rest.network_errors") == 3


async def test_klines_range_paginates(fake_binance: FakeBinance,
                                      metrics: MetricsRegistry) -> None:
    end = T0 + 2499 * 180_000
    async with make_client(fake_binance, metrics) as rest:
        candles = await rest.klines_range("BTCUSDT", "3m", T0, end, page_limit=1000)
    assert len(candles) == 2500
    opens = [c.open_time for c in candles]
    assert opens == sorted(set(opens)) and opens[0] == T0 and opens[-1] == end
    assert len([r for r in fake_binance.requests if r[0] == "klines"]) == 3


async def test_sync_time_measures_offset(fake_binance: FakeBinance,
                                         metrics: MetricsRegistry) -> None:
    fake_binance.server_time_offset_ms = 5_000
    async with make_client(fake_binance, metrics) as rest:
        offset = await rest.sync_time()
    assert 4_500 <= offset <= 5_500


# ---------------- universe ----------------

def test_universe_filter_excludes_tradfi_delivery_usdc_and_inactive() -> None:
    eligible, report = evaluate_universe(load_exchange_info(), UniverseFilter())
    assert sorted(eligible) == ["1000PEPEUSDT", "BTCDOMUSDT", "BTCUSDT", "ETHUSDT"]
    reasons = dict(report.reasons)
    assert reasons["contract_type:TRADIFI_PERPETUAL"] == 2
    assert reasons["contract_type:CURRENT_QUARTER"] == 1
    assert reasons["quote_asset:USDC"] == 1
    assert reasons["status:SETTLING"] == 1
    assert reasons["underlying_type:SOMETHING_NEW"] == 1
    assert reasons["malformed"] == 1
    assert report.total == 7


def test_universe_min_volume_filter() -> None:
    flt = UniverseFilter(min_quote_volume_24h=1_000_000)
    eligible, report = evaluate_universe(load_exchange_info(), flt,
                                         {"BTCUSDT": 5e9, "ETHUSDT": 999_999})
    assert "BTCUSDT" in eligible and "ETHUSDT" not in eligible
    assert report.reasons["below_min_quote_volume_24h"] == 3


def test_build_streams_lowercase() -> None:
    assert build_kline_streams(["ETHUSDT", "BTCUSDT"], ["3m", "15m"]) == [
        "btcusdt@kline_3m", "btcusdt@kline_15m", "ethusdt@kline_3m", "ethusdt@kline_15m"]


async def test_symbol_manager_refresh_tracks_additions_and_removals(
        fake_binance: FakeBinance, metrics: MetricsRegistry) -> None:
    diffs: list[UniverseDiff] = []

    async def on_change(diff: UniverseDiff) -> None:
        diffs.append(diff)

    async with make_client(fake_binance, metrics) as rest:
        mgr = SymbolManager(rest, UniverseFilter(), metrics, on_change=on_change)
        first = await mgr.refresh()
        assert first.added == {"BTCUSDT", "ETHUSDT", "1000PEPEUSDT", "BTCDOMUSDT"}

        # ETH stops trading, a new listing appears.
        for s in fake_binance.exchange_info["symbols"]:
            if s.get("symbol") == "ETHUSDT":
                s["status"] = "SETTLING"
        fake_binance.exchange_info["symbols"].append({
            "symbol": "NEWUSDT", "pair": "NEWUSDT", "contractType": "PERPETUAL",
            "status": "TRADING", "quoteAsset": "USDT", "underlyingType": "COIN"})
        second = await mgr.refresh()
        assert second.added == {"NEWUSDT"} and second.removed == {"ETHUSDT"}

        third = await mgr.refresh()
        assert not third.changed
    assert len(diffs) == 2
    assert mgr.symbols == ["1000PEPEUSDT", "BTCDOMUSDT", "BTCUSDT", "NEWUSDT"]
    assert metrics.gauge("symbols.active") == 4


async def test_symbol_manager_keeps_universe_on_empty_response(
        fake_binance: FakeBinance, metrics: MetricsRegistry) -> None:
    async with make_client(fake_binance, metrics) as rest:
        mgr = SymbolManager(rest, UniverseFilter(), metrics)
        await mgr.refresh()
        before = mgr.symbols
        fake_binance.script("exchangeInfo", 200, {"symbols": []})
        with pytest.raises(InvalidDataError):
            await mgr.refresh()
        assert mgr.symbols == before
    assert metrics.total("symbols.refresh_failures") == 1


async def test_symbol_manager_uses_ticker_only_when_filter_enabled(
        fake_binance: FakeBinance, metrics: MetricsRegistry) -> None:
    async with make_client(fake_binance, metrics) as rest:
        await SymbolManager(rest, UniverseFilter(), metrics).refresh()
        assert not any(r[0] == "ticker/24hr" for r in fake_binance.requests)
        await SymbolManager(rest, UniverseFilter(min_quote_volume_24h=1.0), metrics).refresh()
        assert any(r[0] == "ticker/24hr" for r in fake_binance.requests)
