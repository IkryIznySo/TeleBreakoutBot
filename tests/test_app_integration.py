"""End-to-end: the Milestone 1 application against the fake Binance (REST + WS)."""

from __future__ import annotations

import asyncio

from app.config import load_settings
from app.main import Application
from tests.fakes.fake_binance import FakeBinance

T0 = 1_765_929_600_000


async def test_application_discovers_universe_streams_and_stops(fake_binance: FakeBinance) -> None:
    settings = load_settings(
        binance_rest_base_url=fake_binance.rest_url,
        binance_ws_base_url=fake_binance.ws_url,
        ws_streams_per_connection=3,
        ws_url_stream_batch=2,
        ws_reconnect_backoff_initial_s=0.05,
        ws_reconnect_backoff_max_s=0.2,
        symbol_refresh_interval_s=0.2,
    )
    app = Application(settings)
    runner = asyncio.create_task(app.run())

    expected = {f"{s}@kline_{i}" for s in ("btcusdt", "ethusdt", "1000pepeusdt", "btcdomusdt")
                for i in ("3m", "15m")}
    await fake_binance.wait_for(lambda: fake_binance.subscribed_streams() == expected)
    # Exact equality above also proves TradFi / delivery / USDC / SETTLING symbols
    # were never subscribed.
    assert len(fake_binance.clients) == 3  # 8 streams / 3 per connection

    await fake_binance.push_kline("BTCUSDT", "3m", T0)
    await fake_binance.push_kline("ETHUSDT", "15m", T0)
    await fake_binance.wait_for(lambda: sum(app.closed_by_interval.values()) == 2)

    # A new listing appears -> periodic refresh subscribes it without reconnecting.
    connects = fake_binance.ws_connects
    fake_binance.exchange_info["symbols"].append({
        "symbol": "NEWUSDT", "pair": "NEWUSDT", "contractType": "PERPETUAL",
        "status": "TRADING", "quoteAsset": "USDT", "underlyingType": "COIN"})
    await fake_binance.wait_for(
        lambda: {"newusdt@kline_3m", "newusdt@kline_15m"} <= fake_binance.subscribed_streams())
    assert fake_binance.ws_connects == connects + 1  # only one new shard opened

    app.request_stop()
    await asyncio.wait_for(runner, timeout=5)
    await fake_binance.wait_for(lambda: not fake_binance.clients)
