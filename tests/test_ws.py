"""WebSocket manager integration tests against the in-process fake Binance server."""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from typing import Any

import pytest

from app.exchange.binance_ws import WebSocketManager, WsSettings
from app.exchange.models import Candle
from app.monitoring.metrics import MetricsRegistry
from tests.fakes.fake_binance import FakeBinance

T0 = 1_765_929_600_000


def ws_settings(fake: FakeBinance, **kw: Any) -> WsSettings:
    base = WsSettings(
        base_url=fake.ws_url,
        streams_per_connection=3,
        url_stream_batch=2,
        subscribe_batch_size=2,
        max_outgoing_msgs_per_sec=50,
        stale_timeout_s=5,
        backoff_initial_s=0.05,
        backoff_max_s=0.2,
        connect_timeout_s=2,
        poll_interval_s=0.05,
    )
    return replace(base, **kw)


class Collector:
    def __init__(self) -> None:
        self.candles: list[Candle] = []
        self.fail_next = 0

    async def __call__(self, candle: Candle) -> None:
        if self.fail_next:
            self.fail_next -= 1
            raise RuntimeError("handler bug")
        self.candles.append(candle)


@pytest.fixture
async def manager_factory(
    fake_binance: FakeBinance, metrics: MetricsRegistry
) -> AsyncIterator[Callable[..., tuple[WebSocketManager, Collector]]]:
    created: list[WebSocketManager] = []

    def make(**kw: Any) -> tuple[WebSocketManager, Collector]:
        collector = Collector()
        mgr = WebSocketManager(ws_settings(fake_binance, **kw), collector, metrics)
        created.append(mgr)
        return mgr, collector

    yield make
    for mgr in created:
        await mgr.stop(timeout_s=2)


STREAMS = [f"sym{i}usdt@kline_3m" for i in range(7)]


async def test_shards_streams_and_subscribes_all_on_routed_market_path(
        fake_binance: FakeBinance, manager_factory: Any) -> None:
    mgr, _ = manager_factory()
    mgr.set_streams(STREAMS)
    await mgr.start()
    await fake_binance.wait_for(lambda: fake_binance.subscribed_streams() == set(STREAMS))
    assert len(fake_binance.clients) == 3  # ceil(7 / 3)
    assert all(c.path == "/market/stream" for c in fake_binance.clients)
    assert all(len(c.streams) <= 3 for c in fake_binance.clients)
    # Streams beyond the URL batch were added with SUBSCRIBE messages.
    assert any(m.get("method") == "SUBSCRIBE" for _, m in fake_binance.ws_messages)
    await fake_binance.wait_for(lambda: mgr.connected_count() == 3)
    assert mgr.is_healthy()


async def test_only_closed_valid_candles_are_forwarded(
        fake_binance: FakeBinance, manager_factory: Any, metrics: MetricsRegistry) -> None:
    mgr, got = manager_factory()
    mgr.set_streams(["btcusdt@kline_3m", "btcusdt@kline_15m"])
    await mgr.start()
    await fake_binance.wait_for(lambda: len(fake_binance.subscribed_streams()) == 2)

    await fake_binance.push_kline("BTCUSDT", "3m", T0, closed=False)  # running candle
    await fake_binance.push("btcusdt@kline_3m", "{not json")  # garbage
    await fake_binance.push_kline("BTCUSDT", "3m", T0, closed=True, h="1.0")  # invalid OHLC
    await fake_binance.push_kline("BTCUSDT", "3m", T0, closed=True)
    await fake_binance.push_kline("BTCUSDT", "15m", T0, closed=True)
    await fake_binance.wait_for(lambda: len(got.candles) == 2)
    await asyncio.sleep(0.1)

    assert [(c.interval, c.is_closed) for c in got.candles] == [("3m", True), ("15m", True)]
    assert metrics.total("ws.invalid_messages") == 1
    assert metrics.total("data.invalid") == 1
    assert metrics.total("ws.closed_candles.3m") == 1
    assert metrics.total("ws.closed_candles.15m") == 1
    assert mgr.connected_count() == 1  # bad data did not break the connection


async def test_reconnects_and_resubscribes_after_server_drop(
        fake_binance: FakeBinance, manager_factory: Any, metrics: MetricsRegistry) -> None:
    """PRD acceptance #1: Binance connection failure triggers reconnect."""
    mgr, got = manager_factory()
    mgr.set_streams(STREAMS)
    await mgr.start()
    await fake_binance.wait_for(lambda: fake_binance.subscribed_streams() == set(STREAMS))
    connects_before = fake_binance.ws_connects

    await fake_binance.drop_all_ws()
    await fake_binance.wait_for(
        lambda: fake_binance.ws_connects >= connects_before + 3
        and fake_binance.subscribed_streams() == set(STREAMS))
    assert metrics.total("ws.reconnects") >= 3

    await fake_binance.push_kline("SYM5USDT", "3m", T0)
    await fake_binance.wait_for(lambda: len(got.candles) == 1)


async def test_reconnects_when_binance_refuses_connections(
        fake_binance: FakeBinance, manager_factory: Any, metrics: MetricsRegistry) -> None:
    fake_binance.ws_refuse_remaining = 3
    mgr, _ = manager_factory()
    mgr.set_streams(["btcusdt@kline_3m"])
    await mgr.start()
    await fake_binance.wait_for(lambda: mgr.connected_count() == 1)
    assert metrics.total("ws.connect_errors") == 3
    assert mgr.connections[0].reconnects == 3


async def test_stale_connection_is_recycled(
        fake_binance: FakeBinance, manager_factory: Any, metrics: MetricsRegistry) -> None:
    mgr, _ = manager_factory(stale_timeout_s=0.3)
    mgr.set_streams(["btcusdt@kline_3m"])
    await mgr.start()
    await fake_binance.wait_for(lambda: metrics.total("ws.stale_disconnects") >= 1)
    await fake_binance.wait_for(lambda: fake_binance.ws_connects >= 2)


async def test_handler_exception_does_not_kill_feed(
        fake_binance: FakeBinance, manager_factory: Any, metrics: MetricsRegistry) -> None:
    mgr, got = manager_factory()
    got.fail_next = 1
    mgr.set_streams(["btcusdt@kline_3m"])
    await mgr.start()
    await fake_binance.wait_for(lambda: len(fake_binance.subscribed_streams()) == 1)
    await fake_binance.push_kline("BTCUSDT", "3m", T0)
    await fake_binance.push_kline("BTCUSDT", "3m", T0 + 180_000)
    await fake_binance.wait_for(lambda: len(got.candles) == 1)
    assert metrics.total("ws.handler_errors") == 1
    assert fake_binance.ws_connects == 1


async def test_live_add_and_remove_streams(
        fake_binance: FakeBinance, manager_factory: Any) -> None:
    mgr, _ = manager_factory(streams_per_connection=10)
    mgr.set_streams(["a@kline_3m", "b@kline_3m"])
    await mgr.start()
    await fake_binance.wait_for(lambda: fake_binance.subscribed_streams() == {"a@kline_3m",
                                                                              "b@kline_3m"})
    mgr.set_streams(["b@kline_3m", "c@kline_3m"])
    await fake_binance.wait_for(lambda: fake_binance.subscribed_streams() == {"b@kline_3m",
                                                                              "c@kline_3m"})
    methods = [m["method"] for _, m in fake_binance.ws_messages]
    assert "UNSUBSCRIBE" in methods and "SUBSCRIBE" in methods
    assert fake_binance.ws_connects == 1  # changed live, no reconnect


async def test_outgoing_messages_are_throttled(
        fake_binance: FakeBinance, manager_factory: Any) -> None:
    streams = [f"s{i}@kline_3m" for i in range(8)]
    mgr, _ = manager_factory(streams_per_connection=20, url_stream_batch=1,
                             subscribe_batch_size=1, max_outgoing_msgs_per_sec=8)
    mgr.set_streams(streams)
    await mgr.start()
    await fake_binance.wait_for(lambda: fake_binance.subscribed_streams() == set(streams))
    times = [t for t, m in fake_binance.ws_messages if m.get("method") == "SUBSCRIBE"]
    assert len(times) == 7
    gaps = [b - a for a, b in itertools.pairwise(times)]
    assert min(gaps) >= 0.1  # 1/8 s minus scheduling jitter


async def test_subscribe_error_is_counted(
        fake_binance: FakeBinance, manager_factory: Any, metrics: MetricsRegistry) -> None:
    fake_binance.ws_command_error_for = {"bad@kline_3m"}
    mgr, _ = manager_factory(url_stream_batch=1, streams_per_connection=5)
    mgr.set_streams(["a@kline_3m", "bad@kline_3m"])
    await mgr.start()
    await fake_binance.wait_for(lambda: metrics.total("ws.subscribe_errors") == 1)


async def test_rotation_reconnects_proactively(
        fake_binance: FakeBinance, manager_factory: Any, metrics: MetricsRegistry) -> None:
    mgr, _ = manager_factory(max_connection_age_s=0.2, rotation_window=(0.0, 180.0))
    mgr.set_streams(["btcusdt@kline_3m"])
    await mgr.start()
    await fake_binance.wait_for(lambda: metrics.total("ws.rotations") >= 1)
    await fake_binance.wait_for(lambda: fake_binance.ws_connects >= 2)


async def test_stop_is_graceful(fake_binance: FakeBinance, manager_factory: Any) -> None:
    mgr, _ = manager_factory()
    mgr.set_streams(STREAMS)
    await mgr.start()
    await fake_binance.wait_for(lambda: mgr.connected_count() == 3)
    await mgr.stop(timeout_s=2)
    assert all(c.state == "stopped" for c in mgr.connections)
    await fake_binance.wait_for(lambda: not fake_binance.clients)
