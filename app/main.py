"""Application entry point.

Milestone 1 scope: connect to Binance, discover the universe, stream closed 3m/15m
candles over WebSocket, refresh the universe periodically, log status, and shut down
gracefully. Candle storage and detection are added in later milestones.

Run:  python -m app.main
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
from collections import Counter

from app.config import Settings, load_settings
from app.exchange.binance_rest import BinanceRestClient
from app.exchange.binance_ws import WebSocketManager, WsSettings
from app.exchange.models import Candle
from app.exchange.rate_limiter import WeightRateLimiter
from app.exchange.symbol_manager import (
    SymbolManager,
    UniverseDiff,
    UniverseFilter,
    build_kline_streams,
)
from app.monitoring.metrics import MetricsRegistry
from app.utils.logger import configure_logging, get_logger

log = get_logger("app.main")


def ws_settings_from(settings: Settings) -> WsSettings:
    return WsSettings(
        base_url=settings.binance_ws_base_url,
        streams_per_connection=settings.ws_streams_per_connection,
        url_stream_batch=settings.ws_url_stream_batch,
        subscribe_batch_size=settings.ws_subscribe_batch_size,
        max_outgoing_msgs_per_sec=settings.ws_max_outgoing_msgs_per_sec,
        stale_timeout_s=settings.ws_stale_timeout_s,
        max_connection_age_s=settings.ws_max_connection_age_s,
        backoff_initial_s=settings.ws_reconnect_backoff_initial_s,
        backoff_max_s=settings.ws_reconnect_backoff_max_s,
        connect_timeout_s=settings.ws_connect_timeout_s,
    )


def universe_filter_from(settings: Settings) -> UniverseFilter:
    return UniverseFilter(
        quote_asset=settings.quote_asset,
        contract_types=frozenset(settings.contract_types),
        underlying_types=frozenset(settings.underlying_types),
        min_quote_volume_24h=settings.min_quote_volume_24h,
    )


class Application:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.metrics = MetricsRegistry()
        self.stop_event = asyncio.Event()
        self.limiter = WeightRateLimiter(
            settings.rest_weight_limit_per_minute, settings.rest_weight_safety_fraction
        )
        self.rest = BinanceRestClient(
            settings.binance_rest_base_url,
            self.limiter,
            self.metrics,
            timeout_s=settings.rest_timeout_s,
            max_retries=settings.rest_max_retries,
        )
        self.symbols = SymbolManager(
            self.rest, universe_filter_from(settings), self.metrics, on_change=self._on_universe
        )
        self.ws = WebSocketManager(ws_settings_from(settings), self.on_closed_candle, self.metrics)
        self.closed_by_interval: Counter[str] = Counter()

    async def on_closed_candle(self, candle: Candle) -> None:
        # Milestone 2 replaces this with the candle manager.
        self.closed_by_interval[candle.interval] += 1

    def _desired_streams(self) -> list[str]:
        return build_kline_streams(self.symbols.symbols, self.settings.kline_intervals)

    async def _on_universe(self, diff: UniverseDiff) -> None:
        self.ws.set_streams(self._desired_streams())

    async def _status_loop(self, interval_s: float = 60.0) -> None:
        while not self.stop_event.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop_event.wait(), timeout=interval_s)
            log.info(
                "status",
                symbols=len(self.symbols.symbols),
                ws_connected=self.ws.connected_count(),
                ws_healthy=self.ws.is_healthy(),
                closed_candles=dict(self.closed_by_interval),
                ws_reconnects=self.metrics.total("ws.reconnects"),
                invalid_data=self.metrics.total("data.invalid"),
                rest=self.limiter.snapshot(),
            )

    async def run(self) -> None:
        log.info("starting", version="0.1.0", milestone=1)
        await self.rest.sync_time()
        await self.symbols.refresh()
        self.ws.set_streams(self._desired_streams())
        await self.ws.start()
        tasks = [
            asyncio.create_task(
                self.symbols.run_periodic(self.settings.symbol_refresh_interval_s, self.stop_event),
                name="symbol-refresh",
            ),
            asyncio.create_task(self._status_loop(), name="status"),
        ]
        try:
            await self.stop_event.wait()
        finally:
            log.info("shutting_down")
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.ws.stop()
            await self.rest.close()
            log.info("stopped")

    def request_stop(self) -> None:
        self.stop_event.set()


async def _amain() -> None:
    settings = load_settings()
    configure_logging(settings.log_level, settings.log_dir, settings.log_json)
    app = Application(settings)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, app.request_stop)
    await app.run()


def main() -> None:
    asyncio.run(_amain())


if __name__ == "__main__":
    main()
