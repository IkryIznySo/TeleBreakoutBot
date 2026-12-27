"""Binance USD-M Futures WebSocket manager for kline streams.

Facts this module is built around (Binance docs, checked Dec 2026):
* Kline streams are served on the routed ``/market`` endpoint
  (``wss://fstream.binance.com/market``); unrouted URLs no longer deliver them.
* Max 1024 streams per connection; we use fewer per connection for resilience.
* Max 10 incoming (client->server) messages per second per connection, pongs included.
* Connections are dropped after 24h; we rotate earlier, staggered, and away from candle
  close boundaries.
* The server pings every 3 minutes; aiohttp answers pongs automatically.

Only *closed* candles (``x == true``) are forwarded to the handler. Gaps caused by
disconnects are not this module's job: the candle manager (Milestone 2) backfills
missing closed candles via REST.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Any

import aiohttp
import orjson

from app.exchange.errors import InvalidDataError
from app.exchange.models import Candle
from app.monitoring.metrics import MetricsRegistry
from app.utils.logger import get_logger
from app.utils.timeutils import now_ms
from app.utils.validators import CandleValidationError, validate_candle

log = get_logger(__name__)

ClosedCandleHandler = Callable[[Candle], Awaitable[None]]


@dataclass(frozen=True)
class WsSettings:
    base_url: str = "wss://fstream.binance.com/market"
    streams_per_connection: int = 200
    url_stream_batch: int = 50
    subscribe_batch_size: int = 50
    max_outgoing_msgs_per_sec: float = 5.0
    stale_timeout_s: float = 90.0
    max_connection_age_s: float = 23 * 3600
    rotation_stagger_s: float = 600.0
    backoff_initial_s: float = 1.0
    backoff_max_s: float = 60.0
    connect_timeout_s: float = 15.0
    max_connect_attempts: int = 100
    connect_attempt_window_s: float = 300.0
    # Rotate only inside this window of each 3-minute cycle (seconds), i.e. away from
    # the moment closed candles are pushed.
    rotation_cycle_s: float = 180.0
    rotation_window: tuple[float, float] = (30.0, 150.0)
    poll_interval_s: float = 1.0


class _SampledLogger:
    """Log at most ``limit`` events per key per window; the rest are only counted."""

    def __init__(self, limit: int = 10, window_s: float = 60.0) -> None:
        self.limit = limit
        self.window_s = window_s
        self._state: dict[str, tuple[float, int]] = {}

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        start, count = self._state.get(key, (now, 0))
        if now - start > self.window_s:
            start, count = now, 0
        count += 1
        self._state[key] = (start, count)
        return count <= self.limit


class ConnectAttemptLimiter:
    """Global sliding-window limit on connection attempts from this IP."""

    def __init__(self, max_attempts: int, window_s: float) -> None:
        self.max_attempts = max_attempts
        self.window_s = window_s
        self._attempts: deque[float] = deque()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            while True:
                now = time.monotonic()
                while self._attempts and now - self._attempts[0] > self.window_s:
                    self._attempts.popleft()
                if len(self._attempts) < self.max_attempts:
                    self._attempts.append(now)
                    return
                wait = self.window_s - (now - self._attempts[0]) + 0.1
                log.warning("ws_connect_attempts_throttled", wait_s=round(wait, 1))
                await asyncio.sleep(wait)


class _Throttle:
    def __init__(self, rate_per_s: float) -> None:
        self.min_interval = 1.0 / rate_per_s
        self._next = 0.0

    async def wait(self) -> None:
        now = time.monotonic()
        if now < self._next:
            await asyncio.sleep(self._next - now)
            now = time.monotonic()
        self._next = now + self.min_interval


def _chunks(items: list[str], size: int) -> Iterable[list[str]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


class StreamConnection:
    """One WebSocket connection carrying a set of streams, with its own reconnect loop."""

    def __init__(
        self,
        conn_id: int,
        settings: WsSettings,
        get_session: Callable[[], aiohttp.ClientSession],
        handler: ClosedCandleHandler,
        metrics: MetricsRegistry,
        attempt_limiter: ConnectAttemptLimiter,
        sampled_log: _SampledLogger,
    ) -> None:
        self.conn_id = conn_id
        self.s = settings
        self._get_session = get_session
        self._handler = handler
        self.metrics = metrics
        self._attempts = attempt_limiter
        self._slog = sampled_log
        self.desired: set[str] = set()
        self._commands: asyncio.Queue[tuple[str, list[str]]] = asyncio.Queue()
        self._streams_changed = asyncio.Event()
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._msg_id = 0
        self.state = "idle"
        self.connected_at: float | None = None
        self.last_message_at: float | None = None
        self.reconnects = 0
        self.messages = 0
        self.last_close_reason = ""
        self._rotation_offset = (conn_id % 6) * settings.rotation_stagger_s

    # ---- stream set management ---------------------------------------------------------

    def add_streams(self, streams: Iterable[str]) -> None:
        new = sorted(set(streams) - self.desired)
        if not new:
            return
        self.desired.update(new)
        if self._ws is not None and not self._ws.closed:
            self._commands.put_nowait(("SUBSCRIBE", new))
        self._streams_changed.set()

    def remove_streams(self, streams: Iterable[str]) -> None:
        gone = sorted(set(streams) & self.desired)
        if not gone:
            return
        self.desired.difference_update(gone)
        if self._ws is not None and not self._ws.closed:
            self._commands.put_nowait(("UNSUBSCRIBE", gone))
        self._streams_changed.set()

    # ---- lifecycle -----------------------------------------------------------------------

    async def close(self) -> None:
        ws = self._ws
        if ws is not None and not ws.closed:
            await ws.close()

    async def run(self, stop: asyncio.Event) -> None:
        backoff = self.s.backoff_initial_s
        first = True
        while not stop.is_set():
            if not self.desired:
                self.state = "idle"
                self._streams_changed.clear()
                waiter = asyncio.ensure_future(self._streams_changed.wait())
                stopper = asyncio.ensure_future(stop.wait())
                await asyncio.wait({waiter, stopper}, return_when=asyncio.FIRST_COMPLETED)
                waiter.cancel()
                stopper.cancel()
                continue

            if not first:
                self.reconnects += 1
                self.metrics.inc("ws.reconnects")
            first = False

            healthy_session = False
            try:
                await self._attempts.acquire()
                reason, healthy_session = await self._session(stop)
            except (aiohttp.ClientError, TimeoutError, OSError) as exc:
                reason = f"connect_error:{type(exc).__name__}"
                self.metrics.inc("ws.connect_errors")
                log.warning("ws_connect_failed", conn=self.conn_id, error=repr(exc))
            except Exception as exc:  # keep the feed alive; logged + counted
                reason = f"unexpected_error:{type(exc).__name__}"
                self.metrics.inc("ws.unexpected_errors")
                log.error("ws_session_unexpected_error", conn=self.conn_id, error=repr(exc),
                          exc_info=True)
            self.last_close_reason = reason
            self.state = "disconnected"

            if reason == "stopped" or stop.is_set():
                break
            if reason == "rotation":
                backoff = self.s.backoff_initial_s
                continue
            if healthy_session:
                backoff = self.s.backoff_initial_s
            delay = backoff * (0.5 + random.random() / 2)
            log.warning("ws_reconnect_scheduled", conn=self.conn_id, reason=reason,
                        delay_s=round(delay, 2))
            self.state = "backoff"
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=delay)
            backoff = min(backoff * 2, self.s.backoff_max_s)
        self.state = "stopped"

    async def _session(self, stop: asyncio.Event) -> tuple[str, bool]:
        """Run one connection until it ends. Returns (reason, received_data)."""
        streams = sorted(self.desired)
        initial, remaining = streams[: self.s.url_stream_batch], streams[self.s.url_stream_batch :]
        url = f"{self.s.base_url}/stream?streams={'/'.join(initial)}"
        self.state = "connecting"
        async with asyncio.timeout(self.s.connect_timeout_s):
            ws = await self._get_session().ws_connect(url, autoping=True, heartbeat=None)
        self._ws = ws
        # Commands queued before this connection are superseded by the full desired set.
        while not self._commands.empty():
            self._commands.get_nowait()
        if remaining:
            self._commands.put_nowait(("SUBSCRIBE", remaining))
        now = time.time()
        self.connected_at = now
        self.last_message_at = now
        self.state = "connected"
        self.metrics.mark("ws.last_connected")
        log.info("ws_connected", conn=self.conn_id, streams=len(streams))
        got_data = False
        writer = asyncio.create_task(self._writer(ws))
        try:
            while True:
                if stop.is_set():
                    return "stopped", got_data
                if writer.done():
                    exc = writer.exception() if not writer.cancelled() else None
                    log.error("ws_writer_failed", conn=self.conn_id, error=repr(exc))
                    self.metrics.inc("ws.writer_errors")
                    return "writer_error", got_data
                if self._should_rotate():
                    log.info("ws_rotating", conn=self.conn_id)
                    self.metrics.inc("ws.rotations")
                    return "rotation", got_data
                try:
                    msg = await ws.receive(timeout=self.s.poll_interval_s)
                except TimeoutError:
                    assert self.last_message_at is not None
                    if time.time() - self.last_message_at > self.s.stale_timeout_s:
                        self.metrics.inc("ws.stale_disconnects")
                        log.error("ws_stale", conn=self.conn_id,
                                  silent_s=round(time.time() - self.last_message_at, 1))
                        return "stale", got_data
                    continue
                if msg.type == aiohttp.WSMsgType.TEXT:
                    self.last_message_at = time.time()
                    self.messages += 1
                    got_data = True
                    await self._handle_text(msg.data)
                elif msg.type in (
                    aiohttp.WSMsgType.CLOSE,
                    aiohttp.WSMsgType.CLOSING,
                    aiohttp.WSMsgType.CLOSED,
                ):
                    return ("stopped" if stop.is_set() else "server_closed"), got_data
                elif msg.type == aiohttp.WSMsgType.ERROR:
                    log.warning("ws_error_frame", conn=self.conn_id, error=repr(ws.exception()))
                    return "error", got_data
                else:
                    self.metrics.inc("ws.unexpected_frames")
        finally:
            writer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await writer
            self._ws = None
            if not ws.closed:
                await ws.close()

    def _should_rotate(self) -> bool:
        if self.connected_at is None:
            return False
        now = time.time()
        if now - self.connected_at < self.s.max_connection_age_s - self._rotation_offset:
            return False
        pos = now % self.s.rotation_cycle_s
        lo, hi = self.s.rotation_window
        return lo <= pos <= hi

    async def _writer(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        throttle = _Throttle(self.s.max_outgoing_msgs_per_sec)
        while True:
            method, streams = await self._commands.get()
            for batch in _chunks(streams, self.s.subscribe_batch_size):
                await throttle.wait()
                self._msg_id += 1
                await ws.send_str(
                    orjson.dumps({"method": method, "params": batch, "id": self._msg_id}).decode()
                )
                self.metrics.inc("ws.control_messages_sent")

    async def _handle_text(self, data: str) -> None:
        try:
            obj = orjson.loads(data)
        except orjson.JSONDecodeError:
            self._invalid("not_json", data)
            return
        if not isinstance(obj, dict):
            self._invalid("not_object", data)
            return
        if "id" in obj and ("result" in obj or "error" in obj):
            if obj.get("error"):
                self.metrics.inc("ws.subscribe_errors")
                log.error("ws_command_error", conn=self.conn_id, response=obj)
            else:
                self.metrics.inc("ws.command_acks")
            return
        payload = obj.get("data") if "stream" in obj else obj
        if not isinstance(payload, dict):
            self._invalid("no_payload", data)
            return
        if payload.get("e") != "kline":
            self.metrics.inc("ws.other_events")
            return
        self.metrics.inc("ws.kline_messages")
        try:
            candle = Candle.from_ws_kline(payload.get("k"))  # type: ignore[arg-type]
        except InvalidDataError as exc:
            self._invalid("bad_kline", str(exc))
            return
        if not candle.is_closed:
            return
        try:
            validate_candle(candle)
        except CandleValidationError as exc:
            self.metrics.inc("data.invalid")
            if self._slog.allow("ws_invalid_candle"):
                log.warning("ws_invalid_candle", conn=self.conn_id, error=str(exc))
            return
        event_time = payload.get("E")
        if isinstance(event_time, int):
            self.metrics.set_gauge("ws.closed_candle_lag_ms", now_ms() - event_time)
        self.metrics.inc(f"ws.closed_candles.{candle.interval}")
        self.metrics.mark("ws.last_closed_candle")
        try:
            await self._handler(candle)
        except Exception as exc:  # a handler bug must not kill the feed; logged
            self.metrics.inc("ws.handler_errors")
            log.error("ws_handler_failed", conn=self.conn_id, symbol=candle.symbol,
                      interval=candle.interval, error=repr(exc), exc_info=True)

    def _invalid(self, kind: str, sample: str) -> None:
        self.metrics.inc("ws.invalid_messages")
        if self._slog.allow(f"ws_invalid_{kind}"):
            log.warning("ws_invalid_message", conn=self.conn_id, kind=kind, sample=sample[:200])

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        return {
            "id": self.conn_id,
            "state": self.state,
            "streams": len(self.desired),
            "connected_for_s": round(now - self.connected_at, 1)
            if self.connected_at and self.state == "connected"
            else None,
            "last_message_age_s": round(now - self.last_message_at, 1)
            if self.last_message_at
            else None,
            "messages": self.messages,
            "reconnects": self.reconnects,
            "last_close_reason": self.last_close_reason,
        }


class WebSocketManager:
    """Shards streams over several connections and supervises them."""

    def __init__(
        self,
        settings: WsSettings,
        handler: ClosedCandleHandler,
        metrics: MetricsRegistry,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        self.s = settings
        self._handler = handler
        self.metrics = metrics
        self._session = session
        self._owns_session = session is None
        self._attempts = ConnectAttemptLimiter(settings.max_connect_attempts,
                                               settings.connect_attempt_window_s)
        self._slog = _SampledLogger()
        self._conns: list[StreamConnection] = []
        self._owner: dict[str, StreamConnection] = {}
        self._tasks: dict[int, asyncio.Task[None]] = {}
        self._stop = asyncio.Event()
        self._running = False

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
            self._owns_session = True
        return self._session

    @property
    def connections(self) -> list[StreamConnection]:
        return list(self._conns)

    @property
    def streams(self) -> set[str]:
        return set(self._owner)

    def set_streams(self, streams: Iterable[str]) -> None:
        target = set(streams)
        to_remove = set(self._owner) - target
        to_add = sorted(target - set(self._owner))

        by_conn: dict[int, list[str]] = {}
        for stream in to_remove:
            conn = self._owner.pop(stream)
            by_conn.setdefault(conn.conn_id, []).append(stream)
        for conn in self._conns:
            if conn.conn_id in by_conn:
                conn.remove_streams(by_conn[conn.conn_id])

        i = 0
        for conn in self._conns:
            free = self.s.streams_per_connection - len(conn.desired)
            if free > 0 and i < len(to_add):
                chunk = to_add[i : i + free]
                conn.add_streams(chunk)
                for st in chunk:
                    self._owner[st] = conn
                i += len(chunk)
        while i < len(to_add):
            conn = StreamConnection(len(self._conns), self.s, self._get_session, self._handler,
                                    self.metrics, self._attempts, self._slog)
            chunk = to_add[i : i + self.s.streams_per_connection]
            conn.add_streams(chunk)
            for st in chunk:
                self._owner[st] = conn
            self._conns.append(conn)
            i += len(chunk)
            if self._running:
                self._start_conn(conn)
        self.metrics.set_gauge("ws.streams", len(self._owner))
        self.metrics.set_gauge("ws.connections", sum(1 for c in self._conns if c.desired))
        if to_add or to_remove:
            log.info("ws_streams_updated", added=len(to_add), removed=len(to_remove),
                     total=len(self._owner),
                     connections=sum(1 for c in self._conns if c.desired))

    def _start_conn(self, conn: StreamConnection) -> None:
        task = asyncio.create_task(conn.run(self._stop), name=f"ws-conn-{conn.conn_id}")
        task.add_done_callback(self._on_task_done)
        self._tasks[conn.conn_id] = task

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self.metrics.inc("ws.connection_task_crashes")
            log.error("ws_connection_task_crashed", task=task.get_name(), error=repr(exc),
                      exc_info=exc)

    async def start(self) -> None:
        if self._running:
            return
        self._stop.clear()
        self._running = True
        for conn in self._conns:
            self._start_conn(conn)

    async def stop(self, timeout_s: float = 10.0) -> None:
        self._stop.set()
        for conn in self._conns:
            await conn.close()
        tasks = list(self._tasks.values())
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=timeout_s)
            for t in pending:
                t.cancel()
            if pending:
                log.warning("ws_stop_forced", pending=len(pending))
                await asyncio.gather(*pending, return_exceptions=True)
        self._tasks.clear()
        self._running = False
        if self._owns_session and self._session is not None and not self._session.closed:
            await self._session.close()
        log.info("ws_stopped")

    def connected_count(self) -> int:
        return sum(1 for c in self._conns if c.state == "connected")

    def is_healthy(self) -> bool:
        now = time.time()
        for conn in self._conns:
            if not conn.desired:
                continue
            if conn.state != "connected" or conn.last_message_at is None:
                return False
            if now - conn.last_message_at > self.s.stale_timeout_s:
                return False
        return True

    def snapshot(self) -> list[dict[str, Any]]:
        return [c.snapshot() for c in self._conns if c.desired]
