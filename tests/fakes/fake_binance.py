"""In-process fake of the Binance USD-M REST API and routed /market WebSocket.

Lets tests exercise real HTTP/WebSocket code paths (retries, reconnects, subscribes)
without network access and with full control over failures.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from aiohttp import WSMsgType, web
from aiohttp.test_utils import TestServer

from app.utils.timeutils import interval_to_ms

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures"


def load_exchange_info() -> dict[str, Any]:
    return json.loads((FIXTURES / "exchange_info.json").read_text())


def kline_row(open_time: int, interval: str, base: float = 100.0) -> list[Any]:
    step = interval_to_ms(interval)
    return [
        open_time, f"{base:.2f}", f"{base + 2:.2f}", f"{base - 1:.2f}", f"{base + 1:.2f}",
        "10.5", open_time + step - 1, "1050.0", 42, "5.0", "500.0", "0",
    ]


def kline_event(
    symbol: str, interval: str, open_time: int, closed: bool = True, **overrides: Any
) -> dict[str, Any]:
    step = interval_to_ms(interval)
    k: dict[str, Any] = {
        "t": open_time, "T": open_time + step - 1, "s": symbol, "i": interval,
        "f": 1, "L": 2, "o": "100.0", "c": "101.0", "h": "102.0", "l": "99.0",
        "v": "10.5", "n": 42, "x": closed, "q": "1050.0", "V": "5.0", "Q": "500.0", "B": "0",
    }
    k.update(overrides)
    return {"e": "kline", "E": int(time.time() * 1000), "s": symbol, "k": k}


@dataclass
class WsClient:
    ws: web.WebSocketResponse
    path: str
    streams: set[str] = field(default_factory=set)


class FakeBinance:
    def __init__(self) -> None:
        self.app = web.Application()
        self.app.router.add_get("/fapi/v1/{name:.*}", self._rest)
        self.app.router.add_get("/market/stream", self._ws)
        self.server: TestServer | None = None
        self.scripted: dict[str, deque[tuple[int, Any, dict[str, str]]]] = defaultdict(deque)
        self.requests: list[tuple[str, dict[str, str]]] = []
        self.exchange_info = load_exchange_info()
        self.server_time_offset_ms = 0
        self.used_weight = 7
        self.clients: list[WsClient] = []
        self.ws_connects = 0
        self.ws_refuse_remaining = 0
        self.ws_messages: list[tuple[float, dict[str, Any]]] = []
        self.ws_command_error_for: set[str] = set()
        self.silent = False  # when True, never push data (stale-connection tests)

    # ---- lifecycle ------------------------------------------------------------------------

    async def start(self) -> None:
        self.server = TestServer(self.app)
        await self.server.start_server()

    async def close(self) -> None:
        for c in list(self.clients):
            await c.ws.close()
        if self.server is not None:
            await self.server.close()

    @property
    def rest_url(self) -> str:
        assert self.server is not None
        return str(self.server.make_url("")).rstrip("/")

    @property
    def ws_url(self) -> str:
        assert self.server is not None
        return f"ws://{self.server.host}:{self.server.port}/market"

    # ---- REST -----------------------------------------------------------------------------

    def script(self, name: str, status: int, body: Any, headers: dict[str, str] | None = None,
               times: int = 1) -> None:
        for _ in range(times):
            self.scripted[name].append((status, body, headers or {}))

    async def _rest(self, request: web.Request) -> web.StreamResponse:
        name = request.match_info["name"]
        self.requests.append((name, dict(request.query)))
        headers = {"X-MBX-USED-WEIGHT-1M": str(self.used_weight)}
        if self.scripted[name]:
            status, body, extra = self.scripted[name].popleft()
            headers.update(extra)
            if isinstance(body, (bytes, str)):
                return web.Response(status=status, body=body, headers=headers)
            return web.json_response(body, status=status, headers=headers)
        if name == "ping":
            return web.json_response({}, headers=headers)
        if name == "time":
            return web.json_response(
                {"serverTime": int(time.time() * 1000) + self.server_time_offset_ms},
                headers=headers,
            )
        if name == "exchangeInfo":
            return web.json_response(self.exchange_info, headers=headers)
        if name == "klines":
            return web.json_response(self._klines(request.query), headers=headers)
        if name == "ticker/24hr":
            rows = [{"symbol": s["symbol"], "quoteVolume": "1000000"}
                    for s in self.exchange_info["symbols"] if "symbol" in s]
            return web.json_response(rows, headers=headers)
        return web.json_response({"code": -1121, "msg": "Invalid symbol."}, status=400)

    @staticmethod
    def _klines(q: Any) -> list[list[Any]]:
        interval = q["interval"]
        step = interval_to_ms(interval)
        limit = int(q.get("limit", 500))
        end = int(q["endTime"]) if "endTime" in q else (int(time.time() * 1000) // step) * step
        start = int(q["startTime"]) if "startTime" in q else end - (limit - 1) * step
        start -= start % step
        rows = []
        t = start
        while t <= end and len(rows) < limit:
            rows.append(kline_row(t, interval))
            t += step
        return rows

    # ---- WebSocket ------------------------------------------------------------------------

    async def _ws(self, request: web.Request) -> web.StreamResponse:
        if self.ws_refuse_remaining > 0:
            self.ws_refuse_remaining -= 1
            return web.Response(status=503, text="unavailable")
        ws = web.WebSocketResponse(autoping=True)
        await ws.prepare(request)
        self.ws_connects += 1
        client = WsClient(ws=ws, path=request.path)
        raw = request.query.get("streams", "")
        client.streams.update(s for s in raw.split("/") if s)
        self.clients.append(client)
        try:
            async for msg in ws:
                if msg.type != WSMsgType.TEXT:
                    continue
                data = json.loads(msg.data)
                self.ws_messages.append((time.monotonic(), data))
                method, params, mid = data.get("method"), data.get("params", []), data.get("id")
                if method == "SUBSCRIBE":
                    bad = [p for p in params if p in self.ws_command_error_for]
                    if bad:
                        await ws.send_str(json.dumps(
                            {"error": {"code": 2, "msg": "Invalid request"}, "id": mid}))
                        continue
                    client.streams.update(params)
                elif method == "UNSUBSCRIBE":
                    client.streams.difference_update(params)
                await ws.send_str(json.dumps({"result": None, "id": mid}))
        finally:
            if client in self.clients:
                self.clients.remove(client)
        return ws

    def subscribed_streams(self) -> set[str]:
        out: set[str] = set()
        for c in self.clients:
            out |= c.streams
        return out

    async def wait_for(self, predicate: Any, within_s: float = 5.0) -> None:
        deadline = time.monotonic() + within_s
        while time.monotonic() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.02)
        raise AssertionError("condition not met within timeout")

    async def push(self, stream: str, payload: dict[str, Any] | str) -> int:
        """Send a combined-stream message to every client subscribed to ``stream``."""
        if self.silent:
            return 0
        text = payload if isinstance(payload, str) else json.dumps(
            {"stream": stream, "data": payload})
        sent = 0
        for c in list(self.clients):
            if stream in c.streams and not c.ws.closed:
                await c.ws.send_str(text)
                sent += 1
        return sent

    async def push_kline(self, symbol: str, interval: str, open_time: int, closed: bool = True,
                         **overrides: Any) -> int:
        stream = f"{symbol.lower()}@kline_{interval}"
        return await self.push(stream, kline_event(symbol, interval, open_time, closed,
                                                   **overrides))

    async def drop_all_ws(self) -> None:
        for c in list(self.clients):
            await c.ws.close()
