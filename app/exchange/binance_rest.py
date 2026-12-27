"""Async Binance USD-M Futures REST client (public market-data endpoints only).

There are deliberately no signed/trading endpoints in this client: the product must
never place orders (PRD §1.3, §21 rule 14).
"""

from __future__ import annotations

import asyncio
import random
from typing import Any

import aiohttp
import orjson

from app.exchange.errors import (
    BinanceAPIError,
    GeoRestrictedError,
    InvalidDataError,
    IPBannedError,
    RateLimitedError,
    TransientNetworkError,
)
from app.exchange.models import Candle
from app.exchange.rate_limiter import SleepFn, WeightRateLimiter
from app.monitoring.metrics import MetricsRegistry
from app.utils.logger import get_logger
from app.utils.timeutils import interval_to_ms, now_ms
from app.utils.validators import CandleValidationError, validate_candle

log = get_logger(__name__)

KLINES_MAX_LIMIT = 1500
WEIGHT_HEADER = "X-MBX-USED-WEIGHT-1M"


def kline_weight(limit: int) -> int:
    """Request weight of GET /fapi/v1/klines for a given LIMIT (Binance docs, Dec 2026)."""
    if limit < 1 or limit > KLINES_MAX_LIMIT:
        raise ValueError(f"klines limit must be within 1..{KLINES_MAX_LIMIT}")
    if limit < 100:
        return 1
    if limit < 500:
        return 2
    if limit <= 1000:
        return 5
    return 10


def _retry_after(headers: Any, default: float) -> float:
    raw = headers.get("Retry-After") if headers is not None else None
    try:
        return max(float(str(raw)), 1.0) if raw is not None else default
    except (TypeError, ValueError):
        return default


class BinanceRestClient:
    def __init__(
        self,
        base_url: str,
        rate_limiter: WeightRateLimiter,
        metrics: MetricsRegistry,
        session: aiohttp.ClientSession | None = None,
        timeout_s: float = 10.0,
        max_retries: int = 3,
        backoff_base_s: float = 0.5,
        backoff_max_s: float = 15.0,
        sleep: SleepFn = asyncio.sleep,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.limiter = rate_limiter
        self.metrics = metrics
        self._session = session
        self._owns_session = session is None
        self._timeout = aiohttp.ClientTimeout(total=timeout_s)
        self.max_retries = max_retries
        self._backoff_base = backoff_base_s
        self._backoff_max = backoff_max_s
        self._sleep = sleep
        self.clock_offset_ms = 0  # server_time - local_time

    async def __aenter__(self) -> BinanceRestClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                headers={"User-Agent": "market-intelligence-bot/0.1"}
            )
            self._owns_session = True
        return self._session

    async def close(self) -> None:
        if self._owns_session and self._session is not None and not self._session.closed:
            await self._session.close()

    def server_now_ms(self) -> int:
        return now_ms() + self.clock_offset_ms

    def _backoff(self, attempt: int) -> float:
        base: float = min(self._backoff_base * (2.0**attempt), self._backoff_max)
        return base * (0.5 + random.random() / 2)

    async def _get(self, path: str, params: dict[str, Any] | None, weight: int) -> Any:
        url = f"{self.base_url}{path}"
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            await self.limiter.acquire(weight)
            self.metrics.inc("rest.requests")
            try:
                async with self._get_session().get(
                    url, params=params, timeout=self._timeout
                ) as resp:
                    used = resp.headers.get(WEIGHT_HEADER)
                    if used is not None:
                        try:
                            used_int = int(used)
                        except ValueError:
                            log.warning("rest_bad_weight_header", value=used)
                        else:
                            self.limiter.sync_used_weight(used_int)
                            self.metrics.set_gauge("rest.used_weight_1m", used_int)
                    body = await resp.read()
                    status = resp.status
                    headers = resp.headers
            except (aiohttp.ClientError, TimeoutError) as exc:
                last_exc = exc
                self.metrics.inc("rest.network_errors")
                log.warning("rest_network_error", path=path, attempt=attempt,
                            error=repr(exc))
                if attempt < self.max_retries:
                    self.metrics.inc("rest.retries")
                    await self._sleep(self._backoff(attempt))
                    continue
                self.metrics.inc("rest.failures")
                raise TransientNetworkError(f"GET {path} failed: {exc!r}") from exc

            if status == 200:
                try:
                    data = orjson.loads(body)
                except orjson.JSONDecodeError as exc:
                    self.metrics.inc("data.invalid")
                    raise InvalidDataError(f"GET {path}: response is not valid JSON") from exc
                self.metrics.mark("rest.last_success")
                return data

            code, msg = self._parse_error(body)
            self.metrics.inc(f"rest.http_{status}")
            if status == 418:
                retry = _retry_after(headers, 120.0)
                self.limiter.block_for(retry, "ip_banned_418")
                self.metrics.inc("rest.failures")
                log.error("rest_ip_banned", path=path, retry_after_s=retry, code=code, msg=msg)
                raise IPBannedError(status, code, msg, retry)
            if status == 429:
                retry = _retry_after(headers, 60.0)
                self.limiter.block_for(retry, "rate_limited_429")
                log.error("rest_rate_limited", path=path, retry_after_s=retry, attempt=attempt)
                if attempt < self.max_retries:
                    self.metrics.inc("rest.retries")
                    continue  # acquire() waits out the block
                self.metrics.inc("rest.failures")
                raise RateLimitedError(status, code, msg, retry)
            if status in (403, 451):
                self.metrics.inc("rest.failures")
                log.error("rest_geo_restricted", path=path, status=status, msg=msg)
                raise GeoRestrictedError(status, code, msg)
            if status >= 500:
                last_exc = BinanceAPIError(status, code, msg)
                log.warning("rest_server_error", path=path, status=status, attempt=attempt)
                if attempt < self.max_retries:
                    self.metrics.inc("rest.retries")
                    await self._sleep(self._backoff(attempt))
                    continue
                self.metrics.inc("rest.failures")
                raise TransientNetworkError(f"GET {path}: HTTP {status}") from last_exc
            # Other 4xx: our request is wrong; retrying will not help.
            self.metrics.inc("rest.failures")
            log.error("rest_client_error", path=path, status=status, code=code, msg=msg)
            raise BinanceAPIError(status, code, msg)

        raise TransientNetworkError(f"GET {path} exhausted retries") from last_exc

    @staticmethod
    def _parse_error(body: bytes) -> tuple[int | None, str]:
        try:
            data = orjson.loads(body)
        except orjson.JSONDecodeError:
            return None, body[:200].decode("utf-8", errors="replace")
        if isinstance(data, dict):
            code = data.get("code")
            return (code if isinstance(code, int) else None), str(data.get("msg", ""))
        return None, str(data)[:200]

    # ---- endpoints -------------------------------------------------------------------------

    async def ping(self) -> None:
        await self._get("/fapi/v1/ping", None, weight=1)

    async def server_time(self) -> int:
        data = await self._get("/fapi/v1/time", None, weight=1)
        try:
            return int(data["serverTime"])
        except (KeyError, TypeError, ValueError) as exc:
            raise InvalidDataError(f"unexpected /time response: {data!r}") from exc

    async def sync_time(self) -> int:
        """Measure server-local clock offset (ms). Returns the offset."""
        before = now_ms()
        server = await self.server_time()
        after = now_ms()
        self.clock_offset_ms = server - (before + after) // 2
        self.metrics.set_gauge("clock.offset_ms", self.clock_offset_ms)
        if abs(self.clock_offset_ms) > 1000:
            log.warning("clock_skew_high", offset_ms=self.clock_offset_ms)
        return self.clock_offset_ms

    async def exchange_info(self) -> dict[str, Any]:
        data = await self._get("/fapi/v1/exchangeInfo", None, weight=1)
        if not isinstance(data, dict) or not isinstance(data.get("symbols"), list):
            raise InvalidDataError("exchangeInfo response has no symbols list")
        return data

    async def ticker_24hr_all(self) -> list[dict[str, Any]]:
        """All-symbol 24h statistics (weight 40). Only used when a liquidity filter is set."""
        data = await self._get("/fapi/v1/ticker/24hr", None, weight=40)
        if not isinstance(data, list):
            raise InvalidDataError("ticker/24hr response is not a list")
        return data

    async def klines(
        self,
        symbol: str,
        interval: str,
        limit: int = 500,
        start_time: int | None = None,
        end_time: int | None = None,
    ) -> list[Candle]:
        """Fetch klines; invalid rows are counted, logged and dropped (never silently)."""
        interval_to_ms(interval)  # validates interval
        params: dict[str, Any] = {"symbol": symbol, "interval": interval, "limit": limit}
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        rows = await self._get("/fapi/v1/klines", params, weight=kline_weight(limit))
        if not isinstance(rows, list):
            raise InvalidDataError(f"klines response is not a list for {symbol}")
        now = self.server_now_ms()
        candles: list[Candle] = []
        for row in rows:
            try:
                candles.append(validate_candle(Candle.from_rest_row(symbol, interval, row, now)))
            except (InvalidDataError, CandleValidationError) as exc:
                self.metrics.inc("data.invalid")
                log.warning("rest_invalid_kline", symbol=symbol, interval=interval,
                            error=str(exc))
        return candles

    async def klines_range(
        self, symbol: str, interval: str, start_ms: int, end_ms: int, page_limit: int = 1000
    ) -> list[Candle]:
        """Fetch all candles with open_time in [start_ms, end_ms], paginating forward."""
        step = interval_to_ms(interval)
        out: list[Candle] = []
        cursor = start_ms
        while cursor <= end_ms:
            page = await self.klines(symbol, interval, limit=page_limit,
                                     start_time=cursor, end_time=end_ms)
            if not page:
                break
            out.extend(c for c in page if c.open_time <= end_ms)
            next_cursor = page[-1].open_time + step
            if next_cursor <= cursor:
                raise InvalidDataError(f"klines pagination did not advance for {symbol}")
            cursor = next_cursor
            if len(page) < page_limit:
                break
        return out
