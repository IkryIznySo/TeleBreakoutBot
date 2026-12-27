"""Exchange-layer exceptions. Each failure mode is a distinct type so callers and
the health monitor can react differently (retry, back off, raise a critical alert)."""

from __future__ import annotations


class ExchangeError(Exception):
    """Base class for exchange-layer failures."""


class InvalidDataError(ExchangeError):
    """Data from Binance failed parsing or validation."""


class TransientNetworkError(ExchangeError):
    """Network/timeout/5xx failure that persisted after all retries."""


class BinanceAPIError(ExchangeError):
    def __init__(self, status: int, code: int | None, message: str) -> None:
        self.status = status
        self.code = code
        self.message = message
        super().__init__(f"HTTP {status} (code={code}): {message}")


class RateLimitedError(BinanceAPIError):
    """HTTP 429: request weight exceeded. Back off for ``retry_after`` seconds."""

    def __init__(self, status: int, code: int | None, message: str, retry_after: float) -> None:
        super().__init__(status, code, message)
        self.retry_after = retry_after


class IPBannedError(RateLimitedError):
    """HTTP 418: IP auto-banned after repeated 429s. Critical: stop all REST calls."""


class GeoRestrictedError(BinanceAPIError):
    """HTTP 451/403: the server's location is not allowed to use this API."""
