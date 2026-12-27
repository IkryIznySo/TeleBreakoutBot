"""Application configuration.

All settings come from environment variables (prefix ``MIB_``) or a ``.env`` file.
No secret has a default value; nothing secret is hardcoded.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.utils.timeutils import INTERVAL_MS

# Binance documented limits for USD-M market streams (checked Dec 2026).
BINANCE_WS_MAX_STREAMS_PER_CONNECTION = 1024
BINANCE_WS_MAX_INCOMING_MSGS_PER_SEC = 10
BINANCE_WS_CONNECTION_LIFETIME_S = 24 * 3600


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MIB_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # --- Binance endpoints (public market data only) ---
    binance_rest_base_url: str = "https://fapi.binance.com"
    binance_ws_base_url: str = "wss://fstream.binance.com/market"

    # --- Market universe (decision D-001) ---
    quote_asset: str = "USDT"
    contract_types: list[str] = Field(default_factory=lambda: ["PERPETUAL"])
    underlying_types: list[str] = Field(default_factory=lambda: ["COIN", "INDEX"])
    min_quote_volume_24h: float = Field(default=0.0, ge=0.0)
    kline_intervals: list[str] = Field(default_factory=lambda: ["3m", "15m"])
    symbol_refresh_interval_s: float = Field(default=900.0, gt=0)

    # --- REST ---
    rest_weight_limit_per_minute: int = Field(default=2400, gt=0)
    rest_weight_safety_fraction: float = Field(default=0.5, gt=0.0, le=0.9)
    rest_timeout_s: float = Field(default=10.0, gt=0)
    rest_max_retries: int = Field(default=3, ge=0, le=10)

    # --- WebSocket ---
    ws_streams_per_connection: int = Field(default=200, gt=0)
    ws_url_stream_batch: int = Field(default=50, gt=0)
    ws_subscribe_batch_size: int = Field(default=50, gt=0)
    ws_max_outgoing_msgs_per_sec: float = Field(default=5.0, gt=0)
    ws_stale_timeout_s: float = Field(default=90.0, gt=0)
    ws_max_connection_age_s: float = Field(default=23 * 3600, gt=0)
    ws_reconnect_backoff_initial_s: float = Field(default=1.0, gt=0)
    ws_reconnect_backoff_max_s: float = Field(default=60.0, gt=0)
    ws_connect_timeout_s: float = Field(default=15.0, gt=0)

    # --- Telegram (Milestone 7) ---
    telegram_bot_token: SecretStr | None = None
    telegram_chat_id: str | None = None

    # --- Logging / display ---
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    log_dir: Path = Path("logs")
    log_json: bool = True
    display_timezone: str = "Asia/Jakarta"

    @field_validator("kline_intervals")
    @classmethod
    def _check_intervals(cls, value: list[str]) -> list[str]:
        unknown = [i for i in value if i not in INTERVAL_MS]
        if unknown:
            raise ValueError(f"unsupported kline intervals: {unknown}")
        if not value:
            raise ValueError("at least one kline interval is required")
        return value

    @field_validator("contract_types", "underlying_types")
    @classmethod
    def _non_empty_upper(cls, value: list[str]) -> list[str]:
        if not value:
            raise ValueError("must not be empty")
        return [v.upper() for v in value]

    @field_validator("telegram_bot_token", mode="before")
    @classmethod
    def _empty_token_is_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("telegram_chat_id", mode="before")
    @classmethod
    def _empty_chat_is_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("display_timezone")
    @classmethod
    def _check_tz(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except ZoneInfoNotFoundError as exc:
            raise ValueError(f"unknown timezone {value!r}") from exc
        return value

    @field_validator("binance_ws_base_url")
    @classmethod
    def _check_ws_url(cls, value: str) -> str:
        value = value.rstrip("/")
        if not value.startswith(("wss://", "ws://")):
            raise ValueError("binance_ws_base_url must be a ws:// or wss:// URL")
        return value

    @field_validator("binance_rest_base_url")
    @classmethod
    def _check_rest_url(cls, value: str) -> str:
        value = value.rstrip("/")
        if not value.startswith(("https://", "http://")):
            raise ValueError("binance_rest_base_url must be an http(s) URL")
        return value

    @model_validator(mode="after")
    def _check_ws_limits(self) -> Settings:
        if self.ws_streams_per_connection > BINANCE_WS_MAX_STREAMS_PER_CONNECTION:
            raise ValueError(
                f"ws_streams_per_connection must be <= {BINANCE_WS_MAX_STREAMS_PER_CONNECTION}"
            )
        # Keep a safety margin below Binance's 10 incoming msgs/s (pongs also count).
        if self.ws_max_outgoing_msgs_per_sec >= BINANCE_WS_MAX_INCOMING_MSGS_PER_SEC:
            raise ValueError(
                f"ws_max_outgoing_msgs_per_sec must be < {BINANCE_WS_MAX_INCOMING_MSGS_PER_SEC}"
            )
        if self.ws_max_connection_age_s >= BINANCE_WS_CONNECTION_LIFETIME_S:
            raise ValueError("ws_max_connection_age_s must be below Binance's 24h lifetime")
        if self.ws_reconnect_backoff_max_s < self.ws_reconnect_backoff_initial_s:
            raise ValueError("ws_reconnect_backoff_max_s must be >= initial backoff")
        return self


def load_settings(**overrides: object) -> Settings:
    """Load settings from the environment / .env, with optional explicit overrides."""
    return Settings(**overrides)  # type: ignore[arg-type]
