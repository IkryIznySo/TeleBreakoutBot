"""Market-universe management (PRD §2.2-2.3, decision D-001).

The universe is rebuilt from exchangeInfo, never from a static watchlist. Symbols are
kept only if they are USDT-quoted, a whitelisted contract type (PERPETUAL; TradFi
perpetuals use a different contract type and are excluded), a whitelisted underlying
type, TRADING, and (optionally) above a 24h quote-volume threshold. Every exclusion is
counted by reason so nothing disappears without a trace.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from typing import Any

from app.exchange.binance_rest import BinanceRestClient
from app.exchange.errors import ExchangeError, InvalidDataError
from app.exchange.models import SymbolInfo
from app.monitoring.metrics import MetricsRegistry
from app.utils.logger import get_logger

log = get_logger(__name__)


@dataclass(frozen=True)
class UniverseFilter:
    quote_asset: str = "USDT"
    contract_types: frozenset[str] = frozenset({"PERPETUAL"})
    underlying_types: frozenset[str] = frozenset({"COIN", "INDEX"})
    statuses: frozenset[str] = frozenset({"TRADING"})
    min_quote_volume_24h: float = 0.0


@dataclass
class ExclusionReport:
    reasons: Counter[str] = field(default_factory=Counter)
    examples: dict[str, list[str]] = field(default_factory=dict)

    def add(self, reason: str, symbol: str) -> None:
        self.reasons[reason] += 1
        bucket = self.examples.setdefault(reason, [])
        if len(bucket) < 10:
            bucket.append(symbol)

    @property
    def total(self) -> int:
        return sum(self.reasons.values())


@dataclass(frozen=True)
class UniverseDiff:
    added: frozenset[str]
    removed: frozenset[str]
    total: int

    @property
    def changed(self) -> bool:
        return bool(self.added or self.removed)


def evaluate_universe(
    exchange_info: dict[str, Any],
    flt: UniverseFilter,
    quote_volumes: dict[str, float] | None = None,
) -> tuple[dict[str, SymbolInfo], ExclusionReport]:
    """Pure function: exchangeInfo -> eligible symbols + exclusion report."""
    raw_symbols = exchange_info.get("symbols")
    if not isinstance(raw_symbols, list):
        raise InvalidDataError("exchangeInfo has no symbols list")
    report = ExclusionReport()
    eligible: dict[str, SymbolInfo] = {}
    for raw in raw_symbols:
        name = str(raw.get("symbol", "?")) if isinstance(raw, dict) else "?"
        try:
            info = SymbolInfo.from_exchange_info(raw)
        except (InvalidDataError, AttributeError) as exc:
            log.warning("symbol_malformed", symbol=name, error=str(exc))
            report.add("malformed", name)
            continue
        if info.quote_asset != flt.quote_asset:
            report.add(f"quote_asset:{info.quote_asset or '-'}", info.symbol)
        elif info.contract_type not in flt.contract_types:
            report.add(f"contract_type:{info.contract_type or '-'}", info.symbol)
        elif info.underlying_type not in flt.underlying_types:
            report.add(f"underlying_type:{info.underlying_type or '-'}", info.symbol)
        elif info.status not in flt.statuses:
            report.add(f"status:{info.status or '-'}", info.symbol)
        elif flt.min_quote_volume_24h > 0 and (
            quote_volumes is None
            or quote_volumes.get(info.symbol, 0.0) < flt.min_quote_volume_24h
        ):
            report.add("below_min_quote_volume_24h", info.symbol)
        else:
            eligible[info.symbol] = info
    return eligible, report


def build_kline_streams(symbols: Iterable[str], intervals: Iterable[str]) -> list[str]:
    ivs = list(intervals)
    return [f"{s.lower()}@kline_{i}" for s in sorted(symbols) for i in ivs]


UniverseCallback = Callable[[UniverseDiff], Awaitable[None]]


class SymbolManager:
    def __init__(
        self,
        rest: BinanceRestClient,
        universe_filter: UniverseFilter,
        metrics: MetricsRegistry,
        on_change: UniverseCallback | None = None,
    ) -> None:
        self.rest = rest
        self.filter = universe_filter
        self.metrics = metrics
        self.on_change = on_change
        self._symbols: dict[str, SymbolInfo] = {}
        self.last_report: ExclusionReport | None = None

    @property
    def symbols(self) -> list[str]:
        return sorted(self._symbols)

    def info(self, symbol: str) -> SymbolInfo | None:
        return self._symbols.get(symbol)

    async def _quote_volumes(self) -> dict[str, float] | None:
        if self.filter.min_quote_volume_24h <= 0:
            return None
        rows = await self.rest.ticker_24hr_all()
        out: dict[str, float] = {}
        for row in rows:
            try:
                out[str(row["symbol"])] = float(row["quoteVolume"])
            except (KeyError, TypeError, ValueError):
                self.metrics.inc("data.invalid")
                log.warning("ticker_24hr_bad_row", row=str(row)[:200])
        return out

    async def refresh(self) -> UniverseDiff:
        info = await self.rest.exchange_info()
        volumes = await self._quote_volumes()
        eligible, report = evaluate_universe(info, self.filter, volumes)
        if not eligible:
            # Never wipe a working universe because of one empty/garbled response.
            self.metrics.inc("symbols.refresh_failures")
            raise InvalidDataError(
                f"universe evaluation produced 0 symbols (excluded={dict(report.reasons)})"
            )
        old = set(self._symbols)
        new = set(eligible)
        diff = UniverseDiff(frozenset(new - old), frozenset(old - new), len(new))
        if old and len(diff.removed) > len(old) * 0.5:
            log.warning("symbols_mass_removal", removed=len(diff.removed), before=len(old))
        self._symbols = eligible
        self.last_report = report
        self.metrics.set_gauge("symbols.active", len(new))
        self.metrics.set_gauge("symbols.excluded", report.total)
        self.metrics.mark("symbols.last_refresh")
        log.info(
            "symbols_refreshed",
            active=len(new),
            added=sorted(diff.added)[:20],
            added_count=len(diff.added),
            removed=sorted(diff.removed)[:20],
            removed_count=len(diff.removed),
            excluded=dict(report.reasons),
        )
        if diff.changed and self.on_change is not None:
            await self.on_change(diff)
        return diff

    async def run_periodic(self, interval_s: float, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval_s)
                return
            except TimeoutError:
                pass
            try:
                await self.refresh()
            except ExchangeError as exc:
                self.metrics.inc("symbols.refresh_failures")
                log.error("symbols_refresh_failed", error=str(exc), exc_info=True)
