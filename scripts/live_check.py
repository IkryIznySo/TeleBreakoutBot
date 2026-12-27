"""Milestone 1 live verification against the real Binance API.

Run on the target server (it needs network access to Binance):

    python -m scripts.live_check --minutes 16

It checks REST reachability and clock skew, evaluates the real universe (and shows
what was excluded and why), fetches sample klines, then streams kline_3m + kline_15m
for the WHOLE universe and measures per-boundary coverage, latency, message rate,
reconnects, invalid data, CPU and memory. A JSON report is written to
data/live_check_report.json. Exit code 0 = PASS, 1 = FAIL.

Public market data only: no API key, no orders.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import orjson
import psutil

from app.config import load_settings
from app.exchange.binance_rest import BinanceRestClient, kline_weight
from app.exchange.binance_ws import WebSocketManager
from app.exchange.errors import ExchangeError
from app.exchange.models import Candle
from app.exchange.rate_limiter import WeightRateLimiter
from app.exchange.symbol_manager import build_kline_streams, evaluate_universe
from app.main import universe_filter_from, ws_settings_from
from app.monitoring.metrics import MetricsRegistry
from app.utils.logger import configure_logging
from app.utils.timeutils import format_display, interval_to_ms, now_ms


def line(title: str) -> None:
    print(f"\n=== {title} " + "=" * max(0, 60 - len(title)))


async def run(minutes: float) -> int:
    settings = load_settings()
    configure_logging("WARNING", settings.log_dir, json=True)
    metrics = MetricsRegistry()
    limiter = WeightRateLimiter(settings.rest_weight_limit_per_minute,
                                settings.rest_weight_safety_fraction)
    rest = BinanceRestClient(settings.binance_rest_base_url, limiter, metrics)
    report: dict[str, Any] = {"started_utc_ms": now_ms(), "checks": {}}
    failures: list[str] = []
    warnings: list[str] = []
    proc = psutil.Process()
    proc.cpu_percent(None)

    try:
        # ---- 1. REST connectivity & clock --------------------------------------------------
        line("1. REST connectivity")
        t = time.perf_counter()
        await rest.ping()
        ping_ms = (time.perf_counter() - t) * 1000
        offset = await rest.sync_time()
        print(f"ping: {ping_ms:.0f} ms | clock offset (server-local): {offset} ms")
        if abs(offset) > 1000:
            warnings.append(f"clock offset {offset} ms; enable NTP (timedatectl set-ntp true)")
        report["checks"]["rest"] = {"ping_ms": round(ping_ms), "clock_offset_ms": offset}

        # ---- 2. Universe ---------------------------------------------------------------------
        line("2. Market universe")
        info = await rest.exchange_info()
        flt = universe_filter_from(settings)
        eligible, excl = evaluate_universe(info, flt)
        symbols = sorted(eligible)
        print(f"exchangeInfo symbols: {len(info['symbols'])} | eligible: {len(symbols)}")
        print("excluded by reason:")
        for reason, count in excl.reasons.most_common():
            print(f"  {reason:<40} {count:>4}  e.g. {', '.join(excl.examples[reason][:5])}")
        underlying: defaultdict[str, int] = defaultdict(int)
        for s in eligible.values():
            underlying[s.underlying_type] += 1
        print(f"eligible by underlyingType: {dict(underlying)}")
        report["checks"]["universe"] = {
            "eligible": len(symbols),
            "eligible_by_underlying": dict(underlying),
            "excluded": dict(excl.reasons),
            "excluded_examples": excl.examples,
        }
        if not symbols:
            failures.append("universe is empty")
            return finish(report, failures, warnings)
        tradfi_in = [s.symbol for s in eligible.values() if "TRADIFI" in s.contract_type]
        if tradfi_in:
            failures.append(f"TradFi contracts leaked into universe: {tradfi_in[:5]}")

        # ---- 3. Sample klines ----------------------------------------------------------------
        line("3. Sample klines (REST)")
        sample = [s for s in ("BTCUSDT", "ETHUSDT") if s in eligible] or symbols[:2]
        for sym in sample:
            for iv in settings.kline_intervals:
                candles = await rest.klines(sym, iv, limit=20)
                closed = [c for c in candles if c.is_closed]
                last = closed[-1] if closed else None
                print(f"{sym} {iv}: {len(candles)} rows, {len(closed)} closed, last closed "
                      f"open={format_display(last.open_time) if last else '-'} "
                      f"vol={last.volume if last else '-'}")
                if len(candles) < 19:
                    failures.append(f"{sym} {iv}: only {len(candles)} klines returned")
        snap = limiter.snapshot()
        boot_weight = len(symbols) * (kline_weight(100) + kline_weight(500))
        print(f"rate limiter: {snap}")
        print(f"estimated bootstrap cost (100x3m + 500x15m per symbol): {boot_weight} weight "
              f"(~{boot_weight / limiter.budget:.1f} min at budget {limiter.budget}/min)")
        report["checks"]["rest_klines"] = {"rate_limiter": snap, "bootstrap_weight": boot_weight}

        # ---- 4. Full-universe WebSocket ------------------------------------------------------
        line(f"4. WebSocket: {len(symbols)} symbols x {settings.kline_intervals}, "
             f"{minutes:g} min")
        received: dict[tuple[str, int], set[str]] = defaultdict(set)
        lags: list[int] = []

        async def on_closed(c: Candle) -> None:
            received[(c.interval, c.open_time)].add(c.symbol)
            lags.append(now_ms() - c.close_time)

        ws = WebSocketManager(ws_settings_from(settings), on_closed, metrics)
        streams = build_kline_streams(symbols, settings.kline_intervals)
        ws.set_streams(streams)
        start = now_ms()
        await ws.start()
        n_conns = len(ws.snapshot())
        deadline = time.monotonic() + 60
        while ws.connected_count() < n_conns and time.monotonic() < deadline:  # noqa: ASYNC110
            await asyncio.sleep(0.5)
        ready = now_ms()
        print(f"streams: {len(streams)} on {n_conns} connections; all connected after "
              f"{(ready - start) / 1000:.1f}s" if ws.connected_count() == n_conns
              else f"only {ws.connected_count()}/{n_conns} connections after 60s")
        if ws.connected_count() < n_conns:
            failures.append("not all WebSocket connections came up within 60s")

        end_at = time.monotonic() + minutes * 60
        cpu_samples: list[float] = []
        while time.monotonic() < end_at:
            await asyncio.sleep(min(30.0, max(end_at - time.monotonic(), 0.1)))
            cpu_samples.append(proc.cpu_percent(None))
            mps = metrics.window_sum("ws.kline_messages", 60) / 60
            print(f"  t+{(now_ms() - ready) / 60000:5.1f}m | connected "
                  f"{ws.connected_count()}/{n_conns} | ~{mps:.0f} kline msgs/s | closed 3m "
                  f"{metrics.total('ws.closed_candles.3m'):.0f} 15m "
                  f"{metrics.total('ws.closed_candles.15m'):.0f} | reconnects "
                  f"{metrics.total('ws.reconnects'):.0f} | cpu {cpu_samples[-1]:.0f}%")
        end = now_ms()
        conn_snapshot = ws.snapshot()
        await ws.stop()

        coverage = compute_coverage(received, set(symbols), settings.kline_intervals,
                                    ready, end)
        line("Coverage per closed-candle boundary")
        for row in coverage:
            print(f"  {row['interval']:>4} {row['open']}: {row['received']}/{row['expected']} "
                  f"({row['pct']}%)" + (f" missing e.g. {row['missing_examples'][:5]}"
                                        if row["missing_examples"] else ""))
        if not any(r["interval"] == "3m" for r in coverage):
            failures.append("run too short: no complete 3m boundary observed")
        low = [r for r in coverage if r["pct"] < 99.0]
        if low:
            warnings.append(f"{len(low)} boundaries below 99% coverage (REST gap-fill in M2 "
                            "will cover these; check missing symbols)")
        if not any(r["interval"] == "15m" for r in coverage):
            warnings.append("no complete 15m boundary observed (use --minutes 16 or more)")

        lags.sort()
        def pct(p: float) -> int | None:
            return lags[min(len(lags) - 1, int(p * len(lags)))] if lags else None
        rss_mb = proc.memory_info().rss / 1e6
        cpu_avg = sum(cpu_samples) / len(cpu_samples) if cpu_samples else 0.0
        ws_stats = {
            "connections": conn_snapshot,
            "kline_messages_total": metrics.total("ws.kline_messages"),
            "avg_kline_msgs_per_s": round(metrics.total("ws.kline_messages")
                                          / max((end - ready) / 1000, 1), 1),
            "closed_3m": metrics.total("ws.closed_candles.3m"),
            "closed_15m": metrics.total("ws.closed_candles.15m"),
            "reconnects": metrics.total("ws.reconnects"),
            "invalid_messages": metrics.total("ws.invalid_messages"),
            "invalid_candles": metrics.total("data.invalid"),
            "subscribe_errors": metrics.total("ws.subscribe_errors"),
            "close_lag_ms_p50": pct(0.5), "close_lag_ms_p95": pct(0.95),
            "close_lag_ms_max": lags[-1] if lags else None,
            "cpu_avg_pct": round(cpu_avg, 1), "cpu_max_pct": max(cpu_samples, default=0.0),
            "rss_mb": round(rss_mb, 1),
        }
        report["checks"]["websocket"] = ws_stats
        report["checks"]["coverage"] = coverage
        line("WebSocket summary")
        for k, v in ws_stats.items():
            if k != "connections":
                print(f"  {k}: {v}")
        if ws_stats["subscribe_errors"]:
            failures.append("Binance rejected some SUBSCRIBE requests")
        if ws_stats["invalid_messages"] or ws_stats["invalid_candles"]:
            warnings.append("invalid data received; see logs/app.log")
        if cpu_avg > 50:
            warnings.append(f"average CPU {cpu_avg:.0f}% is high for 2 vCPU")
    except ExchangeError as exc:
        failures.append(f"{type(exc).__name__}: {exc}")
    finally:
        await rest.close()
    return finish(report, failures, warnings)


def compute_coverage(
    received: dict[tuple[str, int], set[str]],
    universe: set[str],
    intervals: list[str],
    ready_ms: int,
    end_ms: int,
    settle_ms: int = 5_000,
    grace_ms: int = 15_000,
) -> list[dict[str, Any]]:
    """Coverage for every candle that closed after the feed was ready (+settle) and early
    enough before the end of the run (+grace) for its closed event to have arrived."""
    rows: list[dict[str, Any]] = []
    for iv in intervals:
        step = interval_to_ms(iv)
        t_open = (ready_ms // step) * step
        while t_open + step + grace_ms <= end_ms:
            if t_open + step >= ready_ms + settle_ms:
                got = received.get((iv, t_open), set())
                missing = sorted(universe - got)
                rows.append({
                    "interval": iv, "open_ms": t_open, "open": format_display(t_open),
                    "received": len(got & universe), "expected": len(universe),
                    "pct": round(100 * len(got & universe) / len(universe), 2),
                    "missing_examples": missing[:15],
                })
            t_open += step
    return rows


def finish(report: dict[str, Any], failures: list[str], warnings: list[str]) -> int:
    report["failures"] = failures
    report["warnings"] = warnings
    report["verdict"] = "FAIL" if failures else "PASS"
    out = Path("data/live_check_report.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(orjson.dumps(report, option=orjson.OPT_INDENT_2))
    line(f"VERDICT: {report['verdict']}")
    for f in failures:
        print(f"  FAIL: {f}")
    for w in warnings:
        print(f"  WARN: {w}")
    print(f"report written to {out}")
    return 1 if failures else 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--minutes", type=float, default=16.0,
                        help="WebSocket observation time (>=16 to see a 15m close)")
    args = parser.parse_args()
    try:
        code = asyncio.run(run(args.minutes))
    except KeyboardInterrupt:
        print("interrupted by user; no verdict")
        code = 2
    sys.exit(code)


if __name__ == "__main__":
    main()
