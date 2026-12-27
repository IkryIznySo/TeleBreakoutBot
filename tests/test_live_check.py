"""Tests for the live-check script (coverage math + smoke run against the fake)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts.live_check import compute_coverage, run
from tests.fakes.fake_binance import FakeBinance

STEP3 = 180_000
T0 = 1_765_929_600_000


def test_coverage_counts_only_fully_observed_boundaries() -> None:
    universe = {"A", "B", "C", "D"}
    ready = T0 + 10_000  # feed ready 10s into the first 3m candle
    end = T0 + 3 * STEP3 + 20_000
    received = {
        ("3m", T0): {"A", "B", "C", "D"},  # closes at T0+180s >= ready+5s -> counted
        ("3m", T0 + STEP3): {"A", "B", "C"},  # 75%
        ("3m", T0 + 2 * STEP3): {"A", "B", "C", "D", "X"},  # X not in universe: ignored
    }
    rows = compute_coverage(received, universe, ["3m", "15m"], ready, end)
    assert [(r["open_ms"], r["pct"]) for r in rows] == [
        (T0, 100.0), (T0 + STEP3, 75.0), (T0 + 2 * STEP3, 100.0)]
    assert rows[1]["missing_examples"] == ["D"]
    # The 4th 3m candle closes at T0+720s, too close to `end` -> not judged. No 15m closed.
    assert all(r["interval"] == "3m" for r in rows)


def test_coverage_skips_candle_closing_right_after_ready() -> None:
    ready = T0 + STEP3 - 2_000  # candle closes 2s after ready (< settle 5s)
    rows = compute_coverage({}, {"A"}, ["3m"], ready, T0 + 2 * STEP3 + 20_000)
    assert [r["open_ms"] for r in rows] == [T0 + STEP3]


async def test_live_check_smoke_against_fake(
        fake_binance: FakeBinance, monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("MIB_BINANCE_REST_BASE_URL", fake_binance.rest_url)
    monkeypatch.setenv("MIB_BINANCE_WS_BASE_URL", fake_binance.ws_url)
    code = await run(minutes=0.01)
    out = capsys.readouterr().out
    report = json.loads(Path("data/live_check_report.json").read_text())  # noqa: ASYNC240
    # Too short to observe a boundary -> FAIL, but every section must have run.
    assert code == 1 and report["verdict"] == "FAIL"
    assert any("too short" in f for f in report["failures"])
    assert report["checks"]["universe"]["eligible"] == 4
    assert report["checks"]["universe"]["excluded"]["contract_type:TRADIFI_PERPETUAL"] == 2
    assert "websocket" in report["checks"]
    assert "Market universe" in out and "VERDICT: FAIL" in out
