from __future__ import annotations

from pathlib import Path

import orjson
from aiohttp.test_utils import TestClient, TestServer

from dashboard.auth import LoginLimiter, check_credentials, make_token, verify_token
from dashboard.collect import build_overview, parse_size, summarize_bot
from dashboard.server import create_app

SECRET = b"s" * 32
T0 = 1_800_000_000.0


def iso(ts: float) -> str:
    from datetime import UTC, datetime

    return datetime.fromtimestamp(ts, UTC).isoformat()


def status(ts: float, c3m: int, c15m: int = 0, healthy: bool = True) -> dict[str, object]:
    return {
        "event": "status",
        "level": "info",
        "timestamp": iso(ts),
        "symbols": 500,
        "ws_connected": 6,
        "ws_healthy": healthy,
        "closed_candles": {"3m": c3m, "15m": c15m},
        "ws_reconnects": 0.0,
        "invalid_data": 0.0,
        "rest": {"budget_per_minute": 1200, "used_this_minute": 0},
    }


def test_token_roundtrip_tamper_expiry() -> None:
    tok = make_token("admin", SECRET, 60, now=T0)
    assert verify_token(tok, SECRET, now=T0 + 30) == "admin"
    assert verify_token(tok, SECRET, now=T0 + 61) is None
    assert verify_token(tok, b"other" * 8, now=T0) is None
    assert verify_token(tok[:-4] + "AAAA", SECRET, now=T0) is None
    assert verify_token("not-base64!!", SECRET, now=T0) is None


def test_credentials_and_limiter() -> None:
    assert check_credentials("a", "pw", "a", "pw")
    assert not check_credentials("a", "px", "a", "pw")
    lim = LoginLimiter(max_failures=3, window_s=100)
    for i in range(3):
        assert not lim.blocked("ip", now=T0 + i)
        lim.fail("ip", now=T0 + i)
    assert lim.blocked("ip", now=T0 + 5)
    assert not lim.blocked("ip", now=T0 + 200)
    assert not lim.blocked("other", now=T0 + 5)


def test_parse_size() -> None:
    assert parse_size("41.19MiB") == 41.19 * 1024**2
    assert parse_size("3.7GB") == 3.7e9
    assert parse_size("junk") is None


def test_summary_deltas_restart_and_coverage() -> None:
    recs = [
        {"event": "starting", "level": "info", "timestamp": iso(T0)},
        status(T0 + 60, 500),
        status(T0 + 120, 500),
        status(T0 + 180, 1000),
        {"event": "starting", "level": "info", "timestamp": iso(T0 + 200)},
        status(T0 + 240, 500),  # counter reset after restart -> delta = 500, not -500
        {
            "event": "ws_reconnect_scheduled",
            "level": "warning",
            "timestamp": iso(T0 + 250),
            "conn": 2,
        },
    ]
    out = summarize_bot(recs, now=T0 + 260)
    bot = out["bot"]
    assert [h["c3m"] for h in out["history"]] == [500, 0, 500, 500]
    assert bot["state"] == "ok"
    assert bot["started_at"] == T0 + 200
    assert bot["counts_24h"] == {"warning": 1, "error": 0}
    assert out["events"][0]["event"] == "ws_reconnect_scheduled"
    assert out["events"][0]["details"] == {"conn": 2}
    cov = bot["coverage_1h"]
    # One 3m boundary (T0+180) lies in (T0+60, T0+240]; received = deltas after the first point.
    assert cov is not None and cov["expected"] == 500 and cov["received"] == 1000


def test_coverage_counts_boundaries() -> None:
    def run(per_boundary: int) -> dict[str, float]:
        recs = []
        for i in range(10):
            t = T0 + 35 + 60 * i  # status lines at :35 like app.main
            recs.append(status(t, per_boundary * int((t - T0) // 180)))
        cov = summarize_bot(recs, now=T0 + 600)["bot"]["coverage_1h"]
        assert cov is not None
        return cov

    full = run(500)
    assert full["expected"] == 1500 and full["received"] == 1500 and full["pct"] == 100.0
    partial = run(495)
    assert partial["pct"] == 99.0


def test_summary_states() -> None:
    assert summarize_bot([], now=T0)["bot"]["state"] == "unknown"
    assert summarize_bot([status(T0, 1)], now=T0 + 600)["bot"]["state"] == "stale"
    assert summarize_bot([status(T0, 1, healthy=False)], now=T0 + 10)["bot"]["state"] == "degraded"
    stopped = [status(T0, 1), {"event": "stopped", "level": "info", "timestamp": iso(T0 + 5)}]
    assert summarize_bot(stopped, now=T0 + 10)["bot"]["state"] == "stopped"


def _write_fixture(tmp_path: Path) -> tuple[Path, Path]:
    logs, runtime = tmp_path / "logs", tmp_path / "runtime"
    logs.mkdir()
    runtime.mkdir()
    lines = [orjson.dumps(status(T0 + 60 * i, 500 * i)) for i in range(1, 4)]
    (logs / "app.log").write_bytes(b"\n".join([b"not json", *lines]) + b"\n")
    snap = {
        "collected_at": iso(T0 + 180),
        "containers": {
            "market-intelligence-bot": {
                "inspect": {
                    "state": {
                        "Status": "running",
                        "Running": True,
                        "Health": {"Status": "healthy"},
                        "StartedAt": iso(T0),
                    },
                    "restart_count": 0,
                    "image": "market-intelligence-bot:latest",
                },
                "stats": {"CPUPerc": "10.45%", "MemUsage": "41.19MiB / 3.708GiB"},
            },
            "raim-cloudflared": {"inspect": None, "stats": None},
        },
    }
    (runtime / "docker.json").write_bytes(orjson.dumps(snap) + b"\n")
    (runtime / "docker_history.jsonl").write_bytes(
        orjson.dumps(
            {"t": iso(T0 + 180), "stats": snap["containers"]["market-intelligence-bot"]["stats"]}
        )
        + b"\n"
    )
    return logs, runtime


def test_build_overview(tmp_path: Path) -> None:
    logs, runtime = _write_fixture(tmp_path)
    out = build_overview(logs, runtime, now=T0 + 200)
    assert out["bot"]["symbols"] == 500
    bot_c = out["docker"]["containers"]["market-intelligence-bot"]
    assert bot_c["cpu_pct"] == 10.45 and bot_c["health"] == "healthy"
    assert out["docker"]["containers"]["raim-cloudflared"]["status"] is None
    assert out["docker"]["history"][0]["cpu"] == 10.45
    assert "mem_total" in out["host"]


async def test_http_login_flow(tmp_path: Path) -> None:
    logs, runtime = _write_fixture(tmp_path)
    cfg = {
        "user": "admin",
        "password": "correct horse battery",
        "secret": SECRET,
        "port": 0,
        "log_dir": logs,
        "runtime_dir": runtime,
    }
    async with TestClient(TestServer(create_app(cfg))) as client:
        r = await client.get("/api/overview")
        assert r.status == 401
        r = await client.get("/", allow_redirects=False)
        assert r.status == 302 and r.headers["Location"] == "/login"
        r = await client.post(
            "/login", data={"username": "admin", "password": "nope"}, allow_redirects=False
        )
        assert r.status == 302 and r.headers["Location"] == "/login?e=1"
        r = await client.post(
            "/login",
            data={"username": "admin", "password": "correct horse battery"},
            allow_redirects=False,
        )
        assert r.status == 302 and r.headers["Location"] == "/"
        r = await client.get("/api/overview")
        assert r.status == 200
        assert (await r.json())["bot"]["symbols"] == 500
        assert r.headers["X-Frame-Options"] == "DENY"
        r = await client.get("/")
        assert r.status == 200 and "RAIM" in await r.text()
        r = await client.post("/logout", allow_redirects=False)
        assert r.status == 302
        client.session.cookie_jar.clear()
        assert (await client.get("/api/overview")).status == 401
        assert (await client.get("/healthz")).status == 200
