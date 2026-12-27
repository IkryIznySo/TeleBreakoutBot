"""Builds the overview JSON from the bot's log file, container snapshots and host stats.

All inputs are read-only: logs/app.log (JSON lines written by app.main) and
runtime/docker.json + runtime/docker_history.jsonl (written on the host by
deploy/docker-stats.sh every 30 s).
"""

from __future__ import annotations

import os
import re
from datetime import datetime
from pathlib import Path
from typing import Any

import orjson

STATUS_EVENT = "status"
STALE_AFTER_S = 180.0  # status is logged every 60 s
HISTORY_WINDOW_S = 24 * 3600.0
MAX_HISTORY_POINTS = 360
MAX_EVENTS = 60
TAIL_BYTES = 3 * 1024 * 1024
BOT_CONTAINER = "market-intelligence-bot"

_UNITS = {
    "B": 1,
    "KB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "TB": 1000**4,
    "KIB": 1024,
    "MIB": 1024**2,
    "GIB": 1024**3,
    "TIB": 1024**4,
}


def parse_ts(value: object) -> float | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def parse_size(text: str) -> float | None:
    """'41.19MiB' -> bytes."""
    m = re.fullmatch(r"\s*([0-9.]+)\s*([A-Za-z]+)\s*", text)
    if not m:
        return None
    unit = _UNITS.get(m.group(2).upper())
    return float(m.group(1)) * unit if unit else None


def parse_percent(text: object) -> float | None:
    if not isinstance(text, str):
        return None
    try:
        return float(text.strip().rstrip("%"))
    except ValueError:
        return None


def read_tail_lines(path: Path, max_bytes: int = TAIL_BYTES) -> list[bytes]:
    try:
        with path.open("rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            start = max(0, size - max_bytes)
            fh.seek(start)
            data = fh.read()
    except OSError:
        return []
    lines = data.splitlines()
    if start > 0 and lines:
        lines = lines[1:]  # first line is probably cut
    return lines


def load_jsonl(paths: list[Path], max_bytes: int = TAIL_BYTES) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for path in paths:
        for line in read_tail_lines(path, max_bytes):
            try:
                rec = orjson.loads(line)
            except orjson.JSONDecodeError:
                continue
            if isinstance(rec, dict):
                out.append(rec)
    return out


def load_log_records(log_dir: Path) -> list[dict[str, Any]]:
    # Oldest first: the rotated file, then the live one.
    return load_jsonl([log_dir / "app.log.1", log_dir / "app.log"])


def _details(rec: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in rec.items() if k not in ("event", "level", "logger", "timestamp")}


def _downsample(points: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    if len(points) <= limit:
        return points
    step = len(points) / limit
    return [points[int(i * step)] for i in range(limit - 1)] + [points[-1]]


def summarize_bot(records: list[dict[str, Any]], now: float) -> dict[str, Any]:
    statuses: list[tuple[float, dict[str, Any]]] = []
    events: list[dict[str, Any]] = []
    started_at: float | None = None
    counts = {"warning": 0, "error": 0}

    for rec in records:
        ts = parse_ts(rec.get("timestamp"))
        if ts is None:
            continue
        event = rec.get("event")
        level = str(rec.get("level", "info")).lower()
        if event == STATUS_EVENT:
            statuses.append((ts, rec))
            continue
        if event == "starting":
            started_at = ts
        if now - ts <= HISTORY_WINDOW_S and level in counts:
            counts[level] += 1
        events.append({"t": ts, "level": level, "event": str(event), "details": _details(rec)})

    # Per-status deltas of the cumulative closed-candle counters (reset on restart).
    history: list[dict[str, Any]] = []
    prev: dict[str, float] | None = None
    for ts, rec in statuses:
        closed = rec.get("closed_candles") or {}
        cur = {k: float(v) for k, v in closed.items() if isinstance(v, int | float)}
        delta: dict[str, float] = {}
        for k, v in cur.items():
            before = prev.get(k, 0.0) if prev else 0.0
            delta[k] = v - before if v >= before else v
        prev = cur
        if now - ts <= HISTORY_WINDOW_S:
            history.append(
                {
                    "t": ts,
                    "symbols": rec.get("symbols"),
                    "ws": rec.get("ws_connected"),
                    "c3m": delta.get("3m", 0.0),
                    "c15m": delta.get("15m", 0.0),
                }
            )

    last_ts, last = statuses[-1] if statuses else (None, None)
    age = now - last_ts if last_ts is not None else None
    if last is None:
        state = "unknown"
    elif age is not None and age > STALE_AFTER_S:
        state = "stale"
    elif not last.get("ws_healthy", False):
        state = "degraded"
    else:
        state = "ok"
    if (
        events
        and events[-1]["event"] == "stopped"
        and (last_ts is None or events[-1]["t"] > last_ts)
    ):
        state = "stopped"

    coverage = None
    if last is not None and last.get("symbols"):
        window = [h for h in history if now - h["t"] <= 3600.0]
        if len(window) >= 2:
            # Deltas of window[1:] cover candles closed in (t0, t1]; one candle per symbol per
            # 3m boundary in that span. Status lines are logged ~35 s after a minute boundary,
            # so candles of a boundary have arrived before the next status line.
            t0, t1 = window[0]["t"], window[-1]["t"]
            boundaries = int(t1 // 180) - int(t0 // 180)
            if boundaries > 0:
                expected = float(last["symbols"]) * boundaries
                received = sum(h["c3m"] for h in window[1:])
                coverage = {
                    "received": received,
                    "expected": round(expected),
                    "pct": min(100.0, 100.0 * received / expected),
                    "window_s": t1 - t0,
                }

    bot: dict[str, Any] = {
        "state": state,
        "last_status_at": last_ts,
        "last_status_age_s": age,
        "started_at": started_at,
        "uptime_s": (now - started_at) if started_at and state != "stopped" else None,
        "coverage_1h": coverage,
        "counts_24h": counts,
    }
    if last is not None:
        bot.update(
            symbols=last.get("symbols"),
            ws_connected=last.get("ws_connected"),
            ws_healthy=last.get("ws_healthy"),
            closed_candles=last.get("closed_candles"),
            ws_reconnects=last.get("ws_reconnects"),
            invalid_data=last.get("invalid_data"),
            rest=last.get("rest"),
        )
    return {
        "bot": bot,
        "history": _downsample(history, MAX_HISTORY_POINTS),
        "events": list(reversed(events[-MAX_EVENTS:])),
    }


def _container_view(entry: dict[str, Any]) -> dict[str, Any]:
    inspect = entry.get("inspect") or {}
    state = inspect.get("state") or {}
    stats = entry.get("stats") or {}
    health = state.get("Health") or {}
    mem_used = mem_limit = None
    mem_text = stats.get("MemUsage")
    if isinstance(mem_text, str) and "/" in mem_text:
        used, limit = mem_text.split("/", 1)
        mem_used, mem_limit = parse_size(used), parse_size(limit)
    return {
        "status": state.get("Status"),
        "running": state.get("Running"),
        "health": health.get("Status"),
        "started_at": parse_ts(state.get("StartedAt")),
        "restart_count": inspect.get("restart_count"),
        "oom_killed": state.get("OOMKilled"),
        "exit_code": state.get("ExitCode"),
        "image": inspect.get("image"),
        "cpu_pct": parse_percent(stats.get("CPUPerc")),
        "mem_bytes": mem_used,
        "mem_limit_bytes": mem_limit,
        "net_io": stats.get("NetIO"),
        "pids": stats.get("PIDs"),
    }


def summarize_docker(runtime_dir: Path, now: float) -> dict[str, Any] | None:
    snap = load_jsonl([runtime_dir / "docker.json"], 1024 * 1024)
    if not snap:
        return None
    latest = snap[-1]
    collected = parse_ts(latest.get("collected_at"))
    containers = {
        name: _container_view(entry)
        for name, entry in (latest.get("containers") or {}).items()
        if isinstance(entry, dict)
    }
    history = []
    for rec in load_jsonl([runtime_dir / "docker_history.jsonl"], 1024 * 1024):
        ts = parse_ts(rec.get("t"))
        stats = rec.get("stats") or {}
        if ts is None or now - ts > HISTORY_WINDOW_S or not isinstance(stats, dict):
            continue
        mem = stats.get("MemUsage")
        history.append(
            {
                "t": ts,
                "cpu": parse_percent(stats.get("CPUPerc")),
                "mem": parse_size(mem.split("/", 1)[0]) if isinstance(mem, str) else None,
            }
        )
    return {
        "collected_at": collected,
        "age_s": (now - collected) if collected else None,
        "containers": containers,
        "history": _downsample(history, MAX_HISTORY_POINTS),
    }


def host_stats(disk_path: Path) -> dict[str, Any]:
    out: dict[str, Any] = {}
    try:
        out["load"] = list(os.getloadavg())
        out["cpus"] = os.cpu_count()
    except OSError:
        pass
    try:
        info: dict[str, int] = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            key, _, rest = line.partition(":")
            if key in ("MemTotal", "MemAvailable"):
                info[key] = int(rest.split()[0]) * 1024
        out["mem_total"] = info.get("MemTotal")
        out["mem_available"] = info.get("MemAvailable")
    except (OSError, ValueError):
        pass
    try:
        st = os.statvfs(disk_path)
        out["disk_total"] = st.f_blocks * st.f_frsize
        out["disk_free"] = st.f_bavail * st.f_frsize
    except OSError:
        pass
    return out


def build_overview(log_dir: Path, runtime_dir: Path, now: float) -> dict[str, Any]:
    overview = summarize_bot(load_log_records(log_dir), now)
    overview["docker"] = summarize_docker(runtime_dir, now)
    overview["host"] = host_stats(log_dir)
    overview["generated_at"] = now
    return overview
