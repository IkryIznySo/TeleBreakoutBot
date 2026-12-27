"""aiohttp server: login page, overview page and /api/overview.

Env (from the same .env as the bot):
  MIB_DASH_USER, MIB_DASH_PASSWORD   login (required; the server refuses to start without them)
  MIB_DASH_SECRET                    cookie signing key (random per start if empty)
  MIB_DASH_PORT                      default 8090
  MIB_DASH_LOG_DIR / MIB_DASH_RUNTIME_DIR   default logs / runtime
"""

from __future__ import annotations

import asyncio
import os
import secrets
import sys
import time
from pathlib import Path

import orjson
from aiohttp import web

from dashboard.auth import COOKIE_NAME, LoginLimiter, check_credentials, make_token, verify_token
from dashboard.collect import build_overview

STATIC = Path(__file__).parent / "static"
SESSION_TTL_S = 7 * 24 * 3600

CFG = web.AppKey("cfg", dict)
LIMITER = web.AppKey("limiter", LoginLimiter)

SECURITY_HEADERS = {
    "X-Frame-Options": "DENY",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "same-origin",
    "Content-Security-Policy": (
        "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; frame-ancestors 'none'; form-action 'self'"
    ),
}


def client_ip(request: web.Request) -> str:
    # Only cloudflared (or an SSH tunnel to 127.0.0.1) can reach the port, so the header is trusted.
    return request.headers.get("CF-Connecting-IP") or request.remote or "?"


def current_user(request: web.Request) -> str | None:
    token = request.cookies.get(COOKIE_NAME)
    if not token:
        return None
    return verify_token(token, request.app[CFG]["secret"])


@web.middleware
async def headers_mw(request: web.Request, handler):  # type: ignore[no-untyped-def]
    resp = await handler(request)
    resp.headers.update(SECURITY_HEADERS)
    resp.headers.setdefault("Cache-Control", "no-store")
    return resp


async def healthz(_: web.Request) -> web.Response:
    return web.Response(text="ok")


async def login_page(request: web.Request) -> web.StreamResponse:
    if current_user(request):
        raise web.HTTPFound("/")
    return web.FileResponse(STATIC / "login.html")


async def login_submit(request: web.Request) -> web.Response:
    cfg = request.app[CFG]
    limiter = request.app[LIMITER]
    ip = client_ip(request)
    if limiter.blocked(ip):
        raise web.HTTPFound("/login?e=locked")
    form = await request.post()
    user, password = str(form.get("username", "")), str(form.get("password", ""))
    if not check_credentials(user, password, cfg["user"], cfg["password"]):
        limiter.fail(ip)
        await asyncio.sleep(1.0)  # slow down guessing
        print(f"login_failed ip={ip}", file=sys.stderr, flush=True)
        raise web.HTTPFound("/login?e=1")
    limiter.reset(ip)
    resp = web.HTTPFound("/")
    resp.set_cookie(
        COOKIE_NAME,
        make_token(user, cfg["secret"], SESSION_TTL_S),
        max_age=SESSION_TTL_S,
        httponly=True,
        samesite="Lax",
        secure=request.headers.get("X-Forwarded-Proto") == "https",
        path="/",
    )
    raise resp


async def logout(_: web.Request) -> web.Response:
    resp = web.HTTPFound("/login")
    resp.del_cookie(COOKIE_NAME, path="/")
    raise resp


async def index(request: web.Request) -> web.StreamResponse:
    if not current_user(request):
        raise web.HTTPFound("/login")
    return web.FileResponse(STATIC / "index.html")


async def api_overview(request: web.Request) -> web.Response:
    if not current_user(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    cfg = request.app[CFG]
    data = await asyncio.to_thread(build_overview, cfg["log_dir"], cfg["runtime_dir"], time.time())
    return web.Response(body=orjson.dumps(data), content_type="application/json")


def create_app(cfg: dict) -> web.Application:  # type: ignore[type-arg]
    app = web.Application(middlewares=[headers_mw], client_max_size=16 * 1024)
    app[CFG] = cfg
    app[LIMITER] = LoginLimiter()
    app.router.add_get("/healthz", healthz)
    app.router.add_get("/login", login_page)
    app.router.add_post("/login", login_submit)
    app.router.add_post("/logout", logout)
    app.router.add_get("/", index)
    app.router.add_get("/api/overview", api_overview)
    return app


def load_env_file(path: Path) -> None:
    """Minimal .env loader for local runs (docker compose already injects the values)."""
    if not path.is_file():
        return
    for line in path.read_text().splitlines():
        key, sep, value = line.partition("=")
        if sep and not key.strip().startswith("#"):
            os.environ.setdefault(key.strip(), value.strip())


def config_from_env() -> dict:  # type: ignore[type-arg]
    load_env_file(Path(".env"))
    user = os.environ.get("MIB_DASH_USER", "").strip()
    password = os.environ.get("MIB_DASH_PASSWORD", "")
    if not user or len(password) < 12:
        sys.exit("MIB_DASH_USER and MIB_DASH_PASSWORD (>= 12 chars) must be set")
    secret = os.environ.get("MIB_DASH_SECRET", "").strip() or secrets.token_hex(32)
    return {
        "user": user,
        "password": password,
        "secret": secret.encode(),
        "port": int(os.environ.get("MIB_DASH_PORT", "8090")),
        "log_dir": Path(os.environ.get("MIB_DASH_LOG_DIR", "logs")),
        "runtime_dir": Path(os.environ.get("MIB_DASH_RUNTIME_DIR", "runtime")),
    }


def main() -> None:
    cfg = config_from_env()
    web.run_app(create_app(cfg), host="0.0.0.0", port=cfg["port"], access_log=None)
