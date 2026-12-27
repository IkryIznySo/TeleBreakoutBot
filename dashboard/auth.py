"""Signed session cookies and a per-IP login throttle (stdlib only)."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import time
from collections import deque

COOKIE_NAME = "raim_session"


def _sign(payload: str, secret: bytes) -> str:
    return hmac.new(secret, payload.encode(), hashlib.sha256).hexdigest()


def make_token(user: str, secret: bytes, ttl_s: float, now: float | None = None) -> str:
    exp = int((time.time() if now is None else now) + ttl_s)
    payload = f"{user}|{exp}"
    raw = f"{payload}|{_sign(payload, secret)}"
    return base64.urlsafe_b64encode(raw.encode()).decode()


def verify_token(token: str, secret: bytes, now: float | None = None) -> str | None:
    """Return the user name for a valid, unexpired token, else None."""
    try:
        raw = base64.urlsafe_b64decode(token.encode()).decode()
        user, exp_s, sig = raw.rsplit("|", 2)
        exp = int(exp_s)
    except (ValueError, UnicodeDecodeError, binascii.Error):
        return None
    if not hmac.compare_digest(sig, _sign(f"{user}|{exp_s}", secret)):
        return None
    if exp < (time.time() if now is None else now):
        return None
    return user


def check_credentials(user: str, password: str, want_user: str, want_password: str) -> bool:
    ok_user = hmac.compare_digest(user.encode(), want_user.encode())
    ok_pass = hmac.compare_digest(password.encode(), want_password.encode())
    return ok_user and ok_pass


class LoginLimiter:
    """Blocks a client after `max_failures` failed logins within `window_s`."""

    def __init__(self, max_failures: int = 5, window_s: float = 900.0) -> None:
        self.max_failures = max_failures
        self.window_s = window_s
        self._failures: dict[str, deque[float]] = {}

    def _prune(self, key: str, now: float) -> deque[float]:
        q = self._failures.setdefault(key, deque())
        while q and q[0] <= now - self.window_s:
            q.popleft()
        return q

    def blocked(self, key: str, now: float | None = None) -> bool:
        now = time.time() if now is None else now
        return len(self._prune(key, now)) >= self.max_failures

    def fail(self, key: str, now: float | None = None) -> None:
        now = time.time() if now is None else now
        self._prune(key, now).append(now)
        if len(self._failures) > 10_000:  # bound memory under a spray of IPs
            self._failures = {k: v for k, v in self._failures.items() if v}

    def reset(self, key: str) -> None:
        self._failures.pop(key, None)
