from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest

from app.monitoring.metrics import MetricsRegistry
from app.utils.logger import configure_logging
from tests.fakes.fake_binance import FakeBinance

configure_logging("WARNING", log_dir=None, json=False)


@pytest.fixture(autouse=True)
def _isolate_env(monkeypatch: pytest.MonkeyPatch, tmp_path: os.PathLike[str]) -> None:
    # Make sure a developer's real .env / MIB_* variables never leak into tests.
    for key in list(os.environ):
        if key.startswith("MIB_"):
            monkeypatch.delenv(key, raising=False)
    monkeypatch.chdir(tmp_path)


@pytest.fixture
def metrics() -> MetricsRegistry:
    return MetricsRegistry()


@pytest.fixture
async def fake_binance() -> AsyncIterator[FakeBinance]:
    fake = FakeBinance()
    await fake.start()
    try:
        yield fake
    finally:
        await fake.close()
