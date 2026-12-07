"""Smoke tests for Alpaca crypto market data. Opt-in: `uv run pytest -m smoke`. Read-only."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest

from autotrader.broker.alpaca_data import AlpacaBarSource
from autotrader.core.config import Settings
from autotrader.core.feed import BACKFILL_DEADLINE_S
from autotrader.core.types import Bar, Quote

pytestmark = pytest.mark.smoke


def _settings() -> Settings:
    settings = Settings()
    if settings.alpaca_api_key_id is None or settings.alpaca_api_secret_key is None:
        pytest.skip("Alpaca keys not configured")
    return settings


@pytest.fixture
async def source() -> AsyncIterator[AlpacaBarSource]:
    src = AlpacaBarSource.from_settings(_settings(), ["BTC/USD"])
    yield src
    await src.stop()


async def test_history_returns_recent_minute_bars(source: AlpacaBarSource) -> None:
    end = datetime.now(UTC).replace(second=0, microsecond=0)

    bars = await source.history(["BTC/USD"], end - timedelta(hours=2), end)

    assert bars, "BTC/USD should trade at least once in two hours"
    assert all(b.timeframe == "1m" and b.ts.second == 0 for b in bars)
    assert [b.ts for b in bars] == sorted(b.ts for b in bars)


async def test_history_follows_pages() -> None:
    # page_limit=15 forces several pages for 2 h (<= 120 bars -> <= 8 pages, under the 10-page cap).
    src = AlpacaBarSource.from_settings(_settings(), ["BTC/USD"], page_limit=15)
    try:
        end = datetime.now(UTC).replace(second=0, microsecond=0)
        # up to 8 sequential pages, possibly a fresh TLS handshake each: must not race the 8 s
        # verification deadline
        bars = await src.history(
            ["BTC/USD"], end - timedelta(hours=2), end, deadline=BACKFILL_DEADLINE_S
        )
    finally:
        await src.stop()

    assert len(bars) > 15, "expected more than one page of bars"
    stamps = [b.ts for b in bars]
    assert stamps == sorted(stamps)
    assert len(stamps) == len(set(stamps))


async def test_latest_bar_and_quote(source: AlpacaBarSource) -> None:
    latest = await source.latest("BTC/USD")

    assert latest.bar is not None and latest.bar.symbol == "BTC/USD"
    assert latest.quote is not None and latest.quote.symbol == "BTC/USD"


async def test_stream_connects(source: AlpacaBarSource) -> None:
    # Connection only: data on this venue is too sparse to wait for deterministically.
    async def ignore_bar(_: Bar) -> None: ...
    async def ignore_quote(_: Quote) -> None: ...

    task = asyncio.create_task(source.stream(ignore_bar, ignore_quote))
    try:
        async with asyncio.timeout(20):
            while not source.connected():
                await asyncio.sleep(0.2)
    finally:
        await source.stop()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
