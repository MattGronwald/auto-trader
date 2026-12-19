import asyncio
import contextlib
import inspect
import io
import json
from collections.abc import AsyncIterator, Awaitable, Callable, MutableMapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from autotrader.core.bus import DomainEvent, EventBus
from autotrader.core.feed import (
    BACKFILL_DEADLINE_S,
    DELIVERY_STALL_S,
    FEED_CLOCK_SKEW_S,
    HISTORY_DEADLINE_S,
    LATE_MINUTES_CAP,
    PUBLISH_LOG_EVERY_S,
    PUBLISH_RETRY_S,
    BarClosed,
    FeedConnected,
    FeedDisconnected,
    Latest,
    MarketFeed,
    SymbolFresh,
    SymbolStale,
    backfill_depth,
    history_size,
)
from autotrader.core.indicators import compute_features
from autotrader.core.logging import configure_logging
from autotrader.core.types import Bar, Quote
from autotrader.journal import models as m
from autotrader.journal import repo
from autotrader.journal.db import make_engine, make_sessionmaker, upgrade

T0 = datetime(2026, 10, 9, 12, 0, tzinfo=UTC)
M = timedelta(minutes=1)
S = timedelta(seconds=1)
GRACE = 20 * S
BTC = "BTC/USD"


def bar(minute: int, price: float = 100.0, symbol: str = BTC) -> Bar:
    return Bar(
        symbol=symbol,
        timeframe="1m",
        ts=T0 + minute * M,
        open=price,
        high=price + 1,
        low=price - 1,
        close=price,
        volume=1.0,
    )


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


class FakeSource:
    """REST serves `bars` by window; `gate` (if set) pauses history() mid-request."""

    def __init__(self, bars: Sequence[Bar] = ()) -> None:
        self.bars = list(bars)
        self.history_calls: list[tuple[tuple[str, ...], datetime, datetime]] = []
        self.history_deadlines: list[float] = []
        self.history_backoffs: list[bool] = []
        self.latest_bar: dict[str, Bar] = {}
        self.latest_quote: dict[str, Quote] = {}
        self.latest_calls = 0
        self.is_connected = True
        self.fail_history = False
        self.gate: asyncio.Event | None = None
        self.entered = asyncio.Event()

    async def history(
        self,
        symbols: Sequence[str],
        start: datetime,
        end: datetime,
        *,
        deadline: float = HISTORY_DEADLINE_S,
        backoff: bool = True,
    ) -> list[Bar]:
        self.history_calls.append((tuple(symbols), start, end))
        self.history_deadlines.append(deadline)
        self.history_backoffs.append(backoff)
        if self.fail_history:
            raise ConnectionError("rest down")
        result = [b for b in self.bars if b.symbol in symbols and start <= b.ts < end]
        self.entered.set()
        if self.gate is not None:
            await self.gate.wait()
        return result

    async def latest(self, symbol: str) -> Latest:
        self.latest_calls += 1
        return Latest(bar=self.latest_bar.get(symbol), quote=self.latest_quote.get(symbol))

    async def stream(
        self, on_bar: Callable[[Bar], Awaitable[None]], on_quote: Callable[[Quote], Awaitable[None]]
    ) -> None:
        return None

    def connected(self) -> bool:
        return self.is_connected

    async def stop(self) -> None:
        return None


@pytest.fixture
def db_url(tmp_path: Path) -> str:
    url = f"sqlite+aiosqlite:///{tmp_path / 'test.db'}"
    upgrade(url)  # sync: Alembic runs its own event loop
    return url


@pytest.fixture
async def sessions(db_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = make_engine(db_url)
    yield make_sessionmaker(engine)
    await engine.dispose()


# Feeds `make_feed` made and their delivery workers; the bus fixtures stop them before closing
# the bus.
_FEEDS: list[MarketFeed] = []
_WORKERS: list["asyncio.Task[None]"] = []


async def stop_workers() -> None:
    """Drain each feed first (`stop_delivery`: the queue and any publish in flight, stopping at
    the first failed publish), bounded for a test that holds a publish on purpose; only then
    cancel. A worker cancelled inside a real SQLite publish leaves aiosqlite's thread posting
    to a closed event loop, which fails the next test (Codex r1 on PR #59)."""
    for feed in _FEEDS:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(feed.stop_delivery(), 1.0)
    for task in _WORKERS:
        task.cancel()
    await asyncio.gather(*_WORKERS, return_exceptions=True)
    _FEEDS.clear()
    _WORKERS.clear()


@pytest.fixture
async def bus(sessions: async_sessionmaker[AsyncSession]) -> AsyncIterator[EventBus]:
    b = EventBus(sessions)
    yield b
    await stop_workers()
    await b.close()


@pytest.fixture
async def announced(bus: EventBus) -> list[BarClosed]:  # async: subscribe starts a task
    events: list[BarClosed] = []

    async def on_closed(e: BarClosed) -> None:
        events.append(e)

    bus.subscribe(BarClosed, on_closed)
    return events


def make_feed(
    source: FakeSource,
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    clock: Clock,
    symbols: Sequence[str] = (BTC,),
    timeframes: Sequence[str] = ("5m", "1h"),
    publish_retry_s: float = 0.01,
    stale_alert_s: int = 60,
) -> MarketFeed:
    """A feed with its delivery worker running (stopped by the bus fixture)."""
    feed = MarketFeed(
        source,
        sessions,
        bus,
        symbols=list(symbols),
        timeframes=list(timeframes),
        stale_alert_s=stale_alert_s,
        lookback=10,
        clock=clock,
        publish_retry_s=publish_retry_s,
    )
    _FEEDS.append(feed)
    _WORKERS.append(asyncio.create_task(feed.deliver()))
    return feed


async def event_types(sessions: async_sessionmaker[AsyncSession]) -> list[str]:
    async with sessions() as s:
        return [e.type for e in await s.scalars(select(m.Event).order_by(m.Event.id))]


async def bar_count(sessions: async_sessionmaker[AsyncSession]) -> int:
    async with sessions() as s:
        return int(await s.scalar(select(func.count()).select_from(m.BarRow)) or 0)


def test_backfill_depth_is_lookback_times_largest_timeframe_plus_one_bucket() -> None:
    # decisions.md G5: 50 x 4h ~ 9 days; one extra bucket so the oldest one is complete.
    assert backfill_depth(["5m", "15m", "1h", "4h"], lookback=50) == timedelta(hours=4 * 51)


def test_backfill_depth_covers_at_least_one_day_for_vwap() -> None:
    # D12: VWAP is anchored at the trading-day start, so the window must reach back past it.
    # 25 h: the longest civil day (DST fall-back), so a non-UTC trading day still fits.
    assert backfill_depth(["5m"], lookback=50) == timedelta(hours=25, minutes=5)
    assert backfill_depth(["1m"], lookback=50) == timedelta(hours=25, minutes=1)


async def test_history_retains_a_full_day_per_timeframe(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # D12: with only 2 x lookback bars, 1m VWAP would lose its day anchor after minutes.
    clock = Clock(T0 + 1600 * M + GRACE)
    feed = make_feed(FakeSource([bar(i) for i in range(1600)]), sessions, bus, clock)

    await feed.backfill()

    assert len(feed.history(BTC, "1m")) == 25 * 60 + 1
    assert len(feed.history(BTC, "5m")) == 25 * 12 + 1
    assert len(feed.history(BTC, "1h")) == 25 + 1


def test_retained_history_keeps_vwap_anchor_on_a_25_hour_dst_day() -> None:
    # PR #11 review: Europe/Berlin's 2026-10-25 lasts 25 h. Near its end the retained
    # 1m window must still reach back past the local day start, or VWAP masks to NaN.
    start = datetime(2026, 10, 24, 21, 59, tzinfo=UTC)  # 23:59 Berlin on the 24th
    bars = [
        Bar(
            symbol=BTC,
            timeframe="1m",
            ts=start + i * M,
            open=100.0,
            high=100.0,
            low=100.0,
            close=100.0,
            volume=1.0,
        )
        for i in range(25 * 60 + 1)  # through 22:59 UTC = 23:59 Berlin on the 25th
    ]
    kept = bars[-history_size("1m") :]
    assert compute_features(kept, trading_day_tz="Europe/Berlin")["vwap"][-1] == 100.0


# --- backfill ------------------------------------------------------------------------


async def test_backfill_persists_and_warms_history_without_events(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 30 * M + GRACE)
    source = FakeSource([bar(i, 100 + i) for i in range(30)])
    feed = make_feed(source, sessions, bus, clock)

    await feed.backfill()
    await feed.delivered()
    await bus.drain()

    assert await bar_count(sessions) == 30
    assert [b.close for b in feed.history(BTC, "1m")][-3:] == [127, 128, 129]
    assert [b.ts for b in feed.history(BTC, "5m")] == [T0 + i * 5 * M for i in range(6)]
    assert await event_types(sessions) == []  # old bars must not trigger the scanner


async def test_backfill_refetches_the_full_window_so_db_holes_heal(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # PR #10 review: fetching only after the DB maximum never repaired earlier holes.
    async with sessions() as s:
        await repo.upsert_bars(s, [bar(0), bar(9)])  # hole at minutes 1..8
    clock = Clock(T0 + 30 * M)
    source = FakeSource([bar(i) for i in range(30)])
    feed = make_feed(source, sessions, bus, clock)

    await feed.backfill()

    (_, start, end) = source.history_calls[0]
    assert end == T0 + 30 * M  # the still forming minute is excluded
    assert start == end - backfill_depth(["5m", "1h"], lookback=10)
    assert await bar_count(sessions) == 30


async def test_backfilled_current_window_is_finalised_later(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, announced: list[BarClosed]
) -> None:
    clock = Clock(T0 + 32 * M)
    source = FakeSource([bar(i) for i in range(32)])
    feed = make_feed(source, sessions, bus, clock)
    await feed.backfill()

    clock.now = T0 + 35 * M + GRACE
    await feed.tick()
    await feed.delivered()
    await bus.drain()

    assert [(e.timeframe, e.bar_ts) for e in announced] == [("5m", T0 + 30 * M)]


async def test_backfill_passes_the_backfill_deadline_and_no_backoff_and_tick_the_defaults(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 32 * M)
    source = FakeSource([bar(i) for i in range(32)])
    feed = make_feed(source, sessions, bus, clock)
    await feed.backfill()

    clock.now = T0 + 35 * M + GRACE
    await feed.tick()  # verifies the due 5m window

    assert source.history_deadlines == [BACKFILL_DEADLINE_S, HISTORY_DEADLINE_S] == [60.0, 8.0]
    assert source.history_backoffs == [False, True]  # only the backfill skips the back-off


# --- live bars -----------------------------------------------------------------------


async def test_live_bar_is_persisted_and_announced_once(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, announced: list[BarClosed]
) -> None:
    feed = make_feed(FakeSource(), sessions, bus, Clock(T0 + M + 3 * S))

    await feed.on_bar(bar(0))
    await feed.on_bar(bar(0))  # duplicate (backfill overlap / reconnect)
    await feed.delivered()
    await bus.drain()

    assert await bar_count(sessions) == 1
    assert [(e.timeframe, e.bar_ts) for e in announced] == [("1m", T0)]


async def test_window_is_finalised_only_after_grace_and_verification(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, announced: list[BarClosed]
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource([bar(1, 100)])
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(1, 100))  # minutes 0, 2, 3, 4 have no bar (sparse feed)

    clock.now = T0 + 5 * M + GRACE - S
    await feed.tick()
    assert feed.history(BTC, "5m") == []  # still within grace
    clock.now += S
    await feed.tick()
    await feed.delivered()
    await bus.drain()

    assert source.history_calls[-1][1:] == (T0, T0 + 5 * M)  # one REST check for the window
    assert [(e.timeframe, e.bar_ts) for e in announced] == [("1m", T0 + M), ("5m", T0)]
    assert feed.history(BTC, "5m")[-1].close == 100


async def test_bar_missed_by_the_stream_is_in_the_aggregate(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, announced: list[BarClosed]
) -> None:
    # PR #10 review #2: the 5m bar used to close (close 100, vol 1) before REST recovered
    # minute 4 (price 200), and the recovered bar was then ignored as late.
    clock = Clock(T0 + M)
    source = FakeSource([bar(0, 100), bar(4, 200)])
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0, 100))

    clock.now = T0 + 5 * M + GRACE
    await feed.tick()
    await feed.delivered()
    await bus.drain()

    (five,) = feed.history(BTC, "5m")
    assert (five.open, five.high, five.close, five.volume) == (100, 201, 200, 2.0)
    five_events = [e for e in announced if e.timeframe == "5m"]
    assert [(e.bar_ts, e.close) for e in five_events] == [(T0, 200)]
    assert await bar_count(sessions) == 2


async def test_live_bar_before_the_reconnect_tick_keeps_the_gap(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # PR #10 review #1: a new live bar arrived before tick() noticed the reconnect, moved
    # the watermark, and minutes 2 and 4 were never fetched.
    clock = Clock(T0 + M)
    source = FakeSource([bar(0, 100), bar(2, 102), bar(4, 104)])
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0, 100))
    await feed.tick()  # connected

    source.is_connected = False
    clock.now = T0 + 3 * M
    await feed.tick()
    source.is_connected = True
    clock.now = T0 + 5 * M
    await feed.on_bar(bar(5, 105))  # the stream is back before the next tick
    clock.now = T0 + 5 * M + GRACE
    await feed.tick()
    await feed.delivered()
    await bus.drain()

    (five,) = feed.history(BTC, "5m")
    assert (five.high, five.close) == (105, 104)  # minutes 0, 2, 4 - not a partial bucket
    assert await bar_count(sessions) == 4
    assert (await event_types(sessions)).count("FeedDisconnected") == 1


async def test_live_bar_during_the_verification_fetch_is_not_dropped(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # PR #10 review #1, second case: live input while a recovery REST call was in flight.
    clock = Clock(T0 + M)
    source = FakeSource([bar(0, 100), bar(3, 103)])
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0, 100))
    await feed.tick()

    source.gate = asyncio.Event()
    source.entered.clear()
    clock.now = T0 + 5 * M + GRACE
    ticking = asyncio.create_task(feed.tick())
    await source.entered.wait()
    live = asyncio.create_task(feed.on_bar(bar(6, 106)))  # arrives mid-fetch
    for _ in range(10):
        await asyncio.sleep(0)
    source.gate.set()
    await asyncio.gather(ticking, live)

    (five,) = feed.history(BTC, "5m")
    assert five.close == 103  # REST-recovered minute 3 included
    assert await bar_count(sessions) == 3  # and live minute 6 persisted, not dropped
    source.gate = None
    clock.now = T0 + 10 * M + GRACE
    await feed.tick()
    assert feed.history(BTC, "5m")[-1].close == 106


async def test_rest_failure_retries_then_closes_unverified(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0, 100))
    source.fail_history = True

    clock.now = T0 + 5 * M + GRACE
    await feed.tick()
    assert feed.history(BTC, "5m") == []  # retrying
    clock.now += 61 * S
    await feed.tick()

    (five,) = feed.history(BTC, "5m")
    assert five.close == 100  # closed from stream data after unverified_after


async def test_bar_after_its_window_was_finalised_is_persisted_not_resampled(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource([bar(0)]), sessions, bus, clock)
    await feed.on_bar(bar(0))
    clock.now = T0 + 5 * M + GRACE
    await feed.tick()

    await feed.on_bar(bar(3, 999))

    assert feed.late_bars == 1
    assert await bar_count(sessions) == 2
    assert feed.history(BTC, "5m")[-1].close == 100


async def test_nothing_is_finalised_while_disconnected(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource([bar(0)])
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0))
    await feed.tick()

    source.is_connected = False
    clock.now = T0 + 30 * M
    await feed.tick()

    assert feed.history(BTC, "5m") == []
    assert feed.is_stale(BTC)


async def test_not_yet_connected_at_startup_is_not_an_outage(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0)
    source = FakeSource()
    source.is_connected = False
    feed = make_feed(source, sessions, bus, clock)

    await feed.tick()
    source.is_connected = True
    await feed.tick()
    await feed.delivered()
    await bus.drain()

    types = await event_types(sessions)
    assert types[0] == "FeedConnected"
    assert "FeedDisconnected" not in types


# --- quotes / staleness --------------------------------------------------------------


async def test_quote_updates_spread(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    feed = make_feed(FakeSource(), sessions, bus, Clock(T0))

    await feed.on_quote(Quote(symbol=BTC, ts=T0, bid=99.95, ask=100.05))

    assert feed.spread_bps(BTC) == pytest.approx(10.0)
    assert feed.spread_bps("ETH/USD") is None


@pytest.mark.parametrize(
    ("bid", "ask"),
    [(100.05, 99.95), (0.0, 100.0), (99.0, 0.0), (-1.0, 100.0), (99.0, -1.0)],
    ids=["crossed", "zero-bid", "zero-ask", "negative-bid", "negative-ask"],
)
async def test_invalid_quote_is_dropped_and_does_not_refresh(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, bid: float, ask: float
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    good = Quote(symbol=BTC, ts=T0, bid=99.95, ask=100.05)
    await feed.on_quote(good)

    await feed.on_quote(Quote(symbol=BTC, ts=T0 + 30 * S, bid=bid, ask=ask))

    assert feed.quote(BTC) == good
    clock.now = T0 + 61 * S  # 61 s after the last *valid* quote
    await feed.tick()
    clock.now += S
    await feed.tick()
    assert feed.is_stale(BTC)


NAN, INF = float("nan"), float("inf")
NON_FINITE = pytest.mark.parametrize(
    ("bid", "ask"),
    [(NAN, 100.0), (99.0, NAN), (NAN, NAN), (INF, INF), (99.0, INF)],
    ids=["nan-bid", "nan-ask", "nan-both", "inf-locked", "inf-ask"],
)


@NON_FINITE
async def test_non_finite_stream_quote_is_dropped_and_does_not_refresh(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, bid: float, ask: float
) -> None:
    # NaN fails every comparison and (inf, inf) passes as a locked book, so both slipped
    # past the positive/crossed checks, replaced the valid book and kept the symbol fresh.
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    good = Quote(symbol=BTC, ts=T0, bid=99.95, ask=100.05)
    await feed.on_quote(good)

    await feed.on_quote(Quote(symbol=BTC, ts=T0 + 30 * S, bid=bid, ask=ask))

    assert feed.quote(BTC) == good
    assert feed.spread_bps(BTC) == pytest.approx(10.0)
    clock.now = T0 + 61 * S  # 61 s after the last *valid* quote
    await feed.tick()
    clock.now += S
    await feed.tick()
    assert feed.is_stale(BTC)


@NON_FINITE
async def test_non_finite_rest_quote_is_dropped_and_leaves_the_symbol_stale(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, bid: float, ask: float
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    good = Quote(symbol=BTC, ts=T0, bid=99.95, ask=100.05)
    await feed.on_quote(good)

    clock.now = T0 + 90 * S
    source.latest_quote[BTC] = Quote(symbol=BTC, ts=clock.now - 5 * S, bid=bid, ask=ask)
    await feed.tick()

    assert feed.is_stale(BTC)
    assert feed.quote(BTC) == good


async def test_locked_quote_is_accepted(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    feed = make_feed(FakeSource(), sessions, bus, Clock(T0))
    locked = Quote(symbol=BTC, ts=T0, bid=100.0, ask=100.0)

    await feed.on_quote(locked)

    assert feed.quote(BTC) == locked
    assert feed.spread_bps(BTC) == 0.0


async def test_older_stream_quote_does_not_replace_a_newer_one(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    feed = make_feed(FakeSource(), sessions, bus, Clock(T0))
    newer = Quote(symbol=BTC, ts=T0 + S, bid=101.0, ask=101.1)
    await feed.on_quote(newer)

    await feed.on_quote(Quote(symbol=BTC, ts=T0, bid=99.0, ask=99.1))

    assert feed.quote(BTC) == newer


async def test_rest_refresh_stores_the_quote_values(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # The REST refresh only recorded timestamps: a stale symbol turned fresh while the
    # stored bid/ask stayed at their old values, which check() then sized against.
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_quote(Quote(symbol=BTC, ts=T0 + M, bid=90.0, ask=90.1))
    clock.now = T0 + M + 62 * S
    await feed.tick()
    assert feed.is_stale(BTC)

    clock.now += 61 * S  # past the REST throttle
    rest = Quote(symbol=BTC, ts=clock.now - 2 * S, bid=99.0, ask=99.1)
    source.latest_quote[BTC] = rest
    await feed.tick()

    assert not feed.is_stale(BTC)
    assert feed.quote(BTC) == rest


async def test_older_rest_quote_does_not_replace_a_newer_stream_quote(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0))
    stream = Quote(symbol=BTC, ts=T0 + 30 * S, bid=101.0, ask=101.1)
    await feed.on_quote(stream)

    clock.now = T0 + 30 * S + 61 * S
    source.latest_quote[BTC] = Quote(symbol=BTC, ts=T0 + 10 * S, bid=99.0, ask=99.1)
    await feed.tick()

    assert feed.quote(BTC) == stream


async def test_invalid_rest_quote_leaves_the_symbol_stale(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0))

    clock.now = T0 + M + 90 * S
    source.latest_quote[BTC] = Quote(symbol=BTC, ts=clock.now - 5 * S, bid=99.2, ask=99.1)
    await feed.tick()

    assert feed.is_stale(BTC)
    assert feed.quote(BTC) is None


async def test_symbol_goes_stale_once_and_recovers(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    await feed.on_bar(bar(0))
    assert not feed.is_stale(BTC)

    clock.now = T0 + M + 61 * S
    await feed.tick()
    clock.now += S
    await feed.tick()
    assert feed.is_stale(BTC)

    await feed.on_bar(bar(2))
    await feed.delivered()
    await bus.drain()

    assert not feed.is_stale(BTC)
    types = await event_types(sessions)
    assert types.count("SymbolStale") == 1
    assert "SymbolFresh" in types


async def test_never_seen_symbol_is_stale(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    assert make_feed(FakeSource(), sessions, bus, Clock(T0)).is_stale("ETH/USD")


async def test_rest_refresh_prevents_false_stale_on_a_quiet_market(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0))

    clock.now = T0 + M + 90 * S
    source.latest_quote[BTC] = Quote(symbol=BTC, ts=clock.now - 5 * S, bid=99.0, ask=99.1)
    await feed.tick()

    assert not feed.is_stale(BTC)
    await feed.delivered()
    assert "SymbolStale" not in await event_types(sessions)


async def test_rest_refresh_is_throttled(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0))

    clock.now = T0 + M + 61 * S
    for _ in range(30):  # 30 ticks within one stale window
        await feed.tick()
        clock.now += S

    assert source.latest_calls == 1


class BrokenLatest(FakeSource):
    async def latest(self, symbol: str) -> Latest:
        raise ConnectionError("rest down")


async def test_rest_refresh_failure_is_logged_not_raised(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(BrokenLatest(), sessions, bus, clock)
    await feed.on_bar(bar(0))

    clock.now = T0 + M + 120 * S
    await feed.tick()

    assert feed.is_stale(BTC)


async def test_density_is_logged_per_hour(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    buf = io.StringIO()
    configure_logging(stream=buf)
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    await feed.tick()
    for i in range(3):
        await feed.on_bar(bar(i))

    clock.now = T0 + timedelta(hours=1, seconds=5)
    await feed.tick()

    lines = [json.loads(line) for line in buf.getvalue().splitlines()]
    (density,) = [ln for ln in lines if ln["event"] == "feed.density"]
    assert density["bars_per_symbol"] == {BTC: 3}
    assert density["hour"] == T0.isoformat()


def test_events_are_typed() -> None:
    assert BarClosed(symbol=BTC, timeframe="1m", bar_ts=T0, close=1.0).payload()["symbol"] == BTC
    assert SymbolStale(symbol=BTC, age_s=61.0).payload() == {"symbol": BTC, "age_s": 61.0}
    assert SymbolFresh(symbol=BTC).payload() == {"symbol": BTC}
    assert FeedConnected().payload() == {}
    assert FeedDisconnected().payload() == {}


# --- regressions from the PR #10 re-review ---------------------------------------


async def test_rest_corrections_replace_pending_stream_values(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, announced: list[BarClosed]
) -> None:
    # The verification only merged minutes the stream lacked; a REST correction for a
    # minute the stream already delivered was ignored by the aggregate and the DB.
    clock = Clock(T0 + M)
    source = FakeSource([bar(0, 200)])  # REST says close 200
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0, 100))  # stream said close 100

    clock.now = T0 + 5 * M + GRACE
    await feed.tick()
    await feed.delivered()
    await bus.drain()

    (five,) = feed.history(BTC, "5m")
    assert five.close == 200
    async with sessions() as s:
        (stored,) = await repo.get_bars(s, BTC, "1m", since=T0)
    assert stored.close == 200
    assert [e.timeframe for e in announced].count("1m") == 1  # no second 1m announcement


async def test_recovered_bar_refreshes_price_age(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # A bar recovered by verification was persisted and announced, but the symbol stayed
    # stale because only stream input updated the price age.
    clock = Clock(T0 + M)
    source = BrokenLatest([bar(0), bar(4, 104)])  # latest() fails; history() works
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0))
    await feed.tick()

    clock.now = T0 + 2 * M + 2 * S
    await feed.tick()
    assert feed.is_stale(BTC)

    clock.now = T0 + 5 * M + GRACE  # minute-4 bar ended 20 s ago (< 60 s)
    await feed.tick()
    await feed.delivered()
    await bus.drain()

    assert not feed.is_stale(BTC)
    assert "SymbolFresh" in await event_types(sessions)


async def test_subscribers_see_fresh_state_when_recovered_bars_arrive(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # PR #10 third review: _stale was cleared only after the recovered bars had been
    # announced, so a subscriber (the scanner) saw is_stale() == True for a fresh bar.
    eth = "ETH/USD"
    clock = Clock(T0 + M)
    source = BrokenLatest([bar(0), bar(4, 104), bar(0, symbol=eth), bar(4, 14, symbol=eth)])
    feed = make_feed(source, sessions, bus, clock, symbols=(BTC, eth))
    seen: list[tuple[str, str, bool]] = []

    async def on_closed(e: BarClosed) -> None:
        seen.append((e.symbol, e.timeframe, feed.is_stale(e.symbol)))

    bus.subscribe(BarClosed, on_closed)
    await feed.on_bar(bar(0))
    await feed.on_bar(bar(0, symbol=eth))
    await feed.tick()
    clock.now = T0 + 2 * M + 2 * S
    await feed.tick()
    assert feed.is_stale(BTC) and feed.is_stale(eth)
    await feed.delivered()
    await bus.drain()
    seen.clear()

    clock.now = T0 + 5 * M + GRACE
    await feed.tick()
    await feed.delivered()
    await bus.drain()

    assert {(s, tf) for s, tf, _ in seen} >= {(BTC, "5m"), (eth, "5m"), (BTC, "1m"), (eth, "1m")}
    assert all(not stale for _, _, stale in seen), seen
    types = await event_types(sessions)
    last_fresh = max(i for i, t in enumerate(types) if t == "SymbolFresh")
    first_recovered = min(
        i for i, t in enumerate(types) if t == "BarClosed" and i > types.index("SymbolStale")
    )
    assert last_fresh < first_recovered  # freshness is announced before the recovered bars


async def test_subscribers_see_fresh_state_for_a_live_bar_ending_a_stale_spell(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # Same ordering bug on the stream path: the 1m bar was announced before the symbol
    # was marked fresh.
    clock = Clock(T0 + M)
    feed = make_feed(BrokenLatest(), sessions, bus, clock)
    seen: list[bool] = []

    async def on_closed(e: BarClosed) -> None:
        seen.append(feed.is_stale(e.symbol))

    await feed.on_bar(bar(0))
    await feed.tick()
    clock.now = T0 + 2 * M + 2 * S
    await feed.tick()
    assert feed.is_stale(BTC)
    await feed.delivered()  # bar 0's event goes out before the subscription
    bus.subscribe(BarClosed, on_closed)

    clock.now = T0 + 3 * M + 2 * S
    await feed.on_bar(bar(2))
    await feed.delivered()
    await bus.drain()

    assert seen == [False]


async def test_quote_and_last_price_include_pending_minutes(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 30 * M + GRACE)
    feed = make_feed(FakeSource([bar(i, 100 + i) for i in range(30)]), sessions, bus, clock)
    await feed.backfill()
    assert feed.last_price(BTC) == 129
    assert feed.quote(BTC) is None
    await feed.on_bar(bar(30, 150))  # live: pending, not in history yet
    q = Quote(symbol=BTC, ts=clock.now, bid=149.9, ask=150.1)
    await feed.on_quote(q)
    assert feed.last_price(BTC) == 150
    assert feed.quote(BTC) == q
    assert feed.last_price("ETH/USD") is None


# --- bar validation (WP 1.R1a-bars) --------------------------------------------------
# A NaN close became a NaN last_price and reached indicators and the Scanner; a bad bar
# was also persisted, resampled and refreshed price age. bar(m) has high 101, low 99.

INVALID_BARS = pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"close": NAN}, "non-finite"),
        ({"high": INF}, "non-finite"),
        ({"low": -INF}, "non-finite"),
        ({"volume": NAN}, "non-finite"),
        ({"open": 0.0}, "non-positive"),
        ({"low": -1.0}, "non-positive"),
        ({"volume": -1.0}, "negative volume"),
        ({"high": 98.0}, "high < low"),
    ],
    ids=[
        "nan-close",
        "inf-high",
        "neg-inf-low",
        "nan-volume",
        "zero-open",
        "negative-low",
        "negative-volume",
        "inverted-range",
    ],
)


def bad(minute: int, change: dict[str, float], price: float = 100.0) -> Bar:
    return bar(minute, price).model_copy(update=change)


def rejections(logs: list[MutableMapping[str, Any]]) -> list[tuple[object, object]]:
    return [(ln["source"], ln["reason"]) for ln in logs if ln["event"] == "feed.bar_rejected"]


@INVALID_BARS
async def test_invalid_stream_bar_is_dropped_and_does_not_refresh(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    announced: list[BarClosed],
    change: dict[str, float],
    reason: str,
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    await feed.on_bar(bar(0))

    with capture_logs() as logs:
        await feed.on_bar(bad(1, change))
    await feed.delivered()
    await bus.drain()

    assert rejections(logs) == [("stream", reason)]
    assert await bar_count(sessions) == 1
    assert [e.bar_ts for e in announced] == [T0]
    assert feed.last_price(BTC) == 100
    clock.now = T0 + M + 61 * S  # 61 s after the last *valid* bar ended
    await feed.tick()
    assert feed.is_stale(BTC)


async def test_invalid_late_bar_is_not_persisted(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource([bar(0)]), sessions, bus, clock)
    await feed.on_bar(bar(0))
    clock.now = T0 + 5 * M + GRACE
    await feed.tick()

    with capture_logs() as logs:
        await feed.on_bar(bad(3, {"close": NAN}))

    assert rejections(logs) == [("stream", "non-finite")]
    assert feed.late_bars == 0
    assert await bar_count(sessions) == 1


async def test_invalid_rest_bar_does_not_replace_the_stream_bar(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # REST is authoritative only for bars that pass validation.
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource([bad(0, {"close": NAN})]), sessions, bus, clock)
    await feed.on_bar(bar(0, 100))

    clock.now = T0 + 5 * M + GRACE
    with capture_logs() as logs:
        await feed.tick()

    assert rejections(logs) == [("rest", "non-finite")]
    assert "feed.bar_corrected" not in [ln["event"] for ln in logs]
    (five,) = feed.history(BTC, "5m")
    assert five.close == 100
    async with sessions() as s:
        (stored,) = await repo.get_bars(s, BTC, "1m", since=T0)
    assert stored.close == 100


async def test_invalid_rest_bar_is_not_recovered(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, announced: list[BarClosed]
) -> None:
    # No stream bar for minute 2: the bad REST bar leaves it missing, like a sparse minute.
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource([bar(0), bad(2, {"high": 98.0})]), sessions, bus, clock)
    await feed.on_bar(bar(0))

    clock.now = T0 + 5 * M + GRACE
    with capture_logs() as logs:
        await feed.tick()
    await feed.delivered()
    await bus.drain()

    assert rejections(logs) == [("rest", "high < low")]
    assert await bar_count(sessions) == 1
    assert [e.bar_ts for e in announced if e.timeframe == "1m"] == [T0]
    (five,) = feed.history(BTC, "5m")
    assert (five.high, five.low, five.volume) == (101, 99, 1.0)


async def test_backfill_drops_invalid_fetched_bars(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 30 * M + GRACE)
    fetched = [bar(i, 100 + i) for i in range(29)] + [bad(29, {"close": NAN}, 129)]
    feed = make_feed(FakeSource(fetched), sessions, bus, clock)

    with capture_logs() as logs:
        await feed.backfill()

    assert rejections(logs) == [("rest", "non-finite")]
    assert await bar_count(sessions) == 29
    assert len(feed.history(BTC, "1m")) == 29
    assert feed.last_price(BTC) == 128


async def test_backfill_ignores_invalid_rows_already_in_the_db(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # A row persisted before validation existed, for a minute REST no longer serves.
    async with sessions() as s:
        await repo.upsert_bars(s, [bad(29, {"close": -1.0}, 129)])
    clock = Clock(T0 + 30 * M + GRACE)
    feed = make_feed(FakeSource([bar(i, 100 + i) for i in range(29)]), sessions, bus, clock)

    with capture_logs() as logs:
        await feed.backfill()

    assert rejections(logs) == [("db", "non-positive")]
    assert len(feed.history(BTC, "1m")) == 29
    assert feed.last_price(BTC) == 128
    await feed.tick()  # minute 28 ended 80 s ago; the bad row must not count as price age
    assert feed.is_stale(BTC)


async def test_invalid_latest_rest_bar_leaves_the_symbol_stale(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0))

    clock.now = T0 + M + 90 * S
    source.latest_bar[BTC] = bad(1, {"close": NAN})  # would end 30 s ago
    with capture_logs() as logs:
        await feed.tick()

    assert rejections(logs) == [("rest", "non-finite")]
    assert feed.is_stale(BTC)


async def test_valid_rest_quote_is_kept_when_the_latest_rest_bar_is_invalid(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # PR #19 review: bar and quote from one REST refresh are validated independently.
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0))

    clock.now = T0 + M + 90 * S
    source.latest_bar[BTC] = bad(1, {"close": NAN})
    quote = Quote(symbol=BTC, ts=clock.now - 5 * S, bid=99.0, ask=99.1)
    source.latest_quote[BTC] = quote
    with capture_logs() as logs:
        await feed.tick()

    assert rejections(logs) == [("rest", "non-finite")]
    assert feed.quote(BTC) == quote
    assert not feed.is_stale(BTC)  # fresh from the quote, not from the bad bar


async def test_valid_latest_rest_bar_refreshes_price_age(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    await feed.on_bar(bar(0))

    clock.now = T0 + M + 90 * S
    source.latest_bar[BTC] = bar(1)  # ended 30 s ago
    await feed.tick()

    assert not feed.is_stale(BTC)


async def test_zero_volume_bar_is_accepted(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # Sparse crypto minutes really do report volume 0.
    feed = make_feed(FakeSource(), sessions, bus, Clock(T0 + M))

    with capture_logs() as logs:
        await feed.on_bar(bad(0, {"volume": 0.0}))

    assert rejections(logs) == []
    assert await bar_count(sessions) == 1
    assert feed.last_price(BTC) == 100


async def test_price_age_is_seconds_since_the_newest_valid_quote_or_bar(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    assert feed.price_age_s(BTC) is None

    await feed.on_quote(Quote(symbol=BTC, ts=T0 + M, bid=90.0, ask=90.1))
    assert feed.price_age_s(BTC) == 0.0
    clock.now = T0 + M + 5 * S
    assert feed.price_age_s(BTC) == 5.0

    await feed.on_quote(Quote(symbol=BTC, ts=T0 + M + 4 * S, bid=95.0, ask=94.0))  # crossed
    assert feed.price_age_s(BTC) == 5.0

    clock.now = T0 + 3 * M + 5 * S
    await feed.on_bar(bar(2, 100))  # a newer bar end moves the observation forward
    assert feed.price_age_s(BTC) == (clock.now - (bar(2, 100).ts + M)).total_seconds()


# --- last_trade: newest *traded* 1m bar ----------------------------------------------


def vbar(minute: int, price: float, volume: float) -> Bar:
    return bar(minute, price).model_copy(update={"volume": volume})


async def test_last_trade_skips_a_newer_empty_bar(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 30 * M + GRACE)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    await feed.on_bar(vbar(30, 100, 1))  # pending: at or after the finalized window
    await feed.on_bar(vbar(31, 101, 0))
    assert feed.last_trade(BTC) == (100.0, T0 + 31 * M)


async def test_last_trade_none_with_only_empty_bars_or_none(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 30 * M + GRACE)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    assert feed.last_trade("ETH/USD") is None
    assert feed.last_trade(BTC) is None
    await feed.on_bar(vbar(30, 100, 0))
    await feed.on_bar(vbar(31, 101, 0))
    assert feed.last_trade(BTC) is None


async def test_last_trade_found_deep_in_verified_history(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 30 * M + GRACE)
    source = FakeSource([vbar(0, 100, 1), vbar(1, 101, 0), vbar(2, 102, 0)])
    feed = make_feed(source, sessions, bus, clock)
    await feed.backfill()
    assert feed.history(BTC, "1m")[-1].volume == 0  # the newest verified bar is empty
    assert feed.last_trade(BTC) == (100.0, T0 + M)


async def test_last_trade_found_among_pending_bars(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 30 * M + GRACE)
    feed = make_feed(FakeSource([vbar(0, 100, 1)]), sessions, bus, clock)
    await feed.backfill()
    clock.now = T0 + 33 * M
    await feed.on_bar(vbar(32, 102, 1))
    await feed.on_bar(vbar(33, 103, 0))
    assert feed.last_trade(BTC) == (102.0, T0 + 33 * M)


async def test_last_trade_survives_backfill(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 30 * M + GRACE)
    feed = make_feed(FakeSource([vbar(0, 100, 2.5), vbar(1, 101, 0)]), sessions, bus, clock)
    await feed.backfill()
    assert feed.last_trade(BTC) == (100.0, T0 + M)


# A stream bar arriving after its window was finalised is persisted but not resampled;
# it must still count as the newest trade for risk pricing (Codex review of PR #54).


async def late_feed(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus, bars: Sequence[Bar]
) -> MarketFeed:
    """Backfilled at 12:05:20: the window up to 12:05 is final, so 12:00-12:04 are late."""
    feed = make_feed(FakeSource(bars), sessions, bus, Clock(T0 + 5 * M + GRACE))
    await feed.backfill()
    return feed


async def test_last_trade_includes_a_late_traded_bar(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    feed = await late_feed(sessions, bus, [vbar(3, 100, 1)])
    await feed.on_bar(vbar(4, 104, 1))
    assert feed.late_bars == 1
    assert feed.last_trade(BTC) == (104.0, T0 + 5 * M)
    assert feed.history(BTC, "5m")[-1].close == 100  # signals are unchanged


async def test_an_older_late_bar_does_not_displace_a_newer_trade(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    feed = await late_feed(sessions, bus, [vbar(1, 100, 1)])
    await feed.on_bar(vbar(4, 104, 1))
    await feed.on_bar(vbar(3, 90, 1))  # late and older than the late 12:04
    await feed.on_bar(vbar(0, 80, 1))  # late and older than the verified 12:01
    assert feed.last_trade(BTC) == (104.0, T0 + 5 * M)


async def test_the_finalised_bar_wins_a_same_minute_tie_with_a_late_bar(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    """A finalised minute wins (REST is authoritative within verification); the stream
    sends `bars`, not `updatedBars`, so a late stream bar of that minute is no newer
    correction."""
    feed = await late_feed(sessions, bus, [vbar(3, 100, 1)])
    with capture_logs() as logs:
        await feed.on_bar(vbar(3, 101, 1))  # same minute as the finalised bar
    assert feed.late_bars == 1
    assert [ln["event"] for ln in logs] == ["feed.late_bar", "feed.late_bar_ignored"]
    assert feed.last_trade(BTC) == (100.0, T0 + 4 * M)
    assert (await stored_bar(sessions, 3)).close == 100  # the DB keeps the finalised row
    await feed.on_bar(vbar(4, 104, 1))  # a newer minute still wins
    assert feed.last_trade(BTC) == (104.0, T0 + 5 * M)
    await feed.on_bar(vbar(4, 105, 1))  # a repeat of the late 12:04: the last one kept
    assert feed.last_trade(BTC) == (105.0, T0 + 5 * M)
    assert (await stored_bar(sessions, 4)).close == 105


async def test_a_late_empty_bar_changes_no_trade(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    feed = await late_feed(sessions, bus, [vbar(3, 100, 1)])
    await feed.on_bar(vbar(4, 104, 0))
    assert feed.late_bars == 1
    assert feed.last_trade(BTC) == (100.0, T0 + 4 * M)
    assert (await stored_bar(sessions, 4)).volume == 0  # a missing minute is filled


async def stored_bar(sessions: async_sessionmaker[AsyncSession], minute: int) -> Bar:
    async with sessions() as s:
        (row,) = await repo.get_bars(
            s, BTC, "1m", since=T0 + minute * M, until=T0 + (minute + 1) * M
        )
    return row


async def test_a_finalised_empty_minute_beats_a_late_trade_of_that_minute(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    """Codex re-review A: the verified empty 12:04 already covers that minute, so the
    late traded 12:03 is the newest trade."""
    feed = await late_feed(sessions, bus, [vbar(4, 99, 0)])
    await feed.on_bar(vbar(3, 103, 1))
    await feed.on_bar(vbar(4, 104, 1))
    assert feed.last_trade(BTC) == (103.0, T0 + 4 * M)
    row = await stored_bar(sessions, 4)
    assert (row.close, row.volume) == (99, 0)  # the DB keeps the verified empty bar


async def test_a_late_empty_repeat_falls_back_to_the_earlier_late_trade(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    """Codex re-review B: with no finalised bar for 12:03/12:04, an empty repeat of the
    late 12:04 removes its trade, and the late 12:03 is the newest trade again."""
    feed = await late_feed(sessions, bus, [])
    await feed.on_bar(vbar(3, 103, 1))
    await feed.on_bar(vbar(4, 104, 1))
    assert feed.last_trade(BTC) == (104.0, T0 + 5 * M)
    await feed.on_bar(vbar(4, 104, 0))
    assert feed.last_trade(BTC) == (103.0, T0 + 4 * M)
    assert (await stored_bar(sessions, 4)).volume == 0  # DB and last_trade agree
    assert feed.late_bars == 3


async def test_a_late_bar_older_than_memory_only_fills_a_missing_db_row(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    """Older than the in-memory window, a minute can't be classified: never overwrite
    its DB row, never use it for risk pricing (it can't beat newer data anyway)."""
    async with sessions() as s:
        await repo.upsert_bars(s, [vbar(-30 * 60, 90, 1)])  # 30 h back: past backfill
    feed = await late_feed(sessions, bus, [])
    await feed.on_bar(vbar(-30 * 60, 95, 0))  # same minute: row kept
    await feed.on_bar(vbar(-31 * 60, 80, 1))  # missing minute: inserted
    assert feed.late_bars == 2
    row = await stored_bar(sessions, -30 * 60)
    assert (row.close, row.volume) == (90, 1)
    assert (await stored_bar(sessions, -31 * 60)).close == 80
    assert feed.last_trade(BTC) is None
    assert feed.late_minutes(BTC) == 0


async def test_late_bar_older_than_window_write_failure_is_logged_not_raised(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    feed = await late_feed(sessions, bus, [])
    old = vbar(-31 * 60, 80, 1)
    writes = Writes(monkeypatch, lambda b: b.ts == old.ts)
    with capture_logs() as logs:
        await feed.on_bar(old)  # must not raise
    assert writes.failed == [old]
    (entry,) = [e for e in logs if e["event"] == "feed.bar_write_failed"]
    assert entry["late"] is True
    assert (entry["symbol"], entry["ts"]) == (BTC, old.ts.isoformat())
    assert "alpaca_stream.bar_handler_failed" not in [e["event"] for e in logs]
    assert feed.late_minutes(BTC) == 0


async def test_late_traded_missing_minute_not_added_to_late_on_write_failure(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    feed = await late_feed(sessions, bus, [vbar(1, 100, 1)])
    await feed.on_bar(vbar(3, 103, 1))  # write ok: a late traded minute
    assert feed.late_minutes(BTC) == 1
    assert feed.last_trade(BTC) == (103.0, T0 + 4 * M)

    writes = Writes(monkeypatch, lambda b: b.ts == T0 + 4 * M)
    with capture_logs() as logs:
        await feed.on_bar(vbar(4, 104, 1))  # write fails

    assert len(writes.failed) == 1
    assert [e["late"] for e in logs if e["event"] == "feed.bar_write_failed"] == [True]
    assert feed.late_minutes(BTC) == 1
    assert feed.last_trade(BTC) == (103.0, T0 + 4 * M)


async def test_late_empty_missing_minute_still_removes_trade_on_write_failure(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    feed = await late_feed(sessions, bus, [vbar(1, 100, 1)])
    await feed.on_bar(vbar(4, 104, 1))  # write ok
    assert feed.last_trade(BTC) == (104.0, T0 + 5 * M)

    writes = Writes(monkeypatch, lambda b: b.volume == 0)
    await feed.on_bar(vbar(4, 104, 0))  # empty version, write fails

    assert len(writes.failed) == 1
    assert feed.late_minutes(BTC) == 0
    assert feed.last_trade(BTC) == (100.0, T0 + 2 * M)


async def test_a_failed_startup_history_request_keeps_finalised_rows_protected(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    """Restart whose backfill fails (the runtime logs it and keeps streaming): the
    window is not known yet, so a late bar must not overwrite a finalised DB row nor
    count for `last_trade` (Codex review of PR #54)."""
    clock = Clock(T0 + 5 * M + GRACE)
    first = make_feed(FakeSource([vbar(4, 99, 0)]), sessions, bus, clock)
    await first.backfill()  # feed 1 finalised 12:04 as (99, volume 0) in the journal
    source = FakeSource()
    source.fail_history = True
    second = make_feed(source, sessions, bus, clock)  # restart, shared journal
    with pytest.raises(ConnectionError):
        await second.backfill()
    await second.on_bar(vbar(4, 104, 1))  # late 12:04
    assert second.late_bars == 1
    row = await stored_bar(sessions, 4)
    assert (row.close, row.volume) == (99, 0)
    assert second.last_trade(BTC) is None
    assert second.late_minutes(BTC) == 0


async def test_a_backfill_that_fails_after_the_fetch_keeps_late_bars_insert_only(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The REST fetch and upsert succeeded but the reload of a later symbol fails: the
    window still counts as unknown (the failing symbol comes first, so BTC's history
    stays empty)."""
    eth = "ETH/USD"
    clock = Clock(T0 + 5 * M + GRACE)
    first = make_feed(FakeSource([vbar(4, 99, 0)]), sessions, bus, clock)
    await first.backfill()
    source = FakeSource([vbar(4, 99, 0)])
    second = make_feed(source, sessions, bus, clock, symbols=(eth, BTC))
    real_get_bars = repo.get_bars

    async def get_bars(session: AsyncSession, symbol: str, *args: Any, **kw: Any) -> list[Bar]:
        if symbol == eth:
            raise OSError("db down")
        return await real_get_bars(session, symbol, *args, **kw)

    monkeypatch.setattr(repo, "get_bars", get_bars)
    with pytest.raises(OSError):
        await second.backfill()
    monkeypatch.undo()
    await second.on_bar(vbar(4, 104, 1))
    row = await stored_bar(sessions, 4)
    assert (row.close, row.volume) == (99, 0)
    assert second.last_trade(BTC) is None


async def test_late_minutes_are_pruned_once_they_can_never_win(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0 + 5 * M + GRACE)
    feed = make_feed(FakeSource([vbar(0, 100, 1)]), sessions, bus, clock)
    await feed.backfill()
    for minute in (1, 2, 3):
        await feed.on_bar(vbar(minute, 100 + minute, 1))
    assert feed.late_minutes(BTC) == 3
    await feed.on_bar(vbar(2, 102, 0))  # an empty repeat leaves no trade to keep
    assert feed.late_minutes(BTC) == 2
    # A finalised traded 12:07 makes every late minute (all before it) unable to win.
    clock.now = T0 + 7 * M
    await feed.on_bar(vbar(7, 107, 1))
    clock.now = T0 + 10 * M + GRACE
    await feed.tick()
    assert feed.late_minutes(BTC) == 0
    assert feed.last_trade(BTC) == (107.0, T0 + 8 * M)


async def test_late_minutes_are_capped_per_symbol(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    feed = await late_feed(sessions, bus, [])
    n = LATE_MINUTES_CAP + 5
    for minute in range(-n, 0):  # all late, newest last
        await feed.on_bar(vbar(minute, 1000 + minute, 1))
    assert feed.late_minutes(BTC) == LATE_MINUTES_CAP
    assert feed.last_trade(BTC) == (999.0, T0)


# --- event queue and delivery worker (WP 1.6d-1 spec 3.1) ---------------------------


class ScriptedBus(EventBus):
    """The real bus. Publish attempt n (1-based) waits while `hold[n]` is unset, then fails
    under the bus lock (as a failed event write does) if n is in `fail`."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        super().__init__(sessions)
        self.attempts: list[str] = []
        self.attempt_times: list[float] = []
        self.fail: set[int] = set()
        self.hold: dict[int, asyncio.Event] = {}
        self.holding = asyncio.Event()

    async def publish(self, event: DomainEvent) -> None:
        self.attempts.append(type(event).__name__)
        self.attempt_times.append(asyncio.get_running_loop().time())
        n = len(self.attempts)
        release = self.hold.get(n)
        if release is not None:
            self.holding.set()
            await release.wait()
        if n in self.fail:
            async with self._lock:
                raise ConnectionError("journal down")
        await super().publish(event)


@pytest.fixture
async def sbus(sessions: async_sessionmaker[AsyncSession]) -> AsyncIterator[ScriptedBus]:
    b = ScriptedBus(sessions)
    yield b
    await stop_workers()
    await b.close()


@pytest.fixture
async def received(sbus: ScriptedBus) -> list[DomainEvent]:
    events: list[DomainEvent] = []

    async def on_event(e: DomainEvent) -> None:
        events.append(e)

    sbus.subscribe(DomainEvent, on_event)
    return events


def label(e: DomainEvent) -> str:
    """`BarClosed BTC/USD 5m 0` (minutes after T0), `SymbolStale ETH/USD`, `FeedConnected`."""
    if isinstance(e, BarClosed):
        return f"BarClosed {e.symbol} {e.timeframe} {int((e.bar_ts - T0) / M)}"
    symbol = getattr(e, "symbol", None)
    return type(e).__name__ if symbol is None else f"{type(e).__name__} {symbol}"


async def settle(feed: MarketFeed, bus: EventBus) -> None:
    await feed.delivered()
    await bus.drain()


async def until(predicate: Callable[[], bool]) -> None:
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.001)


async def make_stale(feed: MarketFeed, clock: Clock) -> None:
    """BTC: bar 0 at 12:01, then 62 s without input: the tick marks it stale."""
    await feed.on_bar(bar(0))
    clock.now = T0 + M + 62 * S
    await feed.tick()
    assert feed.is_stale(BTC)


def test_delivery_constants_are_the_spec_values() -> None:
    assert (PUBLISH_RETRY_S, PUBLISH_LOG_EVERY_S, DELIVERY_STALL_S) == (1.0, 60.0, 30.0)
    assert inspect.signature(MarketFeed).parameters["publish_retry_s"].default == PUBLISH_RETRY_S


async def test_events_go_through_the_queue_in_decision_order(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus, received: list[DomainEvent]
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, sbus, clock)
    await make_stale(feed, clock)

    await feed.on_bar(bar(2))
    await settle(feed, sbus)

    assert [label(e) for e in received] == [
        "BarClosed BTC/USD 1m 0",
        "FeedConnected",
        "SymbolStale BTC/USD",
        "SymbolFresh BTC/USD",  # freshness first, then the bar that ended the stale spell
        "BarClosed BTC/USD 1m 2",
    ]


async def test_failed_on_bar_publish_is_delivered_on_the_next_drain(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus, received: list[DomainEvent]
) -> None:
    sbus.fail = {1}
    feed = make_feed(FakeSource(), sessions, sbus, Clock(T0 + M), publish_retry_s=0.05)

    await feed.on_bar(bar(0))
    await settle(feed, sbus)

    assert [label(e) for e in received] == ["BarClosed BTC/USD 1m 0"]
    assert sbus.attempts == ["BarClosed", "BarClosed"]
    assert sbus.attempt_times[1] - sbus.attempt_times[0] >= 0.05  # the back-off
    assert await event_types(sessions) == ["BarClosed"]


async def test_failed_symbol_fresh_keeps_its_place_ahead_of_bars(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus, received: list[DomainEvent]
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, sbus, clock)
    await make_stale(feed, clock)
    await settle(feed, sbus)
    sbus.fail = {len(sbus.attempts) + 1}

    await feed.on_bar(bar(2))
    await settle(feed, sbus)

    assert sbus.attempts[-3:] == ["SymbolFresh", "SymbolFresh", "BarClosed"]
    assert [label(e) for e in received][-2:] == ["SymbolFresh BTC/USD", "BarClosed BTC/USD 1m 2"]


async def test_enqueue_while_publishing_keeps_order_and_publishes_nothing_twice(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus, received: list[DomainEvent]
) -> None:
    release = asyncio.Event()
    sbus.hold = {1: release}
    feed = make_feed(FakeSource(), sessions, sbus, Clock(T0 + 3 * M))

    await feed.on_bar(bar(0))
    await sbus.holding.wait()
    await feed.on_bar(bar(1))
    await feed.on_bar(bar(2))
    release.set()
    await settle(feed, sbus)

    assert [label(e) for e in received] == [f"BarClosed BTC/USD 1m {i}" for i in range(3)]
    assert sbus.attempts == ["BarClosed"] * 3
    assert await event_types(sessions) == ["BarClosed"] * 3


async def test_held_publish_does_not_block_quotes_or_the_tick(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus, received: list[DomainEvent]
) -> None:
    eth = "ETH/USD"
    release = asyncio.Event()
    sbus.hold = {1: release}
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource([bar(0)]), sessions, sbus, clock, symbols=(BTC, eth))
    await feed.on_bar(bar(0))
    await sbus.holding.wait()  # the worker is inside publish() with the 1m bar

    clock.now = T0 + 5 * M + GRACE
    quote = Quote(symbol=BTC, ts=clock.now, bid=99.0, ask=99.1)
    await asyncio.wait_for(feed.on_quote(quote), timeout=1)
    assert feed.quote(BTC) == quote
    await asyncio.wait_for(feed.tick(), timeout=1)
    assert [b.ts for b in feed.history(BTC, "5m")] == [T0]  # finalised
    assert feed.is_stale(eth) and not feed.is_stale(BTC)
    assert received == []  # nothing delivered yet

    release.set()
    await settle(feed, sbus)
    assert [label(e) for e in received] == [
        "BarClosed BTC/USD 1m 0",
        "FeedConnected",
        "BarClosed BTC/USD 5m 0",
        "SymbolStale ETH/USD",
    ]


async def test_reconnect_while_a_publish_is_held_does_not_delay_the_tick(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus, received: list[DomainEvent]
) -> None:
    release = asyncio.Event()
    sbus.hold = {1: release}
    source = FakeSource()
    feed = make_feed(source, sessions, sbus, Clock(T0))
    await feed.tick()  # connected: its FeedConnected is held
    await sbus.holding.wait()

    source.is_connected = False
    await asyncio.wait_for(feed.tick(), timeout=1)
    source.is_connected = True
    await asyncio.wait_for(feed.tick(), timeout=1)
    release.set()
    await settle(feed, sbus)

    assert [label(e) for e in received if type(e).__name__.startswith("Feed")] == [
        "FeedConnected",
        "FeedDisconnected",
        "FeedConnected",
    ]


@pytest.mark.parametrize("failing", ["first", "middle"])
async def test_failed_publish_in_the_finalise_batch_keeps_history_and_events_exact(
    sessions: async_sessionmaker[AsyncSession],
    sbus: ScriptedBus,
    received: list[DomainEvent],
    failing: str,
) -> None:
    # PLAN §4: two symbols close the same window. The stream sent minutes 0-1, REST adds 2-4:
    # the batch is 6 recovered 1m bars, then 2 5m bars.
    eth = "ETH/USD"
    symbols = (BTC, eth)
    rest = [bar(i, symbol=s) for i in range(15) for s in symbols]
    clock = Clock(T0 + 2 * M)
    feed = make_feed(FakeSource(rest), sessions, sbus, clock, symbols, ("5m", "15m"))
    for i in range(2):
        for s in symbols:
            await feed.on_bar(bar(i, symbol=s))
    await feed.tick()  # connected, nothing due
    await settle(feed, sbus)
    first = len(sbus.attempts) + 1
    sbus.fail = {first if failing == "first" else first + 3}

    clock.now = T0 + 5 * M + GRACE
    await feed.tick()
    await settle(feed, sbus)

    assert len(sbus.attempts) == first + 8  # 8 events, one retried
    for s in symbols:
        assert [b.ts for b in feed.history(s, "1m")] == [T0 + i * M for i in range(5)]
        assert [b.ts for b in feed.history(s, "5m")] == [T0]
        bars = [label(e) for e in received if isinstance(e, BarClosed) and e.symbol == s]
        assert bars == [f"BarClosed {s} 1m {i}" for i in range(5)] + [f"BarClosed {s} 5m 0"]
    # The still open 15m bucket holds every minute once: closing it sums 15 minutes.
    for end in (10, 15):
        clock.now = T0 + end * M + GRACE
        await feed.tick()
    for s in symbols:
        (fifteen,) = feed.history(s, "15m")
        assert (fifteen.ts, fifteen.volume) == (T0, 15.0)


async def test_publish_failed_logs_at_most_once_per_60_s_then_recovered(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus, received: list[DomainEvent]
) -> None:
    release = asyncio.Event()
    sbus.fail = {1, 2, 3, 4}
    sbus.hold = {3: release}
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, sbus, clock)
    with capture_logs() as logs:
        await feed.on_bar(bar(0))
        await sbus.holding.wait()  # attempts 1 and 2 failed within the same minute
        clock.now += timedelta(seconds=PUBLISH_LOG_EVERY_S)
        release.set()  # attempt 3 fails 60 s later, attempt 4 right after it
        await settle(feed, sbus)

    failed = [e for e in logs if e["event"] == "feed.publish_failed"]
    assert len(failed) == 2
    assert all(
        (e["log_level"], e["event_type"], e["symbol"], e["queue_len"])
        == ("warning", "BarClosed", BTC, 1)
        for e in failed
    )
    recovered = [e for e in logs if e["event"] == "feed.publish_recovered"]
    assert len(recovered) == 1
    assert [e["event"] for e in logs].index("feed.publish_recovered") > logs.index(failed[-1])
    assert len(sbus.attempts) == 5 and [label(e) for e in received] == ["BarClosed BTC/USD 1m 0"]


async def test_hung_publish_raises_delivery_stalled_and_exits_keep_working(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus
) -> None:
    release = asyncio.Event()
    sbus.hold = {1: release}
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(), sessions, sbus, clock)
    await feed.on_bar(bar(0))
    await sbus.holding.wait()

    with capture_logs() as logs:
        clock.now += timedelta(seconds=DELIVERY_STALL_S)
        await feed.tick()  # 30 s is not yet a stall
        clock.now += S
        quote = Quote(symbol=BTC, ts=clock.now, bid=99.0, ask=99.1)
        await feed.on_quote(quote)
        await feed.tick()
        await feed.tick()  # once per 60 s
    stalled = [e for e in logs if e["event"] == "feed.delivery_stalled"]
    assert [(e["log_level"], e["waited_s"], e["queue_len"]) for e in stalled] == [
        ("error", DELIVERY_STALL_S + 1, 2)  # the held bar and the first tick's FeedConnected
    ]
    assert feed.quote(BTC) == quote and not feed.is_stale(BTC)
    clock.now += 61 * S
    await feed.tick()
    assert feed.is_stale(BTC)  # staleness still tracked while the write hangs
    release.set()
    await feed.delivered()


async def test_stop_delivery_drains_then_stops(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus, received: list[DomainEvent]
) -> None:
    release = asyncio.Event()
    sbus.hold = {1: release}
    feed = make_feed(FakeSource(), sessions, sbus, Clock(T0 + 2 * M))
    worker = _WORKERS[-1]
    await feed.on_bar(bar(0))
    await feed.on_bar(bar(1))
    await sbus.holding.wait()

    with capture_logs() as logs:
        stop = asyncio.create_task(feed.stop_delivery())
        await asyncio.sleep(0.01)
        assert not stop.done()  # waits for the held publish and the event behind it
        release.set()
        await asyncio.wait_for(stop, timeout=1)
    await sbus.drain()

    assert worker.done()
    assert [label(e) for e in received] == ["BarClosed BTC/USD 1m 0", "BarClosed BTC/USD 1m 1"]
    assert "feed.events_dropped" not in [e["event"] for e in logs]


async def test_stop_delivery_stops_at_the_first_failed_publish_and_drops_the_rest(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus, received: list[DomainEvent]
) -> None:
    release = asyncio.Event()
    sbus.hold = {1: release}
    sbus.fail = {1}
    feed = make_feed(FakeSource(), sessions, sbus, Clock(T0 + 3 * M), publish_retry_s=60)
    worker = _WORKERS[-1]
    for i in range(3):
        await feed.on_bar(bar(i))
    await sbus.holding.wait()

    with capture_logs() as logs:
        stop = asyncio.create_task(feed.stop_delivery())
        await asyncio.sleep(0)
        release.set()  # the head fails: no retry, the queue is dropped
        await asyncio.wait_for(stop, timeout=1)

    assert worker.done() and sbus.attempts == ["BarClosed"]
    (dropped,) = [e for e in logs if e["event"] == "feed.events_dropped"]
    assert (dropped["log_level"], dropped["count"]) == ("error", 3)
    await feed.delivered()  # nothing is left in flight
    assert received == []


async def test_stop_delivery_during_the_backoff_returns_at_once(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus
) -> None:
    sbus.fail = {1}
    feed = make_feed(FakeSource(), sessions, sbus, Clock(T0 + M), publish_retry_s=60)
    await feed.on_bar(bar(0))
    await until(lambda: len(sbus.attempts) == 1)
    await asyncio.sleep(0)  # the worker is in its 60 s back-off

    with capture_logs() as logs:
        await asyncio.wait_for(feed.stop_delivery(), timeout=1)

    (dropped,) = [e for e in logs if e["event"] == "feed.events_dropped"]
    assert dropped["count"] == 1 and sbus.attempts == ["BarClosed"]


async def test_delivered_waits_for_an_in_flight_publish(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus
) -> None:
    release = asyncio.Event()
    sbus.hold = {1: release}
    feed = make_feed(FakeSource(), sessions, sbus, Clock(T0 + M))
    await feed.on_bar(bar(0))
    await sbus.holding.wait()

    waiter = asyncio.create_task(feed.delivered())
    await asyncio.sleep(0.01)
    assert not waiter.done()
    release.set()
    await asyncio.wait_for(waiter, timeout=1)
    assert await event_types(sessions) == ["BarClosed"]


async def test_publish_retry_backoff_does_not_hold_the_bus_lock(
    sessions: async_sessionmaker[AsyncSession], sbus: ScriptedBus
) -> None:
    sbus.fail = {1}
    feed = make_feed(FakeSource(), sessions, sbus, Clock(T0 + M), publish_retry_s=60)
    await feed.on_bar(bar(0))
    await until(lambda: len(sbus.attempts) == 1)
    await asyncio.sleep(0)  # the worker is in its 60 s back-off

    async def build(session: AsyncSession) -> DomainEvent:
        return FeedConnected()

    async def verify(session: AsyncSession, event: DomainEvent) -> bool:
        return True

    unit = await asyncio.wait_for(sbus.publish_tx(build, verify), timeout=1)
    assert isinstance(unit, FeedConnected)
    assert await event_types(sessions) == ["FeedConnected"]


# --- write failures (spec 3.1, second half) -------------------------------------------

ETH = "ETH/USD"
PAIR = (BTC, ETH)
TFS = ("5m", "15m")


class Writes:
    """Patches `repo.upsert_bars`: a single-bar write for which `fail(bar)` holds raises,
    at most `times` times (None: every time). Swap `fail` to change the outcome later."""

    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, fail: Callable[[Bar], bool], times: int | None = None
    ) -> None:
        self.fail = fail
        self.times = times
        self.failed: list[Bar] = []
        real = repo.upsert_bars

        async def upsert(
            session: AsyncSession, bars: Sequence[Bar], *, overwrite: bool = True
        ) -> None:
            if (
                len(bars) == 1
                and self.fail(bars[0])
                and (self.times is None or len(self.failed) < self.times)
            ):
                self.failed.append(bars[0])
                raise ConnectionError("db down")
            await real(session, bars, overwrite=overwrite)

        monkeypatch.setattr(repo, "upsert_bars", upsert)


def bars_of(received: list[DomainEvent], symbol: str) -> list[str]:
    return [label(e) for e in received if isinstance(e, BarClosed) and e.symbol == symbol]


async def stored_closes(
    sessions: async_sessionmaker[AsyncSession], symbol: str
) -> dict[int, float]:
    """Minute (after T0) -> close of the 1m rows in the DB."""
    async with sessions() as s:
        rows = await repo.get_bars(s, symbol, "1m", since=T0)
    return {int((b.ts - T0) / M): b.close for b in rows}


def logged(logs: list[MutableMapping[str, Any]], event: str) -> list[tuple[object, ...]]:
    return [(e["log_level"], e["symbol"], e["ts"]) for e in logs if e["event"] == event]


async def test_failed_on_bar_write_is_written_and_announced_by_the_finalise_tick(
    sessions: async_sessionmaker[AsyncSession],
    sbus: ScriptedBus,
    received: list[DomainEvent],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    writes = Writes(monkeypatch, lambda b: b.symbol == BTC and b.ts == T0, times=1)
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource([bar(0, symbol=s) for s in PAIR]), sessions, sbus, clock, PAIR, TFS)
    with capture_logs() as logs:
        for s in PAIR:
            await feed.on_bar(bar(0, symbol=s))  # BTC's write fails: no exception
    await settle(feed, sbus)

    assert writes.failed == [bar(0)]
    assert logged(logs, "feed.bar_write_failed") == [("warning", BTC, T0.isoformat())]
    assert bars_of(received, BTC) == []  # not announced while unpersisted
    assert bars_of(received, ETH) == ["BarClosed ETH/USD 1m 0"]
    assert await stored_closes(sessions, BTC) == {}

    clock.now = T0 + 5 * M + GRACE
    await feed.tick()
    await settle(feed, sbus)

    assert await stored_closes(sessions, BTC) == {0: 100.0}
    assert bars_of(received, BTC) == ["BarClosed BTC/USD 1m 0", "BarClosed BTC/USD 5m 0"]
    assert bars_of(received, ETH) == ["BarClosed ETH/USD 1m 0", "BarClosed ETH/USD 5m 0"]


async def test_failed_write_mid_merge_announces_the_minutes_accepted_before_it(
    sessions: async_sessionmaker[AsyncSession],
    sbus: ScriptedBus,
    received: list[DomainEvent],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The stream sent minute 0; REST adds 1-4 and the write of BTC minute 3 fails. Today the
    # failure raised out of the tick: minutes 1-2 sat in `_pending` unannounced for good.
    Writes(monkeypatch, lambda b: b.symbol == BTC and b.ts == T0 + 3 * M, times=1)
    rest = [bar(i, symbol=s) for i in range(5) for s in PAIR]
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(rest), sessions, sbus, clock, PAIR, TFS)
    for s in PAIR:
        await feed.on_bar(bar(0, symbol=s))
    await feed.tick()  # connected, nothing due

    clock.now = T0 + 5 * M + GRACE
    await feed.tick()
    await settle(feed, sbus)

    for s in PAIR:
        assert bars_of(received, s) == [f"BarClosed {s} 1m {i}" for i in range(5)] + [
            f"BarClosed {s} 5m 0"
        ]
        assert [b.ts for b in feed.history(s, "1m")] == [T0 + i * M for i in range(5)]
    assert sorted(await stored_closes(sessions, BTC)) == [0, 1, 2, 4]
    assert sorted(await stored_closes(sessions, ETH)) == [0, 1, 2, 3, 4]


async def test_minute_still_unpersisted_at_close_is_logged_kept_and_announced_before_its_aggregates(
    sessions: async_sessionmaker[AsyncSession],
    sbus: ScriptedBus,
    received: list[DomainEvent],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    writes = Writes(monkeypatch, lambda b: b.symbol == BTC and b.ts == T0 + 4 * M)  # always
    rest = [bar(i, symbol=s) for i in (0, 4) for s in PAIR]
    clock = Clock(T0 + 4 * M + 30 * S)
    feed = make_feed(FakeSource(rest), sessions, sbus, clock, PAIR, TFS)
    for s in PAIR:
        await feed.on_bar(bar(4, symbol=s))

    clock.now = T0 + 5 * M + GRACE
    with capture_logs() as logs:
        await feed.tick()
    await settle(feed, sbus)

    assert len(writes.failed) == 2  # on_bar, then the finalise tick's retry
    assert logged(logs, "feed.bar_unpersisted") == [("error", BTC, (T0 + 4 * M).isoformat())]
    assert [b.ts for b in feed.history(BTC, "1m")] == [T0, T0 + 4 * M]  # kept in history
    assert feed.history(BTC, "5m")[-1].close == 100
    assert bars_of(received, BTC) == [
        "BarClosed BTC/USD 1m 0",
        "BarClosed BTC/USD 1m 4",
        "BarClosed BTC/USD 5m 0",
    ]
    assert await stored_closes(sessions, BTC) == {0: 100.0}
    assert feed._unpersisted[BTC] == set() and feed._unannounced[BTC] == set()


async def test_unpersisted_minutes_are_retried_even_when_the_verify_fetch_fails(
    sessions: async_sessionmaker[AsyncSession],
    sbus: ScriptedBus,
    received: list[DomainEvent],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    Writes(monkeypatch, lambda b: b.symbol == BTC and b.ts == T0, times=1)
    source = FakeSource([bar(0, symbol=s) for s in PAIR])
    clock = Clock(T0 + M)
    feed = make_feed(source, sessions, sbus, clock, PAIR, TFS)
    for s in PAIR:
        await feed.on_bar(bar(0, symbol=s))

    source.fail_history = True
    clock.now = T0 + 5 * M + GRACE
    await feed.tick()

    assert source.history_calls  # the verify fetch ran and failed
    assert feed.history(BTC, "5m") == []  # still retrying the window
    assert await stored_closes(sessions, BTC) == {0: 100.0}  # but the write was retried

    source.fail_history = False
    clock.now += S
    await feed.tick()
    await settle(feed, sbus)
    assert bars_of(received, BTC) == ["BarClosed BTC/USD 1m 0", "BarClosed BTC/USD 5m 0"]


async def test_failed_rest_correction_write_is_logged_at_close_and_not_announced_twice(
    sessions: async_sessionmaker[AsyncSession],
    sbus: ScriptedBus,
    received: list[DomainEvent],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    writes = Writes(monkeypatch, lambda b: b.symbol == BTC and b.close == 200)
    source = FakeSource([bar(0, 200), bar(0, symbol=ETH)])  # REST corrects BTC to 200
    clock = Clock(T0 + M)
    feed = make_feed(source, sessions, sbus, clock, PAIR, TFS)
    for s in PAIR:
        await feed.on_bar(bar(0, 100, symbol=s))  # persisted and announced
    await settle(feed, sbus)

    clock.now = T0 + 5 * M + GRACE
    with capture_logs() as logs:
        await feed.tick()
    await settle(feed, sbus)

    assert len(writes.failed) == 1  # no second attempt: the same tick closed the window
    assert logged(logs, "feed.bar_unpersisted") == [("error", BTC, T0.isoformat())]
    assert [b.close for b in feed.history(BTC, "1m")] == [200]  # history holds the correction
    assert await stored_closes(sessions, BTC) == {0: 100.0}  # the DB keeps the stream value
    assert bars_of(received, BTC) == ["BarClosed BTC/USD 1m 0", "BarClosed BTC/USD 5m 0"]
    assert feed._unpersisted[BTC] == set()


async def test_failed_stream_correction_write_is_retried_by_step_0(
    sessions: async_sessionmaker[AsyncSession],
    sbus: ScriptedBus,
    received: list[DomainEvent],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    writes = Writes(monkeypatch, lambda b: b.symbol == BTC and b.close == 150, times=1)
    source = FakeSource([bar(0, 150), bar(0, symbol=ETH)])  # REST agrees with the re-send
    clock = Clock(T0 + M)
    feed = make_feed(source, sessions, sbus, clock, PAIR, TFS)
    for s in PAIR:
        await feed.on_bar(bar(0, 100, symbol=s))
    await feed.on_bar(bar(0, 150))  # re-sent with other values; its write fails
    await settle(feed, sbus)
    assert len(writes.failed) == 1
    assert await stored_closes(sessions, BTC) == {0: 100.0}

    clock.now = T0 + 5 * M + GRACE
    with capture_logs() as logs:
        await feed.tick()
    await settle(feed, sbus)

    assert await stored_closes(sessions, BTC) == {0: 150.0}  # step 0 wrote the re-sent values
    assert logged(logs, "feed.bar_unpersisted") == []
    assert bars_of(received, BTC) == ["BarClosed BTC/USD 1m 0", "BarClosed BTC/USD 5m 0"]


@pytest.mark.parametrize("retry", ["succeeds", "fails"])
async def test_unpersisted_minute_of_a_later_window_stays_unannounced_through_an_earlier_close(
    sessions: async_sessionmaker[AsyncSession],
    sbus: ScriptedBus,
    received: list[DomainEvent],
    monkeypatch: pytest.MonkeyPatch,
    retry: str,
) -> None:
    five = T0 + 5 * M
    writes = Writes(monkeypatch, lambda b: b.symbol == BTC and b.ts == five)
    rest = [bar(i, symbol=s) for i in (0, 5) for s in PAIR]
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource(rest), sessions, sbus, clock, PAIR, TFS)
    for s in PAIR:
        await feed.on_bar(bar(0, symbol=s))
    await feed.tick()  # connected, nothing due

    # The tick that closes the window ending at minute 5 is late: minute 5 is already pending.
    clock.now = T0 + 6 * M + 10 * S
    for s in PAIR:
        await feed.on_bar(bar(5, symbol=s))  # BTC's write fails
    clock.now = T0 + 6 * M + 30 * S
    await feed.tick()  # closes [0, 5); the step 0 retry of BTC minute 5 fails too
    await settle(feed, sbus)

    assert len(writes.failed) == 2
    assert bars_of(received, BTC) == ["BarClosed BTC/USD 1m 0", "BarClosed BTC/USD 5m 0"]
    assert bars_of(received, ETH) == [
        "BarClosed ETH/USD 1m 0",
        "BarClosed ETH/USD 1m 5",
        "BarClosed ETH/USD 5m 0",
    ]
    assert five in feed._unannounced[BTC] and five in feed._unpersisted[BTC]

    if retry == "succeeds":
        writes.fail = lambda b: False
    clock.now = T0 + 10 * M + GRACE
    with capture_logs() as logs:
        await feed.tick()  # closes [5, 10)
    await settle(feed, sbus)

    assert bars_of(received, BTC) == [
        "BarClosed BTC/USD 1m 0",
        "BarClosed BTC/USD 5m 0",
        "BarClosed BTC/USD 1m 5",
        "BarClosed BTC/USD 5m 5",
    ]
    if retry == "succeeds":
        assert logged(logs, "feed.bar_unpersisted") == []
        assert sorted(await stored_closes(sessions, BTC)) == [0, 5]
    else:
        assert logged(logs, "feed.bar_unpersisted") == [("error", BTC, five.isoformat())]
        assert sorted(await stored_closes(sessions, BTC)) == [0]
    assert feed._unannounced[BTC] == set() and feed._unpersisted[BTC] == set()


async def test_finalise_skips_a_minute_already_in_history_and_logs_it(
    sessions: async_sessionmaker[AsyncSession],
    sbus: ScriptedBus,
    received: list[DomainEvent],
) -> None:
    clock = Clock(T0 + M)
    feed = make_feed(FakeSource([bar(0, symbol=s) for s in PAIR]), sessions, sbus, clock, PAIR, TFS)
    for s in PAIR:
        await feed.on_bar(bar(0, symbol=s))
    feed._history[(BTC, "1m")].append(bar(0))  # by hand: in history and still pending

    clock.now = T0 + 5 * M + GRACE
    with capture_logs() as logs:
        await feed.tick()
    await settle(feed, sbus)

    assert [b.ts for b in feed.history(BTC, "1m")] == [T0]  # not appended twice
    assert feed.history(BTC, "5m") == []  # nor added to the resampler again
    assert [b.ts for b in feed.history(ETH, "5m")] == [T0]
    assert logged(logs, "feed.finalise_duplicate_skipped") == [("error", BTC, T0.isoformat())]
    assert bars_of(received, BTC) == ["BarClosed BTC/USD 1m 0"]


# --- future timestamps, price-age clamp, quote receipt time (spec 3.2) -------------------


class FutureSource(FakeSource):
    """REST that returns every bar it holds, whatever the requested window."""

    async def history(
        self,
        symbols: Sequence[str],
        start: datetime,
        end: datetime,
        *,
        deadline: float = HISTORY_DEADLINE_S,
        backoff: bool = True,
    ) -> list[Bar]:
        self.history_calls.append((tuple(symbols), start, end))
        return [b for b in self.bars if b.symbol in symbols]


def dropped(logs: list[MutableMapping[str, Any]]) -> list[MutableMapping[str, Any]]:
    return [e for e in logs if e["event"] == "feed.future_ts_dropped"]


async def touched(feed: MarketFeed, sessions: async_sessionmaker[AsyncSession]) -> bool:
    """Whether anything a refused timestamp must not reach was reached."""
    return bool(
        await bar_count(sessions)
        or feed._pending[BTC]
        or feed._quotes
        or feed._observed
        or feed.quote(BTC) is not None
    )


@pytest.mark.parametrize("excess", [0.0, 0.001])
@pytest.mark.parametrize(
    ("source_name", "kind"),
    [
        ("stream", "bar"),
        ("stream", "quote"),
        ("rest_latest", "bar"),
        ("rest_latest", "quote"),
        ("rest_verify", "bar"),
        ("backfill", "bar"),
    ],
)
async def test_future_quote_and_bar_are_refused_per_source(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    source_name: str,
    kind: str,
    excess: float,
) -> None:
    source = FutureSource()
    clock = Clock(T0 + 30 * M + GRACE if source_name == "backfill" else T0)
    feed = make_feed(source, sessions, bus, clock)
    if source_name == "rest_verify":
        clock.now = T0 + 5 * M + GRACE
    now = clock.now
    ts = now + (FEED_CLOCK_SKEW_S + excess) * S
    fut_bar = Bar(symbol=BTC, timeframe="1m", ts=ts, open=1, high=2, low=1, close=1, volume=1)
    fut_quote = Quote(symbol=BTC, ts=ts, bid=1.0, ask=1.1)

    with capture_logs() as logs:
        if source_name == "stream":
            await (feed.on_bar(fut_bar) if kind == "bar" else feed.on_quote(fut_quote))
        elif source_name == "rest_latest":
            if kind == "bar":
                source.latest_bar[BTC] = fut_bar
            else:
                source.latest_quote[BTC] = fut_quote
            await feed.tick()
        elif source_name == "rest_verify":
            source.bars = [fut_bar]
            await feed.tick()
        else:
            source.bars = [fut_bar]
            await feed.backfill()

    assert await touched(feed, sessions) is (excess == 0.0)
    if excess == 0.0:
        assert dropped(logs) == []
    else:
        (entry,) = dropped(logs)
        assert (entry["symbol"], entry["source"], entry["kind"]) == (BTC, source_name, kind)
        assert entry["ts"] == ts.isoformat() and entry["now"] == now.isoformat()
        assert entry["log_level"] == "error"


async def test_far_future_quote_no_longer_freezes_later_quotes(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    feed = make_feed(FakeSource(), sessions, bus, Clock(T0))
    await feed.on_quote(Quote(symbol=BTC, ts=T0 + 60 * M, bid=1.0, ask=1.1))
    assert feed.quote(BTC) is None

    real = Quote(symbol=BTC, ts=T0, bid=100.0, ask=100.1)
    await feed.on_quote(real)

    assert feed.quote(BTC) == real


async def test_price_age_is_clamped_to_now(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0)
    feed = make_feed(FakeSource(), sessions, bus, clock)

    await feed.on_bar(bar(0))  # ts = now: its end is 60 s ahead
    assert feed.price_age_s(BTC) == 0.0

    clock.now = T0 + 5 * S
    await feed.on_quote(Quote(symbol=BTC, ts=T0 + 50 * S, bid=1.0, ask=1.1))  # ahead, accepted
    assert feed.price_age_s(BTC) == 0.0


async def test_future_ts_log_is_throttled_per_symbol_and_source(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    eth = "ETH/USD"
    clock = Clock(T0)
    feed = make_feed(FakeSource(), sessions, bus, clock, symbols=(BTC, eth))
    ahead = T0 + 10 * M

    def quote(symbol: str) -> Quote:
        return Quote(symbol=symbol, ts=ahead, bid=1.0, ask=1.1)

    with capture_logs() as logs:
        await feed.on_quote(quote(BTC))
        await feed.on_quote(quote(BTC))  # same symbol and source: throttled
        await feed.on_quote(quote(eth))  # other symbol
        feed._accept_quote(quote(BTC), source="rest")  # same symbol, other source
        clock.now += 59 * S
        await feed.on_quote(quote(BTC))
        clock.now += 1 * S
        await feed.on_quote(quote(BTC))  # 60 s after the first

    assert [(e["symbol"], e["now"]) for e in dropped(logs)] == [
        (BTC, T0.isoformat()),
        (eth, T0.isoformat()),
        (BTC, T0.isoformat()),  # the rest source
        (BTC, (T0 + 60 * S).isoformat()),
    ]


async def test_equal_ts_new_book_is_a_new_observation(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    ts = T0 + 30 * S
    await feed.on_quote(Quote(symbol=BTC, ts=ts, bid=100.0, ask=100.1))
    assert feed.quote_effective_ts(BTC) == T0

    clock.now = T0 + 10 * S
    second = Quote(symbol=BTC, ts=ts, bid=100.5, ask=100.6)
    await feed.on_quote(second)

    assert feed.quote(BTC) == second
    assert feed.quote_effective_ts(BTC) == T0 + 10 * S
    assert feed.price_age_s(BTC) == 0.0  # a new observation, clamped to now


async def test_identical_quote_replay_keeps_the_first_receipt(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    clock = Clock(T0)
    feed = make_feed(FakeSource(), sessions, bus, clock)
    assert feed.quote_effective_ts(BTC) is None
    q = Quote(symbol=BTC, ts=T0 + 30 * S, bid=100.0, ask=100.1)
    await feed.on_quote(q)

    clock.now = T0 + 20 * S
    await feed.on_quote(q)

    assert feed.quote(BTC) == q
    assert feed.quote_effective_ts(BTC) == T0  # min(ts, first receipt)
    assert feed.price_age_s(BTC) == 20.0  # no new observation: the clock is not refreshed


async def test_identical_rest_quote_does_not_refresh_the_stale_clock(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    """Codex r1 on PR #59: a quote stamped T+60 received at T; at T+61 the REST refresh
    returns the identical quote. No bar in between: the symbol goes stale, aged from T."""
    clock = Clock(T0)
    source = FakeSource()
    feed = make_feed(source, sessions, bus, clock)
    q = Quote(symbol=BTC, ts=T0 + 60 * S, bid=100.0, ask=100.1)
    await feed.on_quote(q)

    clock.now = T0 + 61 * S
    source.latest_quote[BTC] = q
    await feed.tick()

    assert source.latest_calls == 1  # the REST refresh ran and answered the same quote
    assert feed.quote(BTC) == q
    assert feed.price_age_s(BTC) == 61.0
    assert feed.is_stale(BTC)


async def test_identical_stream_replay_does_not_delay_the_stale_bound(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    """Codex r1 on PR #59: the same quote replayed by the stream at T+45, no bars, a 300 s
    stale bound: at T+301 the symbol is 301 s old and stale (not 256 s and fresh)."""
    clock = Clock(T0)
    feed = make_feed(FakeSource(), sessions, bus, clock, stale_alert_s=300)
    q = Quote(symbol=BTC, ts=T0 + 60 * S, bid=100.0, ask=100.1)
    await feed.on_quote(q)
    clock.now = T0 + 45 * S
    await feed.on_quote(q)

    clock.now = T0 + 301 * S
    await feed.tick()

    assert feed.price_age_s(BTC) == 301.0
    assert feed.is_stale(BTC)
