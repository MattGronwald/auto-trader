"""Market data feed (SPEC §4.1, decisions.md G5/G11/G13, D6/D11).

Persists 1m bars, resamples them to the profile's timeframes, keeps rolling in-memory
history and announces each closed bar as `BarClosed` after persisting it (1m) or appending
it to history (aggregates, never persisted).

**Ordered event queue (WP 1.6d-1 spec 3.1).** The feed never publishes on its own call
path: every event it decides on (`BarClosed`, `SymbolFresh`, `SymbolStale`, `FeedConnected`,
`FeedDisconnected`) is appended to one in-memory FIFO queue, synchronously, so the queue
order is the decision order. `deliver()`, its own task (started and stopped by `run core`),
is the only caller of `EventBus.publish` for them: it publishes the head and pops it only
once `publish()` returned. A failed event write is retried after `publish_retry_s` (1 s),
slept outside the bus lock; `feed.publish_failed` at most once per 60 s while the queue is
not empty, `feed.publish_recovered` once it empties. So a held or failing write never blocks
the stream handlers (quotes keep updating) or the tick (finalising, staleness), and a latch
waits for at most the one feed publish in progress. The tick logs `feed.delivery_stalled`
when the head has waited longer than `DELIVERY_STALL_S`. Queued events are lost on a
restart, as before: the backfill rebuilds history but announces nothing.

**Verify before finalising.** Alpaca's crypto feed is sparse (minutes without any bar
are normal), so a missing minute in the stream can't be told apart from a minute
without trades. Stream bars are therefore only *pending*: persisted and announced as 1m
right away (announced once persisted, see below), but not resampled. When a window of
the smallest higher timeframe is due (its end + `grace` has passed), one REST fetch for
all symbols covers it. REST is
authoritative for valid bars: it adds minutes the stream missed and replaces minutes the
stream sent differently (persisted, logged as `feed.bar_corrected`, not re-announced).
Accepted (valid) bars from either source update price age, and stale symbols are marked
fresh *before* the recovered bars and aggregates are announced, so subscribers see the
final state. The window is then fed to the resampler in order, skipping (and logging
`feed.finalise_duplicate_skipped`) a minute the 1m history already holds. Everything
after the merge runs without an await: the whole batch is queued, and history, resampler
and the finalised watermark advance together, before any of it can be published.
Higher timeframes are built from these verified minutes, so they are complete too.
If REST keeps failing, the window is closed from stream data after `unverified_after`
and logged as `feed.unverified_close`. While disconnected nothing is finalised (no flat
bars made up while blind). A lock serialises stream input and finalising, so nothing
slips in while a REST request is in flight.

**A failed bar write never raises** (spec 3.1). The minute stays pending (and is resampled
when its window closes) and is logged `feed.bar_write_failed`; a 1m `BarClosed` is queued
only once its minute is persisted. Each finalise tick first retries the failed writes
(before the REST fetch, so a failing fetch does not skip them); the next `on_bar` for the
symbol or finalise tick then announces it. A minute still unpersisted when its window
closes is logged `feed.bar_unpersisted`, kept in history (the scanner reads history) and
announced then, ahead of the window's aggregates; its DB row stays missing or stale.

**Health is split (D11).** Feed health is the websocket connection; before the first
connection the feed is starting up (no event). Per symbol, price age is the time since
the last valid bar or quote; past `stale_alert_s` the feed asks REST for the latest bar/quote
(at most once per symbol per `stale_alert_s`) before queueing `SymbolStale`.

**Quotes are validated before use.** A quote from the stream or the REST refresh is
stored only if bid and ask are finite and > 0, bid <= ask (a locked book is fine) and it
is not older than the stored one. Anything else is dropped (`feed.quote_rejected`) and
does not refresh price age, so a feed sending garbage still goes stale. The REST refresh stores
the quote itself, not just its timestamp, so a symbol never turns fresh on old prices.

**So are bars.** A bar from the stream, verification, backfill (REST fetch and the rows
already in the DB) or the REST latest-bar refresh is used only if all OHLCV values are
finite, open/high/low/close > 0, volume >= 0 (0 is a real sparse minute) and high >= low.
Anything else is dropped (`feed.bar_rejected`) before it is persisted, kept pending,
announced, resampled or counted as price age. A bad REST bar does not replace a good
stream bar; with no stream bar its minute stays missing. Open/close outside [low, high]
is not checked (owner decision 2026-10-12): whether Alpaca's multi-venue crypto bars do
that is unknown, and rejecting them could drop real minutes.

**Future timestamps (spec 3.2).** From every source (stream, REST latest, REST verification,
backfill) a quote with `ts > now + FEED_CLOCK_SKEW_S` (60 s) and a bar whose start is that far
ahead are refused before they touch `_pending`, `_quotes`, `_observed` or the DB
(`feed.future_ts_dropped`, error, at most once per symbol and source per 60 s). A bar is judged
by its start, so a forming minute is never refused. The 60 s is deliberately much looser than
the entry check's 2 s (`CLOCK_SKEW_TOLERANCE_S`): a host clock running behind makes real quotes
look like future ones, and refusing them here would remove the Position Manager's trusted bid
and with it the exits. Check the host clock (NTP) first when it logs. Price age is clamped to
now (`_observe`), so a forming bar or a quote up to 60 s ahead reads no fresher than now.
Each stored quote keeps its receipt time; `quote_effective_ts` = `min(quote.ts, received_at)`
is what exit freshness ages, so a quote stamped ahead stops being a trusted bid
`stale_alert_s` after receipt at the latest. A quote equal to the stored one (ts, bid, ask)
is accepted but keeps the first receipt time and leaves price age and staleness alone (a replay
is no new observation); an equal `ts` with a different book is a new observation. Entry
validation keeps the raw `Quote.ts`.

**Late bars.** A stream bar for a minute before the finalised window (`late_bars`,
`feed.late_bar`) never reaches history or aggregates. A finalised minute wins, of any
source or volume (REST's bar where REST answered): the late bar is ignored
(`feed.late_bar_ignored`) and its DB row stays. For a minute the finalised history does
not hold, the latest late version is persisted and, if traded, kept for `last_trade`.
Older than the in-memory window, it only fills a missing DB row. A failed late write is
logged (`feed.bar_write_failed`, `late=True`) and dropped, not retried: a traded version is
then not kept for `last_trade`, an empty one still removes the minute's trade, and the next
REST refresh or restart backfill fills the minute.

Backfill always refetches the full G5 window, so holes left in the DB by an earlier run
heal on restart; it warms history but publishes no events, so the scanner never fires on
old bars. Hourly per-symbol bar counts are logged (`feed.density`).
"""

import asyncio
import math
from collections import Counter, deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

import structlog
from pydantic import AwareDatetime
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autotrader.core.bus import DomainEvent, EventBus
from autotrader.core.features import MAX_INDICATOR_LOOKBACK
from autotrader.core.resample import Resampler, bucket_start, parse_timeframe
from autotrader.core.types import Bar, Quote
from autotrader.journal import repo

log = structlog.get_logger(__name__)

ONE_MINUTE = timedelta(minutes=1)
# Longest civil day (DST fall-back, e.g. Europe/Berlin 2026-10-25). Sizing on 24 h would
# drop a non-UTC trading day's start from the window during its last hour.
LONGEST_DAY = timedelta(hours=25)
HISTORY_DEADLINE_S = 8.0  # window verification, inside `tick` (spec 1.6c-1 4.2)
BACKFILL_DEADLINE_S = 60.0  # the startup backfill
# Late traded minutes kept per symbol for `last_trade`. A late bar is a rare stream
# redelivery after finalising, and only minutes newer than the newest finalised trade are
# kept, so a handful is normal; the cap bounds memory if the stream misbehaves. Dropping
# the oldest only loses a fallback that 60 newer late trades already outrank.
LATE_MINUTES_CAP = 60
FEED_CLOCK_SKEW_S = 60.0  # a quote or bar start further ahead of the clock is refused (spec 3.2)
PUBLISH_RETRY_S = 1.0  # back-off after a failed event write (spec 3.1)
PUBLISH_LOG_EVERY_S = 60.0  # `feed.publish_failed` and `feed.delivery_stalled` at most this often
DELIVERY_STALL_S = 30.0  # queue head older than this: `feed.delivery_stalled` (as `feed.tick`)


# --- events --------------------------------------------------------------------------


class BarClosed(DomainEvent):
    symbol: str
    timeframe: str
    bar_ts: AwareDatetime  # bar open time
    close: float


class SymbolStale(DomainEvent):
    symbol: str
    age_s: float


class SymbolFresh(DomainEvent):
    symbol: str


class FeedConnected(DomainEvent):
    pass


class FeedDisconnected(DomainEvent):
    pass


# --- source --------------------------------------------------------------------------


@dataclass(frozen=True)
class Latest:
    bar: Bar | None  # latest 1m bar REST knows; validated by the feed before use
    quote: Quote | None


class BarSource(Protocol):
    async def history(
        self,
        symbols: Sequence[str],
        start: datetime,
        end: datetime,
        *,
        deadline: float = HISTORY_DEADLINE_S,
        backoff: bool = True,
    ) -> list[Bar]:
        """1m bars with start <= ts < end, oldest first, within `deadline` seconds in total.

        The window verification uses the defaults; `backfill` passes `BACKFILL_DEADLINE_S`
        and `backoff=False`: the Alpaca source then neither checks, starts nor clears its 5 s
        back-off (spec 1.6c-1 4.2). The deadline alone never exempts a call."""
        ...

    async def latest(self, symbol: str) -> Latest: ...

    async def stream(
        self,
        on_bar: Callable[[Bar], Awaitable[None]],
        on_quote: Callable[[Quote], Awaitable[None]],
    ) -> None:
        """Run until stopped, calling back for every 1m bar and quote."""
        ...

    def connected(self) -> bool: ...

    async def stop(self) -> None: ...


def backfill_depth(timeframes: Sequence[str], lookback: int = MAX_INDICATOR_LOOKBACK) -> timedelta:
    """G5: longest indicator lookback x largest timeframe, plus one bucket so the oldest
    bucket in the window is complete. At least the longest civil day plus a bucket, so the
    day-anchored VWAP (D12) has the current trading day's start in the window."""
    largest = max((parse_timeframe(tf) for tf in timeframes), default=ONE_MINUTE)
    return max(largest * (lookback + 1), LONGEST_DAY + largest)


def history_size(timeframe: str, lookback: int = MAX_INDICATOR_LOOKBACK) -> int:
    """Bars kept in memory per symbol/timeframe: 2 x lookback for the indicators, but at
    least the longest civil day plus one bar so the VWAP day anchor (D12) stays in the
    window, also on a 25 h DST day in a non-UTC `trading_day_tz`."""
    return max(2 * lookback, LONGEST_DAY // parse_timeframe(timeframe) + 1)


# --- feed ----------------------------------------------------------------------------


class MarketFeed:
    def __init__(
        self,
        source: BarSource,
        sessions: async_sessionmaker[AsyncSession],
        bus: EventBus,
        *,
        symbols: list[str],
        timeframes: list[str],
        stale_alert_s: int,
        lookback: int = MAX_INDICATOR_LOOKBACK,
        grace: timedelta = timedelta(seconds=20),
        unverified_after: timedelta = timedelta(seconds=60),
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        publish_retry_s: float = PUBLISH_RETRY_S,
    ) -> None:
        self._source = source
        self._sessions = sessions
        self._bus = bus
        self._symbols = symbols
        self._timeframes = [tf for tf in timeframes if tf != "1m"]
        self._window = min((parse_timeframe(tf) for tf in self._timeframes), default=ONE_MINUTE)
        self._stale_after = timedelta(seconds=stale_alert_s)
        self._depth = backfill_depth(self._timeframes, lookback)
        self._grace = grace
        self._unverified_after = unverified_after
        self._clock = clock
        self._resampler = Resampler(self._timeframes, grace=grace)
        self._history: dict[tuple[str, str], deque[Bar]] = {
            (s, tf): deque(maxlen=history_size(tf, lookback))
            for s in symbols
            for tf in ["1m", *self._timeframes]
        }
        self._lock = asyncio.Lock()
        self._pending: dict[str, dict[datetime, Bar]] = {s: {} for s in symbols}
        # Pending minutes whose latest version's DB write has not succeeded (retried by the
        # next finalise tick), and minutes accepted but not yet queued as `BarClosed`.
        self._unpersisted: dict[str, set[datetime]] = {s: set() for s in symbols}
        self._unannounced: dict[str, set[datetime]] = {s: set() for s in symbols}
        # Traded bars that arrived after their window was finalised, for a minute the
        # finalised 1m history does not hold; latest version per minute. Risk pricing
        # only (`last_trade`), never history or aggregates, so signals stay unchanged.
        self._late: dict[str, dict[datetime, Bar]] = {s: {} for s in symbols}
        self._finalized_until = bucket_start(clock(), self._window)
        # Oldest minute the in-memory 1m history speaks for (the backfill start, set only
        # once a backfill succeeded); before it, a late minute can't be classified as
        # finalised or missing.
        self._known_from = self._finalized_until
        self._observed: dict[str, datetime] = {}  # latest bar end / quote time per symbol
        self._quotes: dict[str, Quote] = {}
        self._quote_received: dict[str, datetime] = {}  # when the stored quote was first seen
        self._future_logged: dict[tuple[str, str], datetime] = {}
        self._stale: set[str] = set()
        self._rest_checked: dict[str, datetime] = {}
        self._connected: bool | None = None
        self.late_bars = 0
        self._density: Counter[str] = Counter()
        self._density_hour: datetime | None = None
        # Event queue (spec 3.1): each event with its enqueue time, popped only once published.
        self._outbox: deque[tuple[DomainEvent, datetime]] = deque()
        self._outbox_ready = asyncio.Event()  # set by `_enqueue` and `stop_delivery`
        self._idle = asyncio.Event()  # queue empty and no publish in flight
        self._idle.set()
        self._publish_retry_s = publish_retry_s
        self._worker: asyncio.Task[object] | None = None
        self._stopping = False
        self._backing_off = False
        self._failure_logged_at: datetime | None = None
        self._stall_logged_at: datetime | None = None

    # --- queries ---------------------------------------------------------------------

    def history(self, symbol: str, timeframe: str) -> list[Bar]:
        return list(self._history.get((symbol, timeframe), ()))

    def quote(self, symbol: str) -> Quote | None:
        return self._quotes.get(symbol)

    def quote_effective_ts(self, symbol: str) -> datetime | None:
        """The stored quote's age reference for exits: `min(quote.ts, received_at)`. A host
        clock running behind keeps a usable bid at once, and a quote stamped ahead expires
        `stale_alert_s` after receipt at the latest. None if there is no quote."""
        quote = self._quotes.get(symbol)
        if quote is None:
            return None
        return min(quote.ts, self._quote_received.get(symbol, quote.ts))

    def late_minutes(self, symbol: str) -> int:
        """Late traded minutes held for `last_trade` (bounded, see `LATE_MINUTES_CAP`)."""
        return len(self._late.get(symbol, {}))

    def last_price(self, symbol: str) -> float | None:
        """Close of the newest pending or finalised 1m bar of any volume; a late bar
        (after its window was finalised) is not seen. Informational (cycle snapshot);
        risk uses `last_trade`, which does include late bars for missing minutes."""
        candidates = list(self._pending.get(symbol, {}).values())
        history = self._history.get((symbol, "1m"))
        if history:
            candidates.append(history[-1])
        return max(candidates, key=lambda b: b.ts).close if candidates else None

    def last_trade(self, symbol: str) -> tuple[float, datetime] | None:
        """Close and end time (`ts + 1 min`) of the newest 1m bar with volume > 0, pending,
        finalised or late; None if there is none. An empty (volume 0) bar carries no trade.

        A late bar (stream bar after its window was finalised) counts only for a minute
        the finalised 1m history does not hold, in its latest version: a finalised
        minute wins, of any volume (REST is authoritative within verification, so it is
        REST's bar where REST answered; the stream sends `bars`, not `updatedBars`, so a
        late repeat is no newer correction). An empty late repeat removes its minute's
        trade, and an earlier late trade is the fallback."""
        candidates = [b for b in self._pending.get(symbol, {}).values() if b.volume > 0]
        for b in reversed(self._history.get((symbol, "1m"), ())):
            if b.volume > 0:
                candidates.append(b)
                break
        late = self._late.get(symbol)
        if late:
            candidates.append(late[max(late)])  # only traded minutes are kept
        if not candidates:
            return None
        newest = max(candidates, key=lambda b: b.ts)
        return newest.close, newest.ts + ONE_MINUTE

    def spread_bps(self, symbol: str) -> float | None:
        q = self._quotes.get(symbol)
        if q is None or q.bid <= 0 or q.ask <= 0:
            return None
        mid = (q.bid + q.ask) / 2
        return (q.ask - q.bid) / mid * 10_000

    def is_stale(self, symbol: str) -> bool:
        if self._connected is False or symbol not in self._observed:
            return True
        return symbol in self._stale

    def price_age_s(self, symbol: str) -> float | None:
        """Seconds since the newest valid quote or bar end; None if never observed."""
        seen = self._observed.get(symbol)
        return None if seen is None else (self._clock() - seen).total_seconds()

    # --- startup ---------------------------------------------------------------------

    async def backfill(self) -> None:
        """Refetch the full G5 window, persist it, warm history. Publishes no events.

        The window counts as known for late-bar classification only after all of it
        loaded; after a failure, late bars for minutes this run has not finalised stay
        insert-only and are ignored for `last_trade` (see `_on_late_bar`)."""
        now = self._clock()
        end = bucket_start(now, ONE_MINUTE)  # exclude the still forming minute
        start = end - self._depth
        # Same rule as tick(): a window is only final once its end + grace has passed.
        self._finalized_until = bucket_start(now - self._grace, self._window)
        fetched = await self._source.history(
            self._symbols, start, end, deadline=BACKFILL_DEADLINE_S, backoff=False
        )
        usable = [
            b
            for b in fetched
            if _valid_bar(b, source="rest")
            and not self._future(b.ts, now, b.symbol, "backfill", "bar")
        ]
        async with self._sessions() as session:
            await repo.upsert_bars(session, usable)
        for symbol in self._symbols:
            async with self._sessions() as session:
                stored = await repo.get_bars(session, symbol, "1m", since=start, until=end)
            # Rows from a run before bars were validated may still be invalid.
            stored = [b for b in stored if _valid_bar(b, source="db")]
            for b in stored:
                self._observe(symbol, b.ts + ONE_MINUTE)
                if b.ts >= self._finalized_until:
                    self._pending[symbol][b.ts] = b  # current window: verified on finalise
                    continue
                self._append(b)
                for higher in self._resampler.add(b):
                    self._append(higher)
            log.info("feed.backfilled", symbol=symbol, bars=len(stored), since=start.isoformat())
        for higher in self._resampler.close_until(self._finalized_until + self._grace):
            self._append(higher)
        # Only now does the history speak for [start, ...): a failed backfill (the runtime
        # logs it and keeps streaming) leaves late bars for minutes this run has not
        # finalised insert-only, so they can't overwrite a finalised DB row of a previous
        # run or count for `last_trade`.
        self._known_from = start

    # --- live input ------------------------------------------------------------------

    async def on_bar(self, bar: Bar) -> None:
        if not _valid_bar(bar, source="stream"):
            return
        if self._future(bar.ts, self._clock(), bar.symbol, "stream", "bar"):
            return
        async with self._lock:
            self._observe(bar.symbol, bar.ts + ONE_MINUTE)
            if bar.ts < self._finalized_until:
                self.late_bars += 1
                log.warning("feed.late_bar", symbol=bar.symbol, ts=bar.ts.isoformat())
                await self._on_late_bar(bar)
            else:
                await self._accept(bar)
                # Freshness before the announcement, as in finalising: subscribers must
                # never see a fresh bar while the symbol still reads as stale.
                self._mark_fresh(bar.symbol)
                self._announce_persisted(bar.symbol)
                return
        self._mark_fresh(bar.symbol)

    async def on_quote(self, quote: Quote) -> None:
        if self._accept_quote(quote, source="stream"):
            self._mark_fresh(quote.symbol)

    async def tick(self) -> None:
        """Run every ~second: delivery stall, connection state, verified finalising,
        staleness, density."""
        now = self._clock()
        self._check_delivery(now)
        connected = self._source.connected()
        if not connected and self._connected is None:
            return  # still starting up: never connected yet is not an outage
        if connected != self._connected:
            self._connected = connected
            self._enqueue(FeedConnected() if connected else FeedDisconnected())
            log.warning("feed.connected" if connected else "feed.disconnected")
        if not connected:
            return
        await self._finalize_due(now)
        for symbol in self._symbols:
            await self._check_age(symbol, now)
        self._log_density(now)

    # --- event delivery (spec 3.1) ---------------------------------------------------

    def _enqueue(self, event: DomainEvent) -> None:
        """Queue `event` behind every event decided before it; never awaits."""
        self._outbox.append((event, self._clock()))
        self._idle.clear()
        self._outbox_ready.set()

    async def deliver(self) -> None:
        """The delivery worker, the only caller of `publish()` for feed events. Publishes the
        queue head and pops it once `publish()` returned; a failed publish keeps it and is
        retried after `publish_retry_s`, slept outside the bus lock (it follows the raising
        `publish()`), so a latch waits for at most this one publish. Catches every
        `Exception` of a publish: it ends only when cancelled, or on `stop_delivery()`."""
        self._worker = asyncio.current_task()
        while True:
            if not self._outbox:
                self._idle.set()
                if self._stopping:
                    return
                self._outbox_ready.clear()
                await self._outbox_ready.wait()
                continue
            if await self._publish_head():
                continue
            if self._stopping:
                return  # stop at the first failed publish: the rest is dropped
            self._backing_off = True
            try:
                await asyncio.sleep(self._publish_retry_s)
            finally:
                self._backing_off = False

    async def _publish_head(self) -> bool:
        event = self._outbox[0][0]
        try:
            await self._bus.publish(event)
        except Exception as e:
            now = self._clock()
            last = self._failure_logged_at
            if last is None or (now - last).total_seconds() >= PUBLISH_LOG_EVERY_S:
                self._failure_logged_at = now
                log.warning(
                    "feed.publish_failed",
                    event_type=type(event).__name__,
                    symbol=getattr(event, "symbol", None),
                    queue_len=len(self._outbox),
                    error=repr(e),
                )
            return False
        self._outbox.popleft()
        if not self._outbox and self._failure_logged_at is not None:
            self._failure_logged_at = None
            log.info("feed.publish_recovered")
        return True

    async def delivered(self) -> None:
        """Wait until the queue is empty and no publish is in flight."""
        await self._idle.wait()

    async def stop_delivery(self) -> None:
        """Teardown: drain the queue, stopping at the first failed publish (with the journal
        down, retrying would take the whole budget and leave `bus.close` none), then stop the
        worker. Whatever is still queued is dropped (`feed.events_dropped`), also when this is
        cancelled at the teardown deadline."""
        self._stopping = True
        worker = self._worker
        try:
            if worker is not None and not worker.done() and not self._backing_off:
                self._outbox_ready.set()
                await asyncio.wait({worker})
        finally:
            if worker is not None:
                worker.cancel()
            if self._outbox:
                log.error("feed.events_dropped", count=len(self._outbox))
                self._outbox.clear()
            self._idle.set()

    def _check_delivery(self, now: datetime) -> None:
        """`feed.delivery_stalled` when the queue head waited past `DELIVERY_STALL_S`: a hung
        publish or a dead worker is otherwise silent, as the tick never awaits one."""
        if not self._outbox:
            return
        waited = (now - self._outbox[0][1]).total_seconds()
        last = self._stall_logged_at
        if waited > DELIVERY_STALL_S and (
            last is None or (now - last).total_seconds() >= PUBLISH_LOG_EVERY_S
        ):
            self._stall_logged_at = now
            log.error("feed.delivery_stalled", waited_s=waited, queue_len=len(self._outbox))

    # --- verified finalising ---------------------------------------------------------

    async def _finalize_due(self, now: datetime) -> None:
        due_end = bucket_start(now - self._grace, self._window)
        if due_end <= self._finalized_until:
            return
        async with self._lock:
            # 0. Retry failed bar writes first, so a failing verify fetch (the early
            #    return below) does not also skip them.
            for symbol in self._symbols:
                for ts in sorted(self._unpersisted[symbol]):
                    await self._persist(self._pending[symbol][ts])
            start = self._finalized_until
            try:
                verified = await self._source.history(self._symbols, start, due_end)
            except Exception:
                if now - (due_end + self._grace) < self._unverified_after:
                    log.warning("feed.verify_failed_retrying", since=start.isoformat())
                    return  # retry on the next tick
                log.exception(
                    "feed.unverified_close", since=start.isoformat(), until=due_end.isoformat()
                )
                verified = []
            # 1. Merge: REST is authoritative within verification. It adds minutes the
            #    stream missed and corrects minutes the stream delivered differently.
            #    Persisted and price age updated, but nothing announced yet. An invalid
            #    REST bar is dropped: the stream's version (if any) stays.
            for b in verified:
                if not _valid_bar(b, source="rest"):
                    continue
                if self._future(b.ts, now, b.symbol, "rest_verify", "bar"):
                    continue
                old = self._pending[b.symbol].get(b.ts)
                if old is not None and old != b:
                    log.info("feed.bar_corrected", symbol=b.symbol, ts=b.ts.isoformat())
                if old != b:
                    await self._accept(b)
            # Steps 2-5 never await: the whole batch is decided and queued before any
            # publish can run, and history, resampler and `_finalized_until` advance together.
            # 2. Freshness first, so subscribers of the bars below see the final state.
            for symbol in self._symbols:
                self._mark_fresh(symbol)
            # 3. A closing minute whose write still fails is logged and kept in history (the
            #    scanner reads history), announced or not (a failed REST correction of an
            #    announced minute is not in `_unannounced`). Then announce the persisted
            #    unannounced minutes; a later window's minute still failing to write stays
            #    unannounced until a retry succeeds or its own window closes.
            for symbol in self._symbols:
                for ts in sorted(t for t in self._unpersisted[symbol] if t < due_end):
                    self._unpersisted[symbol].discard(ts)
                    log.error("feed.bar_unpersisted", symbol=symbol, ts=ts.isoformat())
                self._announce_persisted(symbol)
            # 4. History and the verified aggregates. A minute the 1m history already holds
            #    is skipped (should never happen: it would be counted twice).
            for symbol in self._symbols:
                for ts in sorted(t for t in self._pending[symbol] if t < due_end):
                    b = self._pending[symbol].pop(ts)
                    if self._finalised(symbol, ts):
                        log.error(
                            "feed.finalise_duplicate_skipped", symbol=symbol, ts=ts.isoformat()
                        )
                        continue
                    self._append(b)
                    for higher in self._resampler.add(b):
                        self._append(higher)
                        self._announce(higher)
            for higher in self._resampler.close_until(due_end + self._grace):
                self._append(higher)
                self._announce(higher)
            # 5. The window is final.
            self._finalized_until = due_end
            for symbol in self._symbols:
                self._prune_late(symbol)

    # --- late bars -------------------------------------------------------------------

    async def _on_late_bar(self, bar: Bar) -> None:
        """A stream bar after its window was finalised. The aggregates are already
        published; DB and `last_trade` follow one rule: a finalised minute wins.

        - Finalised minute (in the 1m history, any source or volume): ignored, the DB
          row stays the finalised bar.
        - Missing minute (in the window the history speaks for, but not in it): stored
          in its latest version, in the DB and for `last_trade`; an empty version
          removes the minute's trade.
        - Older than that window: unclassifiable. The DB row is filled only if missing,
          never overwritten; `last_trade` ignores it (it could only win with no traded
          bar for the whole window, about a day, far past any age bound).

        A failed DB write is logged and dropped, never raised: a traded version is then
        not held for `last_trade`, an empty one still removes its minute's trade. The next
        REST refresh or restart backfill fills the minute.
        """
        history = self._history.get((bar.symbol, "1m"), deque())
        known_from = self._known_from
        if history.maxlen is not None and len(history) == history.maxlen:
            known_from = max(known_from, history[0].ts)  # older minutes were evicted
        if bar.ts < known_from:
            await self._write_late(bar, overwrite=False)
            return
        if self._finalised(bar.symbol, bar.ts):
            log.info("feed.late_bar_ignored", symbol=bar.symbol, ts=bar.ts.isoformat())
            return
        written = await self._write_late(bar, overwrite=True)
        late = self._late.setdefault(bar.symbol, {})
        if bar.volume > 0:
            if written:
                late[bar.ts] = bar
        else:
            late.pop(bar.ts, None)
        self._prune_late(bar.symbol)

    async def _write_late(self, bar: Bar, *, overwrite: bool) -> bool:
        """Write a late bar; on failure log a warning and drop it (no retry). Returns
        whether the write succeeded."""
        try:
            async with self._sessions() as session:
                await repo.upsert_bars(session, [bar], overwrite=overwrite)
        except Exception as e:
            log.warning(
                "feed.bar_write_failed",
                symbol=bar.symbol,
                ts=bar.ts.isoformat(),
                late=True,
                error=repr(e),
            )
            return False
        return True

    def _prune_late(self, symbol: str) -> None:
        """Drop late minutes that can never win `last_trade` again (at or before the
        newest finalised trade), then the oldest beyond `LATE_MINUTES_CAP`."""
        late = self._late.get(symbol)
        if not late:
            return
        newest = next(
            (b.ts for b in reversed(self._history.get((symbol, "1m"), ())) if b.volume > 0),
            None,
        )
        for ts in sorted(late):
            if (newest is not None and ts <= newest) or len(late) > LATE_MINUTES_CAP:
                del late[ts]

    # --- internals -------------------------------------------------------------------

    async def _accept(self, bar: Bar) -> bool:
        """New, duplicate or corrected bar for an unfinalised window: keep the latest
        version, persist it, update price age. Returns whether the minute is new; a new
        minute joins `_unannounced` (the caller queues it once persisted). A failed write
        never raises: the minute joins `_unpersisted`."""
        new = bar.ts not in self._pending[bar.symbol]
        self._pending[bar.symbol][bar.ts] = bar
        self._observe(bar.symbol, bar.ts + ONE_MINUTE)
        if new:
            self._density[bar.symbol] += 1
            self._unannounced[bar.symbol].add(bar.ts)
        await self._persist(bar)
        return new

    async def _persist(self, bar: Bar) -> None:
        """Write `bar`; on failure keep its minute in `_unpersisted` and log a warning."""
        try:
            async with self._sessions() as session:
                await repo.upsert_bars(session, [bar])
        except Exception as e:
            self._unpersisted[bar.symbol].add(bar.ts)
            log.warning(
                "feed.bar_write_failed", symbol=bar.symbol, ts=bar.ts.isoformat(), error=repr(e)
            )
            return
        self._unpersisted[bar.symbol].discard(bar.ts)

    def _announce_persisted(self, symbol: str) -> None:
        """Queue `symbol`'s unannounced minutes that are persisted, in minute order."""
        ready = self._unannounced[symbol] - self._unpersisted[symbol]
        for ts in sorted(ready):
            self._announce(self._pending[symbol][ts])
        self._unannounced[symbol] -= ready

    def _finalised(self, symbol: str, ts: datetime) -> bool:
        """Whether the 1m history holds minute `ts`."""
        for b in reversed(self._history.get((symbol, "1m"), ())):
            if b.ts <= ts:
                return b.ts == ts
        return False

    def _append(self, bar: Bar) -> None:
        self._history.setdefault((bar.symbol, bar.timeframe), deque()).append(bar)

    def _accept_quote(self, quote: Quote, *, source: str) -> bool:
        """Store `quote` if it is a usable, newer top of book; the only way in."""
        now = self._clock()
        if self._future(
            quote.ts, now, quote.symbol, "rest_latest" if source == "rest" else source, "quote"
        ):
            return False
        stored = self._quotes.get(quote.symbol)
        # First: NaN fails every comparison below and (inf, inf) looks like a locked book.
        if not (math.isfinite(quote.bid) and math.isfinite(quote.ask)):
            reason = "non-finite"
        elif quote.bid <= 0 or quote.ask <= 0:
            reason = "non-positive"
        elif quote.bid > quote.ask:
            reason = "crossed"
        elif stored is not None and quote.ts < stored.ts:
            reason = "out of order"
        else:
            # A replay of the stored quote is no new observation: it keeps the first receipt
            # and leaves price age alone (observing its ts again, clamped to the later now,
            # would refresh the stale clock and delay a stale exit; Codex r1 on PR #59).
            replay = stored is not None and (stored.ts, stored.bid, stored.ask) == (
                quote.ts,
                quote.bid,
                quote.ask,
            )
            self._quotes[quote.symbol] = quote
            if not replay:
                self._quote_received[quote.symbol] = now
                self._observe(quote.symbol, quote.ts)
            return True
        log.info(
            "feed.quote_rejected",
            symbol=quote.symbol,
            source=source,
            reason=reason,
            bid=quote.bid,
            ask=quote.ask,
            ts=quote.ts.isoformat(),
        )
        return False

    def _future(self, ts: datetime, now: datetime, symbol: str, source: str, kind: str) -> bool:
        """Whether `ts` is more than `FEED_CLOCK_SKEW_S` ahead of `now`; logs it
        (`feed.future_ts_dropped`, at most once per symbol and source per 60 s)."""
        if ts <= now + timedelta(seconds=FEED_CLOCK_SKEW_S):
            return False
        key = (symbol, source)
        last = self._future_logged.get(key)
        if last is None or now - last >= timedelta(seconds=PUBLISH_LOG_EVERY_S):
            self._future_logged[key] = now
            log.error(
                "feed.future_ts_dropped",
                symbol=symbol,
                source=source,
                kind=kind,
                ts=ts.isoformat(),
                now=now.isoformat(),
            )
        return True

    def _observe(self, symbol: str, ts: datetime) -> None:
        """Record a bar end or quote time, clamped to now: a forming bar's end and a quote
        up to `FEED_CLOCK_SKEW_S` ahead must not read fresher than now."""
        ts = min(ts, self._clock())
        if symbol not in self._observed or ts > self._observed[symbol]:
            self._observed[symbol] = ts

    def _announce(self, bar: Bar) -> None:
        self._enqueue(
            BarClosed(symbol=bar.symbol, timeframe=bar.timeframe, bar_ts=bar.ts, close=bar.close)
        )

    def _mark_fresh(self, symbol: str) -> None:
        if symbol in self._stale and not self._too_old(symbol, self._clock()):
            self._stale.discard(symbol)
            self._enqueue(SymbolFresh(symbol=symbol))
            log.info("feed.symbol_fresh", symbol=symbol)

    def _too_old(self, symbol: str, now: datetime) -> bool:
        seen = self._observed.get(symbol)
        return seen is None or now - seen > self._stale_after

    async def _check_age(self, symbol: str, now: datetime) -> None:
        if not self._too_old(symbol, now):
            return
        checked = self._rest_checked.get(symbol)
        if checked is None or now - checked >= self._stale_after:
            self._rest_checked[symbol] = now
            await self._refresh_from_rest(symbol)
            if not self._too_old(symbol, now):
                self._mark_fresh(symbol)
                return
        if symbol not in self._stale:
            self._stale.add(symbol)
            seen = self._observed.get(symbol)
            age = (now - seen).total_seconds() if seen else float("inf")
            self._enqueue(SymbolStale(symbol=symbol, age_s=age))
            log.warning("feed.symbol_stale", symbol=symbol, age_s=age)

    async def _refresh_from_rest(self, symbol: str) -> None:
        """Price freshness only; missed bars are recovered when their window finalises."""
        try:
            latest = await self._source.latest(symbol)
        except Exception:
            log.exception("feed.rest_refresh_failed", symbol=symbol)
            return
        if (
            latest.bar is not None
            and _valid_bar(latest.bar, source="rest")
            and not self._future(latest.bar.ts, self._clock(), symbol, "rest_latest", "bar")
        ):
            self._observe(symbol, latest.bar.ts + ONE_MINUTE)
        if latest.quote is not None:
            self._accept_quote(latest.quote, source="rest")

    def _log_density(self, now: datetime) -> None:
        hour = now.replace(minute=0, second=0, microsecond=0)
        if self._density_hour is None:
            self._density_hour = hour
        elif hour > self._density_hour:
            log.info(
                "feed.density",
                hour=self._density_hour.isoformat(),
                bars_per_symbol={s: self._density[s] for s in self._symbols},
            )
            self._density.clear()
            self._density_hour = hour


def _bar_problem(bar: Bar) -> str | None:
    """Why `bar` is unusable, or None. Non-finite first: NaN fails every comparison."""
    if not all(math.isfinite(v) for v in (bar.open, bar.high, bar.low, bar.close, bar.volume)):
        return "non-finite"
    if min(bar.open, bar.high, bar.low, bar.close) <= 0:
        return "non-positive"
    if bar.volume < 0:
        return "negative volume"
    if bar.high < bar.low:
        return "high < low"
    return None


def _valid_bar(bar: Bar, *, source: str) -> bool:
    """Gate for every bar entering the feed; logs `feed.bar_rejected` for bad ones."""
    reason = _bar_problem(bar)
    if reason is None:
        return True
    log.info(
        "feed.bar_rejected",
        symbol=bar.symbol,
        source=source,
        reason=reason,
        ts=bar.ts.isoformat(),
        open=bar.open,
        high=bar.high,
        low=bar.low,
        close=bar.close,
        volume=bar.volume,
    )
    return False
