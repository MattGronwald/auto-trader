# Pre-write Hardening (WP 1.6d-1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close every PLAN §4 "1.6d-1" item with no Alpaca write. That covers: an ordered, retried feed
event queue; refusal of future timestamps; bounded handling of unreadable order rows; partial positions
reads; transport and teardown fixes; fewer positions reads; admission M1 and shutdown M5; an echoing
Alpaca mock.

**Architecture:** The feed puts every event into one in-memory FIFO. A delivery worker task owned by the
feed is the only code that publishes from it, and producers never await a publish. The broker adapter
gains two `BrokerError` subclasses. `MalformedResponse` means "the broker answered about this order and
the answer is unusable". `PartialPositions` carries the parsed rows. The engine maps
`MalformedResponse` to a type (b) candidate that ends as a new self-clearing incident,
`unreadable_order`. The Position Manager reads positions at most once per step, and the admission
holdings check is throttled.

**Tech Stack:** Python 3.12, asyncio, httpx/httpcore, pydantic v2, SQLAlchemy 2 async, structlog,
pytest/hypothesis, uv.

**Spec:** `docs/superpowers/specs/2026-12-09-pre-write-hardening-design.md` ("spec N" below means its
section N). Decision record: `docs/decisions.md` D28.

## Global Constraints

- No Alpaca write is enabled. `can_place_orders()` stays false for Alpaca in production (the enablement
  belongs to 1.6d-2). Tests use SimBroker and `httpx.MockTransport`; they never call Alpaca.
- An exit never waits on an entry or on any read this WP adds, and nothing here lengthens what it
  waits on in the journal (spec 2 anti-goals, as corrected in this PR). One wait exists today and stays
  (owner decision on PR #58, option A): `EventBus` serialises every event write under one FIFO lock
  (`bus.py` `publish` and `_unit`), so an exit's latch (`publish_tx`) waits for whatever holds the lock
  or queued for it first. There is no global bound: another publisher, or a `publish_tx` unit that
  appends several events and runs `verify` under the lock, may be ahead too. That is how the bus works
  today, and this WP does not change it. What this WP guarantees is scoped to the feed: **at most one
  publish from the feed's delivery worker is ahead of a waiting latch**. The worker holds the lock only
  inside a single `publish()` call, its retry back-off sleeps outside it, and its next publish queues
  behind the latch.
- No queue and no await may be added between the pre-submit re-check and the send (PLAN §4).
- An unparseable response never proves anything: not "not found", not "flat", not "no order".
- `risk/` keeps 100 % branch coverage. mypy is strict on `core/`, `risk/` and `broker/`. ruff stays clean.
- Every task's commit leaves `uv run pytest`, `uv run mypy` and `uv run ruff check` green.
- Constants (spec values): `FEED_CLOCK_SKEW_S = 60.0` (`core/feed.py`); `CLOCK_SKEW_TOLERANCE_S` (2 s,
  `risk/checks.py`) is unchanged; publish retry back-off 1 s; the `feed.publish_failed` log at most once
  per 60 s; `feed.future_ts_dropped` at most once per symbol and source per 60 s;
  `alpaca.position_unparsed` at most once per 60 s; the `risk.order_sync_failed` traceback once per row
  and exception type, then at most once per 60 s per row; holdings re-read at most every 10 s after a
  failed or short read; admission's stall bound `MANAGE_STALL_S` = 30 s; the broker close floor 1.0 s;
  `shutdown.timeout_s >= 30` when `shutdown.flatten` is true.
- New incident reason `unreadable_order` (fits `String(24)`, no migration).
- Wall-clock-free tests: inject `clock` / `monotonic` as the existing tests do. Waits that the code
  sleeps for (the publish retry back-off, the broker close bound) are constructor or function keywords
  whose defaults are the spec values, so tests pass small values instead of sleeping on the wall clock.

## Builder calls settled here (spec 11 and the spec's "(builder call)" marks)

1. **Delivery worker.** `MarketFeed.deliver()` is a long-running coroutine. `run_core` starts it as its
   own task, next to the stream task. It is not a `Supervisor` `Loop`, because a loop stops with the
   other loops and the worker must outlive them (spec 3.1, shutdown order). `deliver()` catches every
   `Exception` of a publish attempt, so it ends only when cancelled. Because it is not a loop, two
   checks replace the supervisor's stall detection (spec 3.1 "supervised"):
   - `tick()` logs `feed.delivery_stalled` (error: `waited_s`, `queue_len`, at most once per 60 s) when
     the queue head has waited longer than `DELIVERY_STALL_S = 30.0`, the bound `feed.tick` has
     today. A hung `publish` or a dead worker is no longer silent now that the tick never awaits one.
   - `run_core`'s main loop treats `deliver_task.done()` like stream death: it begins shutdown with
     cause `delivery_death` and logs the task's exception.
   `MarketFeed.delivered()` waits until the queue is empty and no publish is in flight (tests use it in
   place of `bus.drain()` after feed input). `MarketFeed.stop_delivery()` drains the queue, stopping at
   the first failed publish (with the journal down, draining would take the whole teardown budget
   and leave `bus.close` none), and then cancels the worker. Whatever is still queued is dropped with
   `feed.events_dropped` (error: count), also when `stop_delivery` is itself cancelled at the
   teardown deadline.
2. **Write failures are recorded, not raised.** `_accept` catches a failed `upsert_bars` and records the
   minute in `_unpersisted`. A 1m `BarClosed` is enqueued only once its minute is persisted. A minute
   that is still unpersisted when its window closes is logged `feed.bar_unpersisted`, kept in history,
   and announced then, ahead of that window's aggregates (it is in history, and the scanner reads
   history).
3. **Clamp:** `_observe(symbol, min(ts, now))`.
4. **Quote receipt time:** `_quote_received: dict[str, datetime]`. The new query is
   `quote_effective_ts(symbol) -> datetime | None` (`min(quote.ts, received_at)`).
   `ExitMarketView` gains it and `_trusted_bid` uses it. Check 2 and the pre-submit re-check keep
   `Quote.ts`.
5. **`MalformedResponse` boundary.** `_parsing`, `_body` and `_body_or_empty` take
   `error: type[BrokerError] = BrokerError`. `get_order`, `get_order_by_client_id` and the `order_fills`
   path pass `MalformedResponse`. With `MalformedResponse`, `_parsing` turns a plain `BrokerError` or an
   `_Answered` into `MalformedResponse` (the message is kept; a plain one gets the request id).
   `UnknownOrderStatus`, `OrderNotFound` and `MalformedResponse` pass through unchanged. A non-2xx answer
   is a plain `BrokerError`, with one exception: `get_order` and `get_order_by_client_id` have an
   explicit 404 branch **before** `_body`. A 404 whose body is a JSON object is "not found"
   (`OrderNotFound` / `None`); any other 404 body (empty, HTML, a JSON list or string) raises
   `MalformedResponse` there and never reaches `_body`. `cancel_order`'s 404 branch raises
   `OrderNotFound` for a JSON object and a plain `BrokerError` otherwise. The page cap and `_merge`'s
   "differs between reads" raise `MalformedResponse`.
6. **The stage-specific evidence** goes through a keyword: `_read_order(..., track: bool = False)`. Only
   `_read` passes `True`. When it is set, a decoded `get_order` discards `_status_unknown` for the row
   before the executions read starts.
7. **Self-clearing incidents** become one shared constant, `SELF_CLEARING_INCIDENTS =
   frozenset({"fills_missing", "unreadable_order"})` in `risk/resolve.py`. It is used by the ledger's
   `_book` guard, the engine's `open_missing` / re-read set and `repair fills-missing`.
   `Ledger._incident` stays as it is: `unreadable_order` carries a type (b) clock, so it takes the
   existing `resolve_since == clock` guard.
8. **Rate-limited sync-failure log:** `RiskEngine._log_sync_failure(row_id: int, error: BaseException)`.
   It is used by every `risk.order_sync_failed` site in `_read` and `_reread_incidents`, including the
   budget-spent and no-broker-id lines. Its state is pruned to unsettled rows.
9. **Partial positions:** `PartialPositions(BrokerError)` lives in `broker/base.py`, with the fields
   `positions: tuple[Position, ...]` and `skipped: int`; SimBroker never raises it.
   `RiskEngine.sellable_positions()` returns `Sellable(held: tuple[HeldPosition, ...], unparsed: int)`,
   a new frozen dataclass in `risk/types.py`.
10. **One positions read per step:** `_control_phase` returns
    `_Control(request: FlattenRequest | None, generation: tuple[int, int] | None, holdings: Sellable |
    None)` (`generation` is `repo.order_fill_generation`'s value, `_complete`'s `g1`). The holdings come
    from the step's single read; `holdings is None` means "unavailable", and `generation is None`
    means it was not read, so the step is not flat. The order inside `_control_phase` is kept: read the
    request, cancel entries, `_latch_all`, then (with a pending request) read the generation and then
    holdings once, where `_sell_external` reads today. The latch is never delayed behind a broker read
    (spec 6 needs only the generation before the holdings read). A kill-only step reads only with
    `kill.flatten` true and `can_trade`; a kill without `kill.flatten` and no request reads nothing.
11. **Admission M1:** `AdmissionReadiness(..., manage_stall_s: float)` gets a required keyword and
    `run_core` passes `MANAGE_STALL_S`. A cancelled step counts as raised (the supervisor never cancels a
    step except at stop, so this only covers shutdown). `cycle.admission_waiting` gains the reasons
    `position manager step failed` and `position manager step hung`, so the log never shows an empty
    `unmet` while admission is closed for one of them.
12. **M5:** the runner's 20 s budget moves to `core/config.py` as `RUNNER_CLOSE_BUDGET_S = 20.0`.
    `core/cycle.py` keeps `CLOSE_BUDGET_S = RUNNER_CLOSE_BUDGET_S`.
13. **Broker close bound:** `BROKER_CLOSE_S = 1.0` and `close_quietly` live in `broker/base.py` (the
    runtime imports them). The constant is the `broker` teardown floor and the bound on both
    failure-path closes: `_check_broker`'s `broker.aclose` and `AlpacaBroker.connect`'s `http.aclose`
    after a failed first `/account` read. Both take `close_s: float = BROKER_CLOSE_S`. A close that
    hangs or raises never replaces the original error.
14. **Cancelled `alpaca.http` line:** it is logged in `_AlpacaClient._send`, so both clients get it. A
    data GET cut by the source's own deadline therefore logs the `Cancelled` line and then the existing
    `DeadlineExceeded` line; a test pins both.
15. **Echo mock:** `Router.add(..., echo: bool = False)`. The seven order fields are copied from the request
    body; a field the request does not carry (e.g. `limit_price` on a market order) is set to null,
    because `_ack` reads `raw["limit_price"]`.

## Review Focus

1. **The teardown deadline hits while the worker is stuck inside a publish.** Expected: the
   `feed.deliver` step is forced, `feed.events_dropped` names the count, `bus.close` still runs, and
   the teardown ends within its deadline (Task 1 `test_teardown_drops_queued_events_at_the_deadline`).
2. **A quote with an equal timestamp but a different book** (a REST answer for the same second) is a new
   observation. Expected: it replaces the stored quote and refreshes `received_at`; only an identical
   quote keeps the first receipt (Task 3 `test_equal_ts_new_book_is_a_new_observation`).
3. **A malformed client-id lookup during resolution.** Expected: `lookup_failed`, never
   `unreadable_order` (that comes only from direct reads), and the row gets no malformed evidence
   (Task 5 `test_a_malformed_lookup_is_lookup_failed_not_unreadable`).
4. **A kill-only flatten while one positions row is unparseable.** Expected: the parsed external
   holdings are still sold, there is one positions read per step, and no flat check runs (Task 7
   `test_kill_only_flatten_sells_parsed_holdings_despite_an_unparsed_row`).
5. **The delivery worker hangs inside a publish, or dies.** Expected: after 30 s `feed.tick` logs
   `feed.delivery_stalled` while quotes, bids and staleness keep working; a dead worker shuts the
   core down like stream death (Task 1 `test_hung_publish_raises_delivery_stalled_and_exits_keep_working`,
   `test_dead_delivery_worker_stops_the_core`).

---

### Task 1: Feed event queue and delivery worker (spec 3.1, first half)

**Files:**
- Modify: `src/autotrader/core/feed.py` (module docstring lines 3-6; `on_bar`, `on_quote`, `tick`,
  `_finalize_due`, `_announce`, `_mark_fresh`, `_check_age`)
- Modify: `src/autotrader/core/runtime.py` (`_Started`, startup next to `stream_task`, `_teardown`)
- Test: `tests/unit/core/test_feed.py`, `tests/unit/core/test_runtime.py`,
  `tests/integration/test_scanner_feed.py` (and any other test that feeds `MarketFeed` and then reads
  events: `rg -l "MarketFeed\(|make_feed\(" tests`)

**Interfaces:**
- Produces: `MarketFeed._enqueue(event: DomainEvent) -> None` (sync);
  `async def deliver(self) -> None`; `async def delivered(self) -> None`;
  `async def stop_delivery(self) -> None`; `PUBLISH_RETRY_S = 1.0` (default of the new
  `MarketFeed(..., publish_retry_s: float = PUBLISH_RETRY_S)` keyword); `PUBLISH_LOG_EVERY_S = 60.0`;
  `DELIVERY_STALL_S = 30.0`. `_mark_fresh` becomes sync.
  `_teardown(..., feed: MarketFeed | None = None)`. The new teardown step `feed.deliver` runs after
  `stream` and before `bus.close`.

- [ ] **Step 1: Move the existing tests onto the worker.** `make_feed` (`test_feed.py`) and the
  scanner-feed rig start `asyncio.create_task(feed.deliver())` and cancel it at teardown, with
  `publish_retry_s=0.01`. Every place that awaits feed input and then reads events (`bus.drain()`,
  `event_types(sessions)`, `announced`) first awaits `feed.delivered()`. Run
  `uv run pytest tests/unit/core/test_feed.py tests/integration/test_scanner_feed.py -q`. Expected:
  FAIL only because `deliver` / `delivered` / `publish_retry_s` do not exist yet.
- [ ] **Step 2: Write the failing feed tests** in `test_feed.py`. Use a `HeldBus` / `FailingBus`
  wrapper around the real `EventBus` that holds or fails the n-th `publish`.
  - `test_events_go_through_the_queue_in_decision_order`: `SymbolFresh` and then a `BarClosed` arrive at
    the subscriber in that order.
  - `test_failed_on_bar_publish_is_delivered_on_the_next_drain`: the first publish raises and is
    retried after `PUBLISH_RETRY_S`; exactly one `BarClosed` is delivered.
  - `test_failed_symbol_fresh_keeps_its_place_ahead_of_bars`
  - `test_enqueue_while_publishing_keeps_order_and_publishes_nothing_twice`
  - `test_held_publish_does_not_block_quotes_or_the_tick`: hold `publish()` open. `on_quote` still
    updates `feed.quote(sym)`, and `tick()` still finalises a due window and marks a symbol stale.
    After the release, the held event and those behind it are delivered in order.
  - `test_reconnect_while_a_publish_is_held_does_not_delay_the_tick`: the source flips to
    disconnected and back while the worker is held. Both `tick()` calls return without waiting.
    `FeedDisconnected` and then `FeedConnected` are delivered in order after the release.
  - `test_failed_publish_in_the_finalise_batch_keeps_history_and_events_exact` (the PLAN §4 acceptance
    case): two symbols, timeframes `["5m", "15m"]`. Parametrise over the batch's first publish failing
    and one in the middle failing. After the retry, both symbols' 1m and 5m histories hold the window
    once, both event streams deliver it once and in order, and the open 15m bucket's volume equals the
    sum of its minutes.
  - `test_publish_failed_logs_at_most_once_per_60_s_then_recovered`
  - `test_hung_publish_raises_delivery_stalled_and_exits_keep_working`: hold `publish()` for an injected
    31 s. `tick()` logs `feed.delivery_stalled` once; `feed.quote(sym)` and `is_stale` still update.
  - `test_stop_delivery_drains_then_stops`
  - `test_stop_delivery_stops_at_the_first_failed_publish_and_drops_the_rest`: `events_dropped` with
    the count; it returns at once instead of retrying.
  - `test_delivered_waits_for_an_in_flight_publish`
  - `test_publish_retry_backoff_does_not_hold_the_bus_lock`: the worker's publish fails; during its
    back-off a `publish_tx` unit commits at once.
  - In `tests/unit/core/test_position_manager.py`, with a real `EventBus`, a real `MarketFeed` and its
    worker (Codex's reproduction on PR #58):
    `test_latch_waits_for_at_most_one_feed_publish`. Pause `repo.append_event` for a `SymbolFresh`
    inside `EventBus.publish` with more feed events queued behind it. While it is held, a third
    publisher (a plain `bus.publish` of a non-feed event) queues, then the stop (bid 95) queues its
    latch. The latch has not committed while the write is held. After the release, the order of
    commits is: the held `SymbolFresh`, the third publisher's event, the latch, and only then the next
    queued feed event (the lock serves waiters in FIFO order, and the worker's next publish queues
    behind the latch). The step then calls `exit()`. This pins the scoped guarantee: one feed publish
    ahead of the latch, never the feed's queue.
- [ ] **Step 3: Write the failing runtime tests** in `test_runtime.py`.
  - Extend `test_stop_lets_a_bar_in_flight_finish_its_journal_writes`: the in-flight bar's `BarClosed` is
    in the `events` table **and** delivered before `bus.close` completes.
  - `test_teardown_drops_queued_events_at_the_deadline`: the worker is held in a publish past the
    deadline. `feed.deliver` is in `forced`, `feed.events_dropped` is logged with `count >= 1`, and
    `bus.close` still ran.
  - `test_dead_delivery_worker_stops_the_core`: the worker task ends with an exception (patch
    `deliver`). The core shuts down with cause `delivery_death`, the exception is logged, and the exit is
    unclean.
- [ ] **Step 4: Run them.** `uv run pytest tests/unit/core/test_feed.py tests/unit/core/test_runtime.py -k "queue or drain or held or reconnect or publish or in_flight or dropped or keeps_its_place or stalled or delivered or delivery or backoff" -v && uv run pytest tests/unit/core/test_position_manager.py -k "latch_waits_for_at_most" -v`.
  Expected: FAIL.
- [ ] **Step 5: Implement.** `_outbox: deque[DomainEvent]` and `_outbox_ready: asyncio.Event`.
  `_enqueue` appends and sets the event. `deliver()` waits on the event and publishes the head; it pops
  only after `publish()` returns, sleeps `PUBLISH_RETRY_S` on a failure (outside the bus lock: the
  sleep follows the raising `publish()` call), and logs
  `feed.publish_failed` (warning: `event_type`, `symbol` or None, `queue_len`) at most every
  `PUBLISH_LOG_EVERY_S` while the queue is not empty, then `feed.publish_recovered` once it empties.
  Every `await self._bus.publish(...)` in the feed becomes `self._enqueue(...)`, including
  `FeedConnected` / `FeedDisconnected` in `tick`. Runtime: start the worker after the
  `control.requested` check, next to `stream_task`, keep it in `_Started`, and pass the feed to
  `_teardown`. The new step is `await bounded("feed.deliver", feed.stop_delivery())` after `stream`.
  The main loop next to the stream-death check (`runtime.py` ~509) checks `deliver_task.done()`.
  `tick()` checks the head's age (enqueue time is kept with each event) before its other work.
  Rewrite the docstring's "a failed event write is not retried" and the `_teardown` step list.
- [ ] **Step 6: Verify.** `uv run pytest -q && uv run mypy && uv run ruff check`. Expected: all green.
- [ ] **Step 7: Commit** with `git commit -m "feat(feed): ordered event queue with its own delivery worker"`.

### Task 2: Finalise batch first, persist and announce failures later, idempotence guard (spec 3.1, second half)

**Files:**
- Modify: `src/autotrader/core/feed.py` (`_accept`, `on_bar`, `_finalize_due`)
- Test: `tests/unit/core/test_feed.py`

**Interfaces:**
- Consumes: `_enqueue` (Task 1).
- Produces: `_unpersisted: dict[str, set[datetime]]` and `_unannounced: dict[str, set[datetime]]`.
  `_accept(bar) -> bool` no longer raises on a write failure. New log events:
  `feed.bar_write_failed` (warning), `feed.bar_unpersisted` (error) and
  `feed.finalise_duplicate_skipped` (error).

- [ ] **Step 1: Write the failing tests.** All of them run with two symbols and timeframes `["5m", "15m"]`.
  - `test_failed_on_bar_write_is_written_and_announced_by_the_finalise_tick`: `upsert_bars` raises once.
    No `BarClosed` is delivered yet; after the next tick the row is in the DB and announced exactly once.
  - `test_failed_write_mid_merge_announces_the_minutes_accepted_before_it`
  - `test_minute_still_unpersisted_at_close_is_logged_kept_and_announced_before_its_aggregates`
  - `test_unpersisted_minutes_are_retried_even_when_the_verify_fetch_fails`
  - `test_failed_rest_correction_write_is_logged_at_close_and_not_announced_twice`: a stream minute is
    persisted and announced; REST corrects it in step 1 of the tick that closes the window, and that
    upsert fails. There is no second attempt: the same call closes the window, so step 3 logs
    `feed.bar_unpersisted` for it at once and clears it. History holds the correction, the DB keeps the
    stream value, and exactly one `BarClosed` exists for that minute.
  - `test_failed_stream_correction_write_is_retried_by_step_0`: a stream minute is persisted and
    announced; the stream re-sends it with different values (`_accept`, not new) and that upsert fails.
    The next finalise tick's step 0 retries it successfully: the DB holds the re-sent values, nothing
    is logged at close, and no second `BarClosed` is published.
  - `test_unpersisted_minute_of_a_later_window_stays_unannounced_through_an_earlier_close`: after a
    delayed tick, the 10:05 stream bar is pending when the window ending at 10:05 closes; its write and
    the step 0 retry both fail. No `BarClosed` for 10:05 is enqueued at that close and it stays in
    `_unannounced` and `_unpersisted`. Parametrise the next step: (a) the next tick's retry succeeds,
    or (b) every retry fails until the 10:05 window closes. Either way exactly one `BarClosed` for 10:05
    is delivered, and in (b) `feed.bar_unpersisted` is logged at its own close.
  - `test_finalise_skips_a_minute_already_in_history_and_logs_it`: put a minute into both `_history`
    and `_pending` by hand. It is not appended twice, and the skip is logged at error level.
- [ ] **Step 2: Run them.** `uv run pytest tests/unit/core/test_feed.py -k "finalise or write or unpersisted" -v`.
  Expected: FAIL.
- [ ] **Step 3: Implement.** `_accept`: a new minute goes into `_unannounced`; a failed
  `upsert_bars` adds it to `_unpersisted` and logs a warning. `on_bar`: after `_accept`, enqueue the
  symbol's unannounced and persisted minutes in minute order. `_finalize_due` runs in this order:
  - (0) retry each symbol's `_unpersisted` minutes, before the REST verify fetch, so a failing fetch
    (the early `return` while retrying) does not also skip the write retry;
  - (1) merge REST as today, with no local `recovered` list;
  - (2) freshness;
  - (3) every minute below `due_end` still in `_unpersisted`, announced or not (a failed REST
    correction of an announced minute is the case that is not in `_unannounced`), gets
    `feed.bar_unpersisted` and leaves `_unpersisted`. This runs before step 4 pops `_pending`, so no
    failure is left without its bar. Then enqueue, in minute order, the minutes in `_unannounced` that
    are not (or no longer) in `_unpersisted`, and remove only those from `_unannounced`. A minute at or
    beyond `due_end` whose write is still failing (a later window's bar already pending after a delayed
    tick) stays unannounced and unpersisted until a retry succeeds or its own window closes. A
    corrected minute is never announced twice, because only `_unannounced` minutes are ever enqueued;
  - (4) pop the closed minutes and append them, skipping (with the error log) any ts the 1m history
    already holds, then the resampler adds and `close_until`, enqueueing aggregates in today's order;
  - (5) `_finalized_until = due_end`.

  Steps 3 to 5 run without an await.
- [ ] **Step 4: Verify.** `uv run pytest -q && uv run mypy && uv run ruff check`. Expected: all green.
- [ ] **Step 5: Commit** with `git commit -m "fix(feed): finalise the whole batch before any publish; retry failed bar writes"`.

### Task 3: Future timestamps, price-age clamp, exit-side quote receipt time (spec 3.2)

**Files:**
- Modify: `src/autotrader/core/feed.py` (`on_bar`, `_finalize_due` merge, `backfill`, `_refresh_from_rest`,
  `_accept_quote`, `_observe`, new `quote_effective_ts`)
- Modify: `src/autotrader/core/position_manager.py` (`ExitMarketView`, `_trusted_bid`)
- Test: `tests/unit/core/test_feed.py`, `tests/unit/core/test_position_manager.py`, `tests/pm_harness.py`
  (the fake `View` gains `quote_effective_ts` returning `quote.ts`; `Harness` gains a `market=` keyword
  so a real `MarketFeed` can stand in; `rg "def is_stale" tests` finds every other fake)

**Interfaces:**
- Produces: `FEED_CLOCK_SKEW_S = 60.0`; `MarketFeed.quote_effective_ts(symbol: str) -> datetime | None`;
  `ExitMarketView.quote_effective_ts`; the log `feed.future_ts_dropped` (error: symbol, source, kind,
  ts, now).

- [ ] **Step 1: Write the failing tests.**
  - `test_future_quote_and_bar_are_refused_per_source`: parametrise over the sources stream, rest_latest,
    rest_verify and backfill fetch. `FakeSource.history` filters to the requested window, so the
    rest_verify and backfill cases use a source subclass that returns the future bar anyway. At
    `now + 60 s` the quote or bar is accepted; at `now + 60.001 s` it is refused and touches neither
    `_pending`, `_quotes`, `_observed` nor the DB. (Backfill DB rows are read with `until=end`, so a
    future row cannot come back; the check there is defence only and needs no test.)
  - `test_far_future_quote_no_longer_freezes_later_quotes`: a quote stamped 1 h ahead is refused, and
    the next real quote is stored.
  - `test_price_age_is_clamped_to_now`: a bar with `ts = now` gives a price age of 0, not -60.
  - `test_future_ts_log_is_throttled_per_symbol_and_source`
  - `test_equal_ts_new_book_is_a_new_observation` (Review Focus 2), and
    `test_identical_quote_replay_keeps_the_first_receipt`.
  - The three PM tests run with a real `MarketFeed` as the `PositionManager`'s market, on one shared
    `Clock` (the fake `View` would supply the effective timestamp itself, so the tests would pass
    without exercising `min(ts, received_at)`):
    - `test_host_clock_30_s_behind_keeps_bids_and_stops_working`
    - `test_quote_60_s_ahead_is_trusted_at_once_and_expires_60_s_after_receipt`: the symbol is kept
      fresh by bars. The bid is trusted at receipt and `None` at receipt + 60.001 s.
    - `test_replayed_identical_quote_does_not_extend_trust`: the same, with the identical quote replayed
      at +45 s; the bid is still `None` at +60.001 s.
  - PM wiring on the fake: `test_trusted_bid_ages_the_effective_timestamp`.
- [ ] **Step 2: Run them.** `uv run pytest tests/unit/core/test_feed.py tests/unit/core/test_position_manager.py -k "future or clamp or receipt or replay or clock_30 or equal_ts" -v`.
  Expected: FAIL.
- [ ] **Step 3: Implement.** One method, `_future(ts, now, symbol, source, kind) -> bool`, checks
  `ts > now + FEED_CLOCK_SKEW_S` and logs with the throttle; every entry point calls it before touching
  any state. A bar is judged by its start (`ts`). `_accept_quote` sets `_quote_received[symbol] = now`
  unless the new quote equals the stored one (ts, bid and ask). `_trusted_bid` ages
  `quote_effective_ts`. Update the docstring: the quote and bar rules, and the 60 s tolerance with its
  reason ("check NTP first").
- [ ] **Step 4: Verify.** `uv run pytest -q && uv run mypy && uv run ruff check`. Expected: all green.
- [ ] **Step 5: Commit** with `git commit -m "fix(feed): refuse timestamps over 60 s ahead; age exit bids from receipt"`.

### Task 4: `MalformedResponse`, the 404 rule, the ack log line (spec 4.1 adapter part, 4.3, 5.3)

**Files:**
- Modify: `src/autotrader/broker/base.py` (new `MalformedResponse`)
- Modify: `src/autotrader/broker/alpaca.py` (`_parsing`, `_body`, `_body_or_empty`, `_merge`,
  `_fills_by_order` cap, `get_order`, `get_order_by_client_id`, `order_fills` path, `cancel_order`,
  `_ack`, the module docstring's error list)
- Test: `tests/unit/broker/test_alpaca.py`, `tests/unit/broker/test_alpaca_fills.py`

**Interfaces:**
- Produces: `class MalformedResponse(BrokerError)` with the docstring "the broker answered about this
  order and the answer cannot be used". It is raised only by `get_order`, `get_order_by_client_id` and
  `order_fills`. New log: `alpaca.ack_invalid` (error: `order_id` through `diag(..., FIELD_RE)`,
  `request_id`, and a fixed `reason="order state contradicts itself"`; the exception type would read
  `_Answered`, which says nothing).

- [ ] **Step 1: Write the failing tests.** Each case asserts `pytest.raises(MalformedResponse)`
  and, for the "stays" cases, `type(e) is BrokerError`.
  - `get_order`: one test each for an unparsed 2xx, a 2xx list, a missing key, `filled`/0, a negative
    `filled_qty`, another order's id, `filled_qty > qty`, a bad decimal.
  - `get_order_by_client_id`: an unparsed 2xx, a missing key, a bad order id.
  - `order_fills`: a non-list page, a malformed activity, the page cap, an activity that differs
    between reads.
  - Stays a plain `BrokerError`: 500, 429, 401, 403 and 422 on each of the three methods, a read-phase
    transport error (`httpx.ReadTimeout` from the router; a connect-phase error is `RequestNotSent`,
    unchanged), and `UnknownOrderStatus` / `OrderNotFound` unchanged. `get_account`, `get_positions` and
    `asset_rules` never raise `MalformedResponse` for an unparsed 2xx.
  - 404 rule: parametrise over an empty body, an HTML body and a JSON list body.
    `get_order` → `MalformedResponse`, `get_order_by_client_id` → `MalformedResponse`, `cancel_order` →
    `type(e) is BrokerError`. A 404 with a JSON object (the probes `A-get-unknown-id`,
    `A-get-unknown-cid` and `A-cancel-unknown-id`) still gives `OrderNotFound` / `None` /
    `OrderNotFound`.
  - `test_ack_contradiction_logs_ack_invalid_with_the_order_id`: a 200 ack with `filled`/0. The error is
    logged with the broker order id and request id, then re-raised.
- [ ] **Step 2: Run them.** `uv run pytest tests/unit/broker/test_alpaca.py tests/unit/broker/test_alpaca_fills.py -k "malformed or 404 or ack_invalid" -v`.
  Expected: FAIL.
- [ ] **Step 3: Implement** per builder call 5. The 404 branch runs before `_body` in all three
  methods; its "not found" test is `result.parsed and isinstance(result.body, dict)`, and the other
  404 shapes raise `MalformedResponse` (the two reads) or `BrokerError` (`cancel_order`) inside that
  branch.
- [ ] **Step 4: Verify.** `uv run pytest -q && uv run mypy && uv run ruff check`. Expected: all green.
- [ ] **Step 5: Commit** with `git commit -m "feat(broker): MalformedResponse for unusable order reads; 404 needs a JSON object"`.

### Task 5: `unreadable_order`: engine, ledger, repair, rate-limited sync log (spec 4.1 engine part)

**Files:**
- Modify: `src/autotrader/risk/resolve.py` (`IncidentReason` gains `"unreadable_order"`;
  `SELF_CLEARING_INCIDENTS`)
- Modify: `src/autotrader/risk/engine.py` (`_Read` gets `malformed`, `__init__` the log state; `_read`,
  `_resolve`, `_decide`, `_reread_incidents`, `_read_order(track=)`, `_log_sync_failure`, module
  docstring lines ~24-81)
- Modify: `src/autotrader/core/ledger.py` (the `_book` guard, docstring ~54-70)
- Modify: `src/autotrader/core/repair.py` (`precheck_fills_missing`, the commit guard at
  `plan.action == "fills_missing"`, docstring)
- Modify: `src/autotrader/core/position_manager.py` (comment at ~648)
- Test: new `tests/unit/risk/test_unreadable.py`, reusing the `tests/unit/risk/test_resolver.py` rig;
  `tests/unit/core/test_ledger.py`, `tests/unit/core/test_repair.py`, `tests/unit/test_cli_repair.py`

**Interfaces:**
- Consumes: `MalformedResponse` (Task 4).
- Produces: `SELF_CLEARING_INCIDENTS`, `_Read.malformed: set[int]` (per sync pass),
  `RiskEngine._log_sync_failure(row_id: int, error: BaseException) -> None`.

- [ ] **Step 1: Write the failing tests** in `test_unreadable.py`. The broker is a `SimBroker` subclass
  whose `get_order` / `order_fills` raise `MalformedResponse` on demand.
  - `test_malformed_read_of_a_new_row_ends_in_one_unreadable_order_incident`: the row is linked and
    still `new`. It is a type (b) candidate from the first pass; exactly one durable `unreadable_order`
    incident appears at `resolve_since + 80 s`.
  - `test_a_decision_with_an_outdated_clock_writes_no_unreadable_incident`
  - `test_decoded_status_then_malformed_fills_ends_unreadable_not_unknown_status`: first an
    `UnknownOrderStatus` pass, then `get_order` decodes and `order_fills` is malformed.
  - `test_not_found_after_a_malformed_read_ends_not_found`
  - `test_entries_reject_on_all_symbols_before_the_bound_and_only_its_symbol_after`: in a reconciled
    core with the cash fault clear.
  - `test_after_restart_the_cash_fault_stays_and_admission_stays_closed`: a new engine on the same DB
    with the row unsettled. A fresh engine starts with `cash_fault = "not yet reconciled"`, so the test
    must show the fault is *kept*, not just present: run the real `_snapshot_step` with the real
    `Ledger` after the incident is written, assert the cash check reports `skipped` (an unsettled row,
    D20 (5)), `cash_fault` is still set, and `check()` rejects every symbol.
  - `test_clean_reread_books_and_the_settling_unit_clears_the_incident`: a re-read of a still-open order
    books its fills and keeps the incident; the final read settles the row and emits
    `OrderIncidentCleared`.
  - `test_unreadable_rows_are_reread_every_30_s_not_every_pass`
  - `test_a_failing_reread_of_an_unreadable_row_is_failed_only`: the re-read raises
    `MalformedResponse`, then `OrderNotFound`, then `UnknownOrderStatus`. Each time the row is in
    `failed` only, the incident stays open, and no new candidate or incident appears.
  - `test_final_status_with_a_fill_shortfall_keeps_unreadable_order`: the re-read decodes a final status
    whose fills fall short. The incident stays `unreadable_order` and no `fills_missing` is written.
  - `test_restart_inside_the_window_forgets_unreadable`
  - `test_asset_rules_failure_is_not_a_candidate`
  - `test_a_malformed_lookup_is_lookup_failed_not_unreadable` (Review Focus 3)
  - `test_sync_failure_traceback_once_per_row_and_type_then_every_60_s`
  - Repair: `repair fills-missing` on a final `unreadable_order` sell row books the synthetic fill and
    clears the incident; it is refused on a buy row (`BUY_FILLS_MISSING`); `repair link` and
    `repair not-submitted` refuse the row.
  - Ledger: an `unreadable_order` row books, while an `unknown_status` row still raises `_Deferred`.
- [ ] **Step 2: Run them.** `uv run pytest tests/unit/risk/test_unreadable.py tests/unit/core/test_repair.py tests/unit/core/test_ledger.py -k "unreadable" -v`.
  Expected: FAIL.
- [ ] **Step 3: Implement.** In `_read`, `except MalformedResponse` comes before `except Exception`:
  log the failure, add the row to `read.malformed`, `ahead`, `failed` and `candidates` as `(row, "b")`.
  The evidence is the pass's own (like `not_found`), never shared engine state: a concurrent `check()`
  that reads the row cleanly while the pass awaits its lookup must not change the pass's decision
  (Codex r1 on PR #59, `test_a_check_reading_the_row_during_the_lookup_leaves_the_pass_its_evidence`).
  `open_missing` becomes `row.incident in SELF_CLEARING_INCIDENTS` (the variable is renamed
  `self_clearing`, and so are the docstrings). `_resolve` passes `read.malformed` to `_decide`, which
  at the bound checks `unknown_status` first, then `unreadable_order`.
- [ ] **Step 4: Run the full suite with risk coverage.** `uv run pytest --cov -q && uv run coverage report --include='src/autotrader/risk/*' --fail-under=100 --show-missing && uv run mypy && uv run ruff check`.
  Expected: PASS with 100 % coverage.
- [ ] **Step 5: Commit** with `git commit -m "feat(risk): bound deterministically unreadable order rows as unreadable_order"`.

### Task 6: Linked row without a client id waits for the bound (spec 4.2)

**Files:**
- Modify: `src/autotrader/risk/engine.py` (`_decide`, its docstring)
- Test: `tests/unit/risk/test_unreadable.py`, `tests/unit/risk/test_resolver.py`

- [ ] **Step 1: Write the failing tests.**
  - `test_b_row_without_client_id_and_unmapped_status_waits_then_unknown_status`: before the bound
    there is no incident and no lookup call (spy); at the bound the incident is `unknown_status`.
  - `test_b_row_without_client_id_and_malformed_read_waits_then_unreadable_order`
  - `test_b_row_without_client_id_cleared_by_a_successful_read`
  - Unchanged and pinned: a type (a) row without a client id, and a (b) row from `OrderNotFound` without
    one, both give `no_ownership_proof` on the first pass.
  - `test_b_row_without_client_id_unknown_then_not_found_is_no_ownership_proof`: pass 1 raises
    `UnknownOrderStatus` (the row waits), pass 2 raises `OrderNotFound`. Pass 2 returns
    `no_ownership_proof` at once, although `_status_unknown` still remembers pass 1.
  - `test_owned_row_keeps_remembered_unknown_status_across_a_not_found_pass`: the same two passes for a
    row with an owned client id end `unknown_status` at the bound, as today.
- [ ] **Step 2: Run them.** `uv run pytest tests/unit/risk -k "without_client_id" -v`. Expected: FAIL.
- [ ] **Step 3: Implement.** `_Read` gains `not_found: set[int]` (rows whose direct read raised
  `OrderNotFound` in this pass), and `_resolve` passes it to `_decide`. In `_decide`, before the
  ownership return: if `kind == "b"`, the client id is missing or not owned, the row is **not** in this
  pass's `not_found`, and it is in `_status_unknown` or this pass's `unknown` / `malformed` (Codex r2
  on PR #59: `_Read.unknown` keeps the pass's own unmapped-status read, which a concurrent clean
  `check()` read may drop from `_status_unknown`), then skip the lookup. Before the
  bound return None; at the bound return `unknown_status` or `unreadable_order`. A row in `not_found`
  without a provable client id returns `no_ownership_proof` as today. The remembered evidence of owned
  rows is untouched.
- [ ] **Step 4: Run the full suite with risk coverage.** `uv run pytest --cov -q && uv run coverage report --include='src/autotrader/risk/*' --fail-under=100 --show-missing && uv run mypy && uv run ruff check`.
  Expected: PASS.
- [ ] **Step 5: Commit** with `git commit -m "fix(risk): a linked row without a client id waits for the bound"`.

### Task 7: Partial positions (spec 5.1)

**Files:**
- Modify: `src/autotrader/broker/base.py` (`PartialPositions`)
- Modify: `src/autotrader/broker/alpaca.py` (`get_positions` parses row by row; the
  `alpaca.position_unparsed` throttle)
- Modify: `src/autotrader/risk/types.py` (`Sellable`)
- Modify: `src/autotrader/risk/engine.py` (`_broker_positions`, `sellable_positions`, the `exit()`
  docstring)
- Modify: `src/autotrader/core/position_manager.py` (`ExitEngine.sellable_positions -> Sellable`,
  `_sell_external`, `_flat_check`)
- Test: `tests/unit/broker/test_alpaca.py`, `tests/unit/risk/test_engine.py`,
  `tests/unit/core/test_position_manager_control.py`, `tests/unit/core/test_runtime.py` (snapshot step)

**Interfaces:**
- Produces: `PartialPositions(positions: tuple[Position, ...], skipped: int)`;
  `Sellable(held: tuple[HeldPosition, ...], unparsed: int)`;
  `RiskEngine.sellable_positions() -> Sellable`. `broker_holdings()` and snapshots re-raise.

- [ ] **Step 1: Write the failing tests.**
  - Adapter: one row with symbol `"XYZ"` (unmappable) and one with `BTCUSD` raise `PartialPositions`
    with one parsed row and `skipped == 1`. `alpaca.position_unparsed` is logged once in 60 s and the
    raw symbol never appears in it. Still fail whole: not a list, an unknown `asset_class`, two rows
    per symbol, a bad decimal in a mappable row.
  - Engine: an exit of a parsed symbol proceeds. An exit of a symbol absent from the parsed rows rejects
    with `"state unavailable: PartialPositions"` and `no_position is False`. `sellable_positions()`
    returns `unparsed=1`. `check()` rejects with `state unavailable: PartialPositions`.
    `broker_holdings()` raises.
  - Snapshot: `_snapshot_step` commits a row with exposure NULL and sets the cash fault
    `snapshot: PartialPositions`.
  - PM: `test_flatten_is_never_flat_while_a_row_is_unparsed`. `remaining.holdings` holds
    `{"unparsed": 1}`.
  - PM: `test_kill_only_flatten_sells_parsed_holdings_despite_an_unparsed_row` (Review Focus 4).
- [ ] **Step 2: Run them.** `uv run pytest tests/unit/broker/test_alpaca.py tests/unit/risk/test_engine.py tests/unit/core -k "partial or unparsed" -v`.
  Expected: FAIL.
- [ ] **Step 3: Implement.** `_broker_positions`: on `PartialPositions` with `symbol` set and present in
  `e.positions`, continue with those rows; otherwise re-raise. `sellable_positions` catches it and
  returns the parsed non-dust rows with `skipped`. `_flat_check` is flat only if
  `holdings.held == () and holdings.unparsed == 0`.
- [ ] **Step 4: Run the full suite with risk coverage.** `uv run pytest --cov -q && uv run coverage report --include='src/autotrader/risk/*' --fail-under=100 --show-missing && uv run mypy && uv run ruff check`.
  Expected: PASS.
- [ ] **Step 5: Commit** with `git commit -m "fix(broker): one unparseable positions row no longer blocks other exits"`.

### Task 8: Transport and teardown (spec 5.2, 5.4)

**Files:**
- Modify: `src/autotrader/broker/alpaca_http.py` (`AlpacaHttp.is_paper`, `_send` cancelled line,
  `_ClosingStream.start_tls`, `ClosingBackend` only if the M7 test sends; docstring ~35-39)
- Modify: `src/autotrader/broker/alpaca.py` (`AlpacaBroker.__init__` drops `paper`; `connect`; `mode`)
- Modify: `src/autotrader/broker/base.py` (`BROKER_CLOSE_S`, `close_quietly`)
- Modify: `src/autotrader/core/runtime.py` (the `broker` floor, `_check_broker`)
- Test: `tests/unit/broker/test_alpaca.py` (the `broker()` helper and line ~359),
  `tests/unit/broker/test_alpaca_http.py`, `tests/unit/broker/test_alpaca_data.py`,
  `tests/unit/core/test_runtime.py`, plus every other constructor call: `rg -n "AlpacaBroker\(|paper=" src tests`
  (this also finds subclasses such as `Spy(http, paper=True, ...)` in `tests/integration/test_alpaca_engine.py:80`)

**Interfaces:**
- Produces: `AlpacaHttp.is_paper: bool` (True iff `base_url == PAPER_URL`);
  `AlpacaBroker(http, *, fees, orders_enabled=False, monotonic=...)`; in `broker/base.py`
  `BROKER_CLOSE_S = 1.0` and `async def close_quietly(close: Callable[[], Awaitable[None]], *,
  timeout_s: float, event: str) -> None`. It has a hard deadline, so `asyncio.wait_for` is not enough:
  `wait_for` waits for a cancelled task to finish, and `AlpacaHttp.aclose` starts the write client's
  close from a `finally` once the read client's close is cancelled (`alpaca_http.py` ~420-427), so a
  cancelled close can hang. Instead it runs `close()` as an owned task and waits with
  `asyncio.wait({task}, timeout=timeout_s)`. At expiry it cancels the task without awaiting it, keeps
  it in a module-level set until it is done, and consumes its result in a done callback (logged, never
  re-raised). It logs a raise or a timeout as `event` with the error type and never raises itself, so
  the caller's original failure propagates at once;
  `AlpacaBroker.connect(settings, *, transport=None, close_s=BROKER_CLOSE_S)`;
  `_check_broker(connect_broker, settings, timeout_s=BROKER_CHECK_S, close_s=BROKER_CLOSE_S)`.

- [ ] **Step 1: Write the failing tests.**
  - `test_orders_enabled_on_a_live_url_client_raises`
  - `test_mode_follows_the_base_url`
  - `test_cancelled_call_logs_one_alpaca_http_line`: `error == "Cancelled"`, `request_id is None`,
    and `CancelledError` still propagates.
  - Data: `test_deadline_cut_data_get_logs_cancelled_then_deadline_exceeded`
  - `test_start_tls_keeps_the_original_exception_when_aclose_raises`
  - `test_connect_phase_request_after_close_is_not_sent` (M7): a `loopback.py` server accepts TCP and
    holds the TLS handshake. Start a GET, call `http.aclose()`, then let the handshake complete. The
    server receives no HTTP request bytes, and the caller gets `RequestNotSent` or `BrokerError`.
  - Runtime: `test_broker_close_gets_a_1_s_floor_after_the_deadline`;
    `test_check_broker_failure_closes_within_the_bound_and_keeps_the_original_error`. The `aclose` hangs;
    with `close_s=0.05`, `_check_broker` re-raises the account error and logs `core.broker_close_failed`.
  - Connect: `test_connect_failed_account_read_with_a_hanging_close_raises_the_original_error` and
    `test_connect_failed_account_read_with_a_raising_close_raises_the_original_error`: the first
    `/account` read fails (500, and separately a read timeout) and `http.aclose` hangs or raises.
    With `close_s=0.05`, `connect` returns within the bound, re-raises the account error (not the close
    error), and logs `alpaca.close_failed`. A cancelled `connect` still closes (bounded) and propagates
    `CancelledError`.
  - `test_close_quietly_returns_at_the_deadline_when_cancellation_cleanup_hangs` (Codex's case): a real
    `AlpacaHttp` whose read and write clients' `aclose` both await unset `asyncio.Event`s.
    `close_quietly(http.aclose, timeout_s=0.05, ...)` returns within 0.05 s plus scheduling slack
    (assert under 0.25 s), although the cancelled task then hangs in the nested `finally`. Setting the
    events later lets the abandoned task finish, its result is consumed (no "exception was never
    retrieved" warning), and it leaves the module-level set.
- [ ] **Step 2: Run them.** `uv run pytest tests/unit/broker tests/unit/core/test_runtime.py -k "live_url or mode_follows or cancelled or start_tls or connect_phase or close or connect_failed" -v`.
  Expected: FAIL.
- [ ] **Step 3: Implement.** `_send` adds `except asyncio.CancelledError:` (log the line, re-raise).
  `start_tls`: wrap the inner `aclose` in `try/except Exception: pass`, then re-raise the original.
  `_check_broker`'s failure path and `AlpacaBroker.connect`'s `except BaseException` path both call
  `close_quietly` (`broker.aclose` / `http.aclose`, `timeout_s=close_s`, events
  `core.broker_close_failed` / `alpaca.close_failed`) before re-raising the original exception. If the M7
  test **sends**: `ClosingBackend` gets an `is_closed: Callable[[], bool]` from `AlpacaHttp`; a stream
  whose client closed during connect is closed and raises `httpcore.ConnectError`. If it does **not**
  send: keep the test as a pin; Task 12 records the finding in PLAN.
- [ ] **Step 4: Verify.** `uv run pytest -q && uv run mypy && uv run ruff check`. Expected: all green.
- [ ] **Step 5: Commit** with `git commit -m "fix(broker): paper guard from the base URL, cancelled-call log line, bounded broker close"`.

### Task 9: One positions read per Position Manager step; holdings-check throttle (spec 6)

**Files:**
- Modify: `src/autotrader/core/position_manager.py` (`_Control`, `_control_phase`, `_sell_external`,
  `_flat_check`, the module docstring's "Flat check" paragraph)
- Modify: `src/autotrader/core/admission.py` (`HOLDINGS_RETRY_S = 10.0`, `_holdings_next`, `_reset`,
  `ready`, `_check_holdings`, docstring)
- Test: `tests/unit/core/test_position_manager_control.py`, `tests/unit/core/test_admission.py`

**Interfaces:**
- Consumes: `Sellable` (Task 7).
- Produces: `_control_phase(now, can_trade) -> _Control`; `_sell_external(reason, now, holdings: Sellable)`;
  `_flat_check(request, control: _Control, now, can_trade)`.

- [ ] **Step 1: Write the failing tests.** They count `sellable_positions` calls per step with a
  counting `ExitEngine` fake; each exit's own sizing read is not counted.
  - `test_ordinary_step_reads_no_positions`: 0 reads.
  - `test_kill_only_flatten_step_reads_once_and_still_sells_external`: `kill.flatten` true; 1 read, and
    the external sale is sent.
  - `test_kill_without_kill_flatten_reads_no_positions`: 0 reads.
  - `test_latch_is_written_before_the_holdings_read`: a call-order spy shows `_latch_all`'s journal
    write before `sellable_positions`.
  - `test_flatten_request_step_reads_once`: 1 read, shared with the flat check.
  - `test_failed_shared_read_is_not_retried_and_the_step_is_not_flat`: 1 read; `holdings` is
    `"unavailable"`, and there is no completion.
  - `test_generation_is_read_before_the_shared_holdings_read`: a call-order spy.
  - Admission: `test_first_holdings_read_after_t_b_is_immediate`;
    `test_short_or_failed_read_is_retried_at_most_every_10_s`;
    `test_reset_makes_the_next_read_immediate`;
    `test_skipped_on_unsettled_guard_does_not_start_the_throttle`.
- [ ] **Step 2: Run them.** `uv run pytest tests/unit/core/test_position_manager_control.py tests/unit/core/test_admission.py -k "reads or generation or latch or throttle or immediate or retried or skipped" -v`.
  Expected: FAIL.
- [ ] **Step 3: Implement** per builder call 10 and spec 6. The latching stays first. Then, with a
  request pending, read the generation and then holdings once; kill-only with `kill.flatten` true and
  `can_trade`, read holdings once. A failed read logs `positions.flatten_read_failed`, sets `holdings=None`, and skips the
  external sale. Admission: `_holdings_next` is set to `clock() + HOLDINGS_RETRY_S` after a completed
  read that did not pass or a raising read, never after a skip; `_reset` clears it.
- [ ] **Step 4: Verify.** `uv run pytest -q && uv run mypy && uv run ruff check`. Expected: all green.
- [ ] **Step 5: Commit** with `git commit -m "perf(positions): one positions read per step; throttle the admission holdings check"`.

### Task 10: Admission M1 and shutdown M5 (spec 7)

**Files:**
- Modify: `src/autotrader/core/admission.py` (`manage`, `_eligible`, `manage_stall_s`, docstring (c))
- Modify: `src/autotrader/core/runtime.py` (pass `manage_stall_s=MANAGE_STALL_S`)
- Modify: `src/autotrader/core/config.py` (`RUNNER_CLOSE_BUDGET_S`, a `Shutdown` validator and comment)
- Modify: `src/autotrader/core/cycle.py` (`CLOSE_BUDGET_S = RUNNER_CLOSE_BUDGET_S`)
- Test: `tests/unit/core/test_admission.py`, `tests/unit/core/test_config.py`, `tests/unit/core/test_cycle.py`

- [ ] **Step 1: Write the failing tests.**
  - `test_a_raising_step_keeps_admission_closed_until_a_later_step_completes`
  - `test_a_cancelled_step_counts_as_raised` (shutdown only; the supervisor never cancels a step otherwise)
  - `test_waiting_log_names_a_failed_or_hung_step`: `cycle.admission_waiting`'s `unmet` holds
    `position manager step failed` / `position manager step hung`, never an empty list.
  - `test_a_step_in_flight_past_30_s_closes_admission`: inject the clock; a step held open for 30.001 s.
  - `test_continuous_1_2_s_steps_still_open_admission`
  - Config: `timeout_s: 29.9` with `flatten: true` → `ValidationError`; `30` passes; any value with
    `flatten: false` passes; the repo `config.yaml` loads.
  - `test_runner_uses_the_config_close_budget`: `cycle.CLOSE_BUDGET_S == config.RUNNER_CLOSE_BUDGET_S`.
- [ ] **Step 2: Run them.** `uv run pytest tests/unit/core/test_admission.py tests/unit/core/test_config.py tests/unit/core/test_cycle.py -k "step or timeout or budget or waiting" -v`.
  Expected: FAIL.
- [ ] **Step 3: Implement.** `manage`: record `_running = (seq, clock())`. On any `BaseException` set
  `_last_failed = True` and re-raise; on success store the report and set `_last_failed = False`;
  `finally: _running = None`. `_eligible` adds `not _last_failed`, and false while
  `_running` is set and `clock() - start > manage_stall_s`. `_waiting` adds the two new reasons.
- [ ] **Step 4: Verify.** `uv run pytest -q && uv run mypy && uv run ruff check`. Expected: all green.
- [ ] **Step 5: Commit** with `git commit -m "fix(admission): a raising or hung step blocks readiness; shutdown budget covers flatten"`.

### Task 11: Echoing Alpaca mock and an engine-level 200 ack (spec 9)

**Files:**
- Modify: `tests/unit/broker/alpaca_mock.py` (`Router.add(..., echo=False)`, `_Route.echo`, docstring)
- Test: `tests/integration/test_alpaca_engine.py`

- [ ] **Step 1: Write the failing tests.**
  - `test_echo_route_copies_the_order_fields_from_the_request`: the mock unit, with fields
    `client_order_id`, `symbol`, `side`, `type`, `time_in_force`, `qty` and `limit_price`; a market
    order's ack carries `"limit_price": null`.
  - `test_entry_and_exit_200_acks_pass_through_the_engine`: `RiskEngine` over
    `AlpacaBroker(http on PAPER_URL, orders_enabled=True)`. `check()` approves and its row has the ack's
    broker order id with status `new`; `exit()` does the same for a market sell.
- [ ] **Step 2: Run them.** `uv run pytest tests/integration/test_alpaca_engine.py -k "echo or 200_acks" -v`.
  Expected: FAIL.
- [ ] **Step 3: Implement.** For an echo route, `_handle` sets each of the seven fields in a copy of the
  queued json from `json.loads(request.content)`, or to `None` when the request lacks it.
- [ ] **Step 4: Verify.** `uv run pytest -q && uv run mypy && uv run ruff check`. Expected: all green.
- [ ] **Step 5: Commit** with `git commit -m "test(alpaca): echo mock drives a 200 ack through the engine"`.

### Task 12: Docs, decision record, PLAN (spec 8, 10)

**Files:**
- Modify: `SPEC.md` (§4.1, §4.5 if it names incident kinds, §4.6, §4.7, §13 if it lists alerts),
  `docs/alpaca-notes.md` (~158, ~249-252), `docs/runbook.md` (all passages listed in spec 10, the new
  entries, summed dust under flatten recovery), `docs/decisions.md` (D28 → accepted; markers on D20 (2),
  D20 (10), D21 (2), D23 (2)), `PLAN.md` (the 1.6d-1 row `done, PR #N`, the state line, §4: delete the
  closed "1.6d-1" items, with these exceptions:
  - "No submit queued after the pre-submit re-check" also binds 1.6d-2: move it under "1.6d-2 before
    writes are enabled";
  - the admission item's "Accepted costs to revisit" (an exit left unsettled after `T_b`, or a position
    reporting `failed`, keeps admission closed until it settles or is repaired; a cash fault set and
    cleared between two ticks is not seen) goes to SPEC's admission section as a stated limit (CLAUDE.md:
    a closed item's outcome lands in SPEC or a decision record);
  - add the M7 finding if Task 8 found no send.
  The engine I/O budget item is already under "Later WPs"; correct its premise per spec 8.)
- Modify: any module docstring still asserting the old behaviour (spec 10 list)

- [ ] **Step 1: Search for falsified claims.**
  `rg -n "not retried|404 means|no exit can be sent|except .fills_missing.|no supported repair|writes none|every tick|at once" SPEC.md PLAN.md docs src`.
  Also `rg -n "fills_missing" docs/runbook.md SPEC.md` to find each place that must also name
  `unreadable_order`. Fix every hit; record what was checked and what was already aligned for the PR body.
- [ ] **Step 2: Write the new runbook entries:** `unreadable_order` (with the repair matrix),
  `alpaca.position_unparsed`, `alpaca.ack_invalid`, `feed.publish_failed` / `feed.events_dropped`,
  `feed.bar_unpersisted`, `feed.future_ts_dropped` ("check the host clock (NTP) first").
- [ ] **Step 3: Verify, as CI does.** `uv run pytest --cov -q && uv run coverage report --include='src/autotrader/risk/*' --fail-under=100 --show-missing && uv run mypy && uv run ruff check && uv run ruff format --check`.
  Expected: all green.
- [ ] **Step 4: Commit** with `git commit -m "docs: align SPEC, runbook, alpaca-notes and PLAN with WP 1.6d-1; D28 accepted"`.
