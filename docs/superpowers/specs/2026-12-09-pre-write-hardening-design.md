# Pre-write hardening design (WP 1.6d-1)

Date: 2026-12-09. Status: approach and decisions approved by the owner in chat (`docs/decisions.md` D28); this
written spec merged in PR #57. Revised 2026-12-09 after a builder check and the Fable review (owner
go): feed skew tolerance 60 s instead of 2 s (D28 (7)), `unreadable_order` recovery, partial
positions in `exit()`, unannounced-minute tracking, admission M1 rule, acceptance cases. Revised again
after the Codex review of PR #57 (owner go): a delivery worker for feed events, an exit-side
effective quote timestamp, the type (b) creation guard for `unreadable_order`, stage-specific
status evidence, the startup cash gate in the acceptance case, positions reads per step kind
(kill-only flatten), and the rate estimate in HTTP requests. Codex re-review: connection events
queued too, shutdown drains the worker after the last producer, a replayed quote keeps its
first receipt time, first-minute exit count. Choices that D28 does not fix are marked **(builder call)**.

## 1. Why

WP 1.6d turns Alpaca paper order writes on. The owner split it (D28 (1)):

- **1.6d-1 (this WP):** everything that can be built and tested with no Alpaca write: the
  code fixes from PLAN §4 (now "1.6d-1 pre-write hardening"), the request-rate reductions, and the
  owner decisions those fixes need. SimBroker, the Alpaca HTTP mock and unit tests only.
- **1.6d-2:** `can_place_orders()` true for Alpaca paper, the shared rate budget, submit
  401/429, age-bound calibration (from the `scanner.candidate` ages of a paper `run core` on an
  always-on host), the request-rate measurement and the paper acceptance list.

The drift check of the 15 PLAN items against `origin/main` (b322667) found every one still
accurate; two needed corrections (the request count, the engine I/O budget premise, §8) and one
effect was missing (a far-future bar, §3.2).

## 2. Goals, non-goals, anti-goals

Goals:
- A feed event that fails to publish is retried, in order, and a failure never leaves history,
  the resampler and the event stream disagreeing; finalising a window twice changes nothing.
- A quote or bar timestamped beyond a skew tolerance never enters the feed.
- An order row whose direct read fails the same way every time is bounded like any other type (b)
  row: an incident at the bound, its symbol held, the other symbols free again; logging is
  rate-limited.
- One position-symbol row Alpaca returns in an unexpected shape no longer blocks the exits of
  every other symbol.
- Fewer trading-API reads per minute during a flatten and before admission opens.
- Transport and teardown gaps from the 1.6a/1.6c reviews closed.
- A test harness that can drive a 200 ack through the engine.

Non-goals (1.6d-2 or later):
- Enabling Alpaca writes; anything that needs a real order or paper evidence (401/429, the
  shared data/trading budget, measuring the rate, resolver bounds).
- Setting the age bounds or changing check 8's held-mark rule (calibration needs the data).
- Persisting queued feed events across a restart (approach C, rejected below).
- Slower order-status polls during a flatten: only if the 1.6d-2 measurement fails.

Anti-goals (a failure even if the code works):
- Any change that weakens an exit: an exit must never wait on an entry or a read this WP adds,
  and nothing here may lengthen what it waits on in the journal. One wait exists and stays (owner,
  PR #58, D28 (2)): the event bus serialises every event write under one FIFO lock, so an exit's latch
  (`publish_tx`) waits for whatever holds the lock or queued first. There is no global bound (another
  publisher or a multi-event unit may be ahead); this WP guarantees only that at most one publish from
  the feed's delivery worker is ahead of a waiting latch: the worker holds the lock only inside one
  `publish()` call, its retry back-off sleeps outside it, and its next publish queues behind the
  latch.
- A queue or delay between the pre-submit re-check and the send (PLAN §4: the order's age at
  Alpaca is the bound plus the remaining I/O budget).
- Treating an unparseable response as proof of anything (not found, flat, no order).

## 3. Feed

### 3.1 Ordered event queue (approach A, D28 (2))

Today (`core/feed.py`): `on_bar` stores a new minute in `_pending`, then publishes its
`BarClosed`; a failed publish is never retried (a redelivery is `new=False`). In
`_finalize_due` step 3 each aggregate is appended to history just before its own publish and
the resampler has already advanced, so one failed publish drops the rest of the batch (all
symbols, all timeframes) from history and from the bus, and `_finalized_until` stays put: the
next tick re-accepts the minutes already moved to history (`_pending` no longer holds them),
announces them again, appends them to the 1m history twice and re-adds them to the resampler,
doubling the volume of a still-open higher bucket.

Change:
- Every event the feed publishes (`BarClosed`, `SymbolFresh`, `SymbolStale`, `FeedConnected`,
  `FeedDisconnected`) goes through one in-memory FIFO queue on the feed (`_outbox`), never
  straight to the bus. Order across symbols and event types is kept (a `SymbolFresh` still
  precedes the bars that follow it; a connection transition keeps its place among the bars).
  The connection transitions are queued too: `EventBus.publish` holds the bus lock for its whole
  DB write (`bus.py`), so a `tick` publishing `FeedConnected` directly while the worker is stuck
  inside a publish would wait on that lock before reaching finalising and the staleness checks.
- Enqueueing is synchronous (no await), so the queue order is the order in which the feed
  decided on the events. Delivery is **one independently scheduled worker task** owned by the
  feed (started and stopped with it, supervised like the other `run core` loops), the only
  caller of `publish()` for feed events. Producers (`on_bar`, `on_quote`, `tick`,
  `_finalize_due`, `_check_age`, `_mark_fresh`) only append to the queue and set an
  `asyncio.Event`; they never await a publish. The reason: alpaca-py's stream reader awaits
  each handler before it reads the next message (`_consume` → `await self._dispatch`), so a
  handler that drained the queue and stalled on an event write or a backlog would hold every
  later quote, and with it the Position Manager's bid; releasing the feed lock does not help.
  The worker publishes from the head and pops only after `publish()` returned; on a failure it
  keeps the event and retries after a short back-off (1 s, **builder call**), never raising
  into anything. It logs `feed.publish_failed` (warning: event type, symbol, queue length) at
  most once per 60 s while the queue stays non-empty, and `feed.publish_recovered` once it
  empties.
- Shutdown order (`runtime.py` teardown): the worker is **not** stopped with the supervised
  loops. Today the teardown runs `source.stop` → `supervisor.stop` → the in-flight `stream`
  handler → `bus.close`, so a worker stopped with the loops could miss the last `BarClosed` the
  stream handler enqueues, and the bus would then close cleanly with that event still queued.
  New order: finish the producers (`source.stop`, the supervised loops including the feed tick,
  the in-flight stream handler), then a new step drains and stops the worker within the remaining
  budget, then `bus.close`. Events still queued at the deadline are dropped with
  `feed.events_dropped` (error, count), as a restart drops them.
- `_finalize_due` step 3 first appends the whole closed batch to history (all 1m minutes, then
  every aggregate `add`/`close_until` returned), enqueues their events in today's order, sets
  `_finalized_until = due_end`, then drains. History, resampler and `_finalized_until` advance
  together, before any publish can fail.
- `_mark_fresh` / `_check_age` enqueue instead of publishing. Nothing subscribes to
  `SymbolFresh` / `SymbolStale` today (the scanner reads `is_stale()`); the effect that matters
  is that a failed publish no longer aborts `on_bar` before its `BarClosed`, or the finalise
  tick between its merge and its batch.
- DB-write failures lose events the same way **(builder call:** in scope): today `_accept` puts
  a minute in `_pending` before its write, so after a failed write the stream's redelivery is
  `new=False`, and in merge step 1 the minutes accepted before the failing write sit in
  `_pending` with `old == b`, so the next tick neither retries nor announces them (`recovered` is
  a local list). Change: `_pending` keeps today's semantics (a minute stays resampled into
  history even if its write failed and the window later closes unverified), and the feed keeps
  two instance sets per symbol: minutes whose DB write has not succeeded (retried by the next
  finalise tick before the window closes; still failing at the close: `feed.bar_unpersisted`
  error, the minute stays in history) and minutes accepted but not yet enqueued (enqueued at
  the next opportunity: the next `on_bar` for the symbol or the finalise tick, in minute order
  ahead of that tick's batch).
- Idempotence guard: `_finalize_due` skips (no append, no resampler add, no event) a 1m minute
  the 1m history already holds; with the queue this should never trigger, so it logs
  `feed.finalise_duplicate_skipped` at error level.
- Queued events are lost on a restart, as events are today: the backfill rebuilds history but
  announces nothing. The queue is unbounded in code; a DB outage adds about
  `symbols × (1 + timeframes)` events per minute.

Acceptance, worker: a disconnect and reconnect while the worker is blocked inside a publish
does not delay the tick's finalising or staleness checks, and the transitions are delivered in
order afterwards; the existing shutdown test with a bar in flight (`test_runtime.py`) also
checks that the bar's `BarClosed` is delivered before the bus closes.

The 1m `BarClosed` of a stream bar in `on_bar` keeps its timing (announced when it first
arrives, before verification); only its delivery goes through the queue.

Acceptance, delivery: with a `publish()` held open (not failing), a later stream quote still
updates the stored quote and the Position Manager's trusted bid, and the feed tick still runs
(staleness checks, finalising) before the write is released; the held event and those behind it
are delivered in order once it is.

Acceptance (PLAN §4): two symbols close the same window and one event write fails (the first
`publish` of the batch, and separately one in the middle); after the retry both symbols' 1m and
higher histories hold that window exactly once, both event streams deliver it exactly once, in
order, and the open higher bucket's volume is unchanged. "Delivered once" is the bound:
`EventBus.publish` commits and then enqueues, so a commit that landed but raised (or a
cancellation between commit and enqueue) persists the event twice and delivers it once; that is
accepted (the scanner filters history to `≤ bar_ts` and suppresses an obsolete bar). Also:
- a failed `on_bar` publish is delivered on the next drain; a failed `SymbolFresh` keeps its
  place ahead of the bars behind it;
- an enqueue while the worker is publishing keeps order and publishes nothing twice;
- a failed `on_bar` DB write: the minute is written and announced by the finalise tick; a
  failed write in the middle of merge step 1: the minutes accepted before it are announced;
- the idempotence guard skips a minute already in the 1m history and logs it.

Rejected: B (advance `_finalized_until` per symbol and roll back a failed symbol's batch) needs
resampler rollback, which `Resampler` cannot do; C (persist pending events in a table, replay at
start) needs a migration and a recovery path for a harmless loss (no exit uses `BarClosed`).

### 3.2 Far-future timestamps (D28 (7))

Today nothing in the feed checks a timestamp against the clock. A quote dated far ahead is
stored, every later quote is refused as out of order, its negative age keeps the Position
Manager's bid trusted and the symbol fresh. A far-future stream bar passes
`bar.ts >= _finalized_until`, sits in `_pending` forever (finalising pops only `t < due_end`),
becomes the symbol's last trade, and `_observe(ts + 1m)` freezes price age.

Change: the feed refuses a quote with `ts > now + 60 s` and a bar whose start (`ts`) is
`> now + 60 s`, from every source (stream, REST latest, REST verification, backfill), before it
touches `_pending`, `_quotes`, `_observed` or the DB. One constant `FEED_CLOCK_SKEW_S = 60.0` in
`core/feed.py`. It is deliberately much looser than the entry check's 2 s
(`CLOCK_SKEW_TOLERANCE_S`, unchanged): a host clock running behind makes real quotes look like
future ones, and refusing them in the feed would remove the Position Manager's trusted bid and
so the stop, trailing and take-profit exits (bars would keep the symbol fresh, so no stale exit
either), turning an entry-side fail-closed check into an exit-side fail-open one (D28 (7)). A
far-future quote now freezes the symbol's quote for at most 60 s. Log `feed.future_ts_dropped`
at **error** level (symbol, source, kind, ts, now), at most once per symbol and source per
60 s; the runbook entry says check the host clock (NTP) first. A refused REST bar
in verification is dropped alone, as an invalid bar is (§4.1). The rule is on a bar's start, not
its end: whether Alpaca's latest-bar endpoint can return the minute still forming is not
recorded, and such a bar must not be refused on every refresh. Price age is clamped:
`_observe(min(t, now))` for a bar's end and a quote's `ts`, so neither a forming bar nor a quote
up to 60 s ahead reads fresher than now **(builder call)**. That alone does not cover the exit
path: `PositionManager._trusted_bid` ages the raw `Quote.ts`, so a quote stamped 60 s ahead
would stay trusted for `stale_alert_s` (60 s) plus its lead after receipt. The feed therefore
stores each quote with its receipt time, and exit freshness uses the quote's effective
timestamp `min(Quote.ts, received_at)`: a lagging host keeps a usable bid at once, and the bid
expires `stale_alert_s` after receipt at the latest. `_accept_quote` accepts an equal
timestamp (e.g. the same book returned again by REST); a quote identical to the stored one
(same `ts`, bid and ask) keeps the stored first `received_at` and is not observed again, so a
replay is not a new observation: it cannot extend the bid's trust, and it cannot refresh price
age (`_observe` of its `ts` clamped to the later now would) and so delay a stale exit. Entry
validation (check 2 and the pre-submit re-check) keeps the raw `Quote.ts` and its 2 s rule.

Acceptance: per source, a quote and a bar at `now + 60 s` are accepted and beyond it refused;
the frozen-quote regression (a quote 1 h ahead no longer blocks later quotes); the clamp; a host
clock 30 s behind keeps quotes, bids and stops working; a quote stamped 60 s ahead, with the
symbol kept fresh by bars and no newer quote, is a trusted bid at once and no longer one 60 s
after its receipt; the same with the identical quote replayed at +45 s (still untrusted at
+60 s); with no bars, an identical replay (stream or REST refresh) leaves `price_age_s` and
`is_stale` aged from the first receipt.

## 4. Order reads

### 4.1 Reads that fail deterministically (I1, D28 (5))

Today `RiskEngine._read` sends a linked row's generic read failure to `failed` only: no type (b)
candidacy, no bound, `log.exception` every 2 s, and every `check()` raises `SyncIncomplete`, so
entries reject on all symbols for as long as the response stays malformed.

Change:
- New `MalformedResponse(BrokerError)` in `broker/base.py`: the broker answered about this
  order and the answer cannot be used. The boundary is narrow **(builder call)**: it covers
  only `get_order`, `get_order_by_client_id` and `order_fills`, and within them a 2xx answer
  that fails validation (a body that did not parse or is not the expected shape, an
  `order_state` contradiction such as `filled`/0 or negative, "the response is another order",
  `filled_qty` beyond the qty, a bad decimal; from `order_fills`: the page cap, differing merged
  reads, a malformed activity) and a 404 with an unparsed body (§5.3). Everything else stays
  plain `BrokerError` and keeps today's global fail-closed handling: timeouts, 5xx, 429, 401 and
  any other 4xx (a 403/422 on a read is unexplained; failing closed is the safe reading until
  evidence says otherwise). `_body` / `_body_or_empty` split their two cases accordingly.
  `get_account`, `get_positions`, `asset_rules` and the submit ack keep raising what they raise
  today; where they share helpers (`_parsing`, `_Answered`) the subclass is chosen per call
  site, and no caller outside `_read` / `_reread_incidents` branches on it.
- `asset_rules` runs inside `_read_order` between `get_order` and `order_fills`; its failure
  is never `MalformedResponse` there and never makes the row a candidate.
- In `_read`, `MalformedResponse` from `get_order` or `order_fills` adds the row to `failed`,
  to the pass's `_Read.malformed` (like `not_found`) and as a `(row, "b")` candidate, like
  `UnknownOrderStatus`. The evidence is that sync pass's own direct read, never shared engine
  state: a pass whose read is `OrderNotFound` or `UnknownOrderStatus` has none (so one malformed
  answer between not-found reads cannot end as `unreadable_order` instead of `not_found`), and a
  concurrent `check()` that reads the row cleanly while the pass awaits its client-id lookup
  cannot change the pass's decision (a shared set it cleared made the pass fall through to
  `lookup_inconsistent`, a durable incident; Codex r1 on PR #59).
- Evidence follows the read stage that produced it. Today `_status_unknown` is cleared only
  when the whole `_read_order` succeeds (`engine.py` `_read`, the `else` branch), so a row
  whose direct status now decodes but whose `order_fills` stays malformed keeps an old
  unmapped-status marker and would end `unknown_status` (which `repair fills-missing` does not
  take). Change: a `get_order` that decodes clears `_status_unknown` for the row at once, even
  if the executions read that follows fails; a `MalformedResponse` from `order_fills` then adds
  the row to the pass's `malformed`. Likewise a malformed `get_order` does not clear `_status_unknown`
  (no decoded status), and `unknown_status` keeps its precedence at the bound only while its
  marker stands.
- `_decide` at the bound: `unknown_status` first (today), then `unreadable_order` for a row in
  the pass's `malformed`, then today's outcome. The type (b) rules are unchanged: all entries reject until
  the bound, then only the row's symbol.
- New incident reason `unreadable_order` (`IncidentReason`, fits `String(24)`, no migration).
  It clears the way `fills_missing` does **(builder call)**: the ledger lets a row with this
  incident book (today only `fills_missing` rows book, `ledger.py` `_Deferred`; every other
  incident defers until an operator repair, D20.10), and the booking unit that settles the row
  clears it with `OrderIncidentCleared`, the existing path. `_reread_incidents` re-reads due
  `unreadable_order` rows every 30 s like `fills_missing` rows. The **booking, re-read and
  clearing** rules are shared with `fills_missing`; **creation is not**. Places that take the
  new kind (the builder greps for the rest): the ledger's booking exemption (`ledger.py`
  `_book`, the `_Deferred` guard); in `_read`, the `open_missing` set that decides which incident
  rows are due and which keep their `_fills_missing_read_at` stamp (left out, an
  `unreadable_order` row loses its stamp every pass and is re-read every 2 s); the Position
  Manager comment that only `fills_missing` self-clears; `repair.py` (below). The place that must
  **not** take it: `Ledger._incident`'s write guard. For `fills_missing` it requires a final
  journal status and the decision's broker order id; an `unreadable_order` decision is type (b),
  carries the resolution clock it observed, and its row may still be `new` (malformed reads
  prevented every status update), so it keeps the type (b) guard (`resolve_since == clock`).
  Applying the `fills_missing` guard would write no incident at the bound, silently.
  Consequences:
  - a readable re-read of a still-open order books its fills but keeps the incident until the
    row settles (the unsettled row holds its symbol anyway);
  - a readable final status with a fill shortfall stays `unreadable_order` until its fills
    appear (the shortfall is the D23 (2) read lag); no second incident reason is written;
  - a re-read that raises `MalformedResponse`, `OrderNotFound` or `UnknownOrderStatus` goes to
    `failed` only, as for `fills_missing` today: the incident stays open and the row is the
    operator's. Once the order reads cleanly and is final the row settles by itself.
- Repair: `repair fills-missing` also accepts a **sell** row with `unreadable_order` whose status
  reads final (the case where `get_order` reads but `order_fills` stays malformed, e.g. a
  malformed activity or the page cap): the existing `fills_override` path already tolerates a
  failing executions read and the ledger books the synthetic fill and clears the incident. Its
  guard (`order.incident != "fills_missing"`, also in the commit guard) widens to both kinds. A
  buy row waits, as for `fills_missing` (D23 (4)): runbook stop, contain, escalate (Alpaca
  support with the request id). `repair link` does not accept it (not added to
  `LINKABLE_INCIDENTS`: the row is already linked); `repair not-submitted` refuses it (the
  order exists); `repair oversell` is unaffected.
- Rate limit: `risk.order_sync_failed` logs the traceback once per row and exception type, then
  at most once per 60 s per row **(builder call:** applies to every read failure in `_read` and
  `_reread_incidents`, not only `MalformedResponse`).

Acceptance: one test per `MalformedResponse` source (and that an `asset_rules` failure is not
a candidate); a persistently malformed read of a linked row still `new` produces exactly one
durable `unreadable_order` incident at the bound, and a decision carrying an outdated resolution
clock writes none; a direct read that decodes after an unmapped status, followed by malformed
executions reads, ends `unreadable_order` (repairable for a final sell), not `unknown_status`;
in a core that has reconciled (cash fault clear), all entries reject before the bound and only the
row's symbol after it, while after a restart with the same unsettled row the startup cash fault
stays set (the cash check skips while a row is unsettled, D20 (5)) and admission stays closed for
every symbol even once the incident is recorded, so the test cannot pass by weakening startup
reconciliation; a clean
re-read books and the settling unit clears the incident; re-reads every 30 s, not every pass;
`OrderNotFound` after a malformed read ends `not_found`; a restart inside the window keeps the
bound (the persisted clock); a concurrent clean `check()` read during the pass's lookup at the
bound leaves the pass `unreadable_order`, never `lookup_inconsistent`, and the row books; `repair fills-missing` on an `unreadable_order` sell row, refused on a buy row.

### 4.2 Linked row without a client id (1.6a M1)

Today `_decide` returns `no_ownership_proof` at once for any row without an owned client id,
before the bound, so one unmapped-status read of a linked exit sent without a client id
(`risk.journal_id_missing`) is a permanent incident.

Change: a type (b) row (it has a broker order id) without a provable client id that is in
`_status_unknown`, or whose direct read this pass met an unmapped status or was malformed (the
pass's own `_Read.unknown` / `_Read.malformed`, so a concurrent clean `check()` read cannot
undo it before `_decide`, Codex r2 on PR #59), skips the lookup and waits for the bound, then
returns `unknown_status` / `unreadable_order`; at the bound the pass's own unmapped-status read
also makes it `unknown_status`. A later successful direct read clears it as for any row.
Type (a) rows and type (b) rows that came from `OrderNotFound` keep `no_ownership_proof` at once.
Acceptance: a (b) row without a client id and an unmapped status waits to the bound, then
`unknown_status`; the same with a malformed read ends `unreadable_order`.

### 4.3 Ack contradiction log line

Today `_ack` logs the broker order id for `alpaca.ack_mismatch` and `alpaca.ack_status_unknown`,
but not when `_state` raises on a contradiction (`filled`/0, negative or over-filled qty).

Change: log `alpaca.ack_invalid` (error: `order_id` through `diag(..., FIELD_RE)`, `request_id`,
the reason), then re-raise as today; the row stays `unknown` and the resolver decides.

## 5. Broker adapter and transport

### 5.1 Off-pattern position symbol (N1, D28 (3))

Today one position row whose symbol `_slash_symbol` / `_check_symbol` cannot map fails the
whole `get_positions` read, so every exit, flatten pass, holdings check and snapshot fails.

Change:
- `AlpacaBroker.get_positions` parses row by row. A crypto row whose symbol cannot be mapped is
  skipped; if any row was skipped it raises `PartialPositions(BrokerError)` carrying the parsed
  rows and the count of skipped rows (raw symbols only through `diag`). It logs
  `alpaca.position_unparsed` (error) at most once per 60 s. Every other check (not a list, an
  unknown `asset_class`, two rows per symbol, a bad decimal in a mappable row) still fails the
  whole read, as today.
- `RiskEngine.exit()` proceeds on the partial rows only when the exit's symbol is among the
  parsed rows. If rows were skipped and the symbol is not among them, the skipped row may be it:
  the exit rejects with `state unavailable: PartialPositions` and does not set `no_position` (an
  unparseable row is no proof that the symbol is not held; the Position Manager's backoff and
  `positions.exit_failing` follow as for any failed exit).
- `sellable_positions()` returns the parsed non-dust rows together with the skipped count (a
  small result type on the engine's API; the `Broker` protocol is unchanged). The flatten sells
  what it can; `_flat_check` treats a non-zero skipped count like a holding: never flat,
  `remaining.holdings` gets an `"unparsed": n` entry.
- Everything else keeps failing: entries (`state unavailable: PartialPositions`), the
  admission holdings check and `broker_holdings()`. The equity snapshot commits its row
  (exposure NULL) and re-raises, so `_snapshot_step` sets the cash fault
  `snapshot: PartialPositions`: entries reject on the cash fault and admission readiness resets
  (`T_b` forgotten) until a clean snapshot, as for any snapshot failure today.
- No `Broker` protocol change: SimBroker never raises it.

Acceptance: an exit of a parsed symbol proceeds; an exit of a symbol absent from the parsed rows
with rows skipped rejects as `state unavailable` without `no_position`; the flatten is never
flat while a row is skipped; the snapshot sets the cash fault; two rows per symbol still fail the
whole read.

### 5.2 Paper write guard from the base URL (M5)

Today `AlpacaBroker(http, paper=..., orders_enabled=...)` takes `paper` independently of the
client's base URL. Change: `AlpacaHttp` exposes `is_paper` (its trading base URL equals
`PAPER_URL`); `AlpacaBroker` drops the `paper` argument and derives it, so `orders_enabled=True`
on a client built for `LIVE_URL` raises. `mode()` follows the same value.

### 5.3 404 with an unparsed body (D28 (4))

Today `get_order` and `cancel_order` raise `OrderNotFound`, and `get_order_by_client_id` returns
`None`, on any 404. Change: a 404 counts as "not found" only when its body is a JSON object
(`HttpResult.parsed and isinstance(body, dict)`; `parsed` alone is true for any JSON, a list
or a string included; the recorded probes `A-get-unknown-id`, `A-get-unknown-cid`,
`A-cancel-unknown-id` are JSON). Otherwise `get_order` and `get_order_by_client_id` raise
`MalformedResponse` (the lookup's caller already treats an exception as "don't know",
`lookup_failed`), and `cancel_order` raises `BrokerError` (a failed cancel, retried with backoff).
Acceptance: a 404 with an empty, an HTML and a JSON-list body, per method.

### 5.4 Transport and teardown

- `alpaca.http` line for a cancelled call: `_send` catches `asyncio.CancelledError`, logs
  `alpaca.http` (warning, `error="Cancelled"`, elapsed ms, request id None) and re-raises. The
  module docstring's "WP 1.6d adds that line" is rewritten.
- Broker teardown floor: `bounded("broker", close_broker(), floor_s=1.0)`, like
  `engine.dispose`; both floors fit the watchdog's 5 s grace.
- Request in its connect phase when the clients close (M7): first a test that reproduces it
  (a connect held in the TLS handshake, `aclose`, then the handshake completes). If it sends,
  `ClosingBackend` refuses a stream whose client closed during connect (close it, raise
  `ConnectError`, so the caller sees `RequestNotSent`). If it does not send, the test stays as a
  pin and PLAN records the finding.
- **(builder call)** two of the optional review items: `_ClosingStream.start_tls` keeps the
  original exception when its own `aclose` raises; `_check_broker`'s failure path closes the
  broker within a bound (the `floor_s` value). Dropped: `diag` on
  `risk.order_lookup_mismatch`'s `order_id` (already validated by `_check_order_id`).

## 6. Request-rate reduction (D28 (6))

Today, with a pending flatten, every 1 s Position Manager step reads `get_positions` twice
(`_sell_external` and `_flat_check`, 120/min), each `exit()` reads it once more, and before
admission opens the holdings check reads it on every 1 s `admission.ready` tick until it passes.

Change:
- At most one `sellable_positions()` read per Position Manager step, by step kind:
  - ordinary step (no kill-flatten, no flatten request): none (exits keep their own read);
  - kill with `kill.flatten` true and no flatten request: one, in `_control_phase`, for
    `_sell_external` (it finds broker holdings the journal has no position for; it must stay);
    no flat check runs (there is no request to complete);
  - flatten request (with or without a kill): one, in `_control_phase`, shared with
    `_flat_check`.
  A failed read is kept as "unavailable" for the rest of the step: no external sale, the flat
  check reports `holdings: "unavailable"` (never flat), and the next step reads again; there is
  no second read in the same step. The flat verdict keeps today's order (fill generation `g1`, then the
  holdings read, then the journal reads): when the control phase's read is reused, `_flat_check`'s
  `g1` is read before that read **(builder call)**. A step that sent an external sale cannot read
  flat anyway (its read showed the holding), so moving `g1` earlier only costs a step that would
  not have completed. A holding that appears after the read is caught by the next step, as today.
- `exit()` keeps its own fresh read: the qty it sells must not predate a sale in the same step.
- The admission holdings check reads the broker at most once per 10 s after a completed read
  that did not pass (short, or failed); the first read after `T_b` and the first after a reset
  are immediate. Ticks skipped on an unsettled guard do not count.

Estimate for the PLAN §4 scenario (pending flatten, three unsettled orders, one failing exit,
one open `fills_missing` row), counted in **trading-API HTTP requests per minute** (the unit of
Alpaca's 200/min and of the 160/min gate; a "pass" or "read" may be several requests):
- positions: 60 (one per step);
- status polls: 90 (one `get_order` per unsettled linked row per 2 s pass);
- the failing exit: one positions read plus its POST per attempt (backoff 1, 2, 4 … capped at
  30 s): about 4 in steady state; in its first minute immediate failures send at 0, 1, 3, 7, 15
  and 31 s (the next at 61 s), 6 attempts, 12 requests;
- the `fills_missing` re-read every 30 s: per pass `get_order` + the activities read by order id
  (≥ 1 page) + the time-window fallback when the first read is short (≥ 1 page): ≥ 6;
- snapshot: 2 (account, positions); `asset_rules` is cached 5 min (≤ 1 per symbol per 5 min);
- before admission opens, the throttled holdings check: ≤ 6; cancels of open entries
  (`cancel_open_entries`) only while such rows exist.
Total ≈ 162 in steady state, about 170 in the failing exit's first minute, before extra
activity pages and cancels (listed separately above). That is at or above the 160/min target: the 1.6d-2 measurement counts individual
HTTP requests (not passes) and decides whether slower status polls during a flatten are needed.
No queue is added anywhere on the entry path.

Acceptance: `get_positions` calls per Position Manager step, not counting each exit's own sizing
read: 0 on an ordinary step, 1 on a kill-only flatten step (and an external holding is still
sold), 1 on a flatten-request step, 1 when that read fails (and the step is not flat); `g1` read before the shared read; the holdings throttle (first read after
`T_b` and after a reset immediate, then at most every 10 s after a failed or short read).

## 7. Admission and shutdown (D28 (9))

- M1: `AdmissionReadiness.manage` records each attempt's start (sequence number and monotonic
  time) and whether it raised. Readiness (c) is not met when the latest *finished* attempt
  raised, or when an attempt has been in flight longer than `MANAGE_STALL_S` (30 s, the
  supervisor's stall bound for the Position Manager loop); otherwise today's rule applies (the
  latest completed report started after `T_b` and is complete). A step in flight for less than
  the bound does not block, so steps that overrun the 1 s interval (the supervisor starts the
  next one at once) cannot starve admission. Acceptance: a raising step keeps admission closed
  until a later step completes; a step hanging past the bound closes it; continuous 1.2 s steps
  still open it.
- M5: a `Shutdown` model validator rejects `timeout_s < CLOSE_BUDGET_S + 10` (30 s) when
  `flatten` is true. `CLOSE_BUDGET_S` (the Cycle Runner's 20 s) lives in `core/cycle.py`, which
  imports `core.config`, so the constant moves to `core/config.py` (or a leaf module both import)
  and a test pins that the runner uses the same value **(builder call)**. `shutdown.flatten` is a
  required bool with no mode default (unlike `kill.flatten`), and this WP adds none. The repo
  config (30 s, `flatten: false`) passes. Acceptance: 29.9 s with flatten true is rejected, 30 s
  passes, any value with flatten false passes.

## 8. Accepted as is (D28 (8))

- Summed dust: several sub-`min_qty` buys can sum at the broker to a holding ≥ `min_qty` that
  check 8 cannot price on a quiet symbol, blocking entries. Accepted: it needs several dust-sized
  buys on one symbol, and the runbook's flatten recovery sells it as an external sale. The
  follow-up leaves PLAN; the runbook entry is checked to name this case.
- Engine I/O budget: `io_timeout_s` is not configurable in production (`runtime.py` passes no
  value, no config key), so `FILLS_LOOKAHEAD` cannot diverge from it today; the PLAN item is
  corrected. A hanging `order_fills` / `get_order` using an entry's budget is fail-closed (one
  entry rejects); it moves to PLAN "Later WPs".

## 9. Test harness

`tests/unit/broker/alpaca_mock.py` gets an echo mode for `POST /orders`: the queued recorded ack
with `client_order_id`, `symbol`, `side`, `type`, `time_in_force`, `qty` and `limit_price`
taken from the request body, everything else (id, status, timestamps) from the recording. An
engine-level test submits an entry and an exit through `RiskEngine` → `AlpacaBroker` (writes on,
paper base URL) and gets a 200 ack accepted.

## 10. Docs in the implementation PR

New surface and falsified claims, found by the Fable review of this spec (line numbers at
b322667); the implementation PR still `rg`s the touched concepts for more.
- SPEC §4.1 (queue, skew), §4.6 (`MalformedResponse`, 404 rule, partial positions, paper guard,
  cancelled line, `unreadable_order` and its repair), §4.7 (one positions read per step, flat
  with unparsed rows), §4.5 if it names incident kinds; §13 if it lists alerts.
- `docs/alpaca-notes.md`: ~158 ("404 means unknown"), ~249-252 (a cancelled call writes no
  line, "a 1.6d precondition").
- `docs/runbook.md`: new entries for `unreadable_order`, `alpaca.position_unparsed`,
  `alpaca.ack_invalid`, `feed.publish_failed`, `feed.bar_unpersisted`, `feed.future_ts_dropped`
  (check NTP first); summed dust under the flatten recovery. Falsified passages: ~34-38 and
  ~815-827 (the "read keeps failing" section, "no supported repair before WP 1.6d"), ~122-123 and
  ~448-450 ("except `fills_missing`"), ~168 (holdings check every tick), ~402 and ~431
  (`no_ownership_proof` at once for a (b) row), ~643 (which repairs refuse which incident),
  ~736-739 (no `alpaca.http` line for a cancelled call), ~836-846 (the whole positions read
  fails, "no exit can be sent"), ~188 (the far-future quote as a known feed problem).
- Module docstrings: `risk/engine.py` (~24-38, ~58-64), `core/feed.py` (~4-6, "a failed event
  write is not retried"), `core/repair.py`, `core/ledger.py` (~59-64), `broker/alpaca_http.py`
  (~38-39), the `get_positions` comment, the `_decide` docstring, `core/admission.py` (c), the
  `Shutdown` comment, `core/position_manager.py` (~647-650).
- `docs/decisions.md`: D28 to accepted; markers on the items it refines (D20 (2), D20 (10),
  D21 (2), D23 (2)).
- PLAN: 1.6d-1 row `done, PR #N`; closed follow-ups deleted; state line.

## 11. Left to the builder

Names of new symbols and log events beyond those fixed above; the exact `MalformedResponse`
class tree; test layout; the order of tasks (the queue, I1 and partial positions are
independent).
