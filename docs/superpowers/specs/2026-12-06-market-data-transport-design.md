# Market-data transport design (WP 1.6c-1)

Date: 2026-12-06. Status: owner decisions in chat 2026-12-06 (split 1.6c into 1.6c-1
market-data transport and 1.6c-2 entry validation, 1.6c-1 first; approach A, our own async
REST client; after the builder check, option (a): the trading transport resolves DNS on its
own executor, revising D22 (6)), to be recorded as PLAN D24 in this spec's PR; this written
spec is in review. Revised before review after a cold builder check (tick budget under
`FEED_STALL_S`, the stream's DNS lookups, the isolation test's hostname). Revised after a
Fable review of PR #49 (2026-12-06, "approve with changes", owner go on all fixes): address
iteration with a per-address share (I1), separate read and write resolver executors (I2), a
5 s back-off after a failed data call and the shared rate budget as a 1.6d gate (I3), every
lookup-stage exception is `ConnectError` (I4), and minor fixes. Marked "Fable". Revised again
after the owner's Codex review of PR #49 (2026-12-06, three P2 findings, owner go on all):
sequential address iteration kept and justified (P2-1), daemon lookup threads instead of a
`ThreadPoolExecutor` so a hung lookup cannot hold process exit (P2-2), the tick bound scoped
to the REST waits (P2-3). Marked "Codex". Codex round 2 (same day, one P2, owner go): a slot
is released by the caller when the lookup thread fails to start.

## 1. Scope and intent

**Why.** WP 1.6d switches order writes on. Before it does, the market-data client must not be
able to delay an exit (PLAN 1.6 row, 1.6d precondition added 2026-11-22). Today it can:

- `broker/alpaca_data.py` calls alpaca-py's `CryptoHistoricalDataClient` through
  `asyncio.to_thread`. alpaca-py 0.44 sends every request on a `requests.Session` with **no
  timeout** and retries 429/504 itself (3 attempts, 3 s apart). A thread running such a call
  cannot be cancelled, and nothing even tries: no caller wraps it in a deadline.
- `to_thread` runs on asyncio's **default executor**. The trading transport
  (`broker/alpaca_http.py`) resolves DNS through `loop.getaddrinfo` (anyio's asyncio backend,
  checked in the installed anyio 4.16), which runs on the same executor, and the write client
  opens a fresh connection (fresh lookup) for every order. Hung market-data threads filling
  that executor delay every exit's connect (PR #41 owner review, finding 1).
- The websocket stream resolves its host the same way: alpaca-py connects through
  `websockets` → `loop.create_connection` → `loop.getaddrinfo`, on every reconnect. A hung
  resolver leaves one default-executor thread blocked per reconnect attempt (builder check).
- A hung REST call also stalls the feed itself: `MarketFeed.tick` awaits the window
  verification under the feed lock (stream input waits behind it) and awaits the stale-symbol
  refresh inline.

**Goals.**

1. Every market-data REST call ends within a fixed total deadline, success or `BrokerError`.
2. **The exit path does not depend on asyncio's default executor.** The trading transport
   resolves DNS on its own lookup threads (4.1), so nothing else in the process (the market-data
   REST client, the stream's reconnects, any future `to_thread`) can delay an order's
   connect by filling the default executor. Market-data REST itself uses no threads except
   its DNS lookups, which stay on the default executor (owner, option (a), 2026-12-06).
3. Malformed responses raise `BrokerError` instead of leaking `KeyError`/`TypeError` or
   mapping to defaults.
4. Errors carry no response text, headers or keys and no cause chain (the 1.6a carry-over:
   `alpaca_data._call` raises `from e`, so alpaca-py's message is rendered in logs).
5. Test from the PLAN row: with market-data calls hung and the default executor full, a
   trading write still connects within its budget.

**Non-goals.**

- Entry validation (buying power, broker min/max notional, quote and last-trade timestamps,
  snapshot age): WP 1.6c-2.
- The websocket stream. It stays on alpaca-py's `CryptoDataStream`; its DNS lookups stay on
  the default executor, harmless once trading no longer uses it (goal 2). A silent stream
  already turns symbols stale through the feed's price-age check (D11).
- Any change to the feed's logic (verification, staleness, validation of values). The
  `BarSource` protocol keeps its methods; `history` gains one keyword (4.2), and the test
  fakes of `BarSource` gain it too.
- Orders. `can_place_orders()` stays false; nothing here makes an order path reachable.

**Anti-goals.** A timeout that only stops *waiting* while the request keeps running (that is
approach C, rejected). Retries of any kind. A partial bar history returned as if complete.

## 2. Approaches (owner picked A, 2026-12-06)

- **A. Own async REST client (chosen).** `httpx` against the three data endpoints, built like
  the 1.6a trading transport: fixed timeouts, no retries, a total deadline per call, sanitized
  errors `from None`. No threads apart from DNS. The timeout ends the request; it matches the transport 1.6a established and reviewed. Cost: we
  parse three endpoints and the bar pagination ourselves.
- **B. Keep alpaca-py, wrap it.** A dedicated thread pool, an outer deadline, a timeout and no
  retries set on the SDK's private `_session`. Smaller, but depends on private SDK attributes,
  and a hung call still holds its thread until `requests` gives up.
- **C. Dedicated pool plus outer deadline only.** Least code; hung threads leak into the pool
  until it is full and market data stops for good while the feed reports only staleness.

## 3. The Alpaca data API (verified 2026-12-06)

Read-only probe against `https://data.alpaca.markets/v1beta3` with the paper keys
(2026-12-06 19:2x UTC), cross-checked with the paths alpaca-py 0.44 calls today:

| Call | Request | Response |
|---|---|---|
| bars | `GET /crypto/us/bars?symbols=BTC/USD,SOL/USD&timeframe=1Min&start=…Z&end=…Z&limit=N[&page_token=…]` | `{"bars": {sym: [bar, …]}, "next_page_token": str \| null}` |
| latest bar | `GET /crypto/us/latest/bars?symbols=BTC/USD` | `{"bars": {sym: bar}}` |
| latest quote | `GET /crypto/us/latest/quotes?symbols=BTC/USD` | `{"quotes": {sym: quote}}` |

- `bar` = `{"t", "o", "h", "l", "c", "v", "n", "vw"}`; prices and volume are JSON numbers
  (int or float), `t` is RFC 3339 UTC with `Z` at whole minutes (`"2026-12-06T19:18:00Z"`).
- `quote` = `{"t", "bp", "bs", "ap", "as"}`; `t` carries **nanoseconds**
  (`"2026-12-06T19:23:20.568620767Z"`). Python 3.12's `datetime.fromisoformat` accepts it and
  truncates to microseconds (checked); a test pins that.
- `limit` counts bars across all symbols of the request, not per symbol (a `limit=3` request
  for two symbols returned three BTC bars and a token). alpaca-py pages with `limit=10000`.
- An unknown symbol is not an error: `{"quotes": {}}` / `{"bars": {}}` with 200. An empty
  bars window (a future window, or an unknown symbol) is `{"bars": {}, "next_page_token":
  null}` (second probe, 2026-12-06; Fable M3). A per-symbol `null` was never observed.
- Every response carries `X-Request-ID` and `X-RateLimit-Limit: 200`. Whether the data API's
  200/min is a budget separate from the trading API's is **not verified**. In normal operation
  the market-data rate is a few requests per minute (one verification per 5 m window, a
  refresh per stale symbol at most once per `stale_alert_s`). **While the data API fails** the
  feed retries the verification on every 1 s tick for up to `unverified_after` (60 s,
  `feed.py` `_finalize_due`); alpaca-py's 3 x 3 s retry sleeps used to slow that down. The
  back-off of 4.2 caps it at about 12 verification requests a minute plus at most one
  `latest` per stale symbol every `stale_alert_s` (Fable I3). Whether the two APIs share one
  200/min budget is a **1.6d gate**: answered (paper evidence or Alpaca's docs) before writes go
  on, because a shared budget lets a failing data API push `POST /orders` into 429, which is
  `unknown` under D22 (2).

## 4. Design

### 4.1 Transport

**Market data.** A market-data client next to the trading clients in `broker/alpaca_http.py`,
sharing their request, logging and sanitizing code (the builder factors `AlpacaHttp._send` so
both use it):

- Base URL `https://data.alpaca.markets/v1beta3`, `APCA-API-KEY-ID`/`APCA-API-SECRET-KEY`
  headers, GET only.
- Its **own** `httpx.AsyncClient` and connection pool, never shared with the trading clients:
  2 connections. (The feed issues its REST calls one at a time from `feed.tick`, and the
  backfill runs before the loops, so one would do; two leaves room for a test or a later
  caller. Idle connections expire after httpx's 5 s keep-alive, so in practice every call
  does DNS, TCP and TLS afresh; Fable nit.)
- The same settings as trading: `TIMEOUT` (connect 3 / write 5 / read 5 / pool 2 s),
  `retries=0`, no redirects, `trust_env=False`, TLS verification on, no cookies, HTTP/1.1.
- The same exception contract (`RequestNotSent` / `BrokerError`, type names only, `from
  None`) and the same `alpaca.http` log line, with an added field `api="data"` (the trading
  lines get `api="trading"`), so the two are told apart and 1.6d can count each.
- The same `make_transport` / `ClosingBackend` as trading, but **without** the dedicated
  resolver below: its DNS lookups use the default executor, like the stream's.
- **Logging a deadline expiry (Fable M1).** `_send` writes no line for a call cancelled in
  flight. The data client therefore logs the expiry of its own deadline (4.2) itself:
  `alpaca.http` at `warning` with `api="data"`, the path template, `error="DeadlineExceeded"`,
  the deadline and the elapsed ms. A fast-failed call during the back-off (4.2) logs
  `alpaca.data_backoff` at `info` once per back-off period and call, not per call.

**Trading DNS on its own threads (option (a), revises D22 (6)).** `ClosingBackend` in the
trading transport gains a resolver:

- `connect_tcp(host, port, timeout, ...)` resolves `host` with `socket.getaddrinfo(host, port,
  type=SOCK_STREAM)` in a **daemon thread**, one per lookup, bounded by a per-client
  semaphore (Codex P2-2, replacing the `ThreadPoolExecutor` of the Fable revision). **The read
  and the write client each have their own bound** (Fable I2): read 2 lookups in flight
  (threads named `alpaca-trading-dns-read`), write 4 (`alpaca-trading-dns-write`, matching its
  4 connections). The read client's loops reconnect constantly (5 s keep-alive, the sync,
  manage, snapshot and admission loops), so in a DNS brownout they could otherwise hold every
  slot and an exit's lookup would queue behind them and time out without ever running. The
  slot is taken (`asyncio.Semaphore`, awaited within the lookup's time bound) before the thread
  starts. **If `Thread.start()` raises** (e.g. a transient OS thread limit), the caller
  releases the slot itself and raises `ConnectError` (nothing sent); only after a successful
  start does releasing pass to the thread (Codex round 2, P2). From then on the slot is
  released by the thread's completion, not by the caller's timeout: a hung lookup keeps its
  slot until it returns. `asyncio.Semaphore` is not thread-safe, so the thread never releases
  it directly: it schedules both the result hand-back and the release on the event loop with
  `loop.call_soon_threadsafe`, and ignores a closed loop (the process is shutting down). Each `make_transport` call builds its
  own backend and bound; `AlpacaHttp` owns both. An IP literal (`ipaddress.ip_address` parses it, a scoped
  `%zone` included) skips the lookup.
- **Lookup stage.** The lookup is bounded by the `timeout` httpcore passes (the connect
  timeout, 3 s); with `timeout=None` it is bounded by 3 s all the same (`LOOKUP_CAP_S`).
  **Every** exception from the lookup stage (`socket.gaierror`, `UnicodeError`, a
  `RuntimeError` from starting a thread during interpreter shutdown, a lookup attempted after
  `aclose`, anything else) is raised as `httpcore.ConnectError`, a timeout as `httpcore.ConnectTimeout`,
  each `from None` (Fable I4). httpx maps only httpcore's exception types, and an unmapped one
  would land in `_send`'s generic branch as `BrokerError`, which for a submit means `unknown`.
  `ConnectError`/`ConnectTimeout` make it `RequestNotSent`, which is correct: no socket
  exists yet. `asyncio.CancelledError` propagates unchanged; the caller stops waiting, the
  thread finishes on its own and its result is dropped. A hung lookup thread keeps running and
  holds its slot; once all of a client's slots are held, further lookups wait for one and time
  out the same way (fail closed, nothing sent).
- **Address iteration (Fable I1).** The resolved addresses are de-duplicated and tried in the
  resolver's order (`getaddrinfo` with `AF_UNSPEC` returns them sorted per RFC 6724). Address
  *k* of *n* gets `remaining / (n - k)` seconds, so a blackholed first address (typically an
  unreachable AAAA) cannot use up the whole budget. Each attempt goes through httpcore's anyio
  backend `connect_tcp(ip, port, timeout=share)`; a `ConnectError` or `ConnectTimeout` moves on
  to the next address, and only the last failure is raised (`ConnectTimeout` if every attempt
  timed out, else `ConnectError`). The connected stream is wrapped in `_ClosingStream` as
  today. This replaces anyio's Happy Eyeballs (staggered parallel attempts, 250 ms apart) for
  the trading clients with a sequential version: slower to fall through than Happy Eyeballs,
  but bounded and simple. **Kept after Codex P2-1** (which asked for staggered parallel
  attempts): with two addresses each gets 1.5 s, far above a normal TCP connect, and a
  sequential loop has no losing sockets to clean up; test 6a pins a hanging first address
  with a reachable second one. httpcore passes the origin host as `server_hostname` to
  `start_tls`, so SNI and certificate verification still use the hostname.
- `AlpacaHttp.aclose` marks both backends closed in its `finally` chain after closing the
  clients, so a failing client close still does it; a lookup attempted afterwards raises
  `ConnectError` without starting a thread.
- **Process exit (Fable M2, Codex P2-2).** Lookup threads are daemon threads, so Python does
  not join them at interpreter exit: a lookup still hung when `run core` or `autotrader
  repair` finishes cannot keep the process alive. (`ThreadPoolExecutor` workers are joined at
  exit, verified by Codex in a subprocess; `repair` has no shutdown watchdog, so it would have
  hung.) Tests that hang lookups still release them before the test ends.
- The 1.6a `RequestNotSent` argument (docs/alpaca-notes.md, "Why a connect failure proves
  'not sent'") is re-checked for the new connect path and the doc section updated; the
  version pin test stays.

### 4.2 Deadlines and page cap

Each public call runs under one total deadline (`asyncio.timeout`). On expiry the in-flight
request is cancelled (httpx closes its connection) and the call raises
`BrokerError("alpaca data <call> exceeded <n> s")` from `None` (logged as in 4.1):

| Call | Deadline | Caller |
|---|---|---|
| `latest(symbol)` (latest bar + latest quote) | 6 s | stale-symbol refresh inside `feed.tick` |
| `history(...)` for the window verification | 8 s | `feed.tick`, under the feed lock |
| `history(...)` for the backfill | 60 s | startup, before any loop runs |

`history` takes the deadline as a keyword argument with the 8 s default; `MarketFeed.backfill`
passes 60 s. (This is the one change to the feed: one argument at one call site. The
`BarSource` protocol gains the keyword with the default.) **Tick budget.** The supervisor counts a heartbeat only when a whole `feed.tick` finishes,
and one tick can run the verification and then a refresh per symbol in turn (all symbols go
stale together when the stream is quiet and REST hangs). The **REST waits** of one tick are
therefore at most `8 + n x 6` s: 26 s for the three profile symbols, under `FEED_STALL_S`
(30 s). **This bounds the REST waits only, not the tick (Codex P2-3):** after `history`
returns, `_finalize_due` persists and publishes every recovered bar across all missed windows
while it holds the feed lock, outside the 8 s deadline. A catch-up after a long outage followed
by slow refreshes can therefore take a tick past 30 s even with three symbols; the result is a
`feed.tick.stalled` warning. Staying under `FEED_STALL_S` is **not** a requirement (it only
logs); a whole-tick budget would change feed logic and is not part of 1.6c-1. A universe
of four or more symbols breaks this bound; `check-config` does not enforce it, so the PLAN
records it as a constraint to revisit when the universe grows (builder check, author's
call: lower deadlines rather than a budget around the refresh pass, which would change feed
logic). **Margin (Fable M9):** the heartbeat age also includes the supervisor's up-to-1 s
interval pause and the tick's own journal commits and publishes, so the real worst case is
about 27 s plus DB time against 30 s for a tick without catch-up work. `FEED_STALL_S` only
logs (`feed.tick.stalled`), so what the bound protects is a false stall warning, not a
restart.

**Back-off after a failure (Fable I3).** After a `history` or `latest` call fails (any
`BrokerError`, the deadline included), further calls of the same kind (`history`; `latest`
per symbol) fail fast with `BrokerError("alpaca data <call> backing off")` for 5 s
(`DATA_BACKOFF_S`, on an injected monotonic clock) without sending a request. A success
clears it. The backfill call is exempt (one call at startup). The feed is unchanged: its
per-tick verification retry now meets the fast failure on 4 of every 5 ticks. The fast
failure takes no time, so the tick budget below is unaffected.
*Amended 2026-12-07 (owner, after the Fable review of PR #51):* the backfill is no longer told
apart by its deadline. `BarSource.history` gains a second keyword, `backoff: bool = True`;
`MarketFeed.backfill` passes `backoff=False`, and only that flag exempts a call. A long deadline
alone no longer skips the back-off. This supersedes every "one keyword" statement in this spec.

**Page cap.** `history` follows `next_page_token` with `limit=10000` per page and fails with
`BrokerError` if a token remains after 10 pages; it never returns a partial history. The
backfill window (G5: 50 × 4 h + one bucket, about 8.5 days) is at most about 36,700 bars for
the three profile symbols, 4 pages.

**Startup is less tolerant (Fable M8, behaviour change).** alpaca-py retried a 429/504 during
the backfill; now a single one fails it, and the runtime then keeps admission closed until a
restart (`runtime.py`, backfill failure path), as any backfill failure does today. Accepted
under "no retries"; the runbook entry for a failed backfill says to restart. The page cap
(100,000 bars) and the 60 s deadline are sized for the profile: about nine symbols, or a 1d
trend timeframe, would exceed them and fail every backfill. The PLAN records this next to the
`n <= 3` tick bound.

`latest` issues its two requests one after the other inside the one deadline (as today); a
failure of either fails the call, which the feed already handles (`feed.rest_refresh_failed`).

### 4.3 Response validation

Structural checks in the client, value checks stay in the feed:

- A 2xx with a body that is not a JSON object, or without the expected envelope (`bars` /
  `quotes` an object; for bars `next_page_token` a string or null): `BrokerError` naming the
  call and request id.
- A symbol key that was not requested: `BrokerError` (a bar under a wrong symbol would be
  persisted under it). A requested symbol missing from the map is fine (no data; `latest`
  returns `None` for it, as today). A requested symbol mapped to `null` (never observed; today
  `latest` treats any falsy value as "no data") is a `BrokerError` (Fable M3, author's call:
  an unobserved shape fails closed).
- A row that is not an object or lacks a required key (`t`, `o`, `h`, `l`, `c`, `v` for bars;
  `t`, `bp`, `ap` for quotes): `BrokerError`. Numbers must be JSON numbers (`int` or `float`,
  never `bool` or string); `t` must be a string that parses as RFC 3339 **and carries an
  offset** (checked before `_ts`, which would read a naive string as local time; Fable M5).
  Finite, positive, `high >= low` and bid/ask order are **not** checked here: the feed's
  `_valid_bar` and `_accept_quote` already drop and log those (`feed.bar_rejected`,
  `feed.quote_rejected`), and a single bad bar must not fail a whole verification window.
- A non-2xx: `BrokerError` with the status and request id; Alpaca's `message` only in the log
  line, sanitized (as for trading).
- Messages never contain response values; offending values are logged only through `diag`.
- Mapping a validated row to `Bar`/`Quote` can still raise `pydantic.ValidationError` (e.g.
  an integer too large for a float); it is caught and raised as `BrokerError` from `None` too
  (Fable M4), so goal 3 holds for every malformed body.

Bars and quotes stay floats: they are indicator and liveness input, not money (`core/types.py`).

### 4.4 `AlpacaBarSource`

- `from_settings` builds the data client (4.1) and, as today, the alpaca-py
  `CryptoDataStream`. `CryptoHistoricalDataClient`, `alpaca.data.requests`, `_call` and
  `asyncio.to_thread` are removed. alpaca-py stays a dependency for the stream.
- `history`, `latest` map the validated rows to `Bar`/`Quote` with the existing `_bar`,
  `_quote`, `_ts` helpers; `history` keeps filtering to `start <= ts < end` and sorting by
  `(ts, symbol)`.
- `stop()` stops the stream (as today), then closes the data client, in a `finally` so a
  failing stream stop still closes the client. The runtime's teardown already calls `stop()`.

## 5. Tests

Unit, against `httpx.MockTransport` or loopback servers, never the real API:

1. Shapes: the probe bodies of section 3 recorded as fixtures map to the same `Bar`/`Quote`
   values alpaca-py produced; a nanosecond quote timestamp parses (truncated to microseconds).
1a. An empty window (`{"bars": {}, "next_page_token": null}`) gives `[]`; `{sym: null}`
   raises `BrokerError`; a naive `t` raises `BrokerError`; a value that fails `Bar`
   construction raises `BrokerError`.
2. Pagination: tokens followed in order with `limit=10000`; a token left after 10 pages raises
   `BrokerError` and returns nothing.
3. Validation: each case of 4.3 raises `BrokerError`; the message holds neither the key, the
   secret nor any response value; `__cause__` is `None` and `__suppress_context__` set.
4. Unknown symbol (`{"quotes": {}}`) gives `Latest(quote=None)`.
5. Deadline: a loopback server that accepts and never answers makes `latest` and `history`
   raise `BrokerError` within the deadline plus a small slack; the connection is closed.
6. **Isolation (PLAN 1.6 row):** with every market-data connection hung (server never answers,
   more concurrent calls than the data pool holds) **and** asyncio's default executor full
   (every worker blocked), a trading `AlpacaHttp.post` to a separate loopback server
   **addressed by hostname** (`localhost`: anyio skips `getaddrinfo` for an IP, so an IP
   would prove nothing) connects within the 3 s connect timeout and completes; its lookup
   ran on an `alpaca-trading-dns-write` thread. The same test against today's transport fails
   (shown once while writing the test). Traps (Fable M10): the test uses the production
   `make_transport` (the `transport=` hook would bypass the resolver); it pins the default
   executor's size with `loop.set_default_executor` before filling it; on macOS `localhost`
   can resolve to `::1` or `fe80::1%lo0` first while the loopback server binds `127.0.0.1`,
   so the test relies on the address fallthrough of 4.1 (and asserts it), or stubs the
   resolver's result to a fixed address list ending in `127.0.0.1`.
6a. Trading resolver: a lookup that hangs past the connect timeout, and one that fails, each
   raise `RequestNotSent`; a lookup that raises `UnicodeError` and one submitted after the
   executor was shut down each raise `RequestNotSent` (I4); with all write resolver threads
   hung, a further write also ends in `RequestNotSent` within the connect timeout; with all
   **read** resolver threads hung, a write still resolves and connects (I2); first address
   dead (refused or blackholed), second live: connects within 3 s (I1); an IP literal is not
   looked up; after `aclose` (also when a client close raises) a lookup raises `ConnectError`
   without starting a thread; a lookup thread is a daemon thread; a timed-out lookup keeps its
   slot until its thread returns; four forced `Thread.start()` failures on the write client
   each raise `RequestNotSent`, and a healthy lookup on the same client then still proceeds
   (no slot lost; Codex round 2). Every hung lookup is released before the test ends.
6c. Process exit (Codex P2-2): a subprocess that runs a trading call whose lookup blocks
   forever, lets it time out and returns from its main exits within about a second (well under
   the lookup's hang), measured from outside the subprocess.
6b. Back-off: after a failed `history`, the next calls within 5 s fail without a request and
   one call after 5 s sends again; a success clears it; `latest` backs off per symbol; the
   backfill call is exempt; `alpaca.data_backoff` is logged once per period.
7. Logging: one `alpaca.http` line per data request with `api="data"`, including a
   deadline expiry (M1), none containing the keys; trading lines carry `api="trading"`.
8. `stop()` closes the data client even when the stream stop raises.
9. The feed's backfill passes the 60 s deadline; its other calls use the default.

Existing tests: `tests/unit/broker/test_alpaca_data.py` builds the source with a fake
alpaca-py historical client; it is rewritten against the new constructor (Fable M7). The
`BarSource` fakes in `tests/unit/core/test_feed.py`, `tests/unit/core/test_runtime.py` and
`tests/integration/test_scanner_feed.py` gain the `history` keyword.

Smoke (`-m smoke`, opt-in): `tests/smoke/test_alpaca_data.py` keeps its assertions, but its
fixture yields the source and calls `stop()` afterwards: an unclosed client fails the run
under `filterwarnings = error` (Fable M6). Add one multi-page history read (small `limit`
override in the test).

## 6. Docs aligned in the implementation PR

- `docs/alpaca-notes.md`:
  - "Why a connect failure proves 'not sent'": the new connect path; fact 1 (`ConnectError` /
    `ConnectTimeout` "raised only by the exception maps in `httpcore/_backends/anyio.py`", "no
    other raise site": our backend now raises them too), the condition "the anyio backend:
    `ClosingBackend` delegates", and the re-check list.
  - "Trading transport": "alpaca-py stays for market data only (until WP 1.6c)" and "no
    retries and no threads" (it now has resolver threads); the `api` log field.
  - "Market data (2026-10-11)" is a dated section: add a new dated entry (2026-12-06: the
    v1beta3 endpoints, nanosecond quote times, limit across symbols, empty maps, rate-limit
    header, the unverified shared budget) instead of rewriting it.
- `broker/alpaca_data.py`: module docstring ("REST (`raw_data=True`)", alpaca-py for REST) and
  `_call`'s docstring.
- `broker/alpaca_http.py`: module docstring ("trading-API transport" becomes both; the
  conditions list of the `RequestNotSent` argument), `ClosingBackend`'s "Resolves nothing
  itself: DNS and TCP stay with `httpcore.AnyIOBackend`", `connect_unix_socket`'s "the trading
  API is reached over TCP only", `AlpacaHttp`'s "The two trading-API clients".
- `broker/alpaca.py` module docstring: "no worker threads".
- `tests/unit/broker/test_alpaca_http.py`: the version pin test's message on raise sites.
- `docs/runbook.md`: the `alpaca.http` section ("Every trading-API call ... writes one
  `alpaca.http` line") gains the `api` field, the data lines, the deadline-expiry line and
  `alpaca.data_backoff`; the backfill-failure entry notes that one 429/504 now fails it (M8);
  the feed-stall entry, if any, notes that a catch-up tick can cross `FEED_STALL_S` (P2-3).
- `core/feed.py` docstring if it names the REST client.
- PLAN: 1.6 row (1.6c split into 1.6c-1 and 1.6c-2; the 1.6d precondition now names 1.6c-1;
  the universe-size bound of 4.2 and the backfill's profile bound; the shared-budget gate for
  1.6d), D24 (it supersedes D22 (6) and D22 (9)'s "resolves nothing"; D22 itself is not
  rewritten),
  state line. CLAUDE.md only if a command or rule changes (none expected).
- `rg` the touched concepts for stale absolutes: `alpaca-py`, `to_thread`, `default executor`,
  `market data`, `1.6c`, `getaddrinfo`, `DNS`.

## 7. Left to the builder

The factoring of the shared send/log code; fixture file layout; whether `latest` maps through
one helper per call; the loopback-server and hung-resolver test harness (1.6a has a loopback
pattern in its transport tests).

## 8. Calls made in this spec (for the owner's review)

1. Trading resolver details (4.1): daemon lookup threads, read 2 / write 4 in flight, lookup inside the 3 s connect
   timeout (3 s cap without one), every lookup-stage exception is `RequestNotSent`, sequential
   address iteration with an equal share per remaining address. (Option (a) and the Fable
   fixes I1, I2, I4 are the owner's go.)
2. Deadlines 8 s (verification) and 6 s (`latest`) in-loop, sized so a worst-case tick fits
   under `FEED_STALL_S`, and 60 s for the backfill; page cap 10 × 10,000 bars (4.2).
3. Structural validation in the client, value validation left to the feed (4.3), so one bad
   bar still drops alone instead of failing a verification window.
4. 2 data connections; `api` field on every `alpaca.http` line.
5. Back-off 5 s after a failed data call (I3, owner's go), backfill exempt.
6. A per-symbol `null` fails closed (M3); daemon lookup threads so no exit waits on a hung
   lookup (M2, Codex P2-2); the tick bound covers REST waits only (Codex P2-3).
