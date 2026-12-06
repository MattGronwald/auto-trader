# Market-data transport design (WP 1.6c-1)

Date: 2026-12-06. Status: owner decisions in chat 2026-12-06 (split 1.6c into 1.6c-1
market-data transport and 1.6c-2 entry validation, 1.6c-1 first; approach A, our own async
REST client; after the builder check, option (a): the trading transport resolves DNS on its
own executor, revising D22 (6)), to be recorded as PLAN D24 in this spec's PR; this written
spec is in review. Revised before review after a cold builder check (tick budget under
`FEED_STALL_S`, the stream's DNS lookups, the isolation test's hostname).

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
   resolves DNS on its own executor (4.1), so nothing else in the process (the market-data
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
- An unknown symbol is not an error: `{"quotes": {}}` with 200.
- Every response carries `X-Request-ID` and `X-RateLimit-Limit: 200`. Whether the data API's
  200/min is a budget separate from the trading API's is **not verified**; our market-data rate
  is a few requests per minute (one verification per 5 m window, a refresh per stale symbol at
  most once per `stale_alert_s`), so 1.6d's request-rate measurement records it as an
  observation only.

## 4. Design

### 4.1 Transport

**Market data.** A market-data client next to the trading clients in `broker/alpaca_http.py`,
sharing their request, logging and sanitizing code (the builder factors `AlpacaHttp._send` so
both use it):

- Base URL `https://data.alpaca.markets/v1beta3`, `APCA-API-KEY-ID`/`APCA-API-SECRET-KEY`
  headers, GET only.
- Its **own** `httpx.AsyncClient` and connection pool, never shared with the trading clients:
  keep-alive, 2 connections (the feed issues at most one REST call at a time per caller; two
  covers a refresh overlapping a verification).
- The same settings as trading: `TIMEOUT` (connect 3 / write 5 / read 5 / pool 2 s),
  `retries=0`, no redirects, `trust_env=False`, TLS verification on, no cookies, HTTP/1.1.
- The same exception contract (`RequestNotSent` / `BrokerError`, type names only, `from
  None`) and the same `alpaca.http` log line, with an added field `api="data"` (the trading
  lines get `api="trading"`), so the two are told apart and 1.6d can count each.
- The same `make_transport` / `ClosingBackend` as trading, but **without** the dedicated
  resolver below: its DNS lookups use the default executor, like the stream's.

**Trading DNS on its own executor (option (a), revises D22 (6)).** `ClosingBackend` in the
trading transport gains a resolver:

- `connect_tcp(host, port, timeout, ...)` resolves `host` with `socket.getaddrinfo(host, port,
  type=SOCK_STREAM)` on a dedicated `ThreadPoolExecutor` (4 workers, matching the write
  client's 4 connections; thread name prefix `alpaca-trading-dns`), owned by `AlpacaHttp` and
  shared by its read and write clients. An IP literal skips the lookup.
- The lookup and the TCP connect together stay within the `timeout` httpcore passes (the
  connect timeout, 3 s): a lookup that does not return in time, or fails, raises
  `httpcore.ConnectTimeout` / `httpcore.ConnectError`, so the existing mapping makes it
  `RequestNotSent`. That is correct: nothing was written. The hung lookup thread keeps
  running; it can block at most these 4 threads, and then further lookups wait for a free one
  and time out the same way (fail closed, nothing sent).
- It then connects to the resolved addresses in the resolver's order through httpcore's
  anyio backend, within what is left of `timeout`, and wraps the stream in `_ClosingStream`
  as today. httpcore passes the origin host as `server_hostname` to `start_tls`, so SNI and
  certificate verification still use the hostname.
- `AlpacaHttp.aclose` shuts the executor down without waiting (`cancel_futures=True`) after
  closing both clients.
- The 1.6a `RequestNotSent` argument (docs/alpaca-notes.md, "Why a connect failure proves
  'not sent'") is re-checked for the new connect path and the doc section updated; the
  version pin test stays.

### 4.2 Deadlines and page cap

Each public call runs under one total deadline (`asyncio.timeout`). On expiry the in-flight
request is cancelled (httpx closes its connection) and the call raises
`BrokerError("alpaca data <call> exceeded <n> s")` from `None`:

| Call | Deadline | Caller |
|---|---|---|
| `latest(symbol)` (latest bar + latest quote) | 6 s | stale-symbol refresh inside `feed.tick` |
| `history(...)` for the window verification | 8 s | `feed.tick`, under the feed lock |
| `history(...)` for the backfill | 60 s | startup, before any loop runs |

`history` takes the deadline as a keyword argument with the 8 s default; `MarketFeed.backfill`
passes 60 s. (This is the one change to the feed: one argument at one call site. The
`BarSource` protocol gains the keyword with the default.) **Tick budget.** The supervisor counts a heartbeat only when a whole `feed.tick` finishes,
and one tick can run the verification and then a refresh per symbol in turn (all symbols go
stale together when the stream is quiet and REST hangs). The worst tick is therefore
`8 + n x 6` s: 26 s for the three profile symbols, under `FEED_STALL_S` (30 s). A universe
of four or more symbols breaks this bound; `check-config` does not enforce it, so the PLAN
records it as a constraint to revisit when the universe grows (builder check, my call: lower
deadlines rather than a budget around the refresh pass, which would change feed logic).

**Page cap.** `history` follows `next_page_token` with `limit=10000` per page and fails with
`BrokerError` if a token remains after 10 pages; it never returns a partial history. The
backfill window (G5: 50 × 4 h + one bucket, about 8.5 days) is at most about 36,700 bars for
the three profile symbols, 4 pages.

`latest` issues its two requests one after the other inside the one deadline (as today); a
failure of either fails the call, which the feed already handles (`feed.rest_refresh_failed`).

### 4.3 Response validation

Structural checks in the client, value checks stay in the feed:

- A 2xx with a body that is not a JSON object, or without the expected envelope (`bars` /
  `quotes` an object; for bars `next_page_token` a string or null): `BrokerError` naming the
  call and request id.
- A symbol key that was not requested: `BrokerError` (a bar under a wrong symbol would be
  persisted under it). A requested symbol missing from the map is fine (no data; `latest`
  returns `None` for it, as today).
- A row that is not an object or lacks a required key (`t`, `o`, `h`, `l`, `c`, `v` for bars;
  `t`, `bp`, `ap` for quotes): `BrokerError`. Numbers must be JSON numbers (`int` or `float`,
  never `bool` or string); `t` must be a string that parses as RFC 3339 with a UTC offset.
  Finite, positive, `high >= low` and bid/ask order are **not** checked here: the feed's
  `_valid_bar` and `_accept_quote` already drop and log those (`feed.bar_rejected`,
  `feed.quote_rejected`), and a single bad bar must not fail a whole verification window.
- A non-2xx: `BrokerError` with the status and request id; Alpaca's `message` only in the log
  line, sanitized (as for trading).
- Messages never contain response values; offending values are logged only through `diag`.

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
   ran on an `alpaca-trading-dns` thread. The same test against today's transport fails
   (shown once while writing the test).
6a. Trading resolver: a lookup that hangs past the connect timeout, and one that fails, each
   raise `RequestNotSent`; with all 4 resolver threads hung, a further write also ends in
   `RequestNotSent` within the connect timeout; an IP literal is not looked up; `aclose`
   shuts the executor down.
7. Logging: one `alpaca.http` line per data request with `api="data"`, none containing the
   keys; trading lines carry `api="trading"`.
8. `stop()` closes the data client even when the stream stop raises.
9. The feed's backfill passes the 60 s deadline; its other calls use the default.

Smoke (`-m smoke`, opt-in): the existing `tests/smoke/test_alpaca_data.py` runs unchanged
against the new client; add one multi-page history read (small `limit` override in the test).

## 6. Docs aligned in the implementation PR

- `docs/alpaca-notes.md`: "Why a connect failure proves 'not sent'" (the new connect path),
  "Trading transport" (says alpaca-py stays for market data until
  1.6c), "Market data" (REST shapes, the v1beta3 endpoints, nanosecond quote times, the
  limit-across-symbols and empty-map facts, rate-limit header), the `api` log field.
- `broker/alpaca_data.py` module docstring and the `_call` docstring's claims;
  `broker/alpaca_http.py` docstring ("trading-API transport" becomes both; `ClosingBackend`'s
  "Resolves nothing itself: DNS and TCP stay with `httpcore.AnyIOBackend`" is falsified).
- `core/feed.py` docstring if it names the REST client.
- PLAN: 1.6 row (1.6c split into 1.6c-1 and 1.6c-2; the 1.6d precondition now names 1.6c-1;
  the universe-size bound of 4.2), D24 (it supersedes D22 (6); D22 itself is not rewritten),
  state line. CLAUDE.md only if a command or rule changes (none expected).
- `rg` the touched concepts for stale absolutes: `alpaca-py`, `to_thread`, `default executor`,
  `market data`, `1.6c`, `getaddrinfo`, `DNS`.

## 7. Left to the builder

The factoring of the shared send/log code; fixture file layout; whether `latest` maps through
one helper per call; the loopback-server and hung-resolver test harness (1.6a has a loopback
pattern in its transport tests).

## 8. Calls made in this spec (for the owner's review)

1. Trading resolver details (4.1): 4 threads, lookup inside the 3 s connect timeout, a
   lookup failure or timeout is `RequestNotSent`. (The decision itself, option (a), is the
   owner's.)
2. Deadlines 8 s (verification) and 6 s (`latest`) in-loop, sized so a worst-case tick fits
   under `FEED_STALL_S`, and 60 s for the backfill; page cap 10 × 10,000 bars (4.2).
3. Structural validation in the client, value validation left to the feed (4.3), so one bad
   bar still drops alone instead of failing a verification window.
4. 2 data connections; `api` field on every `alpaca.http` line.
