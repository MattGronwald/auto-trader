# Market-data transport (WP 1.6c-1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Market-data REST runs on our own deadline-bound `httpx` client, and trading DNS runs on its own daemon lookup threads, so no market-data call can delay an exit's connect (PLAN 1.6 row, 1.6d precondition).

**Architecture:** A `ThreadResolver` (new `broker/alpaca_dns.py`) gives `ClosingBackend` its own bounded daemon-thread DNS lookups and sequential address iteration for the two trading clients. `alpaca_http.py` gets a shared base for send/log/sanitize, used by `AlpacaHttp` (trading, `api="trading"`) and a new `AlpacaDataHttp` (market data, `api="data"`, default-executor DNS). `AlpacaBarSource` drops alpaca-py REST for `AlpacaDataHttp` with structural validation, pagination with a page cap, per-call deadlines and a 5 s back-off. alpaca-py stays for the stream only.

**Tech Stack:** Python 3.12, httpx 0.28.1 / httpcore 1.0.9 / anyio 4.16.0 (pinned by the version test), asyncio, `threading`, pydantic v2, structlog, pytest (`asyncio_mode = "auto"`, `filterwarnings = error`).

**Spec:** `docs/superpowers/specs/2026-12-06-market-data-transport-design.md` (PLAN D24). Section numbers below (§4.1 …) refer to it.

**Revisions:** after a Fable review of PR #50 (2026-12-06, "approve with changes", owner go on all): I1 container-type validation, I2 no whole-minute filter, I3 resolver-close test asserts the wiring, M1–M12, and the conditions on the plan's four open calls. After the owner's Codex review of PR #50 (2026-12-07, three P2, owner go on all): IPv6 scope ids kept, closed check after taking a slot, smoke pagination under the page cap. Codex round 2 (2026-12-07, one P2, owner chose option A): scoped IPv6 addresses are never connected to by the trading clients (asyncio would resolve them again on the default executor); a scoped literal host is refused — a deliberate narrowing of spec §4.1. Marked "Fable" where a reason is not obvious; spec findings keep their spec labels ("spec I1", "spec M10").

## Global Constraints

- Every market-data REST call ends within its total deadline: `latest` 6 s, verification `history` 8 s, backfill `history` 60 s; expiry → `BrokerError("alpaca data <call> exceeded <n> s")` from `None`.
- No retries of any kind; `retries=0`, no redirects, `trust_env=False`, TLS verify on, no cookies, HTTP/1.1; `TIMEOUT` = connect 3 / write 5 / read 5 / pool 2 s for both APIs.
- Data base URL `https://data.alpaca.markets/v1beta3`; data pool 2 connections; GET only.
- Trading lookups: daemon threads, read client 2 in flight (`alpaca-trading-dns-read`), write client 4 (`alpaca-trading-dns-write`); bounded by the connect timeout, `LOOKUP_CAP_S = 3.0` when `timeout is None`.
- Every lookup-stage exception → `httpcore.ConnectError`, a timeout → `httpcore.ConnectTimeout`, both `from None`; `asyncio.CancelledError` propagates.
- Errors carry type names, status and request id only — never response text, headers or keys — and are raised `from None`.
- Back-off `DATA_BACKOFF_S = 5.0` per call kind (`history`; `latest` per symbol), backfill exempt.
- Page cap: `limit=10000` per page, `BrokerError` if a `next_page_token` remains after 10 pages; never a partial history.
- `can_place_orders()` stays false. Tests never hit Alpaca (except `-m smoke`). mypy strict on `broker/` and `core/`.
- Docs aligned per task as it lands (user rule): correct falsified claims first, then document new surface.

## Review Focus

1. **A lookup thread finishing after its event loop closed** (shutdown mid-brownout) must not raise in the thread or print a traceback — Task 1 test `test_a_lookup_finishing_after_the_loop_closed_is_silent`.
2. **A response that is a JSON array or `null` at the top level, or `bars` as a list** — must be `BrokerError`, never `AttributeError` — Task 4 parametrized validation test covers `[]`, `null`, `{"bars": []}`.
3. **`latest` where the bar request succeeds and the quote request hangs** — the one 6 s deadline must cover both, and the log line must name the quote path — Task 5 test `test_latest_deadline_covers_both_requests`.
4. **A bar whose `t` lies outside `[start, end)`** — filtered out as today, not an error; nothing else is filtered in the client (no new alignment check: value checks stay in the feed, §4.3) — Task 4 test `test_history_filters_to_the_window_and_sorts`.
5. **Back-off on one symbol must not block `latest` for another** — Task 5 test `test_latest_backs_off_per_symbol`.

---

## File structure

| File | Change | Responsibility |
|---|---|---|
| `src/autotrader/broker/alpaca_dns.py` | create | `ThreadResolver`: bounded daemon-thread `getaddrinfo`, close flag |
| `src/autotrader/broker/alpaca_http.py` | modify | `ClosingBackend` resolver + address iteration; `_AlpacaClient` base (send/log/sanitize); `AlpacaHttp` (trading); `AlpacaDataHttp` (data) |
| `src/autotrader/broker/alpaca_data.py` | rewrite REST half | validation, pagination, deadlines, back-off; stream part unchanged |
| `src/autotrader/core/feed.py` | modify | `HISTORY_DEADLINE_S`, `BACKFILL_DEADLINE_S`; `BarSource.history` keyword; backfill passes 60 s |
| `tests/unit/broker/test_alpaca_dns.py` | create | resolver tests (6a resolver level, 6c) |
| `tests/unit/broker/test_alpaca_http.py` | modify | backend iteration, `api` field, data client, isolation test 6 |
| `tests/unit/broker/test_alpaca_data.py` | rewrite REST tests | tests 1–5, 6b, 7, 8 |
| `tests/unit/broker/fixtures/alpaca_data/*.json` | create | probe bodies of §3 |
| `tests/unit/broker/loopback.py` | modify | `localhost`-capable server binding (if needed by test 6) |
| `tests/unit/core/test_feed.py`, `tests/unit/core/test_runtime.py`, `tests/integration/test_scanner_feed.py` | modify | `BarSource` fakes gain `deadline`; test 9 |
| `tests/smoke/test_alpaca_data.py` | modify | yield-fixture with `stop()`, multi-page read |
| docs | modify | per task, see each task's docs step |

---

### Task 1: `ThreadResolver`

**Files:**
- Create: `src/autotrader/broker/alpaca_dns.py`
- Test: `tests/unit/broker/test_alpaca_dns.py`

**Interfaces:**
- Produces:
  ```python
  LOOKUP_CAP_S: float = 3.0
  GetAddrInfo = Callable[..., list[tuple[Any, ...]]]   # socket.getaddrinfo's shape
  class ThreadResolver:
      def __init__(self, *, max_in_flight: int, thread_name: str,
                   getaddrinfo: GetAddrInfo | None = None,          # None → socket.getaddrinfo, looked up at construction
                   thread_factory: Callable[..., threading.Thread] = threading.Thread) -> None
      async def resolve(self, host: str, port: int, timeout: float | None) -> list[str]
          # de-duplicated address strings in resolver order; an IPv6 sockaddr whose scope id
          # (sockaddr[3]) is nonzero and whose host has no "%" becomes f"{host}%{scope_id}"
          # (Linux returns the scope only in sockaddr[3]; Codex P2, PR #50)
          # raises httpcore.ConnectError / httpcore.ConnectTimeout from None
      def close(self) -> None          # idempotent; later resolve() raises ConnectError, starts no thread
      @property
      def closed(self) -> bool
  ```

Algorithm (the part the signature does not determine):

```python
async def resolve(self, host, port, timeout):
    if self._closed:
        raise httpcore.ConnectError("resolver closed") from None
    budget = LOOKUP_CAP_S if timeout is None else timeout
    loop = asyncio.get_running_loop()
    fut: asyncio.Future[list[tuple]] = loop.create_future()
    try:
        async with asyncio.timeout(budget):
            await self._slots.acquire()            # asyncio.Semaphore(max_in_flight)
            if self._closed:                       # Codex P2: closed while waiting for a slot
                self._slots.release()
                raise httpcore.ConnectError("resolver closed")
            try:
                t = self._thread_factory(target=self._lookup, args=(loop, fut, host, port),
                                         name=self._thread_name, daemon=True)
                t.start()
            except BaseException:
                self._slots.release()             # Codex r2: caller releases on failed start
                raise
            infos = await fut                     # from here the thread owns the slot
    except TimeoutError:
        raise httpcore.ConnectTimeout("lookup timed out") from None
    except asyncio.CancelledError:
        raise
    except Exception:
        raise httpcore.ConnectError("lookup failed") from None
    return dedupe([_address(info[4]) for info in infos])

def _address(sockaddr) -> str:   # keep the IPv6 scope (Codex P2): Linux gives ('fe80::1', port, 0, 1).
    # Kept so Task 2 can recognise scoped addresses (and skip them); unscoped on Linux they would be tried
    host = sockaddr[0]
    if len(sockaddr) == 4 and sockaddr[3] and "%" not in host:
        return f"{host}%{sockaddr[3]}"
    return host
```

`_lookup` (runs in the thread) calls `self._getaddrinfo(host, port, type=socket.SOCK_STREAM)`, catches `BaseException` into the outcome, then `loop.call_soon_threadsafe(self._finish, fut, outcome)` inside `try/except RuntimeError: pass` (closed loop). `_finish` (on the loop) always releases the slot, and sets the result/exception only if `not fut.done()`; an outcome that is a `BaseException` but not an `Exception` (`CancelledError`, `SystemExit`, …) is wrapped in `RuntimeError` before `set_exception`, so it maps to `ConnectError` instead of posing as a cancellation or escaping into the loop (Fable M4). A lookup raising `TimeoutError` (`socket.timeout is TimeoutError`) maps to `ConnectTimeout`; both are `RequestNotSent`. Messages carry no host (the host is config, but keep the transport's "type names only" rule).

Slot-return timing (Fable M7): a slot comes back only after the released thread runs and the loop processes its callback, which takes real time, not one loop turn. Tests that check a slot returned do it by a follow-up `resolve` with a generous timeout (it waits in `acquire`), never by asserting the semaphore's count after `sleep(0)`.

- [ ] **Step 1: Write the failing tests** in `tests/unit/broker/test_alpaca_dns.py`. Helpers: a `Gate` fake `getaddrinfo` that records `threading.current_thread()`, and blocks on a `threading.Event` per call when told to; every test sets all events in a `finally` (spec: "every hung lookup is released before the test ends").

  ```python
  async def test_resolve_returns_deduplicated_addresses_in_resolver_order()
      # fake returns 127.0.0.1, ::1, 127.0.0.1 → ["127.0.0.1", "::1"]
  async def test_lookup_runs_on_a_named_daemon_thread()
      # recorded thread: name == "alpaca-trading-dns-write", daemon is True
  async def test_a_hung_lookup_times_out_as_connect_timeout()
      # resolve(..., timeout=0.1) raises httpcore.ConnectTimeout within 1 s; __cause__ None, __suppress_context__ True
  async def test_none_timeout_is_capped(monkeypatch)
      # monkeypatch alpaca_dns.LOOKUP_CAP_S = 0.1; resolve(timeout=None) → ConnectTimeout
  @pytest.mark.parametrize("error", [socket.gaierror(8, "x"), UnicodeError("idna"), RuntimeError("odd"), OSError("y"),
                                     asyncio.CancelledError(), SystemExit(3)])
  async def test_every_lookup_exception_is_connect_error(error)
      # ConnectError, from None, message without "x"/"idna"/"odd"; the CancelledError/SystemExit cases
      # do not cancel the caller and do not escape into the loop (M4)
  async def test_a_lookup_raising_timeout_error_is_connect_timeout()      # socket.timeout is TimeoutError
  async def test_after_close_resolve_raises_without_starting_a_thread()
      # thread_factory spy: zero threads created; close() twice is fine
  async def test_a_waiter_woken_after_close_starts_no_thread()          # Codex P2, PR #50
      # max_in_flight=1: lookup A hangs, B waits for the slot; close(); release A; B raises
      # httpcore.ConnectError and the thread_factory spy saw exactly one thread (A's)
  async def test_an_ipv6_scope_id_is_kept_and_kept_apart()              # Codex P2, PR #50
      # fake getaddrinfo → [(AF_INET6, ..., ("fe80::1", 443, 0, 1)), (AF_INET6, ..., ("fe80::1", 443, 0, 2)),
      #                     (AF_INET6, ..., ("fe80::1%lo0", 443, 0, 1)), (AF_INET6, ..., ("::1", 443, 0, 0))]
      # → ["fe80::1%1", "fe80::1%2", "fe80::1%lo0", "::1"]
  async def test_a_timed_out_lookup_keeps_its_slot_until_its_thread_returns()
      # max_in_flight=1: hang #1 (timeout 0.1 → ConnectTimeout); #2 → ConnectTimeout without a thread started;
      # release #1; #3 with timeout=2.0 succeeds (it waits in acquire for the slot; M7)
  async def test_failed_thread_starts_lose_no_slot()
      # max_in_flight=4, thread_factory whose start() raises RuntimeError for the first 4 calls:
      # 4 resolves → ConnectError each; 5th (real thread) succeeds
  async def test_cancel_propagates_and_the_late_result_is_dropped()
      # hang, cancel the task → CancelledError; release; slot returns (next resolve on max_in_flight=1 with
      # timeout=2.0 succeeds; M7)
  def test_a_lookup_finishing_after_the_loop_closed_is_silent(monkeypatch)   # sync: a second loop cannot
      # run inside the test's running loop (M2). loop = asyncio.new_event_loop();
      # loop.run_until_complete(resolve(..., timeout=0.05)) → ConnectTimeout; loop.close(); release the gate;
      # join the recorded thread; assert no exception escaped it (threading.excepthook spy) — Review Focus 1
  def test_a_hung_lookup_does_not_hold_process_exit(tmp_path)          # spec test 6c
      # subprocess.run([sys.executable, "-c", SCRIPT], timeout=15) where SCRIPT builds a ThreadResolver whose
      # getaddrinfo is `lambda *a, **k: threading.Event().wait()` (forever; Event().wait alone would raise
      # TypeError on the `type=` keyword — M3), awaits resolve(timeout=0.2) expecting ConnectTimeout,
      # prints "done" and returns from main. Assert returncode 0, "done" in stdout, elapsed < 10 s.
  ```

- [ ] **Step 2: Run, verify they fail**
  Run: `uv run pytest tests/unit/broker/test_alpaca_dns.py -q`
  Expected: collection error, `ModuleNotFoundError: autotrader.broker.alpaca_dns`.

- [ ] **Step 3: Implement `ThreadResolver`** as specified above. Module docstring: why (§4.1, option (a), D24), the slot-ownership hand-over, daemon threads (process exit), no host in messages.

- [ ] **Step 4: Run, verify they pass**
  Run: `uv run pytest tests/unit/broker/test_alpaca_dns.py -q && uv run mypy && uv run ruff check`
  Expected: all pass, mypy/ruff clean.

- [ ] **Step 5: Commit**
  ```bash
  git add src/autotrader/broker/alpaca_dns.py tests/unit/broker/test_alpaca_dns.py
  git commit -m "feat: bounded daemon-thread DNS resolver for the trading transport"
  ```

---

### Task 2: Trading backend uses the resolver

**Files:**
- Modify: `src/autotrader/broker/alpaca_http.py` (`ClosingBackend`, `make_transport`, `AlpacaHttp.__init__`/`aclose`, `_send` log fields, module docstring)
- Modify: `tests/unit/broker/test_alpaca_http.py`
- Modify: `docs/alpaca-notes.md` ("Trading transport", "Why a connect failure proves 'not sent'")

**Interfaces:**
- Consumes: `ThreadResolver`, `LOOKUP_CAP_S` (Task 1).
- Produces:
  ```python
  READ_DNS_THREADS = 2; WRITE_DNS_THREADS = 4
  class ClosingBackend(httpcore.AsyncNetworkBackend):
      def __init__(self, resolver: ThreadResolver | None = None) -> None   # None: anyio resolves (data client)
  def make_transport(limits: httpx.Limits, *, resolver: ThreadResolver | None = None) -> httpx.AsyncHTTPTransport
  class AlpacaHttp:
      def __init__(self, *, base_url, key_id, secret_key, transport=None, timeout=TIMEOUT,
                   getaddrinfo: GetAddrInfo | None = None) -> None   # test-only, passed to both resolvers
  ```
  Every `alpaca.http` line from `AlpacaHttp` carries `api="trading"`.

`ClosingBackend.connect_tcp` with a resolver:

```python
budget = LOOKUP_CAP_S if timeout is None else timeout
deadline = loop.time() + budget
if _is_ip_literal(host):            # ipaddress.ip_address(host) parses (scoped %zone included)
    addresses = [host]
else:
    addresses = await self._resolver.resolve(host, port, budget)
# Codex P2 round 2 (owner: option A): asyncio runs loop.getaddrinfo for any host containing "%"
# (no numeric fast path), i.e. on the default executor. Scoped (link-local) addresses are never
# tried; Alpaca's hostnames do not resolve to them. Log `alpaca.dns_scoped_skipped` (info, count only).
addresses = [a for a in addresses if "%" not in a]
if not addresses:                   # Fable M5: an empty answer is not a timeout; nor is "all scoped"
    raise httpcore.ConnectError("no address") from None
all_timed_out = True                # stays True if no attempt ran (budget spent on the lookup)
for k, ip in enumerate(addresses):
    remaining = deadline - loop.time()
    if remaining <= 0:
        break
    share = remaining / (len(addresses) - k)
    try:
        stream = await self._inner.connect_tcp(ip, port, share, local_address, socket_options)
        return _ClosingStream(stream)
    except httpcore.ConnectTimeout: pass
    except httpcore.ConnectError: all_timed_out = False
raise (httpcore.ConnectTimeout if all_timed_out else httpcore.ConnectError)("connect failed") from None
```
Without a resolver, `connect_tcp` delegates as today. `AlpacaHttp` builds a resolver per client only when `transport is None`; `aclose` closes the clients as today and closes both resolvers in a `finally` that runs even when a client close raises.

- [ ] **Step 1: Write the failing tests** in `test_alpaca_http.py` (loopback servers from `loopback.py`; a fake `getaddrinfo` returning chosen addresses; release every hung lookup in `finally`):

  ```python
  async def test_production_clients_resolve_on_their_own_threads()
      # extend test_production_transports_ignore_env_and_never_retry: pool._network_backend._resolver has
      # thread names "alpaca-trading-dns-read" (2 slots) / "-write" (4 slots)
  async def test_a_hostname_lookup_runs_on_the_write_resolver_thread()
      # KeepAliveHttp; base_url http://localhost:{port}; getaddrinfo spy → POST returns 200; spy saw
      # thread name "alpaca-trading-dns-write"
  async def test_an_ip_literal_is_not_looked_up()
  async def test_scoped_addresses_are_skipped_without_a_second_lookup(monkeypatch)   # Codex P2 r2
      # fake getaddrinfo → [("fe80::1", port, 0, 1) (scope only in sockaddr[3], as on Linux),
      # ("127.0.0.1", port)]; KeepAliveHttp on 127.0.0.1; monkeypatch the running loop's getaddrinfo
      # with a spy that fails the test if called; POST to http://localhost:{port} → 200; spy never
      # called; one alpaca.dns_scoped_skipped line
  @pytest.mark.parametrize("answer", ["only_scoped", "scoped_literal_host"])
  async def test_nothing_but_scoped_addresses_is_connect_error(answer, monkeypatch)
      # only_scoped: fake getaddrinfo → [("fe80::1", port, 0, 1)]; scoped_literal_host: base_url
      # http://[fe80::1%25lo0]:{port} (a %zone literal host). Both: RequestNotSent "ConnectError",
      # loop.getaddrinfo spy never called
      # 127.0.0.1 base_url; getaddrinfo spy called 0 times
  @pytest.mark.parametrize("failure", ["hang", "gaierror", "unicode"])
  async def test_a_failed_lookup_is_request_not_sent(failure)
      # timeout=httpx.Timeout(5.0, connect=0.2); hang → RequestNotSent match "ConnectTimeout"; others "ConnectError"
  async def test_with_all_write_lookups_hung_a_further_write_is_request_not_sent_in_time()
      # 4 hung writes (tasks), 5th write raises RequestNotSent within connect timeout + 0.5 s;
      # getaddrinfo was called exactly 4 times (the 5th started no thread; M12)
  async def test_failed_thread_starts_on_the_write_client_lose_no_slot(monkeypatch)   # spec 6a, Codex r2
      # client level (M6): monkeypatch the write resolver's `_thread_factory` (via
      # h._write._transport._pool._network_backend._resolver) to one whose start() raises for 4 calls;
      # 4 POSTs → RequestNotSent; restore; 5th POST to a localhost KeepAliveHttp → 200
  async def test_hung_read_lookups_do_not_block_a_write()          # spec I2
      # getaddrinfo hangs when current thread name ends in "-read"; 2 hung GETs; POST to localhost KeepAliveHttp → 200
  async def test_a_refused_first_address_falls_through_to_the_second()     # spec I1, end to end
      # fake getaddrinfo → [("::1", port), ("127.0.0.1", port)] with KeepAliveHttp on 127.0.0.1:port:
      # ::1 is refused (ConnectError in ms through the real anyio backend; an OSError on a host
      # without IPv6, still ConnectError); POST to http://localhost:{port} → 200
  async def test_a_blackholed_first_address_gets_only_its_share()          # spec I1, backend level
      # ClosingBackend with a resolver fake → ["192.0.2.1", "127.0.0.1"] and backend._inner wrapped:
      # for 192.0.2.1 it sleeps its timeout then raises ConnectTimeout, 127.0.0.1 delegates to the real
      # AnyIOBackend (KeepAliveHttp). connect_tcp(..., timeout=0.4): a stream comes back, total < 0.4 s
      # + slack, first attempt's timeout == approx(0.2, abs=0.05)
  async def test_every_address_timing_out_is_connect_timeout()
  async def test_a_refused_and_a_timed_out_address_is_connect_error()
  async def test_an_empty_address_list_is_connect_error()                  # M5
  @pytest.mark.parametrize("close_fails", [False, True])
  async def test_aclose_closes_both_resolvers(close_fails, monkeypatch)   # Fable I3
      # `_send` rejects a closed client before any I/O, so a post after aclose never reaches the
      # resolver: assert the wiring directly. With the read client's aclose monkeypatched to raise
      # when close_fails (aclose then raises too): both pool._network_backend._resolver.closed are True,
      # and backend.connect_tcp("localhost", port, timeout=1.0) raises httpcore.ConnectError with zero
      # getaddrinfo calls
  async def test_trading_log_lines_carry_api_trading()
      # extend test_one_log_line_per_call_without_secrets: every line has api == "trading"
  ```
  Update `test_production_transports_ignore_env_and_never_retry` and the version-pin test's message: it now names `alpaca_dns.py`/`ClosingBackend` as a second raise site of `ConnectError`/`ConnectTimeout`.

- [ ] **Step 2: Run, verify they fail**
  Run: `uv run pytest tests/unit/broker/test_alpaca_http.py -q`
  Expected: the new tests fail (no `_resolver`, no `api` field, `getaddrinfo` unexpected keyword).

- [ ] **Step 3: Implement** the backend, `make_transport(resolver=)`, `AlpacaHttp` wiring and `api="trading"` as above.

- [ ] **Step 4: Run, verify they pass** — `uv run pytest tests/unit/broker -q && uv run mypy && uv run ruff check`; expected: all pass.

- [ ] **Step 5: Docs (falsified claims first).** In `alpaca_http.py`: module docstring (`RequestNotSent` conditions: our backend now raises `ConnectError`/`ConnectTimeout` for the lookup stage), `ClosingBackend` docstring (drop "Resolves nothing itself…"; describe resolver, iteration, Happy Eyeballs replaced). In `docs/alpaca-notes.md` → "Why a connect failure proves 'not sent'": fact 1's "raised only by the exception maps in `httpcore/_backends/anyio.py`" / "no other raise site" → add `ClosingBackend`/`ThreadResolver` as raise sites, both before any socket exists; the condition "the anyio backend: `ClosingBackend` delegates" → delegates TCP/TLS per resolved address; extend the re-check list with `alpaca_dns.py`. "Trading transport": "no retries and no threads" → resolver threads; add the `api` log field; state that the trading clients never connect to a **scoped** IPv6 address (`fe80::…%zone`): asyncio would look it up again on the default executor (`_ipaddr_info` returns `None` for any host containing `%`; Fable M1, Codex P2 round 2), so such addresses are skipped and a scoped IP-literal host is refused (`ConnectError`, not sent). This deliberately narrows spec §4.1's "a scoped `%zone` included" (which only skipped the lookup); Alpaca's hostnames never resolve to link-local addresses. With that, "the exit path does not depend on the default executor" holds without exception. `src/autotrader/broker/alpaca.py` module docstring: "no worker threads" becomes false in this task → state the resolver threads (moved here from Task 4, M9). Do **not** touch dated sections.

- [ ] **Step 6: Commit**
  ```bash
  git add src/autotrader/broker/alpaca_http.py src/autotrader/broker/alpaca.py tests/unit/broker/test_alpaca_http.py docs/alpaca-notes.md
  git commit -m "feat: trading transport resolves DNS on its own threads, off the default executor"
  ```

---

### Task 3: Shared send base and `AlpacaDataHttp`

**Files:**
- Modify: `src/autotrader/broker/alpaca_http.py`
- Modify: `tests/unit/broker/test_alpaca_http.py`
- Modify: `docs/runbook.md` (`alpaca.http` section)

**Interfaces:**
- Produces:
  ```python
  DATA_URL = "https://data.alpaca.markets/v1beta3"
  DATA_LIMITS = httpx.Limits(max_connections=2, max_keepalive_connections=2)
  class _AlpacaClient:                       # sanitize_message, diag, _send, _result moved here unchanged
      def __init__(self, *, api: Literal["trading", "data"], key_id: str, secret_key: str) -> None
      def _client(self, base_url, limits, transport, timeout, resolver) -> httpx.AsyncClient
  class AlpacaHttp(_AlpacaClient): ...       # unchanged public surface
  class AlpacaDataHttp(_AlpacaClient):
      def __init__(self, *, key_id: str, secret_key: str, base_url: str = DATA_URL,
                   transport: httpx.AsyncBaseTransport | None = None, timeout: httpx.Timeout = TIMEOUT) -> None
      async def get(self, template: str, path: str, *, params: Mapping[str, str] | None = None) -> HttpResult
      async def aclose(self) -> None
      @property
      def closed(self) -> bool
      def log_deadline(self, template: str, deadline_s: float, elapsed_ms: int) -> None
          # alpaca.http warning: method="GET", path=template, api="data", error="DeadlineExceeded",
          # deadline_s, elapsed_ms, request_id=None (spec §4.1 M1; called by Task 5)
  ```
  `AlpacaDataHttp` uses `make_transport(DATA_LIMITS)` with **no** resolver.

- [ ] **Step 1: Write the failing tests:**
  ```python
  async def test_data_client_carries_the_specified_settings()
      # production AlpacaDataHttp: base_url DATA_URL, timeout == TIMEOUT, follow_redirects False, trust_env False,
      # pool max_connections 2, retries 0, http2 False, ClosingBackend with _resolver None, verify CERT_REQUIRED
  async def test_data_client_never_retries_and_maps_errors_like_trading()
      # MockTransport: 429 → returned once (one request seen); ConnectError → RequestNotSent; RuntimeError → BrokerError;
      # __cause__ None
  async def test_data_log_lines_carry_api_data_and_no_secrets()
  async def test_log_deadline_writes_one_warning_line()
  async def test_a_closed_data_client_is_request_not_sent()
  ```
- [ ] **Step 2: Run, verify they fail** — `uv run pytest tests/unit/broker/test_alpaca_http.py -q`; expected: `ImportError` on `AlpacaDataHttp`.
- [ ] **Step 3: Implement** the base (move code, do not change behaviour; `api` added to `fields`) and `AlpacaDataHttp`.
- [ ] **Step 4: Run, verify** — `uv run pytest tests/unit/broker -q && uv run mypy && uv run ruff check`; all pass, existing trading tests unchanged apart from Task 2's.
- [ ] **Step 5: Docs.** `alpaca_http.py` module docstring: "Alpaca trading-API transport" → trading and market data; `AlpacaHttp` docstring "The two trading-API clients" stays true, add `AlpacaDataHttp` docstring; `connect_unix_socket` message → "Alpaca is reached over TCP only". `docs/runbook.md` `alpaca.http` section: "Every trading-API call …" → every Alpaca REST call, the `api` field (`trading`/`data`).
- [ ] **Step 6: Commit** — `git add src/autotrader/broker/alpaca_http.py tests/unit/broker/test_alpaca_http.py docs/runbook.md` / `git commit -m "feat: market-data HTTP client sharing the trading transport's send and log path"`

---

### Task 4: `AlpacaBarSource` on `AlpacaDataHttp` (shapes, validation, pagination, stop)

**Files:**
- Modify: `src/autotrader/broker/alpaca_data.py`
- Rewrite REST tests in: `tests/unit/broker/test_alpaca_data.py` (stream tests and `FakeStream` stay)
- Create: `tests/unit/broker/fixtures/alpaca_data/bars_page.json`, `latest_bars.json`, `latest_quotes.json` (bodies shaped exactly like §3's probe; values made up, the quote `t` with 9 fractional digits)
- Modify: `docs/alpaca-notes.md` (new dated entry; "Trading transport" line on alpaca-py)

**Interfaces:**
- Consumes: `AlpacaDataHttp`, `HttpResult`, `REQUEST_ID_RE` (Task 3).
- Produces:
  ```python
  PAGE_LIMIT = 10_000; MAX_PAGES = 10
  class AlpacaBarSource:
      def __init__(self, symbols: Sequence[str], *, data: AlpacaDataHttp, stream: _Stream,
                   monotonic: Callable[[], float] = time.monotonic, page_limit: int = PAGE_LIMIT) -> None
      @classmethod
      def from_settings(cls, settings: Settings, symbols: Sequence[str], *,
                        page_limit: int = PAGE_LIMIT) -> "AlpacaBarSource"   # page_limit for the smoke test (M11)
      async def history(self, symbols, start, end) -> list[Bar]    # Task 5 adds `*, deadline`
      async def latest(self, symbol: str) -> Latest
      async def stop(self) -> None     # stream.stop_ws(), then data.aclose() in finally
  ```
  Requests (exact): `GET /crypto/us/bars` with params `symbols=",".join(symbols)`, `timeframe="1Min"`, `start`/`end` as `YYYY-MM-DDTHH:MM:SSZ` (UTC), `limit=str(page_limit)`, plus `page_token` from page 2 on; `GET /crypto/us/latest/bars` and `GET /crypto/us/latest/quotes` with `symbols=symbol`. Template = path.

Validation (§4.3), one helper per envelope:
- non-2xx → `BrokerError(f"alpaca data {call} failed: HTTP {status} (request {rid})")`.
- body not a `dict`, envelope key (`bars`/`quotes`) not a `dict`, bars `next_page_token` not `str | None` → `BrokerError(f"alpaca data {call}: malformed response (request {rid})")`.
- a per-symbol value of the wrong container type (Fable I1): `history` needs a `list` of rows, `latest` a `dict` (one row) → same message.
- unrequested symbol key (logged through `diag` like any value); a requested symbol mapped to `None`; a row not a `dict` or missing a required key (bars `t o h l c v`; quotes `t bp ap`); a number field whose `type()` is not `int`/`float`; `t` not a `str`, not parseable by `fromisoformat` after `Z`→`+00:00`, or naive → same message. The offending field name/value goes to a `log.warning("alpaca.data_malformed", call=..., request_id=rid, reason=<fixed reason code>, value=data.diag(v, FIELD_RE))`, never into the exception. Reason codes are fixed strings (`not_object`, `bad_envelope`, `bad_token`, `bad_container`, `unrequested_symbol`, `null_symbol`, `missing_key`, `bad_number`, `bad_timestamp`, `invalid_row`).
- `pydantic.ValidationError` (and `ValueError`/`OverflowError`) from `_bar`/`_quote` → same `BrokerError` from `None`.
- History bars filtered `start <= ts < end`, sorted `(ts, symbol)` as today; a missing symbol in `latest` → `None`.

- [ ] **Step 1: Write the failing tests** (`MockTransport` handler that records requests and serves fixture bodies; helper `source(handler, **kw)` builds `AlpacaDataHttp(key_id=KEY, secret_key=SECRET, transport=httpx.MockTransport(handler))`):
  ```python
  async def test_fixture_shapes_map_to_bars_and_quotes()                    # test 1
      # exact Bar/Quote values; quote ts == datetime(..., 568620, tzinfo=UTC) (ns truncated)
  async def test_history_sends_the_specified_request()
      # params exactly as above, limit "10000", no page_token on page 1
  async def test_history_filters_to_the_window_and_sorts()                  # Review Focus 4
  async def test_an_empty_window_is_an_empty_list()                         # 1a
  async def test_history_follows_page_tokens_in_order()                     # 2: 3 pages, tokens echoed, bars concatenated
  async def test_a_token_left_after_ten_pages_fails_without_bars()          # 2: 10 requests sent, BrokerError
  @pytest.mark.parametrize("body", [[], None, "text", {"bars": []}, {"bars": {}, "next_page_token": 5},
      {"bars": {"ETH/USD": []}, "next_page_token": None}, {"bars": {"BTC/USD": None}, "next_page_token": None},
      {"bars": {"BTC/USD": 5}, ...}, {"bars": {"BTC/USD": {}}, ...}, {"bars": {"BTC/USD": "x"}, ...},   # Fable I1
      {"bars": {"BTC/USD": [{"t": "2026-12-06T19:18:00Z"}]}, ...}, <"o": True>, <"o": "1.0">,
      <"t": "2026-12-06T19:18:00">, <"t": 5>, <"v": 10**400 as int → Bar ValidationError/OverflowError>])
  async def test_malformed_bars_are_broker_errors(body)                     # 1a, 3, Review Focus 2
      # BrokerError; KEY, SECRET and every distinctive response value absent from str(exc);
      # exc.__cause__ is None and exc.__suppress_context__
  @pytest.mark.parametrize(... same idea for quotes, incl. {"quotes": {"BTC/USD": None}},
      {"quotes": {"BTC/USD": []}}, {"quotes": {"BTC/USD": 5}}; and for latest bars {"bars": {"BTC/USD": [...]}})
  async def test_malformed_quotes_are_broker_errors(body)
  async def test_a_non_2xx_is_a_broker_error_with_status_and_request_id()
  async def test_unknown_symbol_gives_no_quote()                            # 4: {"quotes": {}} → Latest(quote=None)
  async def test_stop_closes_the_data_client_even_when_the_stream_stop_raises()   # 8
  ```
  Keep the stream tests; replace `FakeHistorical` and the old REST tests.

- [ ] **Step 2: Run, verify they fail** — `uv run pytest tests/unit/broker/test_alpaca_data.py -q`; expected: `TypeError` on the `data=` constructor keyword.

- [ ] **Step 3: Implement.** Remove `_call`, `_Historical`, `asyncio.to_thread`, the `alpaca.data.historical`/`alpaca.data.requests`/`TimeFrame` imports. `from_settings` builds `AlpacaDataHttp(key_id=..., secret_key=...)` and the `CryptoDataStream` as today.

- [ ] **Step 4: Run, verify** — `uv run pytest tests/unit/broker -q && uv run mypy && uv run ruff check`; all pass.

- [ ] **Step 5: Docs.** `alpaca_data.py` module docstring: REST is our own client (`AlpacaDataHttp`), alpaca-py only for the stream; drop "REST (`raw_data=True`)". `docs/alpaca-notes.md` "Trading transport": "alpaca-py stays for market data only (until WP 1.6c)" → alpaca-py stays for the market-data stream only (M9). `docs/alpaca-notes.md`: add a new dated section "Market data (2026-12-06, v1beta3 probe)" after the 2026-10-11 one with §3's facts (endpoints, ns quote times, `limit` across symbols, empty maps for unknown symbols/empty windows, `X-RateLimit-Limit: 200`, shared budget with trading **not verified, 1.6d gate**). Leave the 2026-10-11 section untouched.

- [ ] **Step 6: Commit** — `git add src/autotrader/broker/alpaca_data.py tests/unit/broker/test_alpaca_data.py tests/unit/broker/fixtures docs/alpaca-notes.md` / `git commit -m "feat: market-data REST on our own client with structural validation and a page cap"`

---

### Task 5: Deadlines, back-off and the feed keyword

**Files:**
- Modify: `src/autotrader/broker/alpaca_data.py`, `src/autotrader/core/feed.py`
- Modify: `tests/unit/broker/test_alpaca_data.py`, `tests/unit/core/test_feed.py`, `tests/unit/core/test_runtime.py` (3 fakes), `tests/integration/test_scanner_feed.py`
- Modify: `docs/runbook.md`

**Interfaces:**
- Consumes: `AlpacaBarSource` (Task 4), `AlpacaDataHttp.log_deadline` (Task 3).
- Produces:
  ```python
  # core/feed.py
  HISTORY_DEADLINE_S = 8.0
  BACKFILL_DEADLINE_S = 60.0
  class BarSource(Protocol):
      async def history(self, symbols, start, end, *, deadline: float = HISTORY_DEADLINE_S) -> list[Bar]
  # MarketFeed.backfill calls history(..., deadline=BACKFILL_DEADLINE_S); tick's call is unchanged
  # broker/alpaca_data.py
  LATEST_DEADLINE_S = 6.0
  DATA_BACKOFF_S = 5.0
  ```
  Back-off keys: `"history"` and `f"latest:{symbol}"`. **Plan decision (accepted by the Fable review with conditions):** the backfill is told apart by its deadline — a `history` call with `deadline > HISTORY_DEADLINE_S` neither checks nor sets the back-off (the backfill is the only such caller). This keeps the protocol change to the one keyword the spec allows. It is documented on `BarSource.history` in `core/feed.py` (not only in the adapter), and a test pins that `deadline=8.0` and smaller are not exempt.
  *Amended 2026-12-07 (owner, after the Fable review of PR #51):* replaced by an explicit keyword `backoff: bool = True` on `BarSource.history`; the backfill passes `backoff=False` and `exempt = not backoff`. The test now pins that no deadline (8 s, 1 s or 60 s) exempts a call by itself.

Per call:
```python
key = ...
exempt = call == "history" and deadline > HISTORY_DEADLINE_S
if not exempt and now < self._backoff_until.get(key, -inf):
    (log alpaca.data_backoff info once per period, call=..., symbol=..., remaining_s)
    raise BrokerError(f"alpaca data {call} backing off")       # outside the try: does not extend it
start = monotonic(); current_template = <the call's first template>   # never None (M8)
try:
    async with asyncio.timeout(deadline):
        ... each request sets current_template before awaiting data.get ...
except TimeoutError:
    data.log_deadline(current_template, deadline, ms); if not exempt: set back-off
    raise BrokerError(f"alpaca data {call} exceeded {deadline:g} s") from None
except BrokerError: if not exempt: set back-off; raise
else: if not exempt: clear back-off (and its logged flag)
```
`call` is `"history"` or `"latest"`. The "logged once" flag resets when a new back-off period starts.

- [ ] **Step 1: Write the failing tests:**
  ```python
  # test_alpaca_data.py — loopback SilentTls for real cancellation, MockTransport elsewhere
  @pytest.mark.parametrize("call", ["history", "latest"])
  async def test_a_hung_server_hits_the_deadline_and_closes_the_connection(call, monkeypatch)   # test 5
      # monkeypatch alpaca_data.LATEST_DEADLINE_S = 0.3 / pass deadline=0.3; data client at http://127.0.0.1:{SilentTls.port}
      # BrokerError "exceeded" raised in < 0.3 + 1.0 s; srv.closed set within 2 s
  async def test_latest_deadline_covers_both_requests()                      # Review Focus 3
      # bar answers, quote hangs (async MockTransport handler awaiting an Event): BrokerError after ~deadline;
      # the DeadlineExceeded log line's path == "/crypto/us/latest/quotes"
  async def test_a_deadline_expiry_logs_one_alpaca_http_line()               # test 7 / M1: api "data", error "DeadlineExceeded", no keys
  async def test_history_backs_off_after_a_failure()                          # 6b
      # fake clock: fail → next 2 calls at t+1, t+4.9 raise "backing off", handler saw 1 request; t+5.0 sends again
  async def test_a_success_clears_the_back_off()
  async def test_latest_backs_off_per_symbol()                                # Review Focus 5: BTC failing, SOL still requested
  async def test_the_backfill_call_is_exempt()                                # deadline=60 within back-off still sends; its failure sets none
  @pytest.mark.parametrize("deadline", [8.0, 1.0])
  async def test_default_and_shorter_deadlines_are_not_exempt(deadline)       # pins the boundary
  async def test_backoff_is_logged_once_per_period()
  # test_feed.py
  async def test_backfill_passes_the_backfill_deadline_and_tick_the_default()   # test 9: fake records the deadline kwarg
  ```
  Add `*, deadline: float = HISTORY_DEADLINE_S` to the five `BarSource` fakes.

- [ ] **Step 2: Run, verify they fail** — `uv run pytest tests/unit/broker/test_alpaca_data.py tests/unit/core/test_feed.py -q`; expected: unexpected keyword `deadline`, missing constants.

- [ ] **Step 3: Implement** as above; `feed.py`'s backfill passes `deadline=BACKFILL_DEADLINE_S`.

- [ ] **Step 4: Run the whole suite** — `uv run pytest -q && uv run mypy && uv run ruff check`; expected: all pass (the fakes now accept the keyword).

- [ ] **Step 5: Docs.** `docs/runbook.md`: the `alpaca.http` section gains the `DeadlineExceeded` line and `alpaca.data_backoff`; the "backfill failed" row: one 429/504 now fails the backfill (no retries), restart; the feed-stall entry (if present; `rg -n "stall" docs/runbook.md`): a catch-up tick after a long outage can cross `FEED_STALL_S` and only logs. `core/feed.py` docstrings naming the REST client, if any.

- [ ] **Step 6: Commit** — `git add src/autotrader/broker/alpaca_data.py src/autotrader/core/feed.py tests docs/runbook.md` / `git commit -m "feat: per-call deadlines and a 5 s back-off for market-data REST"`

---

### Task 6: Isolation test (PLAN 1.6 row)

**Files:**
- Modify: `tests/unit/broker/test_alpaca_http.py` (or new `tests/unit/broker/test_transport_isolation.py`)
- Modify: `tests/unit/broker/loopback.py` only if a helper is needed

**Interfaces:**
- Consumes: `AlpacaHttp` (production `make_transport` path, no `transport=`), `AlpacaBarSource` + `AlpacaDataHttp`, `SilentTls`, `KeepAliveHttp`.

- [ ] **Step 1: Write the test**
  ```python
  async def test_hung_market_data_and_a_full_default_executor_do_not_delay_a_trading_write()
      loop = asyncio.get_running_loop()
      loop.set_default_executor(ThreadPoolExecutor(max_workers=2))       # pin the size (spec M10)
      block = threading.Event()
      fillers = [loop.run_in_executor(None, block.wait) for _ in range(2)]
      seen: list[str] = []
      def spy(host, port, **kw):                    # records the thread; fixed answer (Fable M1): ::1 is
          seen.append(threading.current_thread().name)   # refused fast, then 127.0.0.1 — unconditional
          return [(AF_INET6, SOCK_STREAM, 6, "", ("::1", port, 0, 0)),
                  (AF_INET, SOCK_STREAM, 6, "", ("127.0.0.1", port))]   # fall-through on every OS
      async with SilentTls() as data_srv, KeepAliveHttp() as trade_srv:
          source = AlpacaBarSource(["BTC/USD"], data=AlpacaDataHttp(key_id=KEY, secret_key=SECRET,
                                   base_url=f"http://127.0.0.1:{data_srv.port}/v1beta3"), stream=FakeStream())
          h = AlpacaHttp(base_url=f"http://localhost:{trade_srv.port}/v2", key_id=KEY, secret_key=SECRET,
                         getaddrinfo=spy)
          hung = [asyncio.create_task(source.history(["BTC/USD"], T0, T1, deadline=60)) for _ in range(3)]  # > pool of 2
          try:
              async with asyncio.timeout(5):                 # both pool connections are held (Fable M10)
                  while data_srv.connections < 2: await asyncio.sleep(0.01)
              t0 = loop.time()
              result = await h.post("/orders", "/orders", {})
              assert result.status == 200 and loop.time() - t0 < 3.0
              assert seen == ["alpaca-trading-dns-write"]
          finally:
              for t in hung: t.cancel()
              await asyncio.gather(*hung, return_exceptions=True)
              block.set(); await asyncio.gather(*fillers)
              await h.aclose(); await source.stop()
      # no executor "restore": the fillers are released and the loop's teardown shuts the executor down
  ```
  Note: `getaddrinfo=spy` still uses the production `make_transport` path (only the lookup function is replaced), which is what spec M10 asks. Count `data_srv.connections` via `_Server.connections` (already in `loopback.py`).

- [ ] **Step 2: Show it fails against today's transport (once, not committed):** temporarily construct `AlpacaHttp`'s write client with `make_transport(WRITE_LIMITS)` (no resolver) and drop the spy assertion (the hostname then goes through anyio → `loop.getaddrinfo` on the blocked default executor); run `uv run pytest <test> -q`; expected: FAIL (the POST waits on the blocked default executor; `RequestNotSent ConnectTimeout` or > 3 s). Revert. Paste the failing output into the PR description.

- [ ] **Step 3: Run it passing** — `uv run pytest tests/unit/broker -q`; expected: PASS, no `ResourceWarning`.

- [ ] **Step 4: Commit** — `git add tests/unit/broker` / `git commit -m "test: a trading write connects while market data hangs and the default executor is full"`

---

### Task 7: Smoke test, PLAN, stale-claim sweep

**Files:**
- Modify: `tests/smoke/test_alpaca_data.py`, `PLAN.md`, any file the sweep finds

- [ ] **Step 1: Smoke.** Turn `source` into an async yield fixture that calls `await source.stop()` after the test (M6). Add `test_history_follows_pages`: a source from `from_settings(settings, ["BTC/USD"], page_limit=15)` (keyword added in Task 4), reading 2 h of BTC/USD; asserts `len(bars) > 15` (more than one page even in quiet hours; Fable M11), sorted, no duplicate `ts`. At most 120 bars / 15 = 8 pages, under the 10-page cap, so a correct implementation cannot hit the overflow `BrokerError` (Codex P2, PR #50; the overflow case stays in the mocked tests).

- [ ] **Step 2: Run smoke** (owner's keys in `.env`): `uv run pytest -m smoke tests/smoke/test_alpaca_data.py -q`; expected: pass. If no keys in this environment, say so in the PR and leave it to the owner.

- [ ] **Step 3: PLAN.md.** 1.6 row: 1.6c split into 1.6c-1/1.6c-2; 1.6d precondition names 1.6c-1; constraints: universe ≤ 3 symbols for the tick REST-wait bound, backfill page cap/60 s sized for the profile (~9 symbols or a 1d trend timeframe break it); 1.6d gate: whether the data and trading APIs share one 200/min budget. Update the state line. Do not rewrite D22 (D24 already records the supersession).

- [ ] **Step 4: Stale-claim sweep.** `rg -n --hidden "alpaca-py|to_thread|default executor|market data|1\.6c|getaddrinfo|DNS|resolves nothing|no threads|worker threads" src docs tests PLAN.md SPEC.md CLAUDE.md AGENTS.md` (skip dated snapshots and the spec itself). Fix every hit the change falsified; note in the PR which hits were checked and already accurate.

- [ ] **Step 5: Full verification** — `uv run pytest -q > <scratchpad>/pytest.out 2>&1; echo $?` (never piped: a pipe reports the last command's status), `uv run mypy`, `uv run ruff check`, `uv run ruff format --check`; expected: exit 0 each; report the pass count.

- [ ] **Step 6: Commit** — `git add tests/smoke/test_alpaca_data.py PLAN.md <swept files>` / `git commit -m "docs: align PLAN and docs with the market-data transport (WP 1.6c-1)"`

---

## Spec coverage

| Spec | Task |
|---|---|
| §4.1 data client, `api` field, deadline log line, back-off log | 3, 5 |
| §4.1 trading resolver, bounds, start failure, daemon, closed loop, aclose | 1, 2 |
| §4.1 address iteration, IP literal | 2 |
| §4.1 `RequestNotSent` argument re-check | 2 (docs) |
| §4.2 deadlines, back-off, page cap, backfill keyword | 4, 5 |
| §4.3 validation | 4 |
| §4.4 source, `stop()` | 4 |
| §5 tests 1–4, 8 / 5, 6b, 7, 9 / 6 / 6a / 6c | 4 / 5 / 6 / 1–2 / 1 |
| §5 smoke | 7 |
| §6 docs | 2, 3, 4, 5, 7 |
