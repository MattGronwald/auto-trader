"""Alpaca REST transport, trading and market data (WP 1.6a spec 3.1, 3.2; WP 1.6c-1 spec 4.1;
decisions.md D22 (1), (5), (9)).

`_AlpacaClient` holds the send, log and sanitize path both clients share. `AlpacaHttp`
(trading) has two `httpx.AsyncClient`s: GETs use a keep-alive read client, `POST /orders` and
`DELETE /orders/{id}` a write client that opens a fresh connection every time (no
keep-alive), so a silently dropped pooled connection can never swallow a write.

- Fixed timeouts (`TIMEOUT`), no retries of any kind (`retries=0`, no loop), no redirects,
  `trust_env=False` on the clients and on the hand-built transports (no env proxy, no
  `.netrc`, no `SSL_CERT_FILE`), TLS verification on, no cookies kept (a jar whose policy
  allows no domain).
- HTTP status codes are returned, never raised: the status contract lives in `alpaca.py`.
- Exceptions: a call on a closed client, `httpx.ConnectError`, `ConnectTimeout` and
  `PoolTimeout` raise `RequestNotSent` (nothing of the request was written: the connection
  never existed or none was handed out; besides httpcore's anyio backend, our own
  `ClosingBackend` / `ThreadResolver` raise the two connect errors for the lookup and
  address stage, before any socket exists); any other `Exception` raises `BrokerError` (bytes
  may have reached the server). Messages carry the method, the path template and the cause's
  type name only, never its text, headers or keys, and every raise uses `from None`, so a
  rendered traceback has no cause chain. `asyncio.CancelledError` passes through.
- Once `aclose` has begun, a connection that finishes its connect phase (TCP connect, TLS
  handshake) is closed by `ClosingBackend` and refused with `ConnectError`, so the caller
  gets `RequestNotSent`: httpx's closed check runs only before a request starts, and
  closing the pool does not reach a connection still connecting (spec 2026-12-09 5.4, M7).
- The `RequestNotSent` argument rests on httpcore/httpx internals verified for httpx
  0.28.1 / httpcore 1.0.9 / anyio 4.16.0 under these conditions: no proxy, HTTP/1.1 only,
  `retries=0`, the anyio backend (docs/alpaca-notes.md). Re-check on any upgrade.
- `ClosingBackend` wraps httpcore's anyio backend and closes the socket when a request is
  cancelled during the TLS handshake (httpcore closes it only on `Exception`), keeping the
  handshake's own error if that close raises too. httpx has no
  public hook for a backend, so `make_transport` sets the pool's private `_network_backend`.
- DNS (WP 1.6c-1 spec 4.1): each trading client's `ClosingBackend` resolves on its own
  bounded daemon threads (`alpaca_dns.ThreadResolver`; read 2 lookups in flight, write 4),
  never on asyncio's default executor, then tries the addresses one after another (this
  replaces anyio's Happy Eyeballs). Scoped IPv6 addresses (`%zone`) are never tried: asyncio
  would look them up again on the default executor. `aclose` closes both resolvers.
- `AlpacaDataHttp` (market data) is one keep-alive client (`DATA_LIMITS`) on the same
  `make_transport` without a resolver: its DNS stays with anyio on the default executor.
- One `alpaca.http` log line per call that returns or raises: `api` (`trading` or `data`), method,
  path template, order id, status or error type, elapsed ms, `X-Request-ID`, and Alpaca's
  `message` for a non-2xx whose body carries one.
  `info` for a 2xx, `warning` otherwise. A call cancelled in flight (`CancelledError`, e.g.
  the engine's `wait_for`, a data call's deadline or a shutdown) logs `error="Cancelled"`
  (warning, elapsed ms, request id None) and the cancellation propagates.
- One `alpaca.request_rate` line per UTC minute with at least one attempt (`RequestRate`, spec
  2026-12-19 7.1): attempts counted in the minute they started, per path template, with the
  minute's last seen rate-limit headers. A plain in-process tally: no lock, no I/O but the log
  line, never raises.
- Response-derived text is filtered before it reaches a log field or an exception message:
  Alpaca's `message` through `sanitize`, every other value through `_AlpacaClient.diag` (shown
  only if it fully matches the pattern for its kind, then the keys redacted). The request id
  is filtered once, here, before it enters `HttpResult`. Comparisons use raw values.
"""

import asyncio
import contextlib
import ipaddress
import re
import ssl
import time
import typing
import unicodedata
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Any, Final, Literal

import httpcore
import httpx
import structlog

from autotrader.broker.alpaca_dns import LOOKUP_CAP_S, GetAddrInfo, ThreadResolver
from autotrader.broker.base import BrokerError, RequestNotSent

TIMEOUT = httpx.Timeout(connect=3.0, write=5.0, read=5.0, pool=2.0)
READ_LIMITS = httpx.Limits(max_connections=4, max_keepalive_connections=4)
WRITE_LIMITS = httpx.Limits(max_connections=4, max_keepalive_connections=0)
READ_DNS_THREADS = 2  # lookups in flight per client (spec 1.6c-1 4.1, Fable I2)
WRITE_DNS_THREADS = 4
PAPER_URL = "https://paper-api.alpaca.markets/v2"
LIVE_URL = "https://api.alpaca.markets/v2"
DATA_URL = "https://data.alpaca.markets/v1beta3"
DATA_LIMITS = httpx.Limits(max_connections=2, max_keepalive_connections=2)

# Shapes a response-derived diagnostic must fully match to be shown (`_AlpacaClient.diag`).
STATUS_RE = re.compile(r"[a-z_]{1,32}")  # Alpaca order statuses
REQUEST_ID_RE = re.compile(r"[A-Za-z0-9-]{1,64}")  # X-Request-ID
FIELD_RE = re.compile(r"[A-Za-z0-9/._:-]{1,64}")  # ack fields: ids, symbols, sides, decimals

REDACTED = "[redacted]"
MESSAGE_CAP = 200

# Alpaca's rate-limit response headers (limit per minute, remaining, UNIX epoch of the reset).
# Verified 2026-12-19 against Alpaca's official docs: the market-data OpenAPI reference
# (https://docs.alpaca.markets/us/reference/stockbars, components.headers ratelimit_limit /
# ratelimit_remaining / ratelimit_reset, "Request limit per minute") and the Broker API page
# https://docs.alpaca.markets/us/docs/broker-api-rate-limits ("returned on every response").
# The trading reference pages document no rate-limit headers; whether the trading API sends
# these names is checked in the paper acceptance run (docs/alpaca-notes.md). One set of names
# serves both clients; a header that is absent is logged as None.
RATE_LIMIT_HEADERS: Final = ("X-RateLimit-Limit", "X-RateLimit-Remaining", "X-RateLimit-Reset")
_RATE_VALUE_RE = re.compile(r"[0-9]{1,20}")

log = structlog.get_logger(__name__)


@dataclass(frozen=True)
class HttpResult:
    status: int
    body: Any  # parsed JSON; None for an empty body or one that is not JSON
    parsed: bool  # True iff the body was non-empty, valid JSON
    request_id: str | None  # X-Request-ID, already filtered through `diag`


def wire_decimal(value: Decimal) -> str:
    """A decimal as Alpaca expects it: plain digits, never an exponent."""
    return format(value, "f")


def _redact(text: str, secrets: Sequence[str]) -> str:
    for secret in secrets:
        if secret:  # an empty secret would match between every character
            text = text.replace(secret, REDACTED)
    return text


def sanitize(text: object, secrets: Sequence[str]) -> str:
    """Alpaca's free-text `message`, fit for a log field or an exception message.

    `str(text)` with control and format characters removed, every occurrence of a secret
    replaced by `[redacted]`, capped at 200 characters plus `...`. Characters are removed
    before redacting, so a secret split by a control character is still caught; redacting
    happens before the cap, so the cap cannot leave a partial secret behind."""
    raw = str(text)
    cleaned = "".join(ch for ch in raw if unicodedata.category(ch) not in ("Cc", "Cf"))
    redacted = _redact(cleaned, secrets)
    if len(redacted) > MESSAGE_CAP:
        return redacted[:MESSAGE_CAP] + "..."
    return redacted


def _diag(value: object, pattern: re.Pattern[str], secrets: Sequence[str]) -> str:
    text = str(value)
    if pattern.fullmatch(text) is None:
        return f"<withheld: {len(text)} chars>"
    return _redact(text, secrets)


def _never_closed() -> bool:
    return False


async def _refuse_closed(stream: httpcore.AsyncNetworkStream) -> typing.NoReturn:
    """Close a stream whose client began closing while it connected; `ConnectError` maps to
    `RequestNotSent` (nothing of the request was written)."""
    with contextlib.suppress(Exception):  # the refusal stands either way
        await stream.aclose()
    raise httpcore.ConnectError("client closed during connect") from None


class _ClosingStream(httpcore.AsyncNetworkStream):
    """Delegates to the anyio stream; closes it when `start_tls` ends in any way but success
    (the handshake's error wins over a failing close), and refuses the TLS stream when
    `is_closed()` turned true during the handshake."""

    def __init__(
        self, inner: httpcore.AsyncNetworkStream, is_closed: Callable[[], bool] = _never_closed
    ) -> None:
        self._inner = inner
        self._is_closed = is_closed

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        return await self._inner.read(max_bytes, timeout)

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        await self._inner.write(buffer, timeout)

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        try:
            tls = await self._inner.start_tls(ssl_context, server_hostname, timeout)
        except BaseException:  # httpcore closes only on Exception; a cancel leaked the socket
            with contextlib.suppress(Exception):  # keep the original error, not the close's
                await self._inner.aclose()
            raise
        if self._is_closed():
            await _refuse_closed(tls)
        return tls

    def get_extra_info(self, info: str) -> Any:
        return self._inner.get_extra_info(info)


def _is_ip_literal(host: str) -> bool:
    try:
        ipaddress.ip_address(host)  # a scoped `%zone` parses too
    except ValueError:
        return False
    return True


class ClosingBackend(httpcore.AsyncNetworkBackend):
    """httpcore's anyio backend plus the close on a cancelled TLS handshake (D22 (9)), and,
    with a `resolver` (the trading clients), DNS on our own daemon threads.

    With a resolver, `connect_tcp` resolves the host through it (an IP literal skips the
    lookup; lookup failures arrive as `ConnectError` / `ConnectTimeout`), drops scoped IPv6
    addresses (`%zone`: asyncio would look them up again on the default executor), and tries
    the rest in order, address *k* of *n* getting `remaining / (n - k)` of the connect
    timeout, each through httpcore's anyio backend with the IP as host. That replaces anyio's
    Happy Eyeballs with a sequential loop and keeps every lookup off the default executor.
    It raises `ConnectTimeout` if every attempt timed out, else `ConnectError`, `from None`.
    Without a resolver (the data client) DNS and TCP stay with `httpcore.AnyIOBackend`.

    `is_closed` is the owning client's "close has begun" (spec 2026-12-09 5.4, M7): a
    stream that finishes its TCP connect or TLS handshake after that is closed and refused
    with `ConnectError`, so no request is written on it."""

    def __init__(
        self,
        resolver: ThreadResolver | None = None,
        *,
        is_closed: Callable[[], bool] = _never_closed,
    ) -> None:
        self._inner = httpcore.AnyIOBackend()
        self._resolver = resolver
        self._is_closed = is_closed

    async def _opened(self, stream: httpcore.AsyncNetworkStream) -> httpcore.AsyncNetworkStream:
        if self._is_closed():
            await _refuse_closed(stream)
        return _ClosingStream(stream, self._is_closed)

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: typing.Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        if self._resolver is None:
            stream = await self._inner.connect_tcp(
                host, port, timeout, local_address, socket_options
            )
            return await self._opened(stream)
        loop = asyncio.get_running_loop()
        budget = LOOKUP_CAP_S if timeout is None else timeout
        deadline = loop.time() + budget
        if _is_ip_literal(host):
            addresses = [host]
        else:
            addresses = await self._resolver.resolve(host, port, budget)
        # asyncio runs loop.getaddrinfo (the default executor) for any host containing "%"
        # (no numeric fast path), so scoped link-local addresses are never tried (Codex P2
        # round 2); Alpaca's hostnames do not resolve to them.
        unscoped = [a for a in addresses if "%" not in a]
        if len(unscoped) < len(addresses):
            log.info("alpaca.dns_scoped_skipped", count=len(addresses) - len(unscoped))
        if not unscoped:  # an empty answer is not a timeout; nor is "all scoped" (M5)
            raise httpcore.ConnectError("no address") from None
        all_timed_out = True  # stays True if no attempt ran (budget spent on the lookup)
        for k, ip in enumerate(unscoped):
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            share = remaining / (len(unscoped) - k)
            try:
                stream = await self._inner.connect_tcp(
                    ip, port, share, local_address, socket_options
                )
            except httpcore.ConnectTimeout:
                pass
            except httpcore.ConnectError:
                all_timed_out = False
            else:
                return await self._opened(stream)
        if all_timed_out:
            raise httpcore.ConnectTimeout("connect failed") from None
        raise httpcore.ConnectError("connect failed") from None

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: typing.Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise NotImplementedError("Alpaca is reached over TCP only")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


def make_transport(
    limits: httpx.Limits,
    *,
    resolver: ThreadResolver | None = None,
    is_closed: Callable[[], bool] = _never_closed,
) -> httpx.AsyncHTTPTransport:
    """The production transport: no retries, TLS verify on, env ignored, HTTP/1.1, and the
    closing backend (with `resolver`, if given, and `is_closed`) on the pool's private
    `_network_backend` (no public hook in httpx 0.28; pinned by the loopback test, re-check on
    upgrade)."""
    transport = httpx.AsyncHTTPTransport(
        limits=limits, retries=0, verify=True, trust_env=False, http2=False
    )
    transport._pool._network_backend = ClosingBackend(resolver, is_closed=is_closed)
    return transport


def _no_cookies() -> CookieJar:
    # Passed raw: wrapping it in httpx.Cookies would copy it into a jar without the policy.
    return CookieJar(policy=DefaultCookiePolicy(allowed_domains=[]))


Outcome = Literal["response", "failed", "cancelled", "not_sent"]


@dataclass
class _Minute:
    attempts: int = 0
    outstanding: int = 0
    not_sent: int = 0
    cancelled: int = 0
    by_template: dict[str, int] = field(default_factory=dict)
    headers: tuple[str | None, str | None, str | None] = (None, None, None)


class RequestRate:
    """Per-UTC-minute request tally for one client (spec 2026-12-19 7.1).

    `begin` runs before any I/O and books the attempt into its start minute; `end` books the
    outcome into that same minute. A minute is logged once it is past and none of its attempts
    is outstanding; `flush` logs the rest. Plain dict, no lock, no await: both methods are
    synchronous and never raise (a failing log line is swallowed)."""

    def __init__(self, api: str) -> None:
        self._api = api
        self._minutes: dict[int, _Minute] = {}

    def begin(self, template: str, now: datetime) -> int:
        minute = int(now.timestamp() // 60)
        entry = self._minutes.setdefault(minute, _Minute())
        entry.attempts += 1
        entry.outstanding += 1
        entry.by_template[template] = entry.by_template.get(template, 0) + 1
        self._log_due(minute)
        return minute

    def end(
        self,
        minute: int,
        template: str,
        outcome: Outcome,
        headers: httpx.Headers | None,
        now: datetime,
    ) -> None:
        entry = self._minutes.get(minute)
        if entry is not None:
            entry.outstanding -= 1
            if outcome == "not_sent":
                entry.not_sent += 1
                left = entry.by_template.get(template, 0) - 1
                if left > 0:
                    entry.by_template[template] = left
                else:
                    entry.by_template.pop(template, None)
            elif outcome == "cancelled":
                entry.cancelled += 1
            elif outcome == "response" and headers is not None:
                found = self._rate_headers(headers)
                if any(value is not None for value in found):  # a proxy 502 keeps the last
                    entry.headers = found
        self._log_due(int(now.timestamp() // 60))

    def flush(self) -> None:
        for minute in sorted(self._minutes):
            self._log(minute)

    @staticmethod
    def _rate_headers(headers: httpx.Headers) -> tuple[str | None, str | None, str | None]:
        found: list[str | None] = []
        for name in RATE_LIMIT_HEADERS:
            value = headers.get(name)
            found.append(value if value is not None and _RATE_VALUE_RE.fullmatch(value) else None)
        return (found[0], found[1], found[2])

    def _log_due(self, current: int) -> None:
        for minute in sorted(self._minutes):
            if minute < current and self._minutes[minute].outstanding <= 0:
                self._log(minute)

    def _log(self, minute: int) -> None:
        entry = self._minutes.pop(minute, None)
        if entry is None:
            return
        limit, remaining, reset = entry.headers
        with contextlib.suppress(Exception):  # counting must never break a request
            log.info(
                "alpaca.request_rate",
                api=self._api,
                minute=datetime.fromtimestamp(minute * 60, UTC).isoformat(),
                requests=entry.attempts - entry.not_sent,
                by_template=entry.by_template,
                cancelled=entry.cancelled,
                not_sent=entry.not_sent,
                outstanding=max(entry.outstanding, 0),
                limit=limit,
                remaining=remaining,
                reset=reset,
            )


class _AlpacaClient:
    """Send, log and sanitize path shared by the trading and the market-data client."""

    _secrets: tuple[str, str]
    _api: Literal["trading", "data"]

    def __init__(
        self,
        *,
        api: Literal["trading", "data"],
        key_id: str,
        secret_key: str,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._api = api
        self._clock = clock
        self._rate = RequestRate(api)
        self._secrets = (key_id, secret_key)
        self._closing = False  # set when `aclose` begins; read by the transports' backends
        self._headers = {"APCA-API-KEY-ID": key_id, "APCA-API-SECRET-KEY": secret_key}

    def _client(
        self,
        base_url: str,
        limits: httpx.Limits,
        transport: httpx.AsyncBaseTransport | None,
        timeout: httpx.Timeout,
        resolver: ThreadResolver | None,
    ) -> httpx.AsyncClient:
        """An `httpx.AsyncClient` with the fixed settings; `transport` (tests) replaces the
        production `make_transport(limits, resolver=resolver)`, whose backend refuses a
        connection that completes after this client's `aclose` began."""
        chosen = (
            make_transport(limits, resolver=resolver, is_closed=self._is_closing)
            if transport is None
            else transport
        )
        return httpx.AsyncClient(
            base_url=base_url,
            headers=self._headers,
            transport=chosen,
            timeout=timeout,
            trust_env=False,
            follow_redirects=False,
            cookies=_no_cookies(),
        )

    def _is_closing(self) -> bool:
        return self._closing

    def sanitize_message(self, text: object) -> str:
        """`sanitize` bound to this client's keys, for Alpaca's `message`."""
        return sanitize(text, self._secrets)

    def diag(self, value: object, pattern: re.Pattern[str]) -> str:
        """A response-derived value for a log field or an exception message: shown only if
        `str(value)` fully matches `pattern`, else `<withheld: N chars>`; the keys are then
        redacted (the key id alone would pass `REQUEST_ID_RE`)."""
        return _diag(value, pattern, self._secrets)

    async def _send(
        self,
        client: httpx.AsyncClient,
        method: str,
        template: str,
        path: str,
        *,
        order_id: str | None = None,
        params: Mapping[str, str] | None = None,
        json: Mapping[str, str] | None = None,
    ) -> HttpResult:
        fields: dict[str, Any] = {"api": self._api, "method": method, "path": template}
        if order_id is not None:
            fields["order_id"] = order_id
        minute = self._rate.begin(template, self._clock())  # before any I/O
        if client.is_closed:  # before any I/O: a late caller after teardown sends nothing
            self._rate.end(minute, template, "not_sent", None, self._clock())
            log.warning(
                "alpaca.http", **fields, error="ClientClosed", elapsed_ms=0, request_id=None
            )
            raise RequestNotSent(f"alpaca {method} {template} not sent: client closed")
        start = time.monotonic()
        try:
            response = await client.request(method, path, params=params, json=json)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as e:
            self._rate.end(minute, template, "not_sent", None, self._clock())
            cause = type(e).__name__
            log.warning(
                "alpaca.http", **fields, error=cause, elapsed_ms=_ms(start), request_id=None
            )
            raise RequestNotSent(f"alpaca {method} {template} not sent: {cause}") from None
        except asyncio.CancelledError:  # logged, then propagated (spec 2026-12-09 5.4)
            self._rate.end(minute, template, "cancelled", None, self._clock())
            log.warning(
                "alpaca.http", **fields, error="Cancelled", elapsed_ms=_ms(start), request_id=None
            )
            raise
        except Exception as e:
            self._rate.end(minute, template, "failed", None, self._clock())
            cause = type(e).__name__
            log.warning(
                "alpaca.http", **fields, error=cause, elapsed_ms=_ms(start), request_id=None
            )
            raise BrokerError(f"alpaca {method} {template} failed: {cause}") from None
        self._rate.end(minute, template, "response", response.headers, self._clock())
        result = self._result(response)
        fields.update(status=result.status, elapsed_ms=_ms(start), request_id=result.request_id)
        if 200 <= result.status < 300:
            log.info("alpaca.http", **fields)
        else:
            if isinstance(result.body, dict) and "message" in result.body:
                fields["message"] = self.sanitize_message(result.body["message"])
            log.warning("alpaca.http", **fields)
        return result

    def _result(self, response: httpx.Response) -> HttpResult:
        body: Any = None
        parsed = False
        if response.content:
            try:
                body = response.json()
                parsed = True
            # JSONDecodeError and UnicodeDecodeError are ValueErrors; absurdly nested JSON
            # raises RecursionError. Either way: not JSON, never an exception.
            except (ValueError, RecursionError):
                body = None
        raw_id = response.headers.get("X-Request-ID")
        return HttpResult(
            status=response.status_code,
            body=body,
            parsed=parsed,
            request_id=None if raw_id is None else self.diag(raw_id, REQUEST_ID_RE),
        )


class AlpacaHttp(_AlpacaClient):
    """The two trading-API clients.

    `transport` is for tests only; one transport serves both clients, so the write client
    then keeps alive whatever that transport keeps alive. Without it each client gets its
    own `make_transport` (read: keep-alive pool, write: no keep-alive) with its own
    `ThreadResolver` (read: 2 lookups in flight, write: 4). `getaddrinfo` is for tests only
    and goes to both resolvers."""

    def __init__(
        self,
        *,
        base_url: str,
        key_id: str,
        secret_key: str,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: httpx.Timeout = TIMEOUT,
        getaddrinfo: GetAddrInfo | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        super().__init__(api="trading", key_id=key_id, secret_key=secret_key, clock=clock)
        self._paper = base_url == PAPER_URL
        self._resolvers: list[ThreadResolver] = []

        def client(limits: httpx.Limits, dns_threads: int, role: str) -> httpx.AsyncClient:
            resolver: ThreadResolver | None = None
            if transport is None:
                resolver = ThreadResolver(
                    max_in_flight=dns_threads,
                    thread_name=f"alpaca-trading-dns-{role}",
                    getaddrinfo=getaddrinfo,
                )
                self._resolvers.append(resolver)
            return self._client(base_url, limits, transport, timeout, resolver)

        self._read = client(READ_LIMITS, READ_DNS_THREADS, "read")
        self._write = client(WRITE_LIMITS, WRITE_DNS_THREADS, "write")

    async def get(
        self,
        template: str,
        path: str,
        *,
        params: Mapping[str, str] | None = None,
        order_id: str | None = None,
    ) -> HttpResult:
        return await self._send(self._read, "GET", template, path, order_id=order_id, params=params)

    async def post(self, template: str, path: str, payload: Mapping[str, str]) -> HttpResult:
        return await self._send(self._write, "POST", template, path, json=payload)

    async def delete(self, template: str, path: str, *, order_id: str | None = None) -> HttpResult:
        return await self._send(self._write, "DELETE", template, path, order_id=order_id)

    async def aclose(self) -> None:
        """Close both clients (and with them every pooled connection), then both resolvers,
        even if a client close raises: a lookup afterwards raises `ConnectError` unstarted. A
        connection still connecting when this begins is refused once connected (M7)."""
        self._closing = True
        try:
            try:
                await self._read.aclose()
            finally:
                await self._write.aclose()
        finally:
            self._rate.flush()
            for resolver in self._resolvers:
                resolver.close()

    @property
    def closed(self) -> bool:
        return self._read.is_closed and self._write.is_closed

    @property
    def is_paper(self) -> bool:
        """True iff the trading base URL is exactly `PAPER_URL` (spec 2026-12-09 5.2): the
        broker's paper guard and `mode()` follow the URL, not a separate flag."""
        return self._paper


class AlpacaDataHttp(_AlpacaClient):
    """The market-data client: one keep-alive client (`DATA_LIMITS`), GET only, no retries.

    Same transport settings, error mapping and `alpaca.http` log line as `AlpacaHttp`
    (`api="data"`). Its DNS stays with anyio on the default executor (no resolver).
    `transport` is for tests only."""

    def __init__(
        self,
        *,
        key_id: str,
        secret_key: str,
        base_url: str = DATA_URL,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: httpx.Timeout = TIMEOUT,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        super().__init__(api="data", key_id=key_id, secret_key=secret_key, clock=clock)
        self._http = self._client(base_url, DATA_LIMITS, transport, timeout, None)

    async def get(
        self, template: str, path: str, *, params: Mapping[str, str] | None = None
    ) -> HttpResult:
        return await self._send(self._http, "GET", template, path, params=params)

    async def aclose(self) -> None:
        self._closing = True
        try:
            await self._http.aclose()
        finally:
            self._rate.flush()

    @property
    def closed(self) -> bool:
        return self._http.is_closed

    def log_deadline(self, template: str, deadline_s: float, elapsed_ms: int) -> None:
        """The `alpaca.http` line for a GET the caller's own deadline cut (spec 4.1 M1)."""
        log.warning(
            "alpaca.http",
            api=self._api,
            method="GET",
            path=template,
            error="DeadlineExceeded",
            deadline_s=deadline_s,
            elapsed_ms=elapsed_ms,
            request_id=None,
        )


def _ms(start: float) -> int:
    return int((time.monotonic() - start) * 1000)
