"""The trading-API transport `broker/alpaca_http.py` (WP 1.6a spec 3.1, 3.2).

`httpx.MockTransport` for the client settings, the error mapping and the log line; asyncio
servers on 127.0.0.1 (`loopback.py`) for what only the real httpx/httpcore stack shows.
"""

import asyncio
import gc
import importlib.metadata
import io
import socket
import ssl
import threading
import time
import typing
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import certifi
import httpcore
import httpx
import pytest
import structlog
from structlog.testing import capture_logs

from autotrader.broker import base
from autotrader.broker.alpaca_dns import ThreadResolver
from autotrader.broker.alpaca_http import (
    DATA_LIMITS,
    DATA_URL,
    MESSAGE_CAP,
    PAPER_URL,
    RATE_LIMIT_HEADERS,
    REQUEST_ID_RE,
    STATUS_RE,
    TIMEOUT,
    AlpacaDataHttp,
    AlpacaHttp,
    ClosingBackend,
    _ClosingStream,
    sanitize,
    wire_decimal,
)
from autotrader.broker.base import BrokerError, RequestNotSent, close_quietly
from autotrader.core.logging import configure_logging
from tests.unit.broker.loopback import HeldTls, KeepAliveHttp, SilentTls, free_port, self_signed

KEY, SECRET = "KEYID-not-a-real-key-7", "SECRET-not-a-real-secret-9"
Handler = (
    Callable[[httpx.Request], httpx.Response]
    | Callable[[httpx.Request], Coroutine[None, None, httpx.Response]]
)


def http(handler: Handler, **kw: Any) -> AlpacaHttp:
    return AlpacaHttp(
        base_url=PAPER_URL,
        key_id=KEY,
        secret_key=SECRET,
        transport=httpx.MockTransport(handler),
        **kw,
    )


async def test_clients_carry_the_specified_settings() -> None:
    h = http(lambda r: httpx.Response(200, json={}))
    for c in (h._read, h._write):  # private access in tests only
        assert c.timeout == httpx.Timeout(connect=3.0, write=5.0, read=5.0, pool=2.0)
        assert c.follow_redirects is False and c.trust_env is False
        assert c.headers["APCA-API-KEY-ID"] == KEY
    await h.aclose()


async def test_production_transports_ignore_env_and_never_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # review I2, M7: the settings MockTransport hides
    monkeypatch.setenv("SSL_CERT_FILE", "/nonexistent/ca.pem")  # trust_env would load it
    h = AlpacaHttp(base_url=PAPER_URL, key_id=KEY, secret_key=SECRET)
    for client, keepalive in ((h._read, 4), (h._write, 0)):
        pool = client._transport._pool  # type: ignore[attr-defined]
        # no proxy (spec 3.2 condition): a proxy pool subclasses AsyncConnectionPool, so the
        # type must be exact, and no env proxy is mounted (final review M3)
        assert type(pool) is httpcore.AsyncConnectionPool
        assert client._mounts == {}
        assert pool._retries == 0 and pool._http2 is False
        assert pool._max_keepalive_connections == keepalive
        assert pool._ssl_context is not None
        assert pool._ssl_context.verify_mode is ssl.CERT_REQUIRED
        assert pool._ssl_context.check_hostname is True
        assert isinstance(pool._network_backend, ClosingBackend)
    await h.aclose()


async def test_production_clients_resolve_on_their_own_threads() -> None:  # spec 4.1
    h = AlpacaHttp(base_url=PAPER_URL, key_id=KEY, secret_key=SECRET)
    for client, name, slots in (
        (h._read, "alpaca-trading-dns-read", 2),
        (h._write, "alpaca-trading-dns-write", 4),
    ):
        resolver = client._transport._pool._network_backend._resolver  # type: ignore[attr-defined]
        assert isinstance(resolver, ThreadResolver)
        assert resolver._thread_name == name and resolver._slots._value == slots
    assert (
        h._read._transport._pool._network_backend._resolver  # type: ignore[attr-defined]
        is not h._write._transport._pool._network_backend._resolver  # type: ignore[attr-defined]
    )
    await h.aclose()


# The versions whose sources the `RequestNotSent` argument was verified against (spec D22,
# docs/alpaca-notes.md "Why a connect failure proves 'not sent'"). Fable review 2 M3.
VERIFIED_TRANSPORT_VERSIONS = {
    "httpx": "0.28.1",
    "httpcore": "1.0.9",
    "anyio": "4.16.0",
    "h11": "0.16.0",
}


def test_the_transport_runs_on_the_versions_the_not_sent_proof_was_verified_on() -> None:
    installed = {p: importlib.metadata.version(p) for p in VERIFIED_TRANSPORT_VERSIONS}
    assert installed == VERIFIED_TRANSPORT_VERSIONS, (
        "httpx/httpcore/anyio/h11 changed: before updating VERIFIED_TRANSPORT_VERSIONS, "
        "re-verify the ConnectError/ConnectTimeout/PoolTimeout raise sites (httpcore's anyio "
        "backend, plus our own in alpaca_dns.py and ClosingBackend) and the other "
        "facts in docs/alpaca-notes.md ('Why a connect failure proves \"not sent\"'; "
        "WP 1.6a spec 3.2, decisions.md D22). If one no longer holds, RequestNotSent is unsafe."
    )


async def test_a_set_cookie_is_not_kept() -> None:
    h = http(lambda r: httpx.Response(200, json={}, headers={"set-cookie": "a=b; Path=/"}))
    await h.get("/account", "/account")
    await h.post("/orders", "/orders", {})  # the write client sees a Set-Cookie too
    assert len(h._read.cookies.jar) == 0 and len(h._write.cookies.jar) == 0
    await h.aclose()


@pytest.mark.parametrize("status", [429, 503])
async def test_no_retry_on_status(status: int) -> None:
    seen: list[httpx.Request] = []

    def handler(r: httpx.Request) -> httpx.Response:
        seen.append(r)
        return httpx.Response(status, json={"message": "x"})

    result = await http(handler).post("/orders", "/orders", {"symbol": "BTC/USD"})
    assert (result.status, len(seen)) == (status, 1)


@pytest.mark.parametrize(
    ("exc", "raised"),
    [
        (httpx.ConnectError, RequestNotSent),
        (httpx.ConnectTimeout, RequestNotSent),
        (httpx.PoolTimeout, RequestNotSent),
        (httpx.WriteError, BrokerError),
        (httpx.WriteTimeout, BrokerError),
        (httpx.ReadError, BrokerError),
        (httpx.ReadTimeout, BrokerError),
        (httpx.RemoteProtocolError, BrokerError),
    ],
)
async def test_transport_errors_map_by_whether_bytes_may_have_left(
    exc: type[httpx.TransportError], raised: type[BrokerError]
) -> None:
    seen: list[httpx.Request] = []

    def handler(r: httpx.Request) -> httpx.Response:
        seen.append(r)
        raise exc("boom", request=r)

    with pytest.raises(raised) as e:
        await http(handler).post("/orders", "/orders", {})
    assert type(e.value) is raised and len(seen) == 1  # exact class, no retry
    assert KEY not in str(e.value) and SECRET not in str(e.value)


async def test_a_rendered_exception_log_carries_no_cause_text_or_secret() -> None:  # Codex P2-1
    def handler(r: httpx.Request) -> httpx.Response:
        raise httpx.ReadError(f"MARKER-cause {SECRET}", request=r)

    buf = io.StringIO()
    configure_logging(stream=buf)  # production chain; tests/conftest.py restores the config
    try:
        await http(handler).post("/orders", "/orders", {})
    except BrokerError:
        structlog.get_logger("t").exception("risk.order_unknown")
    rendered = buf.getvalue()
    assert "ReadError" in rendered and "risk.order_unknown" in rendered
    assert "MARKER-cause" not in rendered and SECRET not in rendered and KEY not in rendered


async def test_alpaca_message_text_is_sanitised() -> None:  # Codex P2-1
    echoed = f"bad key {KEY} / {SECRET}\n" + "x" * 500
    h = http(lambda r: httpx.Response(403, json={"message": echoed}))
    with capture_logs() as logs:
        await h.post("/orders", "/orders", {})
    (line,) = [x for x in logs if x["event"] == "alpaca.http"]
    assert KEY not in line["message"] and SECRET not in line["message"]
    assert "[redacted]" in line["message"] and "\n" not in line["message"]
    assert len(line["message"]) <= 203


@pytest.mark.parametrize("body", [{}, ["a list"], "text"])
async def test_a_non_2xx_without_message_logs_no_message_field(body: Any) -> None:
    h = http(lambda r: httpx.Response(500, json=body))
    with capture_logs() as logs:
        await h.get("/account", "/account")
    (line,) = [x for x in logs if x["event"] == "alpaca.http"]
    assert line["status"] == 500 and "message" not in line


async def test_response_derived_diagnostics_are_filtered() -> None:  # Codex r2
    h = http(lambda r: httpx.Response(500, json={}, headers={"X-Request-ID": f"rid {SECRET}"}))
    with capture_logs() as logs:
        result = await h.get("/account", "/account")
    assert result.request_id == "<withheld: " + str(len(f"rid {SECRET}")) + " chars>"
    assert SECRET not in repr(logs)
    assert h.diag("held", STATUS_RE) == "held"
    assert h.diag(f"held{SECRET}", STATUS_RE).startswith("<withheld")
    assert h.diag(KEY, REQUEST_ID_RE) == "[redacted]"  # the pattern alone would let it through


@pytest.mark.parametrize("error", [OSError("reset"), RuntimeError("odd")])
async def test_any_other_exception_is_a_broker_error(error: Exception) -> None:  # review I7
    def handler(r: httpx.Request) -> httpx.Response:
        raise error

    with pytest.raises(BrokerError) as e:
        await http(handler).get("/account", "/account")
    assert type(e.value) is BrokerError


async def test_a_closed_client_is_request_not_sent() -> None:  # review I7
    seen: list[httpx.Request] = []

    def handler(r: httpx.Request) -> httpx.Response:
        seen.append(r)
        return httpx.Response(200, json={})

    h = http(handler)
    await h.aclose()
    assert h.closed
    with pytest.raises(RequestNotSent, match="client closed"):
        await h.post("/orders", "/orders", {})
    assert seen == []


async def test_cancelled_call_logs_one_alpaca_http_line() -> None:  # spec 2026-12-09 5.4
    started = asyncio.Event()

    async def handler(r: httpx.Request) -> httpx.Response:
        started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    h = http(handler)
    with capture_logs() as logs:
        task = asyncio.create_task(h.get("/orders/{id}", "/orders/o-1", order_id="o-1"))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    (line,) = [x for x in logs if x["event"] == "alpaca.http"]
    assert (line["error"], line["request_id"], line["log_level"]) == ("Cancelled", None, "warning")
    assert (line["method"], line["path"], line["order_id"]) == ("GET", "/orders/{id}", "o-1")
    assert isinstance(line["elapsed_ms"], int)
    await h.aclose()


class _FailingTls(httpcore.AsyncNetworkStream):
    """A TCP stream whose handshake fails and whose own close raises as well."""

    closes = 0

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        raise AssertionError("unused")

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        raise AssertionError("unused")

    async def aclose(self) -> None:
        self.closes += 1
        raise OSError("close failed")

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("handshake failed")


async def test_start_tls_keeps_the_original_exception_when_aclose_raises() -> None:
    inner = _FailingTls()
    with pytest.raises(httpcore.ConnectError, match="handshake failed"):
        await _ClosingStream(inner).start_tls(ssl.create_default_context())
    assert inner.closes == 1


async def test_close_quietly_returns_at_the_deadline_when_cancellation_cleanup_hangs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # Codex: `wait_for` would wait for the cancelled close's nested `finally`
    read_go, write_go = asyncio.Event(), asyncio.Event()
    write_entered = asyncio.Event()

    async def read_close() -> None:
        await read_go.wait()

    async def write_close() -> None:
        write_entered.set()
        await write_go.wait()
        raise RuntimeError("late write close failed")

    h = http(lambda r: httpx.Response(200, json={}))
    real_read, real_write = h._read.aclose, h._write.aclose
    monkeypatch.setattr(h._read, "aclose", read_close)
    monkeypatch.setattr(h._write, "aclose", write_close)
    loop_errors: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda _, ctx: loop_errors.append(ctx))

    with capture_logs() as logs:
        start = time.monotonic()
        await close_quietly(h.aclose, timeout_s=0.05, event="test.close_failed")
        elapsed = time.monotonic() - start
        assert elapsed < 0.25
        async with asyncio.timeout(1):  # the cancelled task hangs in `aclose`'s nested `finally`
            await write_entered.wait()
        assert len(base._abandoned_closes) == 1
        (line,) = [x for x in logs if x["event"] == "test.close_failed"]
        assert line["error"] == "TimeoutError"
        read_go.set()
        write_go.set()  # the abandoned task finishes and raises
        (task,) = base._abandoned_closes
        async with asyncio.timeout(5):
            while not task.done() or base._abandoned_closes:
                await asyncio.sleep(0)
    late = [x for x in logs if x["event"] == "test.close_failed"][1:]
    assert [x["error"] for x in late] == ["RuntimeError"]  # consumed and logged, not raised
    del task
    gc.collect()
    loop.set_exception_handler(None)
    assert loop_errors == []  # no "Task exception was never retrieved"
    await real_read()
    await real_write()


def test_sanitize_removes_format_characters_before_redacting() -> None:
    # A secret split by a zero-width space (category Cf) is still a secret once joined.
    split = SECRET[:5] + "\u200b" + SECRET[5:]
    text = sanitize(f"bad {split} end", (KEY, SECRET))
    assert text == "bad [redacted] end"


def test_sanitize_redacts_before_capping() -> None:
    # A secret straddling the cap: capping first would keep its first part.
    pad = "x" * (MESSAGE_CAP - 10)
    text = sanitize(pad + SECRET + "tail", (KEY, SECRET))
    assert SECRET[:10] not in text
    assert text == (pad + "[redacted]tail")[:MESSAGE_CAP] + "..."


def test_decimals_go_out_without_exponent() -> None:
    assert wire_decimal(Decimal("1E-7")) == "0.0000001"
    assert wire_decimal(Decimal("73667.30052")) == "73667.30052"


async def test_one_log_line_per_call_without_secrets() -> None:
    responses = iter(
        [
            httpx.Response(403, json={"message": "cost basis"}, headers={"X-Request-ID": "rid-1"}),
            httpx.Response(200, json={}, headers={"X-Request-ID": "rid-2"}),
        ]
    )
    h = http(lambda r: next(responses))
    with capture_logs() as logs:
        await h.post("/orders", "/orders", {})
        await h.get("/orders/{id}", "/orders/o-1", order_id="o-1")
    lines = [line for line in logs if line["event"] == "alpaca.http"]
    assert [
        (x["method"], x["path"], x.get("order_id"), x["status"], x["log_level"], x["request_id"])
        for x in lines
    ] == [
        ("POST", "/orders", None, 403, "warning", "rid-1"),
        ("GET", "/orders/{id}", "o-1", 200, "info", "rid-2"),  # 2xx reads log at info (M5)
    ]
    assert lines[0]["message"] == "cost basis"
    assert KEY not in repr(logs) and SECRET not in repr(logs)


async def test_a_handler_blocked_past_cancellation_records_nothing() -> None:
    # Proves only that AlpacaHttp neither shields nor detaches the request (spec wording);
    # the loopback test below carries the real claim (review M8).
    started, release = asyncio.Event(), asyncio.Event()
    completed: list[httpx.Request] = []

    async def handler(r: httpx.Request) -> httpx.Response:
        started.set()
        await release.wait()
        completed.append(r)
        return httpx.Response(200, json={})

    h = http(handler)
    task = asyncio.create_task(h.post("/orders", "/orders", {}))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    await asyncio.sleep(0)
    assert completed == []


@pytest.mark.parametrize("how", ["cancel", "wait_for"])
async def test_a_request_cancelled_in_tls_setup_writes_nothing_and_closes(how: str) -> None:
    async with SilentTls() as srv:
        h = AlpacaHttp(base_url=f"https://127.0.0.1:{srv.port}/v2", key_id=KEY, secret_key=SECRET)
        call = h.post("/orders", "/orders", {"symbol": "BTC/USD"})
        if how == "cancel":
            task = asyncio.create_task(call)
            async with asyncio.timeout(10):
                await srv.hello.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:  # the engine's path: wait_for times the caller out during the handshake
            task = asyncio.create_task(asyncio.wait_for(call, 3600))
            async with asyncio.timeout(10):
                await srv.hello.wait()
            task.cancel()  # stands in for the deadline firing; same cancellation inside wait_for
            with pytest.raises(asyncio.CancelledError):
                await task
        async with asyncio.timeout(10):
            await srv.closed.wait()  # EOF before aclose: the backend closed the socket (C1)
        await h.aclose()
    assert srv.record_types() == {0x16}  # TLS handshake records only, no application data
    assert b"POST" not in srv.received and SECRET.encode() not in srv.received


async def test_a_connect_timeout_and_a_refused_port_are_request_not_sent() -> None:
    async with SilentTls() as srv:
        h = AlpacaHttp(
            base_url=f"https://127.0.0.1:{srv.port}/v2",
            key_id=KEY,
            secret_key=SECRET,
            timeout=httpx.Timeout(5.0, connect=0.05),
        )
        with pytest.raises(RequestNotSent, match="ConnectTimeout"):
            await h.post("/orders", "/orders", {})
        await h.aclose()
    port = free_port()
    h = AlpacaHttp(base_url=f"http://127.0.0.1:{port}/v2", key_id=KEY, secret_key=SECRET)
    with pytest.raises(RequestNotSent, match="ConnectError"):
        await h.post("/orders", "/orders", {})
    await h.aclose()


async def test_writes_open_a_fresh_connection_reads_reuse_one() -> None:
    async with KeepAliveHttp() as srv:
        h = AlpacaHttp(base_url=f"http://127.0.0.1:{srv.port}/v2", key_id=KEY, secret_key=SECRET)
        await h.post("/orders", "/orders", {})
        await h.post("/orders", "/orders", {})
        assert srv.connections == 2
        await h.get("/account", "/account")
        await h.get("/account", "/account")
        assert srv.connections == 3
        oid = "00000000-0000-4000-8000-00000016a009"
        for _ in range(2):  # a cancel is a write too (spec 3.1, Fable review 2 M6)
            await h.delete("/orders/{id}", f"/orders/{oid}", order_id=oid)
        assert srv.connections == 5
        await h.aclose()
    assert h.closed


async def test_connect_phase_request_after_close_is_not_sent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:  # spec 2026-12-09 5.4 (M7)
    """A GET held in its TLS handshake when the clients close: once the handshake completes,
    nothing of the request reaches the server and the caller gets a broker error."""
    tls, ca = self_signed(tmp_path)
    monkeypatch.setattr(certifi, "where", lambda: str(ca))  # the clients trust only `ca`
    async with HeldTls(tls) as srv:
        h = AlpacaHttp(base_url=f"https://127.0.0.1:{srv.port}/v2", key_id=KEY, secret_key=SECRET)
        task = asyncio.create_task(h.get("/account", "/account"))
        async with asyncio.timeout(10):
            await srv.hello.wait()  # the client is in `start_tls`
        await h.aclose()
        srv.release.set()  # the handshake completes after the close
        with pytest.raises(RequestNotSent, match="ConnectError"):
            async with asyncio.timeout(10):
                await task
    assert srv.inner.heads == []  # no HTTP request bytes reached the server


@pytest.mark.parametrize("resolver", [False, True])
async def test_a_tcp_connect_finished_after_close_began_is_refused(resolver: bool) -> None:
    async with KeepAliveHttp() as srv:
        dns = ThreadResolver(max_in_flight=1, thread_name="t") if resolver else None
        backend = ClosingBackend(dns, is_closed=lambda: True)
        with pytest.raises(httpcore.ConnectError, match="client closed during connect"):
            await backend.connect_tcp("127.0.0.1", srv.port, timeout=5)
        if dns is not None:
            dns.close()
    assert srv.heads == []


# --- DNS on the trading clients' own threads (WP 1.6c-1 spec 4.1) ---------------------------

Info = tuple[Any, ...]


def _v4(addr: str, port: int) -> Info:
    return (socket.AF_INET, socket.SOCK_STREAM, 6, "", (addr, port))


def _v6(addr: str, port: int, scope: int = 0) -> Info:
    return (socket.AF_INET6, socket.SOCK_STREAM, 6, "", (addr, port, 0, scope))


class Lookups:
    """Fake `getaddrinfo`: records each call's thread; blocks while `hang(thread name)` is
    true, until `release`; raises `error` if set, else returns `answer`."""

    def __init__(
        self,
        answer: list[Info] | None = None,
        *,
        hang: Callable[[str], bool] = lambda name: False,
        error: BaseException | None = None,
    ) -> None:
        self.answer = answer if answer is not None else []
        self.hang = hang
        self.error = error
        self.threads: list[threading.Thread] = []
        self._released = threading.Event()

    def __call__(self, host: str, port: int, **kwargs: Any) -> list[Info]:
        thread = threading.current_thread()
        self.threads.append(thread)
        if self.hang(thread.name):
            self._released.wait(10)
        if self.error is not None:
            raise self.error
        return self.answer

    async def wait_for_calls(self, n: int) -> None:
        for _ in range(400):
            if len(self.threads) >= n:
                return
            await asyncio.sleep(0.005)
        raise AssertionError("lookup threads did not start")

    def release(self) -> None:
        self._released.set()
        for thread in self.threads:
            thread.join(5)
            assert not thread.is_alive()


@asynccontextmanager
async def released(lookups: Lookups) -> AsyncIterator[Lookups]:
    """Every hung lookup is released (and its thread joined) however the test ends."""
    try:
        yield lookups
    finally:
        lookups.release()
        await asyncio.sleep(0.01)  # let the threads' hand-backs run on the loop


class LoopLookupSpy:
    """Stands in for the running loop's `getaddrinfo` (the default-executor path)."""

    def __init__(self) -> None:
        self.calls: list[Any] = []

    async def __call__(self, *args: Any, **kwargs: Any) -> list[Info]:
        self.calls.append(args)
        raise OSError("loop.getaddrinfo must not be used")


def _spy_loop_lookups(monkeypatch: pytest.MonkeyPatch) -> LoopLookupSpy:
    spy = LoopLookupSpy()
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", spy)
    return spy


def trading(base_url: str, lookups: Lookups, **kw: Any) -> AlpacaHttp:
    return AlpacaHttp(base_url=base_url, key_id=KEY, secret_key=SECRET, getaddrinfo=lookups, **kw)


def _resolver_of(client: httpx.AsyncClient) -> ThreadResolver:
    backend = client._transport._pool._network_backend  # type: ignore[attr-defined]
    resolver: ThreadResolver = backend._resolver
    return resolver


async def test_a_hostname_lookup_runs_on_the_write_resolver_thread() -> None:
    async with KeepAliveHttp() as srv:
        lookups = Lookups([_v4("127.0.0.1", srv.port)])
        h = trading(f"http://localhost:{srv.port}/v2", lookups)
        result = await h.post("/orders", "/orders", {})
        await h.aclose()
    assert result.status == 200
    assert [t.name for t in lookups.threads] == ["alpaca-trading-dns-write"]
    assert lookups.threads[0].daemon is True


async def test_an_ip_literal_is_not_looked_up(monkeypatch: pytest.MonkeyPatch) -> None:
    spy = _spy_loop_lookups(monkeypatch)
    async with KeepAliveHttp() as srv:
        lookups = Lookups()
        h = trading(f"http://127.0.0.1:{srv.port}/v2", lookups)
        result = await h.post("/orders", "/orders", {})
        await h.aclose()
    assert result.status == 200
    assert lookups.threads == [] and spy.calls == []


async def test_scoped_addresses_are_skipped_without_a_second_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:  # Codex P2 round 2
    spy = _spy_loop_lookups(monkeypatch)
    async with KeepAliveHttp() as srv:
        # the scope only in sockaddr[3], as Linux reports it
        lookups = Lookups([_v6("fe80::1", srv.port, 1), _v4("127.0.0.1", srv.port)])
        h = trading(f"http://localhost:{srv.port}/v2", lookups)
        with capture_logs() as logs:
            result = await h.post("/orders", "/orders", {})
        await h.aclose()
    assert result.status == 200 and spy.calls == []
    skipped = [x for x in logs if x["event"] == "alpaca.dns_scoped_skipped"]
    assert skipped == [{"event": "alpaca.dns_scoped_skipped", "log_level": "info", "count": 1}]


@pytest.mark.parametrize("answer", ["only_scoped", "scoped_literal_host"])
async def test_nothing_but_scoped_addresses_is_connect_error(
    answer: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    spy = _spy_loop_lookups(monkeypatch)
    port = free_port()
    if answer == "only_scoped":
        lookups = Lookups([_v6("fe80::1", port, 1)])
        h = trading(f"http://localhost:{port}/v2", lookups)
    else:
        lookups = Lookups()
        h = trading(f"http://[fe80::1%25lo0]:{port}/v2", lookups)
    with pytest.raises(RequestNotSent, match="ConnectError"):
        await h.post("/orders", "/orders", {})
    await h.aclose()
    assert spy.calls == []
    assert len(lookups.threads) == (1 if answer == "only_scoped" else 0)


@pytest.mark.parametrize("failure", ["hang", "gaierror", "unicode"])
async def test_a_failed_lookup_is_request_not_sent(failure: str) -> None:
    errors: dict[str, BaseException | None] = {
        "hang": None,
        "gaierror": socket.gaierror(socket.EAI_NONAME, "nodename nor servname provided"),
        "unicode": UnicodeError("label too long"),
    }
    lookups = Lookups(hang=lambda name: failure == "hang", error=errors[failure])
    async with released(lookups):
        h = trading(
            f"http://localhost:{free_port()}/v2", lookups, timeout=httpx.Timeout(5.0, connect=0.2)
        )
        expected = "ConnectTimeout" if failure == "hang" else "ConnectError"
        with pytest.raises(RequestNotSent, match=expected):
            await h.post("/orders", "/orders", {})
        await h.aclose()


async def test_with_all_write_lookups_hung_a_further_write_is_request_not_sent_in_time() -> None:
    lookups = Lookups(hang=lambda name: True)
    async with released(lookups):
        h = trading(
            f"http://localhost:{free_port()}/v2", lookups, timeout=httpx.Timeout(5.0, connect=0.2)
        )
        hung = [asyncio.create_task(h.post("/orders", "/orders", {})) for _ in range(4)]
        await lookups.wait_for_calls(4)
        start = time.monotonic()
        with pytest.raises(RequestNotSent, match="ConnectTimeout"):
            await h.post("/orders", "/orders", {})
        # the pool timeout is 5 s: the 5th write gets a pool slot when the hung POSTs' 0.2 s
        # lookup timeouts free their connections, then times out (0.2 s) on the resolver
        # semaphore, whose 4 slots the hung threads still hold: about 2 * 0.2 s. The bound
        # only has to tell that path from the 5 s pool timeout, so it leaves room for a
        # loaded CI runner.
        assert time.monotonic() - start < 2.0
        for task in hung:
            with pytest.raises(RequestNotSent):
                await task
        assert len(lookups.threads) == 4  # the 5th started no thread (M12)
        await h.aclose()


async def test_failed_thread_starts_on_the_write_client_lose_no_slot() -> None:  # spec 6a
    failures = 0

    class BadThread(threading.Thread):
        def start(self) -> None:
            raise RuntimeError("can't start new thread")

    def failing(**kwargs: Any) -> threading.Thread:
        nonlocal failures
        failures += 1
        return BadThread(**kwargs)

    async with KeepAliveHttp() as srv:
        lookups = Lookups([_v4("127.0.0.1", srv.port)])
        h = trading(f"http://localhost:{srv.port}/v2", lookups)
        resolver = _resolver_of(h._write)
        resolver._thread_factory = failing
        for _ in range(4):
            with pytest.raises(RequestNotSent, match="ConnectError"):
                await h.post("/orders", "/orders", {})
        resolver._thread_factory = threading.Thread
        result = await h.post("/orders", "/orders", {})
        await h.aclose()
    assert failures == 4 and result.status == 200


async def test_hung_read_lookups_do_not_block_a_write() -> None:  # spec I2
    async with KeepAliveHttp() as srv:
        lookups = Lookups([_v4("127.0.0.1", srv.port)], hang=lambda name: name.endswith("-read"))
        async with released(lookups):
            h = trading(f"http://localhost:{srv.port}/v2", lookups)
            reads = [asyncio.create_task(h.get("/account", "/account")) for _ in range(2)]
            await lookups.wait_for_calls(2)
            result = await h.post("/orders", "/orders", {})
            for task in reads:
                task.cancel()
            for task in reads:
                with pytest.raises(asyncio.CancelledError):
                    await task
            await h.aclose()
    assert result.status == 200
    assert sorted(t.name for t in lookups.threads) == [
        "alpaca-trading-dns-read",
        "alpaca-trading-dns-read",
        "alpaca-trading-dns-write",
    ]


async def test_a_refused_first_address_falls_through_to_the_second() -> None:  # spec I1
    async with KeepAliveHttp() as srv:
        # nothing listens on [::1]:port (refused; on a host without IPv6 an OSError, also
        # ConnectError), the server is on 127.0.0.1
        lookups = Lookups([_v6("::1", srv.port), _v4("127.0.0.1", srv.port)])
        h = trading(f"http://localhost:{srv.port}/v2", lookups)
        result = await h.post("/orders", "/orders", {})
        await h.aclose()
    assert result.status == 200 and srv.connections == 1


class ScriptedInner(httpcore.AnyIOBackend):
    """httpcore's anyio backend with scripted failures per address; records each attempt."""

    def __init__(self, script: dict[str, str]) -> None:
        self.script = script
        self.attempts: list[tuple[str, float | None]] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: typing.Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.attempts.append((host, timeout))
        match self.script.get(host):
            case "blackhole":
                assert timeout is not None
                await asyncio.sleep(timeout)
                raise httpcore.ConnectTimeout("timed out")
            case "refuse":
                raise httpcore.ConnectError("refused")
        return await super().connect_tcp(host, port, timeout, local_address, socket_options)


def _scripted_backend(addresses: list[str], script: dict[str, str]) -> ClosingBackend:
    lookups = Lookups([_v4(a, 0) for a in addresses])
    backend = ClosingBackend(ThreadResolver(max_in_flight=1, thread_name="t", getaddrinfo=lookups))
    backend._inner = ScriptedInner(script)
    return backend


async def test_a_blackholed_first_address_gets_only_its_share() -> None:  # spec I1
    async with KeepAliveHttp() as srv:
        backend = _scripted_backend(["192.0.2.1", "127.0.0.1"], {"192.0.2.1": "blackhole"})
        start = time.monotonic()
        stream = await backend.connect_tcp("alpaca.test", srv.port, timeout=0.4)
        elapsed = time.monotonic() - start
        await stream.aclose()
    assert elapsed < 0.4 + 0.2
    inner = backend._inner
    assert isinstance(inner, ScriptedInner)
    assert [host for host, _ in inner.attempts] == ["192.0.2.1", "127.0.0.1"]
    assert inner.attempts[0][1] == pytest.approx(0.2, abs=0.05)


async def test_every_address_timing_out_is_connect_timeout() -> None:
    backend = _scripted_backend(
        ["192.0.2.1", "192.0.2.2"], {"192.0.2.1": "blackhole", "192.0.2.2": "blackhole"}
    )
    with pytest.raises(httpcore.ConnectTimeout):
        await backend.connect_tcp("alpaca.test", 443, timeout=0.2)


async def test_a_refused_and_a_timed_out_address_is_connect_error() -> None:
    backend = _scripted_backend(
        ["192.0.2.1", "192.0.2.2"], {"192.0.2.1": "refuse", "192.0.2.2": "blackhole"}
    )
    with pytest.raises(httpcore.ConnectError) as info:
        await backend.connect_tcp("alpaca.test", 443, timeout=0.2)
    assert not isinstance(info.value, httpcore.ConnectTimeout)


async def test_an_empty_address_list_is_connect_error() -> None:  # M5
    backend = _scripted_backend([], {})
    with pytest.raises(httpcore.ConnectError) as info:
        await backend.connect_tcp("alpaca.test", 443, timeout=1.0)
    assert not isinstance(info.value, httpcore.ConnectTimeout)


@pytest.mark.parametrize("close_fails", [False, True])
async def test_aclose_closes_both_resolvers(
    close_fails: bool, monkeypatch: pytest.MonkeyPatch
) -> None:  # Fable I3
    lookups = Lookups([_v4("127.0.0.1", 443)])
    h = trading(PAPER_URL, lookups)
    if close_fails:

        async def broken_close() -> None:
            raise RuntimeError("close failed")

        monkeypatch.setattr(h._read, "aclose", broken_close)
        with pytest.raises(RuntimeError, match="close failed"):
            await h.aclose()
    else:
        await h.aclose()
    # `_send` rejects a closed client before any I/O, so assert the wiring directly
    for client in (h._read, h._write):
        backend = client._transport._pool._network_backend  # type: ignore[attr-defined]
        assert backend._resolver.closed is True
        with pytest.raises(httpcore.ConnectError):
            await backend.connect_tcp("localhost", free_port(), timeout=1.0)
    assert lookups.threads == []


async def test_trading_log_lines_carry_api_trading() -> None:
    responses = iter([httpx.Response(200, json={}), httpx.Response(500, json={})])

    def handler(r: httpx.Request) -> httpx.Response:
        if r.url.path.endswith("/boom"):
            raise httpx.ReadError("boom", request=r)
        if r.url.path.endswith("/refused"):
            raise httpx.ConnectError("refused", request=r)
        return next(responses)

    h = http(handler)
    with capture_logs() as logs:
        await h.get("/account", "/account")
        await h.post("/orders", "/orders", {})
        with pytest.raises(RequestNotSent):
            await h.get("/refused", "/refused")
        with pytest.raises(BrokerError):
            await h.get("/boom", "/boom")
        await h.aclose()
        with pytest.raises(RequestNotSent):
            await h.post("/orders", "/orders", {})
    lines = [x for x in logs if x["event"] == "alpaca.http"]
    assert len(lines) == 5
    assert all(x["api"] == "trading" for x in lines)


def data_http(handler: Handler, **kw: Any) -> AlpacaDataHttp:
    return AlpacaDataHttp(
        key_id=KEY, secret_key=SECRET, transport=httpx.MockTransport(handler), **kw
    )


async def test_data_client_carries_the_specified_settings() -> None:
    h = AlpacaDataHttp(key_id=KEY, secret_key=SECRET)
    c = h._http  # private access in tests only
    assert str(c.base_url).rstrip("/") == DATA_URL
    assert c.timeout == TIMEOUT
    assert c.follow_redirects is False and c.trust_env is False
    assert c.headers["APCA-API-KEY-ID"] == KEY
    assert c._mounts == {}
    pool = c._transport._pool  # type: ignore[attr-defined]
    assert type(pool) is httpcore.AsyncConnectionPool
    assert pool._max_connections == DATA_LIMITS.max_connections == 2
    assert pool._max_keepalive_connections == DATA_LIMITS.max_keepalive_connections
    assert pool._retries == 0 and pool._http2 is False
    assert pool._ssl_context is not None
    assert pool._ssl_context.verify_mode is ssl.CERT_REQUIRED
    assert pool._ssl_context.check_hostname is True
    assert isinstance(pool._network_backend, ClosingBackend)
    assert pool._network_backend._resolver is None  # data DNS stays on anyio (spec 4.1)
    await h.aclose()


async def test_data_client_never_retries_and_maps_errors_like_trading() -> None:
    seen: list[httpx.Request] = []

    def handler(r: httpx.Request) -> httpx.Response:
        seen.append(r)
        if r.url.path.endswith("/refused"):
            raise httpx.ConnectError("refused secret text", request=r)
        if r.url.path.endswith("/boom"):
            raise RuntimeError(f"boom {SECRET}")
        return httpx.Response(429, json={"message": "slow down"})

    h = data_http(handler)
    result = await h.get("/bars", "/bars", params={"symbols": "BTC/USD"})
    assert result.status == 429 and len(seen) == 1
    with pytest.raises(RequestNotSent, match="ConnectError") as nr:
        await h.get("/refused", "/refused")
    assert nr.value.__cause__ is None
    with pytest.raises(BrokerError, match="RuntimeError") as be:
        await h.get("/boom", "/boom")
    assert be.value.__cause__ is None and SECRET not in str(be.value)
    await h.aclose()


async def test_data_log_lines_carry_api_data_and_no_secrets() -> None:
    responses = iter(
        [
            httpx.Response(200, json={}, headers={"X-Request-ID": "rid-1"}),
            httpx.Response(403, json={"message": f"bad {SECRET}"}, headers={"X-Request-ID": "r2"}),
        ]
    )
    h = data_http(lambda r: next(responses))
    with capture_logs() as logs:
        await h.get("/bars", "/bars")
        await h.get("/bars", "/bars")
    lines = [x for x in logs if x["event"] == "alpaca.http"]
    assert [(x["api"], x["method"], x["path"], x["status"], x["log_level"]) for x in lines] == [
        ("data", "GET", "/bars", 200, "info"),
        ("data", "GET", "/bars", 403, "warning"),
    ]
    assert lines[1]["message"] == "bad [redacted]"
    assert KEY not in repr(logs) and SECRET not in repr(logs)
    await h.aclose()


async def test_log_deadline_writes_one_warning_line() -> None:
    h = data_http(lambda r: httpx.Response(200, json={}))
    with capture_logs() as logs:
        h.log_deadline("/bars", 8.0, 8003)
    assert logs == [
        {
            "event": "alpaca.http",
            "log_level": "warning",
            "api": "data",
            "method": "GET",
            "path": "/bars",
            "error": "DeadlineExceeded",
            "deadline_s": 8.0,
            "elapsed_ms": 8003,
            "request_id": None,
        }
    ]
    await h.aclose()


async def test_a_closed_data_client_is_request_not_sent() -> None:
    seen: list[httpx.Request] = []

    def handler(r: httpx.Request) -> httpx.Response:
        seen.append(r)
        return httpx.Response(200, json={})

    h = data_http(handler)
    assert not h.closed
    await h.aclose()
    assert h.closed
    with pytest.raises(RequestNotSent, match="client closed"):
        await h.get("/bars", "/bars")
    assert seen == []


# --- request-rate counters (spec 2026-12-19 7.1) ---------------------------------------------

T0 = datetime(2026, 12, 19, 12, 0, 5, tzinfo=UTC)
RATE_HEADERS = {
    "X-RateLimit-Limit": "200",
    "X-RateLimit-Remaining": "197",
    "X-RateLimit-Reset": "99",
}


class Clock:
    def __init__(self, now: datetime = T0) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def at(self, seconds: float) -> None:
        self.now = T0 + timedelta(seconds=seconds)


def rate_lines(logs: list[Any]) -> list[Any]:
    return [x for x in logs if x["event"] == "alpaca.request_rate"]


def test_the_rate_limit_header_names_are_the_documented_ones() -> None:
    assert RATE_LIMIT_HEADERS == ("X-RateLimit-Limit", "X-RateLimit-Remaining", "X-RateLimit-Reset")


async def test_counts_per_minute_and_template_logged_at_boundary() -> None:
    clock = Clock()
    h = http(lambda r: httpx.Response(200, json={}, headers=RATE_HEADERS), clock=clock)
    with capture_logs() as logs:
        await h.get("/account", "/account")
        await h.get("/account", "/account")
        await h.get("/orders", "/orders")
        assert rate_lines(logs) == []
        clock.at(60)
        await h.get("/account", "/account")
    (line,) = rate_lines(logs)
    assert line["api"] == "trading" and line["minute"] == "2026-12-19T12:00:00+00:00"
    assert line["requests"] == 3 and line["by_template"] == {"/account": 2, "/orders": 1}
    assert line["cancelled"] == 0 and line["not_sent"] == 0 and line["outstanding"] == 0
    assert (line["limit"], line["remaining"], line["reset"]) == ("200", "197", "99")
    await h.aclose()


async def test_request_not_sent_is_not_counted() -> None:
    def refuse(r: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom")

    h = http(refuse, clock=Clock())
    with capture_logs() as logs:
        with pytest.raises(RequestNotSent):
            await h.get("/account", "/account")
        await h.aclose()
    (line,) = rate_lines(logs)
    assert line["requests"] == 0 and line["not_sent"] == 1 and line["by_template"] == {}
    assert line["limit"] is None


async def test_failed_after_send_is_counted() -> None:
    def fail(r: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow")

    h = http(fail, clock=Clock())
    with capture_logs() as logs:
        with pytest.raises(BrokerError):
            await h.get("/account", "/account")
        await h.aclose()
    (line,) = rate_lines(logs)
    assert (
        line["requests"] == 1 and line["not_sent"] == 0 and line["by_template"] == {"/account": 1}
    )


async def test_non_2xx_counted_with_headers() -> None:
    h = http(
        lambda r: httpx.Response(429, json={"message": "slow down"}, headers=RATE_HEADERS),
        clock=Clock(),
    )
    with capture_logs() as logs:
        await h.get("/account", "/account")
        await h.aclose()
    (line,) = rate_lines(logs)
    assert line["requests"] == 1
    assert (line["limit"], line["remaining"], line["reset"]) == ("200", "197", "99")


async def test_a_non_numeric_header_value_is_withheld() -> None:
    h = http(
        lambda r: httpx.Response(200, json={}, headers={"X-RateLimit-Remaining": "KEYID <x>"}),
        clock=Clock(),
    )
    with capture_logs() as logs:
        await h.get("/account", "/account")
        await h.aclose()
    (line,) = rate_lines(logs)
    assert line["remaining"] is None


async def test_no_log_for_minute_without_requests() -> None:
    h = http(lambda r: httpx.Response(200, json={}), clock=Clock())
    with capture_logs() as logs:
        await h.aclose()
    assert rate_lines(logs) == []


async def test_flush_on_aclose_logs_open_minute() -> None:
    h = http(lambda r: httpx.Response(200, json={}), clock=Clock())
    with capture_logs() as logs:
        await h.get("/account", "/account")
        assert rate_lines(logs) == []
        await h.aclose()
    (line,) = rate_lines(logs)
    assert line["requests"] == 1 and line["outstanding"] == 0


async def test_boundary_line_carries_previous_minutes_headers() -> None:
    clock = Clock()
    seen = iter(["190", "7"])

    def handler(r: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={}, headers={"X-RateLimit-Remaining": next(seen)})

    h = http(handler, clock=clock)
    with capture_logs() as logs:
        await h.get("/account", "/account")
        clock.at(60)
        await h.get("/account", "/account")
        (first,) = rate_lines(logs)
        assert first["remaining"] == "190"
        await h.aclose()
    assert [x["remaining"] for x in rate_lines(logs)] == ["190", "7"]


async def test_a_response_without_rate_headers_keeps_the_minutes_values() -> None:
    replies = iter([httpx.Response(200, json={}, headers=RATE_HEADERS), httpx.Response(502)])
    h = http(lambda r: next(replies), clock=Clock())
    with capture_logs() as logs:
        await h.get("/account", "/account")
        await h.get("/account", "/account")  # a proxy 502: no rate-limit header
        await h.aclose()
    (line,) = rate_lines(logs)
    assert line["requests"] == 2
    assert (line["limit"], line["remaining"], line["reset"]) == ("200", "197", "99")


async def test_cancelled_counted_and_reported() -> None:
    started = asyncio.Event()

    async def hang(r: httpx.Request) -> httpx.Response:
        started.set()
        await asyncio.sleep(60)
        return httpx.Response(200)

    h = http(hang, clock=Clock())
    with capture_logs() as logs:
        task = asyncio.create_task(h.get("/account", "/account"))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await h.aclose()
    (line,) = rate_lines(logs)
    assert line["requests"] == 1 and line["cancelled"] == 1


async def test_attempt_counted_in_its_start_minute() -> None:
    clock = Clock(datetime(2026, 12, 19, 12, 0, 59, tzinfo=UTC))

    def slow(r: httpx.Request) -> httpx.Response:
        clock.now = datetime(2026, 12, 19, 12, 1, 4, tzinfo=UTC)
        raise httpx.ReadTimeout("slow")

    h = http(slow, clock=clock)
    with capture_logs() as logs, pytest.raises(BrokerError):
        await h.get("/account", "/account")
    (line,) = rate_lines(logs)  # logged by the end, since 12:00 is past by then
    assert line["minute"] == "2026-12-19T12:00:00+00:00" and line["requests"] == 1
    await h.aclose()


async def test_out_of_order_completion_across_boundary() -> None:
    clock = Clock()
    release_a = asyncio.Event()
    a_in = asyncio.Event()

    async def handler(r: httpx.Request) -> httpx.Response:
        if r.url.path.endswith("/a"):
            a_in.set()
            await release_a.wait()
        return httpx.Response(200, json={}, headers=RATE_HEADERS)

    h = http(handler, clock=clock)
    with capture_logs() as logs:
        task_a = asyncio.create_task(h.get("/a", "/a"))
        await a_in.wait()
        clock.at(61)
        await h.get("/b", "/b")
        assert rate_lines(logs) == []  # minute m still has A outstanding
        release_a.set()
        await task_a
        (line,) = rate_lines(logs)
        assert line["minute"] == "2026-12-19T12:00:00+00:00" and line["by_template"] == {"/a": 1}
        await h.aclose()
    assert [x["by_template"] for x in rate_lines(logs)] == [{"/a": 1}, {"/b": 1}]


async def test_flush_reports_outstanding() -> None:
    started = asyncio.Event()

    async def hang(r: httpx.Request) -> httpx.Response:
        started.set()
        await asyncio.sleep(60)
        return httpx.Response(200)

    h = http(hang, clock=Clock())
    task = asyncio.create_task(h.get("/account", "/account"))
    await started.wait()
    with capture_logs() as logs:
        h._rate.flush()  # private access in tests only
    (line,) = rate_lines(logs)
    assert line["outstanding"] == 1 and line["requests"] == 1
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await h.aclose()


async def test_a_failing_log_never_breaks_the_request(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*a: Any, **k: Any) -> None:
        raise RuntimeError("log down")

    h = http(lambda r: httpx.Response(200, json={}), clock=Clock())
    await h.get("/account", "/account")
    monkeypatch.setattr("autotrader.broker.alpaca_http.log.info", boom)
    h._rate.flush()  # must not raise
    await h.aclose()
