"""`ThreadResolver`: bounded daemon-thread DNS lookups (WP 1.6c-1, spec §4.1)."""

import asyncio
import socket
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import httpcore
import pytest

from autotrader.broker import alpaca_dns
from autotrader.broker.alpaca_dns import ThreadResolver

Info = tuple[Any, ...]


def _v4(addr: str) -> Info:
    return (socket.AF_INET, socket.SOCK_STREAM, 6, "", (addr, 443))


def _v6(addr: str, scope: int = 0) -> Info:
    return (socket.AF_INET6, socket.SOCK_STREAM, 6, "", (addr, 443, 0, scope))


class Gate:
    """Fake getaddrinfo: records calling threads; blocks per call when `hang` is set."""

    def __init__(self, result: list[Info] | None = None, *, hang: bool = False) -> None:
        self.result = result if result is not None else [_v4("127.0.0.1")]
        self.hang = hang
        self.threads: list[threading.Thread] = []
        self.events: list[threading.Event] = []

    def __call__(self, host: str, port: int, **kwargs: Any) -> list[Info]:
        self.threads.append(threading.current_thread())
        event = threading.Event()
        self.events.append(event)
        if self.hang:
            event.wait(10)
        return self.result

    def release(self) -> None:
        self.hang = False
        for event in self.events:
            event.set()


@contextmanager
def _gate(gate: Gate) -> Iterator[Gate]:
    try:
        yield gate
    finally:
        gate.release()


def _resolver(
    getaddrinfo: Any, *, max_in_flight: int = 4, thread_factory: Any = threading.Thread
) -> ThreadResolver:
    return ThreadResolver(
        max_in_flight=max_in_flight,
        thread_name="alpaca-trading-dns-write",
        getaddrinfo=getaddrinfo,
        thread_factory=thread_factory,
    )


class SpyFactory:
    def __init__(self) -> None:
        self.created = 0

    def __call__(self, **kwargs: Any) -> threading.Thread:
        self.created += 1
        return threading.Thread(**kwargs)


async def _wait_for_calls(gate: Gate, n: int) -> None:
    for _ in range(400):
        if len(gate.threads) >= n:
            return
        await asyncio.sleep(0.005)
    raise AssertionError("lookup thread did not start")


async def test_resolve_returns_deduplicated_addresses_in_resolver_order() -> None:
    gate = Gate([_v4("127.0.0.1"), _v6("::1"), _v4("127.0.0.1")])
    assert await _resolver(gate).resolve("h", 443, 2.0) == ["127.0.0.1", "::1"]


async def test_lookup_runs_on_a_named_daemon_thread() -> None:
    gate = Gate()
    await _resolver(gate).resolve("h", 443, 2.0)
    assert gate.threads[0].name == "alpaca-trading-dns-write"
    assert gate.threads[0].daemon is True


async def test_a_hung_lookup_times_out_as_connect_timeout() -> None:
    with _gate(Gate(hang=True)) as gate:
        start = time.monotonic()
        with pytest.raises(httpcore.ConnectTimeout) as info:
            await _resolver(gate).resolve("h", 443, 0.1)
        assert time.monotonic() - start < 1
        assert info.value.__cause__ is None
        assert info.value.__suppress_context__ is True


async def test_none_timeout_is_capped(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(alpaca_dns, "LOOKUP_CAP_S", 0.1)
    with _gate(Gate(hang=True)) as gate, pytest.raises(httpcore.ConnectTimeout):
        await _resolver(gate).resolve("h", 443, None)


@pytest.mark.parametrize(
    "error",
    [
        socket.gaierror(8, "x"),
        UnicodeError("idna"),
        RuntimeError("odd"),
        OSError("y"),
        asyncio.CancelledError(),
        SystemExit(3),
        StopIteration(),
        httpcore.ConnectError("boom"),
    ],
)
async def test_every_lookup_exception_is_connect_error(error: BaseException) -> None:
    def failing(host: str, port: int, **kwargs: Any) -> list[Info]:
        raise error

    loop = asyncio.get_running_loop()
    seen: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: seen.append(context))
    try:
        start = time.monotonic()
        with pytest.raises(httpcore.ConnectError) as info:
            await _resolver(failing).resolve("h", 443, 2.0)
        assert time.monotonic() - start < 1
        await asyncio.sleep(0.05)
    finally:
        loop.set_exception_handler(previous)
    assert seen == []
    assert not isinstance(info.value, httpcore.ConnectTimeout)
    assert info.value.__suppress_context__ is True
    assert info.value.__cause__ is None
    message = str(info.value)
    assert message == "lookup failed"


@pytest.mark.parametrize("rows", [[()], [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ())], [None]])
async def test_a_malformed_lookup_row_is_connect_error(rows: list[Any]) -> None:
    with pytest.raises(httpcore.ConnectError) as info:
        await _resolver(Gate(rows)).resolve("h", 443, 2.0)
    assert str(info.value) == "lookup failed"
    assert info.value.__cause__ is None


async def test_a_base_exception_from_thread_start_keeps_the_slot() -> None:
    class InterruptedThread(threading.Thread):
        def start(self) -> None:
            raise KeyboardInterrupt  # may land after the OS thread launched

    threads: list[type[threading.Thread]] = [InterruptedThread, threading.Thread]

    def factory(**kwargs: Any) -> threading.Thread:
        return threads.pop(0)(**kwargs)

    resolver = _resolver(Gate(), max_in_flight=1, thread_factory=factory)
    with pytest.raises(KeyboardInterrupt):
        await resolver.resolve("h", 443, 2.0)
    # the slot stays taken: its thread may be running
    with pytest.raises(httpcore.ConnectTimeout):
        await resolver.resolve("h", 443, 0.05)


async def test_a_lookup_raising_timeout_error_is_connect_timeout() -> None:
    def timing_out(host: str, port: int, **kwargs: Any) -> list[Info]:
        raise TimeoutError("slow")  # socket.timeout is TimeoutError

    with pytest.raises(httpcore.ConnectTimeout) as info:
        await _resolver(timing_out).resolve("h", 443, 2.0)
    assert info.value.__cause__ is None
    assert info.value.__suppress_context__ is True


async def test_after_close_resolve_raises_without_starting_a_thread() -> None:
    spy = SpyFactory()
    resolver = _resolver(Gate(), thread_factory=spy)
    resolver.close()
    resolver.close()
    assert resolver.closed is True
    with pytest.raises(httpcore.ConnectError):
        await resolver.resolve("h", 443, 2.0)
    assert spy.created == 0


async def test_a_waiter_woken_after_close_starts_no_thread() -> None:
    spy = SpyFactory()
    with _gate(Gate(hang=True)) as gate:
        resolver = _resolver(gate, max_in_flight=1, thread_factory=spy)
        first = asyncio.ensure_future(resolver.resolve("h", 443, 5.0))
        await _wait_for_calls(gate, 1)
        second = asyncio.ensure_future(resolver.resolve("h", 443, 5.0))
        await asyncio.sleep(0.05)
        resolver.close()
        gate.release()
        await first
        with pytest.raises(httpcore.ConnectError):
            await second
    assert spy.created == 1


async def test_an_ipv6_scope_id_is_kept_and_kept_apart() -> None:
    gate = Gate([_v6("fe80::1", 1), _v6("fe80::1", 2), _v6("fe80::1%lo0", 1), _v6("::1", 0)])
    assert await _resolver(gate).resolve("h", 443, 2.0) == [
        "fe80::1%1",
        "fe80::1%2",
        "fe80::1%lo0",
        "::1",
    ]


async def test_a_timed_out_lookup_keeps_its_slot_until_its_thread_returns() -> None:
    spy = SpyFactory()
    with _gate(Gate(hang=True)) as gate:
        resolver = _resolver(gate, max_in_flight=1, thread_factory=spy)
        with pytest.raises(httpcore.ConnectTimeout):
            await resolver.resolve("h", 443, 0.1)
        with pytest.raises(httpcore.ConnectTimeout):
            await resolver.resolve("h", 443, 0.1)
        assert spy.created == 1
        gate.release()
        assert await resolver.resolve("h", 443, 2.0) == ["127.0.0.1"]


async def test_failed_thread_starts_lose_no_slot() -> None:
    failures = 0

    class BadThread(threading.Thread):
        def start(self) -> None:
            raise RuntimeError("can't start new thread")

    def factory(**kwargs: Any) -> threading.Thread:
        nonlocal failures
        if failures < 4:
            failures += 1
            return BadThread(**kwargs)
        return threading.Thread(**kwargs)

    resolver = _resolver(Gate(), max_in_flight=4, thread_factory=factory)
    for _ in range(4):
        with pytest.raises(httpcore.ConnectError):
            await resolver.resolve("h", 443, 2.0)
    assert await resolver.resolve("h", 443, 2.0) == ["127.0.0.1"]


async def test_cancel_propagates_and_the_late_result_is_dropped() -> None:
    with _gate(Gate(hang=True)) as gate:
        resolver = _resolver(gate, max_in_flight=1)
        task = asyncio.ensure_future(resolver.resolve("h", 443, 5.0))
        await _wait_for_calls(gate, 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        gate.release()
        assert await resolver.resolve("h", 443, 2.0) == ["127.0.0.1"]


def test_a_lookup_finishing_after_the_loop_closed_is_silent() -> None:
    escaped: list[Any] = []
    previous = threading.excepthook
    threading.excepthook = escaped.append
    try:
        with _gate(Gate(hang=True)) as gate:
            resolver = _resolver(gate)
            loop = asyncio.new_event_loop()
            try:
                with pytest.raises(httpcore.ConnectTimeout):
                    loop.run_until_complete(resolver.resolve("h", 443, 0.05))
            finally:
                loop.close()
            gate.release()
            gate.threads[0].join(5)
            assert not gate.threads[0].is_alive()
    finally:
        threading.excepthook = previous
    assert escaped == []


def test_a_hung_lookup_does_not_hold_process_exit() -> None:
    script = textwrap.dedent(
        """
        import asyncio, threading, httpcore
        from autotrader.broker.alpaca_dns import ThreadResolver

        async def main() -> None:
            r = ThreadResolver(
                max_in_flight=1,
                thread_name="t",
                getaddrinfo=lambda *a, **k: threading.Event().wait(),
            )
            try:
                await r.resolve("h", 443, 0.2)
            except httpcore.ConnectTimeout:
                print("done")

        asyncio.run(main())
        """
    )
    start = time.monotonic()
    proc = subprocess.run(  # noqa: S603 - fixed argv, own interpreter
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=15
    )
    assert proc.returncode == 0, proc.stderr
    assert "done" in proc.stdout
    assert time.monotonic() - start < 10
