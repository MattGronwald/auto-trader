"""Bounded daemon-thread DNS lookups for the trading HTTP transport.

Why: the default resolver runs ``getaddrinfo`` in the loop's shared executor, whose
threads are non-daemon and joined at interpreter exit, so one hung lookup can block
process exit and starve other executor users (spec §4.1 option (a), D24). Here every
lookup runs on its own named *daemon* thread, so a hung lookup never holds the process.

Slot ownership: at most ``max_in_flight`` lookups run at once. A slot is taken by
``resolve`` and, once the thread has started, owned by that thread; it is handed back
by ``_finish`` on the loop when the thread reports, even if the caller already timed
out or was cancelled. A timed-out lookup therefore keeps its slot until its thread
returns, which bounds the number of live threads. If the thread fails to start, the
caller still owns the slot and releases it.

Errors map to ``httpcore.ConnectError`` / ``httpcore.ConnectTimeout`` (both
``RequestNotSent``, so safe to retry) raised ``from None``. Messages carry no host, no
exception text: type names only.
"""

import asyncio
import contextlib
import socket
import threading
from collections.abc import Callable
from typing import Any

import httpcore

LOOKUP_CAP_S: float = 3.0

GetAddrInfo = Callable[..., list[tuple[Any, ...]]]

_Outcome = list[tuple[Any, ...]] | BaseException


class _ResolverClosed(httpcore.ConnectError):
    """Our own "resolver closed" error; the only ConnectError `resolve` lets through."""


def _address(sockaddr: tuple[Any, ...]) -> str:
    """The address string of a sockaddr, keeping an IPv6 scope id.

    Linux reports the scope only in ``sockaddr[3]`` (``('fe80::1', port, 0, 1)``); it is
    kept as ``host%scope`` so callers can recognise and skip scoped addresses.
    """
    host: str = sockaddr[0]
    if len(sockaddr) == 4 and sockaddr[3] and "%" not in host:
        return f"{host}%{sockaddr[3]}"
    return host


class ThreadResolver:
    def __init__(
        self,
        *,
        max_in_flight: int,
        thread_name: str,
        getaddrinfo: GetAddrInfo | None = None,
        thread_factory: Callable[..., threading.Thread] = threading.Thread,
    ) -> None:
        self._slots = asyncio.Semaphore(max_in_flight)
        self._thread_name = thread_name
        self._getaddrinfo: GetAddrInfo = (
            getaddrinfo if getaddrinfo is not None else socket.getaddrinfo
        )
        self._thread_factory = thread_factory
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        self._closed = True

    async def resolve(self, host: str, port: int, timeout: float | None) -> list[str]:
        if self._closed:
            raise _ResolverClosed("resolver closed") from None
        budget = LOOKUP_CAP_S if timeout is None else timeout
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[list[tuple[Any, ...]]] = loop.create_future()
        try:
            async with asyncio.timeout(budget):
                await self._slots.acquire()
                if self._closed:  # closed while waiting for a slot
                    self._slots.release()
                    raise _ResolverClosed("resolver closed") from None
                try:
                    thread = self._thread_factory(
                        target=self._lookup,
                        args=(loop, fut, host, port),
                        name=self._thread_name,
                        daemon=True,
                    )
                    thread.start()
                except Exception:
                    # A failed start leaves the slot with the caller. Not BaseException: a
                    # KeyboardInterrupt inside start() may land after the thread launched, and
                    # its `_finish` would release the slot a second time.
                    self._slots.release()
                    raise
                infos = await fut  # from here the thread owns the slot
                # inside the try: a malformed row is a lookup failure, never "maybe sent"
                addresses = list(dict.fromkeys(_address(info[4]) for info in infos))
        except TimeoutError:
            raise httpcore.ConnectTimeout("lookup timed out") from None
        except asyncio.CancelledError:
            raise
        except _ResolverClosed:
            raise
        except Exception:
            raise httpcore.ConnectError("lookup failed") from None
        return addresses

    def _lookup(
        self,
        loop: asyncio.AbstractEventLoop,
        fut: asyncio.Future[list[tuple[Any, ...]]],
        host: str,
        port: int,
    ) -> None:
        outcome: _Outcome
        try:
            outcome = self._getaddrinfo(host, port, type=socket.SOCK_STREAM)
        except BaseException as exc:
            outcome = exc
        with contextlib.suppress(RuntimeError):  # the loop is closed; nobody is waiting
            loop.call_soon_threadsafe(self._finish, fut, outcome)

    def _finish(self, fut: asyncio.Future[list[tuple[Any, ...]]], outcome: _Outcome) -> None:
        self._slots.release()
        if fut.done():
            return
        if isinstance(outcome, BaseException):
            if not isinstance(outcome, Exception) or isinstance(outcome, StopIteration):
                # CancelledError / SystemExit / StopIteration must not pose as a cancellation,
                # escape, or make set_exception raise
                outcome = RuntimeError(type(outcome).__name__)
            fut.set_exception(outcome)
        else:
            fut.set_result(outcome)
