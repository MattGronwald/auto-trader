"""WP 1.6c-1's purpose end to end: market-data trouble must not delay a trading write."""

import asyncio
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Any

from autotrader.broker.alpaca_data import AlpacaBarSource
from autotrader.broker.alpaca_http import AlpacaDataHttp, AlpacaHttp
from tests.unit.broker.loopback import KeepAliveHttp, SilentTls
from tests.unit.broker.test_alpaca_data import KEY, SECRET, T0, FakeStream


async def test_hung_market_data_and_a_full_default_executor_do_not_delay_a_trading_write() -> None:
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=2))  # pin the size (spec M10)
    block = threading.Event()
    fillers = [loop.run_in_executor(None, block.wait) for _ in range(2)]
    try:  # release the blocked workers even if setup below fails
        seen: list[str] = []

        def spy(host: str, port: Any, **kw: Any) -> list[Any]:
            # Records the resolving thread. ::1 is refused fast, then 127.0.0.1 answers, so the
            # connect falls through on every OS.
            seen.append(threading.current_thread().name)
            return [
                (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::1", port, 0, 0)),
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port)),
            ]

        async with SilentTls() as data_srv, KeepAliveHttp() as trade_srv:
            source = AlpacaBarSource(
                ["BTC/USD"],
                data=AlpacaDataHttp(
                    key_id=KEY,
                    secret_key=SECRET,
                    base_url=f"http://127.0.0.1:{data_srv.port}/v1beta3",
                ),
                stream=FakeStream(),
            )
            h = AlpacaHttp(
                base_url=f"http://localhost:{trade_srv.port}/v2",
                key_id=KEY,
                secret_key=SECRET,
                getaddrinfo=spy,
            )
            end = T0 + timedelta(hours=1)
            hung = [
                asyncio.create_task(source.history(["BTC/USD"], T0, end, deadline=60))
                for _ in range(3)  # one more than the data pool of 2
            ]
            try:
                async with asyncio.timeout(5):  # both pool connections are held
                    while data_srv.connections < 2:
                        await asyncio.sleep(0.01)
                t0 = loop.time()
                result = await h.post("/orders", "/orders", {})
                assert result.status == 200
                assert loop.time() - t0 < 3.0
                assert seen == ["alpaca-trading-dns-write"]
            finally:
                for t in hung:
                    t.cancel()
                await asyncio.gather(*hung, return_exceptions=True)
                await h.aclose()
                await source.stop()
    finally:
        block.set()
        await asyncio.gather(*fillers)
