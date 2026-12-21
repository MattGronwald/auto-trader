"""AlpacaBarSource: REST against `httpx.MockTransport` serving bodies shaped like the
2026-12-06 v1beta3 probe (spec 1.6c-1 section 3), the stream against a fake shaped like the
2026-10-11 msgpack payloads."""

import asyncio
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, MutableMapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import httpx
import pytest
from msgpack import Timestamp
from structlog.testing import capture_logs

from autotrader.broker import alpaca_data
from autotrader.broker.alpaca_data import (
    BARS_PATH,
    DATA_BACKOFF_S,
    LATEST_BARS_PATH,
    LATEST_DEADLINE_S,
    LATEST_QUOTES_PATH,
    MAX_PAGES,
    PAGE_LIMIT,
    AlpacaBarSource,
)
from autotrader.broker.alpaca_http import AlpacaDataHttp
from autotrader.broker.base import BrokerError
from autotrader.core.feed import BACKFILL_DEADLINE_S, HISTORY_DEADLINE_S, Latest
from autotrader.core.types import Bar, Quote
from tests.unit.broker.loopback import SilentTls

KEY, SECRET = "KEYID-not-a-real-key-7", "SECRET-not-a-real-secret-9"
FIXTURES = Path(__file__).parent / "fixtures" / "alpaca_data"
RID = "req-abc"
T0 = datetime(2026, 10, 11, 10, 0, tzinfo=UTC)


def raw_bar(minute: int, c: float = 100.0) -> dict[str, Any]:
    return {
        "t": (T0 + timedelta(minutes=minute)).isoformat().replace("+00:00", "Z"),
        "o": c,
        "h": c + 1,
        "l": c - 1,
        "c": c,
        "v": 0.5,
        "n": 2,
        "vw": c,
    }


class FakeStream:
    def __init__(self) -> None:
        self.bar_handler: Callable[[dict[str, Any]], Awaitable[None]] | None = None
        self.quote_handler: Callable[[dict[str, Any]], Awaitable[None]] | None = None
        self.subscribed: list[str] = []
        self._running = False
        self.stopped = False

    def subscribe_bars(
        self, handler: Callable[[dict[str, Any]], Awaitable[None]], *symbols: str
    ) -> None:
        self.bar_handler = handler
        self.subscribed += [f"bars:{s}" for s in symbols]

    def subscribe_quotes(
        self, handler: Callable[[dict[str, Any]], Awaitable[None]], *symbols: str
    ) -> None:
        self.quote_handler = handler
        self.subscribed += [f"quotes:{s}" for s in symbols]

    async def _run_forever(self) -> None:
        self._running = True
        assert self.bar_handler and self.quote_handler
        ts = Timestamp(seconds=int(T0.timestamp()) + 60, nanoseconds=0)  # msgpack, as on the wire
        await self.bar_handler(
            {"S": "BTC/USD", "t": ts, "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 3}
        )
        await self.quote_handler({"S": "BTC/USD", "t": ts, "bp": 99.0, "ap": 101.0})

    async def stop_ws(self) -> None:
        self.stopped = True
        self._running = False


Handler = (
    Callable[[httpx.Request], httpx.Response]
    | Callable[[httpx.Request], Coroutine[None, None, httpx.Response]]
)


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def reply(body: Any, status: int = 200) -> httpx.Response:
    """`bytes` go out raw (a non-JSON body), anything else as JSON."""
    headers = {"X-Request-ID": RID}
    if isinstance(body, bytes):
        return httpx.Response(status, content=body, headers=headers)
    return httpx.Response(status, json=body, headers=headers)


class Recorder:
    """Serves one body per path (a list is served page by page) and records every request."""

    def __init__(self, **bodies: Any) -> None:
        self.bodies = bodies
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        name = request.url.path.removeprefix("/v1beta3/crypto/us/").replace("/", "_")
        body = self.bodies[name]
        if isinstance(body, Pages):
            return reply(body.next())
        return reply(body)

    def params(self) -> list[dict[str, str]]:
        return [dict(r.url.params) for r in self.requests]


class Pages:
    def __init__(self, *pages: Any) -> None:
        self._pages = iter(pages)

    def next(self) -> Any:
        return next(self._pages)


class Make(Protocol):
    def __call__(
        self, handler: Handler | None = None, *, stream: "FakeStream | None" = None, **kw: Any
    ) -> AlpacaBarSource: ...


@pytest.fixture
async def make() -> AsyncIterator[Make]:
    """`source(handler, **kw)`: an `AlpacaBarSource` on a `MockTransport`; closed afterwards."""
    clients: list[AlpacaDataHttp] = []

    def source(
        handler: Handler | None = None, *, stream: FakeStream | None = None, **kw: Any
    ) -> AlpacaBarSource:
        data = AlpacaDataHttp(
            key_id=KEY,
            secret_key=SECRET,
            transport=httpx.MockTransport(handler or Recorder()),
        )
        clients.append(data)
        return AlpacaBarSource(["BTC/USD"], data=data, stream=stream or FakeStream(), **kw)

    yield source
    for c in clients:
        await c.aclose()


P0 = datetime(2026, 12, 6, 19, 0, tzinfo=UTC)
P1 = datetime(2026, 12, 6, 20, 0, tzinfo=UTC)
BOTH = ["BTC/USD", "SOL/USD"]


async def test_fixture_shapes_map_to_bars_and_quotes(make: Make) -> None:
    rec = Recorder(
        bars=fixture("bars_page.json"),
        latest_bars=fixture("latest_bars.json"),
        latest_quotes=fixture("latest_quotes.json"),
    )
    src = make(rec)

    bars = await src.history(BOTH, P0, P1)
    latest = await src.latest("BTC/USD")

    t18 = datetime(2026, 12, 6, 19, 18, tzinfo=UTC)
    assert bars == [
        Bar(symbol="BTC/USD", timeframe="1m", ts=t18, open=89123.4, high=89150,
            low=89100.25, close=89140.5, volume=0.01234),
        Bar(symbol="SOL/USD", timeframe="1m", ts=t18, open=141.25, high=141.5,
            low=141.1, close=141.4, volume=12.5),
        Bar(symbol="BTC/USD", timeframe="1m", ts=t18 + timedelta(minutes=1), open=89140.5,
            high=89160.75, low=89130, close=89155, volume=0),
    ]  # fmt: skip
    assert latest == Latest(
        bar=Bar(symbol="BTC/USD", timeframe="1m", ts=datetime(2026, 12, 6, 19, 23, tzinfo=UTC),
                open=89200, high=89210.5, low=89190.25, close=89205.75, volume=0.0021),
        quote=Quote(symbol="BTC/USD",
                    ts=datetime(2026, 12, 6, 19, 23, 20, 568620, tzinfo=UTC),  # ns truncated
                    bid=89201.5, ask=89215.25),
    )  # fmt: skip


async def test_history_sends_the_specified_request(make: Make) -> None:
    rec = Recorder(bars={"bars": {}, "next_page_token": None})

    await make(rec).history(BOTH, P0, P1)

    assert [r.method for r in rec.requests] == ["GET"]
    assert rec.requests[0].url.path == "/v1beta3/crypto/us/bars"
    assert rec.params() == [
        {
            "symbols": "BTC/USD,SOL/USD",
            "timeframe": "1Min",
            "start": "2026-12-06T19:00:00Z",
            "end": "2026-12-06T20:00:00Z",
            "limit": "10000",
        }
    ]


async def test_latest_sends_the_specified_requests(make: Make) -> None:
    rec = Recorder(latest_bars={"bars": {}}, latest_quotes={"quotes": {}})

    await make(rec).latest("BTC/USD")

    assert [r.url.path for r in rec.requests] == [
        "/v1beta3/crypto/us/latest/bars",
        "/v1beta3/crypto/us/latest/quotes",
    ]
    assert rec.params() == [{"symbols": "BTC/USD"}, {"symbols": "BTC/USD"}]


async def test_history_filters_to_the_window_and_sorts(make: Make) -> None:
    body = {
        "bars": {
            "SOL/USD": [raw_bar(1), raw_bar(0)],
            "BTC/USD": [raw_bar(5), raw_bar(1, 101), raw_bar(-1), raw_bar(0)],
        },
        "next_page_token": None,
    }

    bars = await make(Recorder(bars=body)).history(BOTH, T0, T0 + timedelta(minutes=5))

    assert [(b.ts, b.symbol) for b in bars] == [
        (T0, "BTC/USD"),
        (T0, "SOL/USD"),
        (T0 + timedelta(minutes=1), "BTC/USD"),
        (T0 + timedelta(minutes=1), "SOL/USD"),
    ]  # T0 - 1m (before start) and T0 + 5m (end) excluded


async def test_an_empty_window_is_an_empty_list(make: Make) -> None:
    rec = Recorder(bars={"bars": {}, "next_page_token": None})

    assert await make(rec).history(BOTH, P0, P1) == []


async def test_history_follows_page_tokens_in_order(make: Make) -> None:
    rec = Recorder(
        bars=Pages(
            {"bars": {"BTC/USD": [raw_bar(0)]}, "next_page_token": "tok-1"},
            {
                "bars": {"BTC/USD": [raw_bar(1)], "SOL/USD": [raw_bar(1)]},
                "next_page_token": "tok-2",
            },
            {"bars": {"SOL/USD": [raw_bar(2)]}, "next_page_token": None},
        )
    )

    bars = await make(rec, page_limit=2).history(BOTH, T0, T0 + timedelta(hours=1))

    assert [p.get("page_token") for p in rec.params()] == [None, "tok-1", "tok-2"]
    assert {p["limit"] for p in rec.params()} == {"2"}
    assert [(b.ts.minute, b.symbol) for b in bars] == [
        (0, "BTC/USD"),
        (1, "BTC/USD"),
        (1, "SOL/USD"),
        (2, "SOL/USD"),
    ]


async def test_a_token_left_after_ten_pages_fails_without_bars(make: Make) -> None:
    page = {"bars": {"BTC/USD": [raw_bar(0)]}, "next_page_token": "more"}
    rec = Recorder(bars=Pages(*[page] * (MAX_PAGES + 1)))

    with pytest.raises(BrokerError) as exc:
        await make(rec).history(BOTH, T0, T0 + timedelta(hours=1))

    assert len(rec.requests) == MAX_PAGES == 10
    assert str(exc.value) == (
        f"alpaca data bars: a page token remains after 10 pages (request {RID})"
    )
    assert_clean(exc.value, page)


def _bars(rows: Any) -> dict[str, Any]:
    return {"bars": {"BTC/USD": rows}, "next_page_token": None}


def _bar_with(**fields: Any) -> dict[str, Any]:
    return _bars([{**raw_bar(0), **fields}])


def _without(row: dict[str, Any], key: str) -> dict[str, Any]:
    return {k: v for k, v in row.items() if k != key}


ENVELOPE_KEYS = {"bars", "quotes", "next_page_token"}


def _leaves(value: Any) -> list[str]:
    """Every distinctive response value (strings and numbers of 3+ characters) in a body;
    keys too (symbols), except the envelope names the message may legitimately share."""
    if isinstance(value, dict):
        return [
            x
            for k, v in value.items()
            for x in [*([] if k in ENVELOPE_KEYS else _leaves(k)), *_leaves(v)]
        ]
    if isinstance(value, list):
        return [x for v in value for x in _leaves(v)]
    if isinstance(value, bytes):
        value = value.decode()
    text = str(value)
    return [text] if len(text) >= 3 and value is not None and not isinstance(value, bool) else []


def assert_clean(exc: BrokerError, body: Any) -> None:
    message = str(exc)
    assert KEY not in message and SECRET not in message
    for leaf in _leaves(body):
        assert leaf not in message, leaf
    assert exc.__cause__ is None and exc.__suppress_context__


def malformed_reasons(logs: list[MutableMapping[str, Any]]) -> list[str]:
    return [x["reason"] for x in logs if x["event"] == "alpaca.data_malformed"]


MALFORMED_BARS = [
    pytest.param([], "not_object", id="list"),
    pytest.param(None, "not_object", id="null"),
    pytest.param("text", "not_object", id="string"),
    pytest.param(b"<html>gateway</html>", "not_object", id="not-json"),
    pytest.param({"bars": []}, "bad_envelope", id="bars-list"),
    pytest.param({"next_page_token": None}, "bad_envelope", id="bars-missing"),
    pytest.param({"bars": {}, "next_page_token": 5}, "bad_token", id="token-int"),
    pytest.param({"bars": {}}, "bad_token", id="token-missing"),
    pytest.param({"bars": {}, "next_page_token": ""}, "bad_token", id="token-empty"),
    pytest.param(
        {"bars": {"ETH/USD": []}, "next_page_token": None},
        "unrequested_symbol",
        id="unrequested",
    ),
    pytest.param(_bars(None), "null_symbol", id="symbol-null"),
    pytest.param(_bars(5), "bad_container", id="container-int"),
    pytest.param(_bars({}), "bad_container", id="container-dict"),
    pytest.param(_bars("x"), "bad_container", id="container-str"),
    pytest.param(_bars([5]), "not_object", id="row-int"),
    pytest.param(_bars([{"t": "2026-12-06T19:18:00Z"}]), "missing_key", id="row-only-t"),
    pytest.param(_bars([_without(raw_bar(0), "v")]), "missing_key", id="row-no-v"),
    pytest.param(_bar_with(o=True), "bad_number", id="o-bool"),
    pytest.param(_bar_with(o="1.0"), "bad_number", id="o-string"),
    pytest.param(_bar_with(h=None), "bad_number", id="h-null"),
    pytest.param(_bar_with(t="2026-12-06T19:18:00"), "bad_timestamp", id="t-naive"),
    pytest.param(_bar_with(t=5), "bad_timestamp", id="t-int"),
    pytest.param(_bar_with(t="yesterday-ish"), "bad_timestamp", id="t-garbage"),
    pytest.param(_bar_with(t="2026-W49-1T00:00:00Z"), "bad_timestamp", id="t-week-date"),
    pytest.param(_bar_with(t="20261206T191800Z"), "bad_timestamp", id="t-basic-format"),
    pytest.param(_bar_with(t="2026-12-06 19:18:00Z"), "bad_timestamp", id="t-space"),
    pytest.param(_bar_with(t="2026-12-06"), "bad_timestamp", id="t-date-only"),
    pytest.param(_bar_with(t="2026-13-06T19:18:00Z"), "bad_timestamp", id="t-month-13"),
    pytest.param(_bar_with(t="2026-12-06T19:18:00+00:60"), "bad_timestamp", id="t-offset-min-60"),
    pytest.param(_bar_with(t="2026-12-06T19:18:00+24:00"), "bad_timestamp", id="t-offset-hour-24"),
    pytest.param(_bar_with(t="٢٠٢٦-12-06T19:18:00Z"), "bad_timestamp", id="t-non-ascii-digits"),
    pytest.param(_bar_with(v=10**400), "invalid_row", id="v-overflows-float"),
]


@pytest.mark.parametrize(("body", "reason"), MALFORMED_BARS)
async def test_malformed_bars_are_broker_errors(make: Make, body: Any, reason: str) -> None:
    src = make(Recorder(bars=body))

    with capture_logs() as logs, pytest.raises(BrokerError) as exc:
        await src.history(BOTH, T0, T0 + timedelta(hours=1))

    assert str(exc.value) == f"alpaca data bars: malformed response (request {RID})"
    assert_clean(exc.value, body)
    assert malformed_reasons(logs) == [reason]


GOOD_BAR = {"bars": {"BTC/USD": raw_bar(0)}}
GOOD_QUOTE = {"quotes": {"BTC/USD": {"t": "2026-10-11T10:04:30.5Z", "bp": 99.9, "ap": 100.1}}}


def _quote_with(**fields: Any) -> dict[str, Any]:
    return {"quotes": {"BTC/USD": {**GOOD_QUOTE["quotes"]["BTC/USD"], **fields}}}


MALFORMED_LATEST = [
    # (latest bars body, latest quotes body, call, reason)
    pytest.param(GOOD_BAR, [], "latest_quotes", "not_object", id="q-list"),
    pytest.param(GOOD_BAR, {"quotes": []}, "latest_quotes", "bad_envelope", id="q-env-list"),
    pytest.param(GOOD_BAR, {"bars": {}}, "latest_quotes", "bad_envelope", id="q-env-missing"),
    pytest.param(
        GOOD_BAR,
        {"quotes": {"ETH/USD": GOOD_QUOTE["quotes"]["BTC/USD"]}},
        "latest_quotes",
        "unrequested_symbol",
        id="q-unrequested",
    ),
    pytest.param(
        GOOD_BAR, {"quotes": {"BTC/USD": None}}, "latest_quotes", "null_symbol", id="q-null"
    ),
    pytest.param(
        GOOD_BAR, {"quotes": {"BTC/USD": []}}, "latest_quotes", "bad_container", id="q-list-row"
    ),
    pytest.param(
        GOOD_BAR, {"quotes": {"BTC/USD": 5}}, "latest_quotes", "bad_container", id="q-int-row"
    ),
    pytest.param(
        GOOD_BAR,
        {"quotes": {"BTC/USD": _without(GOOD_QUOTE["quotes"]["BTC/USD"], "bp")}},
        "latest_quotes",
        "missing_key",
        id="q-no-bp",
    ),
    pytest.param(GOOD_BAR, _quote_with(bp=True), "latest_quotes", "bad_number", id="q-bp-bool"),
    pytest.param(GOOD_BAR, _quote_with(ap="100.1"), "latest_quotes", "bad_number", id="q-ap-str"),
    pytest.param(
        GOOD_BAR,
        _quote_with(t="2026-10-11T10:04:30.5"),
        "latest_quotes",
        "bad_timestamp",
        id="q-t-naive",
    ),
    pytest.param(GOOD_BAR, _quote_with(t=5), "latest_quotes", "bad_timestamp", id="q-t-int"),
    pytest.param(
        GOOD_BAR, _quote_with(bp=10**400), "latest_quotes", "invalid_row", id="q-bp-overflow"
    ),
    pytest.param("text", GOOD_QUOTE, "latest_bars", "not_object", id="b-string"),
    pytest.param({"bars": []}, GOOD_QUOTE, "latest_bars", "bad_envelope", id="b-env-list"),
    pytest.param(
        {"bars": {"BTC/USD": [raw_bar(0)]}},
        GOOD_QUOTE,
        "latest_bars",
        "bad_container",
        id="b-list-row",
    ),
    pytest.param(
        {"bars": {"BTC/USD": None}}, GOOD_QUOTE, "latest_bars", "null_symbol", id="b-null"
    ),
    pytest.param(
        {"bars": {"BTC/USD": {**raw_bar(0), "o": "100"}}},
        GOOD_QUOTE,
        "latest_bars",
        "bad_number",
        id="b-o-str",
    ),
]


@pytest.mark.parametrize(("bars", "quotes", "call", "reason"), MALFORMED_LATEST)
async def test_malformed_quotes_are_broker_errors(
    make: Make, bars: Any, quotes: Any, call: str, reason: str
) -> None:
    src = make(Recorder(latest_bars=bars, latest_quotes=quotes))

    with capture_logs() as logs, pytest.raises(BrokerError) as exc:
        await src.latest("BTC/USD")

    assert str(exc.value) == f"alpaca data {call}: malformed response (request {RID})"
    assert_clean(exc.value, quotes if call == "latest_quotes" else bars)
    assert malformed_reasons(logs) == [reason]


async def test_malformed_values_are_logged_only_through_diag(make: Make) -> None:
    body: dict[str, Any] = {"bars": {f"ETH/USD {SECRET} <script>": []}, "next_page_token": None}

    with capture_logs() as logs, pytest.raises(BrokerError):
        await make(Recorder(bars=body)).history(BOTH, T0, T0 + timedelta(hours=1))

    (line,) = [x for x in logs if x["event"] == "alpaca.data_malformed"]
    assert line["call"] == "bars" and line["request_id"] == RID
    assert line["reason"] == "unrequested_symbol" and line["field"] is None
    assert line["value"].startswith("<withheld:")
    assert SECRET not in str(logs)


async def test_a_non_2xx_is_a_broker_error_with_status_and_request_id(make: Make) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return reply({"message": f"bad gateway {SECRET}"}, status=503)

    src = make(handler)
    with pytest.raises(BrokerError) as hist:
        await src.history(BOTH, P0, P1)
    with pytest.raises(BrokerError) as last:
        await src.latest("BTC/USD")

    assert str(hist.value) == f"alpaca data bars failed: HTTP 503 (request {RID})"
    assert str(last.value) == f"alpaca data latest_bars failed: HTTP 503 (request {RID})"
    assert SECRET not in str(hist.value) + str(last.value)


async def test_a_non_2xx_on_latest_quotes_is_a_broker_error(make: Make) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/latest/bars"):
            return reply(GOOD_BAR)
        return reply({"message": f"unavailable {SECRET}"}, status=503)

    with pytest.raises(BrokerError) as exc:
        await make(handler).latest("BTC/USD")

    assert str(exc.value) == f"alpaca data latest_quotes failed: HTTP 503 (request {RID})"
    assert exc.value.__cause__ is None and SECRET not in str(exc.value)


async def test_unknown_symbol_gives_no_quote(make: Make) -> None:
    src = make(Recorder(latest_bars={"bars": {}}, latest_quotes={"quotes": {}}))

    assert await src.latest("BTC/USD") == Latest(bar=None, quote=None)


class FailingStopStream:
    async def stop_ws(self) -> None:
        raise RuntimeError("stream stop failed")


async def test_stop_closes_the_data_client_even_when_the_stream_stop_raises() -> None:
    data = AlpacaDataHttp(key_id=KEY, secret_key=SECRET, transport=httpx.MockTransport(Recorder()))
    src = AlpacaBarSource(["BTC/USD"], data=data, stream=FailingStopStream())  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="stream stop failed"):
        await src.stop()

    assert data.closed


async def test_stop_stops_the_stream_then_closes_the_data_client(make: Make) -> None:
    stream = FakeStream()
    src = make(stream=stream)

    await src.stop()

    assert stream.stopped and src._data.closed  # private access in tests only


async def test_stream_converts_msgpack_payloads_and_tracks_connection(make: Make) -> None:
    stream = FakeStream()
    src = make(stream=stream)
    bars: list[Bar] = []
    quotes: list[Quote] = []

    async def on_bar(b: Bar) -> None:
        bars.append(b)

    async def on_quote(q: Quote) -> None:
        quotes.append(q)

    assert not src.connected()
    await src.stream(on_bar, on_quote)

    assert stream.subscribed == ["bars:BTC/USD", "quotes:BTC/USD"]
    assert bars[0].ts == T0 + timedelta(minutes=1)
    assert (bars[0].close, bars[0].timeframe) == (1.5, "1m")
    assert (quotes[0].bid, quotes[0].ask) == (99.0, 101.0)
    assert src.connected()
    await src.stop()
    assert stream.stopped and not src.connected()


async def test_failing_callback_does_not_kill_the_stream(make: Make) -> None:
    src = make()
    quotes: list[Quote] = []

    async def broken(_: Bar) -> None:
        raise RuntimeError("db down")

    async def on_quote(q: Quote) -> None:
        quotes.append(q)

    await src.stream(broken, on_quote)

    assert len(quotes) == 1  # the quote after the failing bar was still delivered


async def test_failing_quote_callback_is_contained(make: Make) -> None:
    src = make()
    bars: list[Bar] = []

    async def on_bar(b: Bar) -> None:
        bars.append(b)

    async def broken(_: Quote) -> None:
        raise RuntimeError("boom")

    await src.stream(on_bar, broken)

    assert len(bars) == 1


def test_unknown_timestamp_type_is_rejected() -> None:
    from autotrader.broker.alpaca_data import _ts

    with pytest.raises(ValueError, match="timestamp"):
        _ts(12345)


# --- deadlines and back-off (spec 1.6c-1 4.2) ------------------------------------------

EMPTY_PAGE: dict[str, Any] = {"bars": {}, "next_page_token": None}


class Mono:
    """The injected back-off clock; tests move it by hand."""

    def __init__(self) -> None:
        self.t = 100.0

    def __call__(self) -> float:
        return self.t


class Script:
    """Answers each request with the next status (503 fails, 200 serves `body`); records."""

    def __init__(self, *statuses: int, body: Any = EMPTY_PAGE) -> None:
        self.statuses = list(statuses)
        self.body = body
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        status = self.statuses.pop(0)
        return reply(self.body if status == 200 else {"message": "unavailable"}, status=status)


def http_lines(logs: list[MutableMapping[str, Any]]) -> list[MutableMapping[str, Any]]:
    return [x for x in logs if x["event"] == "alpaca.http"]


def test_the_deadlines_and_back_off_are_the_specified_values() -> None:
    assert (HISTORY_DEADLINE_S, BACKFILL_DEADLINE_S) == (8.0, 60.0)
    assert (LATEST_DEADLINE_S, DATA_BACKOFF_S) == (6.0, 5.0)


@pytest.mark.parametrize("call", ["history", "latest"])
async def test_a_hung_server_hits_the_deadline_and_closes_the_connection(
    call: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(alpaca_data, "LATEST_DEADLINE_S", 0.3)
    async with SilentTls() as srv:
        data = AlpacaDataHttp(
            key_id=KEY, secret_key=SECRET, base_url=f"http://127.0.0.1:{srv.port}/v1beta3"
        )
        src = AlpacaBarSource(["BTC/USD"], data=data, stream=FakeStream())
        start = time.monotonic()
        with pytest.raises(BrokerError) as exc:
            if call == "history":
                await src.history(BOTH, P0, P1, deadline=0.3)
            else:
                await src.latest("BTC/USD")
        elapsed = time.monotonic() - start
        async with asyncio.timeout(2):
            await srv.closed.wait()  # the cancelled request's connection was closed
        await data.aclose()

    assert str(exc.value) == f"alpaca data {call} exceeded 0.3 s"
    assert exc.value.__cause__ is None and exc.value.__suppress_context__
    assert 0.3 <= elapsed < 0.3 + 1.0
    assert srv.connections == 1


async def test_latest_deadline_covers_both_requests(
    make: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(alpaca_data, "LATEST_DEADLINE_S", 0.2)
    never = asyncio.Event()
    paths: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path.endswith("/latest/quotes"):
            await never.wait()  # the quote request hangs after the bar request answered
        return reply(GOOD_BAR)

    src = make(handler)
    start = time.monotonic()
    with capture_logs() as logs, pytest.raises(BrokerError, match=r"^alpaca data latest exceeded"):
        await src.latest("BTC/USD")
    elapsed = time.monotonic() - start

    assert 0.2 <= elapsed < 0.2 + 1.0  # one deadline over both requests, not one each
    assert len(paths) == 2
    (expiry,) = [x for x in http_lines(logs) if x.get("error") == "DeadlineExceeded"]
    assert expiry["path"] == LATEST_QUOTES_PATH == "/crypto/us/latest/quotes"
    with pytest.raises(BrokerError, match=r"^alpaca data latest backing off$"):
        await src.latest("BTC/USD")  # the expiry started a back-off
    assert len(paths) == 2


async def test_deadline_cut_data_get_logs_cancelled_then_deadline_exceeded(
    make: Make, monkeypatch: pytest.MonkeyPatch
) -> None:  # spec 2026-12-09 5.4, builder call 14
    monkeypatch.setattr(alpaca_data, "LATEST_DEADLINE_S", 0.05)

    async def handler(request: httpx.Request) -> httpx.Response:
        await asyncio.Event().wait()  # the bar request hangs past the deadline
        raise AssertionError("unreachable")

    with capture_logs() as logs, pytest.raises(BrokerError, match=r"^alpaca data latest exceeded"):
        await make(handler).latest("BTC/USD")
    lines = http_lines(logs)
    assert [(x["api"], x["error"]) for x in lines] == [
        ("data", "Cancelled"),
        ("data", "DeadlineExceeded"),
    ]
    assert lines[0]["request_id"] is None and lines[0]["path"] == lines[1]["path"]


async def test_a_result_finished_past_the_deadline_is_a_deadline_failure(
    make: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Mono()
    rows = [raw_bar(i % 60) for i in range(PAGE_LIMIT)]  # a full final page
    src = make(Recorder(bars=_bars(rows)), monotonic=clock)
    parse = src._bars_page

    def slow_parse(*args: Any) -> Any:
        time.sleep(0.05)  # processing without an await: the timeout cannot fire here
        return parse(*args)

    monkeypatch.setattr(src, "_bars_page", slow_parse)
    with capture_logs() as logs, pytest.raises(BrokerError) as exc:
        await src.history(BOTH, T0, T0 + timedelta(hours=1), deadline=0.01)

    assert str(exc.value) == "alpaca data history exceeded 0.01 s"
    (expiry,) = [x for x in http_lines(logs) if x.get("error") == "DeadlineExceeded"]
    assert expiry["elapsed_ms"] >= 50
    clock.t = 101.0
    with pytest.raises(BrokerError, match="backing off"):  # and it started the back-off
        await src.history(BOTH, T0, T0 + timedelta(hours=1))


async def test_no_further_page_is_requested_past_the_deadline(
    make: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = Recorder(
        bars=Pages(
            {"bars": {"BTC/USD": [raw_bar(0)]}, "next_page_token": "tok-1"},
            {"bars": {"BTC/USD": [raw_bar(1)]}, "next_page_token": None},
        )
    )
    src = make(rec)
    parse = src._bars_page

    def slow_parse(*args: Any) -> Any:
        time.sleep(0.05)  # the first page uses up the budget without an await
        return parse(*args)

    monkeypatch.setattr(src, "_bars_page", slow_parse)
    with capture_logs() as logs, pytest.raises(BrokerError) as exc:
        await src.history(BOTH, T0, T0 + timedelta(hours=1), deadline=0.01)

    assert str(exc.value) == "alpaca data history exceeded 0.01 s"
    assert len(rec.requests) == 1  # the second page was never sent
    (expiry,) = [x for x in http_lines(logs) if x.get("error") == "DeadlineExceeded"]
    assert expiry["path"] == BARS_PATH and expiry["elapsed_ms"] >= 50


async def test_no_quote_request_is_sent_past_the_latest_deadline(
    make: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(alpaca_data, "LATEST_DEADLINE_S", 0.01)
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return reply(GOOD_BAR)

    src = make(handler)
    row = src._latest_row

    def slow_row(*args: Any) -> Any:
        time.sleep(0.05)  # decoding the bar uses up the budget without an await
        return row(*args)

    monkeypatch.setattr(src, "_latest_row", slow_row)
    with pytest.raises(BrokerError, match=r"^alpaca data latest exceeded 0.01 s$"):
        await src.latest("BTC/USD")

    assert [p.removeprefix("/v1beta3") for p in paths] == [LATEST_BARS_PATH]


async def test_a_deadline_expiry_logs_one_alpaca_http_line(make: Make) -> None:
    never = asyncio.Event()
    pages = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal pages
        pages += 1
        if pages == 2:
            await never.wait()  # the second page hangs: the deadline spans every page
        return reply({"bars": {"BTC/USD": [raw_bar(0)]}, "next_page_token": "tok-1"})

    with capture_logs() as logs, pytest.raises(BrokerError) as exc:
        await make(handler).history(BOTH, T0, T0 + timedelta(hours=1), deadline=0.25)

    assert str(exc.value) == "alpaca data history exceeded 0.25 s"
    first, cut, expiry = http_lines(logs)
    assert first["api"] == "data" and first["status"] == 200
    assert cut["error"] == "Cancelled" and cut["path"] == "/crypto/us/bars"  # builder call 14
    assert expiry["log_level"] == "warning" and expiry["api"] == "data"
    assert expiry["method"] == "GET" and expiry["path"] == "/crypto/us/bars"
    assert expiry["error"] == "DeadlineExceeded" and expiry["deadline_s"] == 0.25
    assert expiry["elapsed_ms"] >= 250 and expiry["request_id"] is None
    assert KEY not in str(logs) and SECRET not in str(logs)


async def test_history_backs_off_after_a_failure(make: Make) -> None:
    clock = Mono()
    script = Script(503, 200)
    src = make(script, monotonic=clock)

    with pytest.raises(BrokerError, match="HTTP 503"):
        await src.history(BOTH, P0, P1)
    for dt in (1.0, 4.9):
        clock.t = 100.0 + dt
        with pytest.raises(BrokerError) as exc:
            await src.history(BOTH, P0, P1)
        assert str(exc.value) == "alpaca data history backing off"
        assert exc.value.__cause__ is None
    assert len(script.requests) == 1  # the fast failures sent nothing

    clock.t = 100.0 + DATA_BACKOFF_S
    assert await src.history(BOTH, P0, P1) == []
    assert len(script.requests) == 2


async def test_a_backed_off_call_does_not_extend_the_back_off(make: Make) -> None:
    clock = Mono()
    script = Script(503, 200)
    src = make(script, monotonic=clock)
    with pytest.raises(BrokerError, match="HTTP 503"):
        await src.history(BOTH, P0, P1)

    clock.t = 104.0
    with pytest.raises(BrokerError, match="backing off"):
        await src.history(BOTH, P0, P1)
    clock.t = 105.0  # 5 s after the failure, not after the fast failure

    assert await src.history(BOTH, P0, P1) == []


async def test_a_success_clears_the_back_off(make: Make) -> None:
    # Two calls in flight: one fails (starts a back-off), the other then succeeds (clears it).
    clock = Mono()
    release = asyncio.Event()
    requests: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.params["start"])
        if request.url.params["start"] == "2026-12-06T19:00:00Z":
            return reply({"message": "unavailable"}, status=503)
        await release.wait()
        return reply(EMPTY_PAGE)

    src = make(handler, monotonic=clock)
    slow = asyncio.create_task(src.history(BOTH, P0 + timedelta(minutes=1), P1))
    while not requests:
        await asyncio.sleep(0)
    with pytest.raises(BrokerError, match="HTTP 503"):
        await src.history(BOTH, P0, P1)
    with pytest.raises(BrokerError, match="backing off"):
        await src.history(BOTH, P0, P1)
    release.set()
    assert await slow == []

    assert await src.history(BOTH, P0 + timedelta(minutes=1), P1) == []  # same clock time
    assert len(requests) == 3


async def test_latest_backs_off_per_symbol(make: Make) -> None:
    clock = Mono()
    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        symbol = request.url.params["symbols"]
        requests.append(symbol)
        if symbol == "BTC/USD":
            return reply({"message": "unavailable"}, status=503)
        return reply({"bars": {}} if request.url.path.endswith("/bars") else {"quotes": {}})

    src = make(handler, monotonic=clock)
    with pytest.raises(BrokerError, match="HTTP 503"):
        await src.latest("BTC/USD")
    clock.t += 1.0

    assert await src.latest("SOL/USD") == Latest(bar=None, quote=None)  # not backed off
    with pytest.raises(BrokerError) as exc:
        await src.latest("BTC/USD")
    assert str(exc.value) == "alpaca data latest backing off"
    assert requests == ["BTC/USD", "SOL/USD", "SOL/USD"]


async def test_latest_and_history_back_off_separately(make: Make) -> None:
    clock = Mono()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/crypto/us/bars"):
            return reply({"message": "unavailable"}, status=503)
        return reply({"bars": {}} if request.url.path.endswith("/bars") else {"quotes": {}})

    src = make(handler, monotonic=clock)
    with pytest.raises(BrokerError, match="HTTP 503"):
        await src.history(BOTH, P0, P1)

    assert await src.latest("BTC/USD") == Latest(bar=None, quote=None)


async def test_the_backfill_call_is_exempt(make: Make) -> None:
    clock = Mono()
    script = Script(503, 503, 200, 503, 200)
    src = make(script, monotonic=clock)
    with pytest.raises(BrokerError, match="HTTP 503"):
        await src.history(BOTH, P0, P1)  # back-off until 105

    clock.t = 101.0
    with pytest.raises(BrokerError, match="HTTP 503"):  # sent despite the back-off ...
        await src.history(BOTH, P0, P1, deadline=BACKFILL_DEADLINE_S, backoff=False)
    assert await src.history(BOTH, P0, P1, deadline=BACKFILL_DEADLINE_S, backoff=False) == []
    with pytest.raises(BrokerError, match="backing off"):  # ... its success cleared nothing
        await src.history(BOTH, P0, P1)
    clock.t = 105.0  # ... and its failure extended nothing
    with pytest.raises(BrokerError, match="HTTP 503"):
        await src.history(BOTH, P0, P1)
    assert len(script.requests) == 4

    fresh_script = Script(503, 200)
    fresh = make(fresh_script, monotonic=clock)
    with pytest.raises(BrokerError, match="HTTP 503"):
        await fresh.history(BOTH, P0, P1, deadline=BACKFILL_DEADLINE_S, backoff=False)
    assert await fresh.history(BOTH, P0, P1) == []  # a backfill failure starts no back-off


@pytest.mark.parametrize("deadline", [HISTORY_DEADLINE_S, 1.0, BACKFILL_DEADLINE_S])
async def test_the_deadline_alone_never_exempts_a_call(make: Make, deadline: float) -> None:
    clock = Mono()
    script = Script(503, 200)
    src = make(script, monotonic=clock)
    with pytest.raises(BrokerError, match="HTTP 503"):
        await src.history(BOTH, P0, P1, deadline=deadline)  # starts a back-off

    clock.t = 101.0
    with pytest.raises(BrokerError, match="backing off"):  # and is held by it
        await src.history(BOTH, P0, P1, deadline=deadline)
    assert len(script.requests) == 1


async def test_backoff_is_logged_once_per_period(make: Make) -> None:
    clock = Mono()
    src = make(Script(503, 503), monotonic=clock)

    with capture_logs() as logs:
        with pytest.raises(BrokerError, match="HTTP 503"):
            await src.history(BOTH, P0, P1)
        for t in (101.0, 102.5, 104.0):
            clock.t = t
            with pytest.raises(BrokerError, match="backing off"):
                await src.history(BOTH, P0, P1)
        clock.t = 105.0
        with pytest.raises(BrokerError, match="HTTP 503"):  # a new period
            await src.history(BOTH, P0, P1)
        clock.t = 106.0
        with pytest.raises(BrokerError, match="backing off"):
            await src.history(BOTH, P0, P1)

    lines = [x for x in logs if x["event"] == "alpaca.data_backoff"]
    assert [(x["log_level"], x["call"], x["symbol"], x["remaining_s"]) for x in lines] == [
        ("info", "history", None, 4.0),
        ("info", "history", None, 4.0),
    ]


async def test_latest_backoff_log_names_the_symbol(make: Make) -> None:
    clock = Mono()
    src = make(Script(503), monotonic=clock)
    with pytest.raises(BrokerError, match="HTTP 503"):
        await src.latest("BTC/USD")

    clock.t = 102.0
    with capture_logs() as logs, pytest.raises(BrokerError, match="backing off"):
        await src.latest("BTC/USD")

    (line,) = [x for x in logs if x["event"] == "alpaca.data_backoff"]
    assert (line["call"], line["symbol"], line["remaining_s"]) == ("latest", "BTC/USD", 3.0)


async def test_data_client_logs_api_data() -> None:
    h = AlpacaDataHttp(
        key_id=KEY,
        secret_key=SECRET,
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, json={}, headers={"X-RateLimit-Limit": "200"})
        ),
        clock=lambda: datetime(2026, 12, 19, 12, 0, 5, tzinfo=UTC),
    )
    with capture_logs() as logs:
        await h.get("/bars", "/bars")
        await h.aclose()
    (line,) = [x for x in logs if x["event"] == "alpaca.request_rate"]
    assert line["api"] == "data" and line["requests"] == 1 and line["limit"] == "200"
