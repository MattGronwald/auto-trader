"""Alpaca crypto market data as a `BarSource` for `core.feed.MarketFeed`.

REST goes through our own client (`alpaca_http.AlpacaDataHttp`, WP 1.6c-1): no retries,
fixed timeouts, one `alpaca.http` log line per request. alpaca-py is used for the stream only.

Shapes (docs/alpaca-notes.md, "Market data" 2026-10-11 and 2026-12-06):
- REST (v1beta3): `GET /crypto/us/bars` returns `{"bars": {symbol: [bar, ...]},
  "next_page_token": str | null}`; `/latest/bars` `{"bars": {symbol: bar}}`; `/latest/quotes`
  `{"quotes": {symbol: quote}}`. A bar has `t` (RFC 3339, `Z`), `o h l c v` as JSON numbers;
  a quote `t` (nanoseconds, truncated to microseconds when parsed), `bp`, `ap`. An unknown
  symbol or an empty window is an empty map.
- Stream: msgpack payloads with `"S"` (symbol) and `"t"` as a msgpack `Timestamp`.
- The feed is sparse: many minutes have no bar, quotes arrive only on book changes.

REST responses are checked structurally before mapping (spec 1.6c-1 4.3): a non-2xx, a body
or envelope of the wrong shape, an unrequested or `null` symbol, a row with a missing or
mistyped field, a `t` without an offset, or a row `Bar`/`Quote` rejects all raise
`BrokerError` naming the call and the request id only, from `None`; the offending value is
logged once (`alpaca.data_malformed`, filtered through `diag`). Value checks (finite,
`high >= low`, bid/ask order) stay in the feed. `history` follows `next_page_token` and fails
if a token remains after `MAX_PAGES` pages; it never returns a partial history.

The stream runs inside our event loop via `CryptoDataStream._run_forever()`, a private
alpaca-py method (the public `run()` starts its own loop); it reconnects on its own.
`connected()` reads its private `_running` flag. Both are pinned by tests against a fake
and a smoke test against the real stream; re-check on alpaca-py upgrades.
"""

import time
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import Any, Protocol

import pydantic
import structlog

from autotrader.broker.alpaca_http import FIELD_RE, AlpacaDataHttp, HttpResult
from autotrader.broker.base import BrokerError
from autotrader.core.config import Settings
from autotrader.core.feed import Latest
from autotrader.core.types import Bar, Quote

log = structlog.get_logger(__name__)

PAGE_LIMIT = 10_000  # bars per page, counted across all symbols of the request
MAX_PAGES = 10
BARS_PATH = "/crypto/us/bars"
LATEST_BARS_PATH = "/crypto/us/latest/bars"
LATEST_QUOTES_PATH = "/crypto/us/latest/quotes"
_BAR_NUMBERS = ("o", "h", "l", "c", "v")
_QUOTE_NUMBERS = ("bp", "ap")


class _Stream(Protocol):
    def subscribe_bars(self, handler: Callable[[Any], Awaitable[None]], *symbols: str) -> None: ...
    def subscribe_quotes(
        self, handler: Callable[[Any], Awaitable[None]], *symbols: str
    ) -> None: ...
    async def _run_forever(self) -> None: ...
    async def stop_ws(self) -> None: ...


def _quote(symbol: str, raw: dict[str, Any]) -> Quote:
    """Stream and REST share `t`, `bp`, `ap`; REST keys each quote by symbol instead of `S`."""
    return Quote(symbol=symbol, ts=_ts(raw["t"]), bid=raw["bp"], ask=raw["ap"])


def _ts(value: Any) -> datetime:
    """REST sends ISO strings, the stream msgpack Timestamps."""
    if isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)
    if hasattr(value, "to_datetime"):
        dt: datetime = value.to_datetime()
        return dt.astimezone(UTC)
    raise ValueError(f"unexpected timestamp {value!r}")


def _bar(symbol: str, raw: dict[str, Any]) -> Bar:
    return Bar(
        symbol=symbol,
        timeframe="1m",
        ts=_ts(raw["t"]),
        open=raw["o"],
        high=raw["h"],
        low=raw["l"],
        close=raw["c"],
        volume=raw["v"],
    )


def _wire_time(value: datetime) -> str:
    """A request bound as the data API takes it: UTC, whole seconds, `Z`."""
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _has_offset(value: object) -> bool:
    """`t` as REST must send it: a string `fromisoformat` reads (after `Z` -> `+00:00`) and
    that carries an offset (`_ts` would read a naive string as local time)."""
    if not isinstance(value, str):
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None


class AlpacaBarSource:
    def __init__(
        self,
        symbols: Sequence[str],
        *,
        data: AlpacaDataHttp,
        stream: _Stream,
        monotonic: Callable[[], float] = time.monotonic,
        page_limit: int = PAGE_LIMIT,
    ) -> None:
        self._symbols = list(symbols)
        self._data = data
        self._stream = stream
        self._monotonic = monotonic  # the back-off clock (spec 1.6c-1 4.2)
        self._page_limit = page_limit

    @classmethod
    def from_settings(
        cls, settings: Settings, symbols: Sequence[str], *, page_limit: int = PAGE_LIMIT
    ) -> "AlpacaBarSource":
        """`page_limit` is for the smoke test's multi-page read; production uses the default."""
        from alpaca.data.live.crypto import CryptoDataStream

        key = settings.alpaca_api_key_id.get_secret_value() if settings.alpaca_api_key_id else None
        secret = (
            settings.alpaca_api_secret_key.get_secret_value()
            if settings.alpaca_api_secret_key
            else None
        )
        if key is None or secret is None:
            raise BrokerError("ALPACA_API_KEY_ID / ALPACA_API_SECRET_KEY are not set")
        stream: _Stream = CryptoDataStream(key, secret, raw_data=True)
        data = AlpacaDataHttp(key_id=key, secret_key=secret)  # last: nothing left to fail
        return cls(symbols, data=data, stream=stream, page_limit=page_limit)

    async def history(self, symbols: Sequence[str], start: datetime, end: datetime) -> list[Bar]:
        """1m bars with `start <= ts < end`, sorted by `(ts, symbol)`, from every page."""
        requested = list(symbols)
        params = {
            "symbols": ",".join(requested),
            "timeframe": "1Min",
            "start": _wire_time(start),
            "end": _wire_time(end),
            "limit": str(self._page_limit),
        }
        bars: list[Bar] = []
        token: str | None = None
        rid: str | None = None
        for _ in range(MAX_PAGES):
            page = params if token is None else {**params, "page_token": token}
            result = await self._data.get(BARS_PATH, BARS_PATH, params=page)
            rid = result.request_id
            page_bars, token = self._bars_page(result, requested)
            bars += page_bars
            if token is None:
                return sorted(
                    (b for b in bars if start <= b.ts < end), key=lambda b: (b.ts, b.symbol)
                )
        raise BrokerError(
            f"alpaca data bars: a page token remains after {MAX_PAGES} pages (request {rid})"
        ) from None

    async def latest(self, symbol: str) -> Latest:
        """Latest bar and quote; `None` for either when Alpaca has none for the symbol."""
        params = {"symbols": symbol}
        bars = await self._data.get(LATEST_BARS_PATH, LATEST_BARS_PATH, params=params)
        bar = self._latest_row("latest_bars", bars, "bars", symbol, _BAR_NUMBERS, _bar)
        quotes = await self._data.get(LATEST_QUOTES_PATH, LATEST_QUOTES_PATH, params=params)
        quote = self._latest_row("latest_quotes", quotes, "quotes", symbol, _QUOTE_NUMBERS, _quote)
        return Latest(bar=bar, quote=quote)

    def _bars_page(
        self, result: HttpResult, requested: Sequence[str]
    ) -> tuple[list[Bar], str | None]:
        """One `/bars` page: `{"bars": {symbol: [bar, ...]}, "next_page_token": str | null}`."""
        call, rid = "bars", result.request_id
        data = self._envelope(call, result, "bars", requested)
        token = result.body.get("next_page_token")
        # An empty token would page until the cap, spending rate limit: malformed too.
        if "next_page_token" not in result.body or token == "" or not isinstance(token, str | None):
            raise self._malformed(call, rid, "bad_token", token, "next_page_token") from None
        bars: list[Bar] = []
        for symbol, rows in data.items():
            if not isinstance(rows, list):
                raise self._malformed(call, rid, "bad_container", rows, symbol) from None
            bars += [self._row(call, rid, symbol, row, _BAR_NUMBERS, _bar) for row in rows]
        return bars, token

    def _latest_row[T](
        self,
        call: str,
        result: HttpResult,
        key: str,
        symbol: str,
        numbers: Sequence[str],
        build: Callable[[str, dict[str, Any]], T],
    ) -> T | None:
        """One `/latest/{bars,quotes}` response: `{key: {symbol: row}}`; no row is `None`."""
        data = self._envelope(call, result, key, [symbol])
        if symbol not in data:
            return None
        row = data[symbol]
        if not isinstance(row, dict):
            raise self._malformed(call, result.request_id, "bad_container", row, symbol) from None
        return self._row(call, result.request_id, symbol, row, numbers, build)

    def _envelope(
        self, call: str, result: HttpResult, key: str, requested: Sequence[str]
    ) -> dict[str, Any]:
        """The status, the body object and its `key` map; every symbol requested, none null."""
        rid = result.request_id
        if not 200 <= result.status < 300:
            raise BrokerError(
                f"alpaca data {call} failed: HTTP {result.status} (request {rid})"
            ) from None
        body = result.body
        if not isinstance(body, dict):
            raise self._malformed(call, rid, "not_object", body) from None
        data = body.get(key)
        if not isinstance(data, dict):
            raise self._malformed(call, rid, "bad_envelope", data, key) from None
        for symbol, value in data.items():
            if symbol not in requested:
                raise self._malformed(call, rid, "unrequested_symbol", symbol) from None
            if value is None:  # never observed; fails closed (spec 4.3, Fable M3)
                raise self._malformed(call, rid, "null_symbol", symbol) from None
        return data

    def _row[T](
        self,
        call: str,
        rid: str | None,
        symbol: str,
        raw: object,
        numbers: Sequence[str],
        build: Callable[[str, dict[str, Any]], T],
    ) -> T:
        """A row checked for shape (object, `t` with an offset, JSON numbers), then mapped;
        a `Bar`/`Quote` that still rejects it is malformed too (Fable M4)."""
        if not isinstance(raw, dict):
            raise self._malformed(call, rid, "not_object", raw, symbol) from None
        for key in ("t", *numbers):
            if key not in raw:
                raise self._malformed(call, rid, "missing_key", key, key) from None
        for key in numbers:
            if type(raw[key]) not in (int, float):  # never bool, str or null
                raise self._malformed(call, rid, "bad_number", raw[key], key) from None
        if not _has_offset(raw["t"]):
            raise self._malformed(call, rid, "bad_timestamp", raw["t"], "t") from None
        try:
            return build(symbol, raw)
        except (pydantic.ValidationError, ValueError, OverflowError) as e:
            raise self._malformed(call, rid, "invalid_row", type(e).__name__, symbol) from None

    def _malformed(
        self, call: str, rid: str | None, reason: str, value: object, field: str | None = None
    ) -> BrokerError:
        """Log the offending value (through `diag`) once; the error names call and id only."""
        log.warning(
            "alpaca.data_malformed",
            call=call,
            request_id=rid,
            reason=reason,
            field=field,
            value=self._data.diag(value, FIELD_RE),
        )
        return BrokerError(f"alpaca data {call}: malformed response (request {rid})")

    async def stream(
        self,
        on_bar: Callable[[Bar], Awaitable[None]],
        on_quote: Callable[[Quote], Awaitable[None]],
    ) -> None:
        async def handle_bar(raw: dict[str, Any]) -> None:
            try:
                await on_bar(_bar(raw["S"], raw))
            except Exception:  # a failing consumer must not kill the receive loop
                log.exception("alpaca_stream.bar_handler_failed", symbol=raw.get("S"))

        async def handle_quote(raw: dict[str, Any]) -> None:
            try:
                await on_quote(_quote(raw["S"], raw))
            except Exception:
                log.exception("alpaca_stream.quote_handler_failed", symbol=raw.get("S"))

        self._stream.subscribe_bars(handle_bar, *self._symbols)
        self._stream.subscribe_quotes(handle_quote, *self._symbols)
        await self._stream._run_forever()

    def connected(self) -> bool:
        return bool(getattr(self._stream, "_running", False))

    async def stop(self) -> None:
        """Stop the stream, then close the data client, also when the stream stop raises."""
        try:
            await self._stream.stop_ws()
        finally:
            await self._data.aclose()
