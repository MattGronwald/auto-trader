"""AlpacaBroker.order_fills by order id (WP 1.6b spec 6; recorded paper activities)."""

import copy
import inspect
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from autotrader.broker.alpaca import FILLS_LOOKAHEAD, FILLS_LOOKBACK
from autotrader.broker.base import BrokerError, MalformedResponse
from autotrader.risk.engine import RiskEngine
from autotrader.risk.resolve import CREATED_AT_SKEW
from tests.unit.broker.alpaca_mock import Router, fills_probe
from tests.unit.broker.test_alpaca import broker

PATH = "/v2/account/activities/FILL"
BY_ORDER = fills_probe()["fills_by_order_id"]
BUY_ID = "00000000-0000-4000-8000-000000000001"
SELL2_ID = "00000000-0000-4000-8000-000000000004"
SINCE = datetime(2026, 10, 11, tzinfo=UTC)


def activity(n: int, **over: Any) -> dict[str, Any]:
    """A valid BUY_ID activity with a unique id."""
    raw: dict[str, Any] = copy.deepcopy(BY_ORDER[BUY_ID][0])
    raw["id"] = f"{20261011060656000 + n}::00000000-0000-4000-8000-{n:012x}"
    raw.update(over)
    return raw


async def read(r: Router, order_id: str = BUY_ID, filled_qty: Decimal = Decimal(0)) -> Any:
    """`filled_qty` 0 never triggers the time read (no shortfall)."""
    b = await broker(r)
    try:
        return await b.order_fills(order_id, since=SINCE, filled_qty=filled_qty)
    finally:
        await b._http.aclose()


def query(r: Router, n: int) -> dict[str, str]:
    return dict(r.requests[n].url.params)


async def test_order_fills_maps_the_recorded_buy() -> None:
    r = Router()
    r.add("GET", PATH, 200, BY_ORDER[BUY_ID])
    (fill,) = await read(r)
    assert fill.symbol == "BTC/USD"
    assert fill.side == "buy"
    assert fill.qty == Decimal("0.000118113")
    assert fill.price == Decimal("82994.2")
    assert fill.fee == Decimal("2.96E-7")
    assert fill.fee_asset == "base"
    assert fill.fee_estimated is True
    assert fill.ts == datetime(2026, 10, 11, 10, 6, 56, 916636, tzinfo=UTC)
    assert fill.fill_id == BY_ORDER[BUY_ID][0]["id"]
    assert fill.order_id == BUY_ID
    assert query(r, 0) == {"order_id": BUY_ID, "direction": "asc", "page_size": "100"}


async def test_order_fills_returns_both_fills_of_the_two_fill_sell() -> None:
    r = Router()
    r.add("GET", PATH, 200, BY_ORDER[SELL2_ID])
    fills = await read(r, SELL2_ID)
    assert [f.fill_id for f in fills] == [a["id"] for a in BY_ORDER[SELL2_ID]]
    assert [f.fee_asset for f in fills] == ["quote", "quote"]
    for fill in fills:
        raw = fill.qty * fill.price * Decimal(25) / 10_000
        assert fill.fee >= raw
        assert fill.fee - raw < Decimal("0.01")
        assert fill.fee == fill.fee.quantize(Decimal("0.01"))


async def test_order_fills_pages_until_a_short_page() -> None:
    page1 = [activity(n) for n in range(100)]
    r = Router()
    r.add("GET", PATH, 200, page1)
    r.add("GET", PATH, 200, [activity(n) for n in range(100, 103)])
    assert len(await read(r)) == 103
    assert "page_token" not in query(r, 0)
    assert query(r, 1)["page_token"] == page1[-1]["id"]
    assert len(r.requests) == 2


async def test_an_exact_multiple_of_100_ends_on_an_empty_page() -> None:
    r = Router()
    r.add("GET", PATH, 200, [activity(n) for n in range(100)])
    r.add("GET", PATH, 200, [])
    assert len(await read(r)) == 100
    assert len(r.requests) == 2


async def test_exactly_1000_fills_are_returned() -> None:
    r = Router()
    for p in range(10):
        r.add("GET", PATH, 200, [activity(p * 100 + n) for n in range(100)])
    r.add("GET", PATH, 200, [])
    assert len(await read(r)) == 1000
    assert len(r.requests) == 11


async def test_more_than_1000_fills_is_a_broker_error() -> None:
    r = Router()
    for p in range(10):
        r.add("GET", PATH, 200, [activity(p * 100 + n) for n in range(100)])
    r.add("GET", PATH, 200, [{"not": "validated"}])
    with pytest.raises(BrokerError, match=r"more than 1000 fills.*rid-11"):
        await read(r)
    assert len(r.requests) == 11


async def test_fill_order_id_is_the_requested_spelling() -> None:
    r = Router()
    r.add("GET", PATH, 200, BY_ORDER[BUY_ID])
    upper = BUY_ID.upper()
    (fill,) = await read(r, upper)
    assert fill.order_id == upper
    assert query(r, 0)["order_id"] == upper


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("activity_type", "CFEE"),
        ("order_id", "00000000-0000-4000-8000-0000000000ff"),
        ("side", "sell_short"),
        ("qty", "0"),
        ("qty", 0.5),
        ("price", "-1"),
        ("transaction_time", "2026-10-11T10:06:56"),
        ("id", "123::x"),
        ("id", "1" * 17 + "::" + "a" * 60),
        ("symbol", "BTC-USD"),
    ],
)
async def test_a_malformed_activity_is_a_broker_error(field: str, value: Any) -> None:
    r = Router()
    r.add("GET", PATH, 200, [activity(1, **{field: value})])
    with pytest.raises(BrokerError, match=r"\(request rid-1\)") as exc:
        await read(r)
    if isinstance(value, str) and field != "qty" and field != "price":
        assert value not in str(exc.value)


@pytest.mark.parametrize("body", [{"a": 1}, "x", [1], [[]], [None]])
async def test_a_non_list_body_or_non_object_entry_is_a_broker_error(body: Any) -> None:
    r = Router()
    r.add("GET", PATH, 200, body)
    with pytest.raises(BrokerError, match=r"rid-1"):
        await read(r)


async def test_a_failing_status_is_a_broker_error() -> None:
    r = Router()
    r.add("GET", PATH, 500, {"message": "boom"})
    with pytest.raises(BrokerError, match=r"order_fills returned 500 .*rid-1"):
        await read(r)


async def test_order_fills_checks_the_order_id_before_any_request() -> None:
    r = Router()
    with pytest.raises(BrokerError, match="unsafe order id"):
        await read(r, "../x")
    assert r.requests == []


async def test_duplicate_ids_across_pages_collapse_and_different_ones_raise() -> None:
    page1 = [activity(n) for n in range(100)]
    r = Router()
    r.add("GET", PATH, 200, page1)
    r.add("GET", PATH, 200, [page1[5], activity(200)])
    assert len(await read(r)) == 101

    r = Router()
    r.add("GET", PATH, 200, page1)
    r.add("GET", PATH, 200, [activity(5, qty="0.5")])
    with pytest.raises(BrokerError, match=r"alpaca fill activity .* differs between reads"):
        await read(r)


async def test_a_slashless_symbol_is_normalised() -> None:
    r = Router()
    r.add("GET", PATH, 200, [activity(1, symbol="BTCUSD")])
    (fill,) = await read(r)
    assert fill.symbol == "BTC/USD"


async def test_fills_are_sorted_by_time_then_id() -> None:
    later = activity(1, transaction_time="2026-10-11T10:07:00Z")
    r = Router()
    r.add("GET", PATH, 200, [later, activity(2), activity(0)])
    assert [f.fill_id for f in await read(r)] == [
        activity(0)["id"],
        activity(2)["id"],
        later["id"],
    ]


# --- the time read (spec 6.1) ---

OTHER_ID = "00000000-0000-4000-8000-0000000000ff"
BUY_QTY = Decimal("0.000118113")


async def test_a_short_order_id_read_falls_back_to_the_time_read() -> None:
    r = Router()
    r.add("GET", PATH, 200, [])
    r.add("GET", PATH, 200, [activity(2, order_id=OTHER_ID), activity(1)])
    (fill,) = await read(r, filled_qty=BUY_QTY)
    assert fill.fill_id == activity(1)["id"]
    assert fill.order_id == BUY_ID
    assert len(r.requests) == 2
    assert query(r, 1) == {
        "direction": "asc",
        "page_size": "100",
        "after": "2026-10-10T23:55:00.000000Z",
        "until": "2026-10-11T00:05:10.000000Z",
    }


async def test_the_time_read_merges_with_the_order_id_read() -> None:
    a, b = activity(1), activity(2)
    r = Router()
    r.add("GET", PATH, 200, [a])
    r.add("GET", PATH, 200, [a, b])
    fills = await read(r, filled_qty=2 * BUY_QTY)
    assert [f.fill_id for f in fills] == [a["id"], b["id"]]


async def test_a_duplicate_activity_in_the_order_id_read_does_not_skip_the_time_read() -> None:
    a, b = activity(1), activity(2)
    r = Router()
    r.add("GET", PATH, 200, [a, a])  # summed twice, merged once: still short of 2 * BUY_QTY
    r.add("GET", PATH, 200, [a, b])
    fills = await read(r, filled_qty=2 * BUY_QTY)
    assert [f.fill_id for f in fills] == [a["id"], b["id"]]
    assert len(r.requests) == 2


async def test_a_time_read_copy_with_other_values_is_a_broker_error() -> None:
    r = Router()
    r.add("GET", PATH, 200, [activity(1)])
    r.add("GET", PATH, 200, [activity(1, qty="0.5")])
    with pytest.raises(BrokerError, match=r"differs between reads"):
        await read(r, filled_qty=Decimal(1))


async def test_the_time_read_ignores_malformed_foreign_activities() -> None:
    foreign: list[dict[str, Any]] = [
        {"order_id": OTHER_ID, "side": "sell_short"},
        activity(5, order_id=OTHER_ID, symbol="AAPL", side="sell_short"),
        {k: v for k, v in activity(6, order_id=OTHER_ID).items() if k != "qty"},
        activity(7),
    ]
    r = Router()
    r.add("GET", PATH, 200, [])
    r.add("GET", PATH, 200, foreign)
    (fill,) = await read(r, filled_qty=BUY_QTY)
    assert fill.fill_id == activity(7)["id"]


@pytest.mark.parametrize(
    "entry",
    [None, "x", [1], {"side": "buy"}, {"order_id": 5}, {"order_id": None}],
)
async def test_a_non_object_entry_or_non_string_order_id_fails_the_time_read(entry: Any) -> None:
    r = Router()
    r.add("GET", PATH, 200, [])
    r.add("GET", PATH, 200, [entry])
    with pytest.raises(BrokerError, match=r"rid-2"):
        await read(r, filled_qty=BUY_QTY)


async def test_a_malformed_matching_activity_fails_the_time_read() -> None:
    r = Router()
    r.add("GET", PATH, 200, [])
    r.add("GET", PATH, 200, [activity(1, qty="0")])
    with pytest.raises(BrokerError, match=r"rid-2"):
        await read(r, filled_qty=BUY_QTY)


@pytest.mark.parametrize("foreign", [True, False])
async def test_an_off_pattern_last_id_on_a_full_page_fails_the_time_read(foreign: bool) -> None:
    page = [activity(n, order_id=OTHER_ID) for n in range(100)]
    page[-1] = activity(99, order_id=OTHER_ID if foreign else BUY_ID, id="123::x")
    r = Router()
    r.add("GET", PATH, 200, [])
    r.add("GET", PATH, 200, page)
    with pytest.raises(BrokerError, match=r"rid-2"):
        await read(r, filled_qty=BUY_QTY)


async def test_the_time_read_stops_at_three_pages_and_returns_the_matches() -> None:
    pages = [[activity(p * 100 + n, order_id=OTHER_ID) for n in range(100)] for p in range(3)]
    pages[1][10] = activity(1)
    r = Router()
    r.add("GET", PATH, 200, [])
    for page in pages:
        r.add("GET", PATH, 200, page)
    fills = await read(r, filled_qty=BUY_QTY)
    assert [f.fill_id for f in fills] == [activity(1)["id"]]
    assert len(r.requests) == 4
    assert "page_token" not in query(r, 1)
    assert query(r, 2)["page_token"] == pages[0][-1]["id"]
    assert query(r, 3)["page_token"] == pages[1][-1]["id"]


async def test_a_bad_last_id_on_the_final_allowed_page_keeps_the_matches() -> None:
    """No further page is requested after the cap, so the last id is never used."""
    pages = [[activity(p * 100 + n, order_id=OTHER_ID) for n in range(100)] for p in range(3)]
    pages[1][10] = activity(1)
    del pages[2][-1]["id"]
    r = Router()
    r.add("GET", PATH, 200, [])
    for page in pages:
        r.add("GET", PATH, 200, page)
    fills = await read(r, filled_qty=BUY_QTY)
    assert [f.fill_id for f in fills] == [activity(1)["id"]]
    assert len(r.requests) == 4


async def test_the_time_read_ends_on_a_short_page() -> None:
    r = Router()
    r.add("GET", PATH, 200, [])
    r.add("GET", PATH, 200, [activity(n, order_id=OTHER_ID) for n in range(100)])
    r.add("GET", PATH, 200, [activity(1)])
    assert len(await read(r, filled_qty=BUY_QTY)) == 1
    assert len(r.requests) == 3


async def test_a_time_read_failure_is_a_broker_error() -> None:
    r = Router()
    r.add("GET", PATH, 200, [])
    r.add("GET", PATH, 500, {"message": "boom"})
    with pytest.raises(BrokerError, match=r"order_fills returned 500 .*rid-2"):
        await read(r, filled_qty=BUY_QTY)


async def test_no_time_read_when_the_order_id_read_is_complete() -> None:
    r = Router()
    r.add("GET", PATH, 200, BY_ORDER[BUY_ID])
    assert len(await read(r, filled_qty=BUY_QTY)) == 1
    assert len(r.requests) == 1


def test_the_lookback_is_the_resolvers_created_at_skew() -> None:
    assert FILLS_LOOKBACK == CREATED_AT_SKEW


def test_the_lookahead_is_the_engines_io_budget() -> None:
    default = inspect.signature(RiskEngine.__init__).parameters["io_timeout_s"].default
    assert timedelta(seconds=default) == FILLS_LOOKAHEAD


# --- MalformedResponse (spec 4.1 adapter part) --------------------------------------------


@pytest.mark.parametrize("body", [{"a": 1}, "x"])
async def test_a_non_list_page_is_malformed_response(body: Any) -> None:
    r = Router()
    r.add("GET", PATH, 200, body)
    with pytest.raises(MalformedResponse, match=r"rid-1") as e:
        await read(r)
    assert type(e.value) is MalformedResponse


async def test_an_unparsed_2xx_page_is_malformed_response() -> None:
    r = Router()
    r.add("GET", PATH, 200, content=b"<html></html>")
    with pytest.raises(MalformedResponse, match=r"rid-1"):
        await read(r)


async def test_a_malformed_activity_is_malformed_response() -> None:
    r = Router()
    r.add("GET", PATH, 200, [activity(1, qty="0")])
    with pytest.raises(MalformedResponse, match=r"rid-1"):
        await read(r)


async def test_the_page_cap_is_malformed_response() -> None:
    r = Router()
    for p in range(10):
        r.add("GET", PATH, 200, [activity(p * 100 + n) for n in range(100)])
    r.add("GET", PATH, 200, [{"not": "validated"}])
    with pytest.raises(MalformedResponse, match=r"more than 1000 fills"):
        await read(r)


async def test_an_activity_that_differs_between_reads_is_malformed_response() -> None:
    page1 = [activity(n) for n in range(100)]
    r = Router()
    r.add("GET", PATH, 200, page1)
    r.add("GET", PATH, 200, [activity(5, qty="0.5")])
    with pytest.raises(MalformedResponse, match=r"differs between reads"):
        await read(r)
    r = Router()
    r.add("GET", PATH, 200, [activity(1)])
    r.add("GET", PATH, 200, [activity(1, qty="0.5")])
    with pytest.raises(MalformedResponse, match=r"differs between reads"):
        await read(r, filled_qty=Decimal(1))


async def test_a_time_read_malformed_page_is_malformed_response() -> None:
    r = Router()
    r.add("GET", PATH, 200, [activity(1)])
    r.add("GET", PATH, 200, {"a": 1})
    with pytest.raises(MalformedResponse):
        await read(r, filled_qty=Decimal(1))


async def test_an_unsafe_order_id_stays_a_plain_broker_error() -> None:
    with pytest.raises(BrokerError) as e:
        await read(Router(), "../x")
    assert type(e.value) is BrokerError
