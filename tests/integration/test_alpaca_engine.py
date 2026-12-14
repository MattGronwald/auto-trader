"""Acceptance 2 and 5 end to end: `RiskEngine` with the real `AlpacaBroker` over
`httpx.MockTransport` (WP 1.6a spec 3.10). Catches contract gaps between the engine's
handling (Task 3) and the adapter's mapping (Task 5) that each side's own stubs cannot.
"""

import io
from collections.abc import AsyncIterator, MutableMapping
from decimal import Decimal as D
from pathlib import Path
from typing import Any

import httpx
import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

import autotrader.journal.models as m
import tests.unit.risk.test_engine as te
import tests.unit.risk.test_resolver as tr
from autotrader.broker.alpaca import FEE_TIERS, AlpacaBroker
from autotrader.broker.alpaca_http import PAPER_URL, AlpacaHttp
from autotrader.broker.base import (
    Account,
    BrokerError,
    BrokerOrder,
    OrderAck,
    OrderRejected,
    RequestNotSent,
)
from autotrader.core.bus import EventBus
from autotrader.core.kill import PAUSED_KEY, ControlGate
from autotrader.core.ledger import Ledger
from autotrader.core.logging import configure_logging
from autotrader.journal import repo
from autotrader.journal.db import make_engine, make_sessionmaker, upgrade
from autotrader.journal.models import Order, Position
from autotrader.risk.resolve import entry_client_id
from autotrader.risk.types import ExitRequest
from tests.health import seed_baseline
from tests.unit.broker.alpaca_mock import ACCOUNT, KEY, SECRET, Router, fills_probe, probe

BTC, NOW = "BTC/USD", te.NOW
SEC = tr.SEC


def malformed_rows(logs: list[MutableMapping[str, Any]]) -> list[int]:
    """Rows whose direct read failed with `MalformedResponse` (the pass's type (b) evidence)."""
    return [
        e["order_row"]
        for e in logs
        if e["event"] == "risk.order_sync_failed" and e["error_type"] == "MalformedResponse"
    ]


@pytest.fixture
def db_url(tmp_path: Path) -> str:
    url = f"sqlite+aiosqlite:///{tmp_path / 'test.db'}"
    upgrade(url)  # runs its own event loop: a sync fixture
    return url


@pytest.fixture
async def sessions(db_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = make_engine(db_url)
    yield make_sessionmaker(engine)
    await engine.dispose()


@pytest.fixture
def gate(tmp_path: Path, sessions: async_sessionmaker[AsyncSession]) -> ControlGate:
    return ControlGate(tmp_path / "KILL", sessions)


class Spy(AlpacaBroker):
    """Records what `submit_order` raised: the engine turns any `Exception` into `unknown`,
    so without this a mis-keyed route or a parse bug would pass the `unknown` rows."""

    raised: list[BaseException]

    async def submit_order(self, order: BrokerOrder) -> OrderAck:
        try:
            return await super().submit_order(order)
        except BaseException as e:
            self.raised.append(e)
            raise


def spy(router: Router) -> Spy:
    http = AlpacaHttp(base_url=PAPER_URL, key_id=KEY, secret_key=SECRET, transport=router.transport)
    broker = Spy(http, fees=FEE_TIERS[1], orders_enabled=True)
    broker.raised = []
    return broker


Outcome = tuple[Any, ...]  # ("status", code, body) or ("raise", httpx exception class)


@pytest.mark.parametrize(
    ("outcome", "row_status", "cause"),
    [
        (("status", 422, probe("F-duplicate-cid")["json"]), "unknown", BrokerError),
        (("status", 403, probe("B-below-min")["json"]), "rejected", OrderRejected),
        (("raise", httpx.ConnectError), "not_submitted", RequestNotSent),
        (("raise", httpx.ConnectTimeout), "not_submitted", RequestNotSent),
        (("raise", httpx.PoolTimeout), "not_submitted", RequestNotSent),
        (("raise", httpx.WriteError), "unknown", BrokerError),
        (("raise", httpx.ReadTimeout), "unknown", BrokerError),
        (("raise", httpx.RemoteProtocolError), "unknown", BrokerError),
    ],
)
async def test_submit_outcomes_through_the_engine(
    outcome: Outcome,
    row_status: str,
    cause: type[BrokerError],
    sessions: async_sessionmaker[AsyncSession],
    gate: ControlGate,
) -> None:
    router = Router()
    router.add("GET", "/v2/positions", 200, probe("H-pos-before")["json"])  # 0.000203515 BTC
    router.add("GET", "/v2/assets/BTC/USD", 200, probe("0-asset")["json"])
    if outcome[0] == "status":
        router.add("POST", "/v2/orders", outcome[1], outcome[2])
    else:
        router.add("POST", "/v2/orders", raises=outcome[1])
    broker = spy(router)
    try:
        engine = te.make_engine_(broker, sessions, gate)
        result = await engine.exit(ExitRequest(symbol=BTC, reason="stop"))  # needs no feed
        (row,) = [o for o in await te.orders(sessions) if o.side == "sell"]
        assert (result.status, row.status) == (row_status, row_status)
        assert [type(e) for e in broker.raised] == [cause]  # exact class, not a subclass
        assert [r.method for r in router.requests if r.url.path == "/v2/orders"] == ["POST"]
        assert router.unrouted == []
    finally:
        await broker.aclose()


async def test_an_unknown_status_row_becomes_an_unknown_status_incident(
    sessions: async_sessionmaker[AsyncSession], gate: ControlGate
) -> None:
    held = {**probe("D2-resting", run="round2")["json"], "status": "held"}
    oid = held["id"]
    cid = entry_client_id(await tr.jid_of(sessions), 1)
    row = await tr.insert_row(
        sessions,
        cid=cid,
        status="new",
        broker_order_id=oid,
        type_="limit",
        limit_price=D(held["limit_price"]),
    )
    router = Router()
    router.add("GET", f"/v2/orders/{oid}", 200, held, repeat=True)
    router.add("GET", "/v2/orders:by_client_order_id", 200, held, repeat=True)
    broker = spy(router)
    try:
        clock = te.Clock(NOW)
        ledger = Ledger(EventBus(sessions), sessions, clock=clock)
        engine = te.make_engine_(broker, sessions, gate, clock=clock, ledger=ledger)
        first = await engine.sync_orders()
        await ledger.apply_all(first)
        assert row in first.failed
        clock.now = NOW + 81 * SEC  # clearly past order_resolution_timeout_s (80 s)
        await ledger.apply_all(await engine.sync_orders())
        assert (await tr.order(sessions, row)).incident == "unknown_status"
        assert router.unrouted == []
    finally:
        await broker.aclose()


async def test_a_filled_status_with_no_fill_leaves_the_row_unsettled(
    sessions: async_sessionmaker[AsyncSession], gate: ControlGate
) -> None:
    # Codex P2-2 (PR #43): `filled` with `filled_qty` "0" contradicts itself; the read fails
    # (`MalformedResponse`, WP 1.6d-1 spec 4.1), so the ledger books nothing and the row stays
    # open, instead of settling a filled order with no fill. The row is now a type (b)
    # candidate bound to `unreadable_order`: its clock starts and the resolver looks it up (no
    # route here, so the lookup fails).
    final = {**probe("E-final")["json"], "filled_qty": "0"}
    oid = final["id"]
    cid = entry_client_id(await tr.jid_of(sessions), 1)
    row = await tr.insert_row(
        sessions,
        cid=cid,
        status="new",
        broker_order_id=oid,
        type_="limit",
        limit_price=D(final["limit_price"]),
    )
    router = Router()
    router.add("GET", f"/v2/orders/{oid}", 200, final, repeat=True)
    router.add("GET", "/v2/assets/BTC/USD", 200, probe("0-asset")["json"], repeat=True)
    broker = spy(router)
    try:
        clock = te.Clock(NOW)
        ledger = Ledger(EventBus(sessions), sessions, clock=clock)
        engine = te.make_engine_(broker, sessions, gate, clock=clock, ledger=ledger)
        with capture_logs() as logs:
            synced = await engine.sync_orders()
        assert row in synced.failed and not synced.complete
        assert [u for u in synced.updates if u.order_row_id == row] == []
        assert [(x.order_row_id, x.action) for x in synced.resolutions] == [(row, "start_clock")]
        assert malformed_rows(logs) == [row]
        await ledger.apply_all(synced)
        stored = await tr.order(sessions, row)
        assert (stored.status, stored.settled_at, stored.incident) == ("new", None, None)
        assert router.unrouted == ["GET /v2/orders:by_client_order_id"]
    finally:
        await broker.aclose()


async def test_a_filled_status_short_of_its_qty_leaves_a_partly_booked_row_unsettled(
    sessions: async_sessionmaker[AsyncSession], gate: ControlGate
) -> None:
    # Codex round 3 (PR #43): qty 0.01 with 0.005 already booked. A `filled` read reporting
    # 0.005 asked for no executions (nothing beyond the booked qty) and settled the row, so
    # later passes could never book the rest. The read now fails (`MalformedResponse`) and the
    # row stays open, a type (b) candidate like the one above.
    final = {**probe("E-final")["json"], "qty": "0.01", "filled_qty": "0.005"}
    oid = final["id"]
    cid = entry_client_id(await tr.jid_of(sessions), 1)
    row = await tr.insert_row(
        sessions,
        cid=cid,
        status="partially_filled",
        qty=D("0.01"),
        broker_order_id=oid,
        type_="limit",
        limit_price=D(final["limit_price"]),
    )
    async with sessions() as s:
        await s.execute(update(Order).where(Order.id == row).values(filled_qty=D("0.005")))
        await s.commit()
    router = Router()
    router.add("GET", f"/v2/orders/{oid}", 200, final, repeat=True)
    router.add("GET", "/v2/assets/BTC/USD", 200, probe("0-asset")["json"], repeat=True)
    broker = spy(router)
    try:
        clock = te.Clock(NOW)
        ledger = Ledger(EventBus(sessions), sessions, clock=clock)
        engine = te.make_engine_(broker, sessions, gate, clock=clock, ledger=ledger)
        with capture_logs() as logs:
            synced = await engine.sync_orders()
        assert row in synced.failed and not synced.complete
        assert [(x.order_row_id, x.action) for x in synced.resolutions] == [(row, "start_clock")]
        assert malformed_rows(logs) == [row]
        await ledger.apply_all(synced)
        stored = await tr.order(sessions, row)
        assert (stored.status, stored.settled_at) == ("partially_filled", None)
        assert stored.filled_qty == D("0.005")
        assert router.unrouted == ["GET /v2/orders:by_client_order_id"]
    finally:
        await broker.aclose()


async def test_a_key_bearing_id_from_the_client_id_lookup_is_never_linked_or_logged(
    sessions: async_sessionmaker[AsyncSession], gate: ControlGate
) -> None:
    # Codex P2-3 (PR #43): the lookup's order id is linked into the journal and later logged.
    # The order otherwise matches the row, so before the UUID check it was linked; one that
    # embeds the key id is now refused, the row stays unlinked, the lookup counts as failed,
    # and the rendered production log carries neither credential.
    cid = entry_client_id(await tr.jid_of(sessions), 1)
    visible = {**probe("E-visible")["json"], "client_order_id": cid, "id": f"{KEY}-0000"}
    row = await tr.insert_row(
        sessions,
        cid=cid,
        status="unknown",
        qty=D(visible["qty"]),
        type_="limit",
        limit_price=D(visible["limit_price"]),
    )
    router = Router()
    router.add("GET", "/v2/orders:by_client_order_id", 200, visible, repeat=True)
    broker = spy(router)
    buf = io.StringIO()
    configure_logging(stream=buf)  # production chain; tests/conftest.py restores it
    try:
        clock = te.Clock(NOW)
        ledger = Ledger(EventBus(sessions), sessions, clock=clock)
        engine = te.make_engine_(broker, sessions, gate, clock=clock, ledger=ledger)
        for seconds in (0, 81):  # within the window, then past order_resolution_timeout_s
            clock.now = NOW + seconds * SEC
            await ledger.apply_all(await engine.sync_orders())
        stored = await tr.order(sessions, row)
        assert (stored.broker_order_id, stored.incident) == (None, "lookup_failed")
        rendered = buf.getvalue()
        assert "risk.order_lookup_failed" in rendered
        assert KEY not in rendered and SECRET not in rendered
        assert [r.url.path for r in router.requests] == ["/v2/orders:by_client_order_id"] * 2
        assert router.unrouted == []
    finally:
        await broker.aclose()


# --- WP 1.6b: fills through the engine and the ledger ---------------------------------------

ACTIVITIES = "/v2/account/activities/FILL"
CASH0 = D("1000")


def _fixture_order(suffix: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """A recorded probe order (`...000<suffix>`) and its first FILL activity."""
    data = fills_probe()
    order = next(o for o in data["orders"] if o["id"].endswith(suffix))
    return order, data["fills_by_order_id"][order["id"]][0]


async def _paused(sessions: async_sessionmaker[AsyncSession]) -> bool:
    async with sessions() as s:
        return await repo.get_control(s, PAUSED_KEY) is True


async def _positions(sessions: async_sessionmaker[AsyncSession]) -> list[Position]:
    async with sessions() as s:
        return list(await s.scalars(select(Position)))


class _Rig:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], gate: ControlGate, broker: Spy
    ) -> None:
        self.sessions = sessions
        self.clock = te.Clock(NOW)
        self.ledger = Ledger(EventBus(sessions), sessions, clock=self.clock)
        self.engine = te.make_engine_(broker, sessions, gate, clock=self.clock, ledger=self.ledger)

    async def row(self, order: dict[str, Any], *, side: str, qty: str, n: int) -> int:
        cid = entry_client_id(await tr.jid_of(self.sessions), n)
        row = await tr.insert_row(
            self.sessions,
            cid=cid,
            status="new",
            qty=D(qty),
            broker_order_id=order["id"],
        )
        if side == "sell":
            async with self.sessions() as s:
                await s.execute(update(Order).where(Order.id == row).values(side="sell"))
                await s.commit()
        return row

    async def sync(self) -> None:
        await self.ledger.apply_all(await self.engine.sync_orders())


async def test_a_recorded_buy_books_with_its_estimated_coin_fee(
    sessions: async_sessionmaker[AsyncSession], gate: ControlGate
) -> None:
    order, activity = _fixture_order("0001")
    router = Router()
    router.add("GET", "/v2/assets/BTC/USD", 200, probe("0-asset")["json"], repeat=True)
    router.add("GET", f"/v2/orders/{order['id']}", 200, order, repeat=True)
    router.add("GET", ACTIVITIES, 200, [activity], repeat=True)
    broker = spy(router)
    try:
        rig = _Rig(sessions, gate, broker)
        row = await rig.row(order, side="buy", qty=order["filled_qty"], n=1)
        await rig.sync()
        (fill,) = await tr.fills(sessions, row)
        assert (fill.qty, fill.fee, fill.fee_asset) == (D("0.000118113"), D("2.96E-7"), "base")
        assert fill.fee_estimated is True
        stored = await tr.order(sessions, row)
        assert (stored.status, stored.incident) == ("filled", None)
        assert stored.settled_at is not None
        (pos,) = await _positions(sessions)
        assert pos.qty == D("0.000118113") - D("0.000000296")
        assert not await _paused(sessions)
        assert router.unrouted == []
    finally:
        await broker.aclose()


async def test_an_exit_of_the_brokers_holding_books_the_rounding_quantum(
    sessions: async_sessionmaker[AsyncSession], gate: ControlGate
) -> None:
    buy, buy_activity = _fixture_order("0001")
    sell, sell_activity = _fixture_order("0002")
    # The exit asks for the position qty plus the coin-fee quantum: the broker's holding is
    # the buy's qty less its fee, and the sell is rounded up by 1e-9.
    qty = "0.000117818"
    sell = {**sell, "qty": qty, "filled_qty": qty}
    sell_activity = {**sell_activity, "qty": qty, "cum_qty": qty}
    router = Router()
    router.add("GET", "/v2/assets/BTC/USD", 200, probe("0-asset")["json"], repeat=True)
    for o in (buy, sell):
        router.add("GET", f"/v2/orders/{o['id']}", 200, o, repeat=True)
    router.add("GET", ACTIVITIES, 200, [buy_activity])
    router.add("GET", ACTIVITIES, 200, [sell_activity])
    broker = spy(router)
    try:
        rig = _Rig(sessions, gate, broker)
        guard = await rig.ledger.cash_guard()
        account = Account(equity=CASH0, cash=CASH0, buying_power=CASH0)
        assert await rig.ledger.check_cash(account, guard) == "baseline"
        await rig.row(buy, side="buy", qty=buy["filled_qty"], n=1)
        await rig.sync()
        (pos,) = await _positions(sessions)
        assert pos.qty == D("0.000117817")
        sell_row = await rig.row(sell, side="sell", qty=qty, n=2)
        await rig.sync()
        stored = await tr.order(sessions, sell_row)
        assert (stored.status, stored.incident) == ("filled", None)
        assert stored.settled_at is not None
        (pos,) = await _positions(sessions)
        assert pos.qty == D(0)
        assert pos.fee_rounding_qty == D("1E-9")
        assert not await _paused(sessions)
        # Alpaca-like cash: the sell's USD fee one cent lower than the estimate.
        async with sessions() as s:
            booked = list(await s.scalars(select(m.Fill).order_by(m.Fill.id)))
        expected = CASH0 + sum(
            (-f.qty * f.price if f.side == "buy" else f.qty * f.price - f.fee for f in booked),
            D(0),
        )
        assert len(booked) == 2
        cash = Account(equity=CASH0, cash=expected + D("0.01"), buying_power=None)
        assert await rig.ledger.check_cash(cash, await rig.ledger.cash_guard()) == "ok"
        assert router.unrouted == []
    finally:
        await broker.aclose()


async def test_a_short_activities_read_falls_back_and_books(
    sessions: async_sessionmaker[AsyncSession], gate: ControlGate
) -> None:
    order, activity = _fixture_order("0001")
    router = Router()
    router.add("GET", "/v2/assets/BTC/USD", 200, probe("0-asset")["json"], repeat=True)
    router.add("GET", f"/v2/orders/{order['id']}", 200, order, repeat=True)
    router.add("GET", ACTIVITIES, 200, [])  # the order_id read: empty
    router.add("GET", ACTIVITIES, 200, [activity])  # the time read
    broker = spy(router)
    try:
        rig = _Rig(sessions, gate, broker)
        row = await rig.row(order, side="buy", qty=order["filled_qty"], n=1)
        await rig.sync()
        (fill,) = await tr.fills(sessions, row)
        assert (fill.qty, fill.fee_estimated) == (D("0.000118113"), True)
        assert (await tr.order(sessions, row)).settled_at is not None
        queries = [r.url.params for r in router.requests if r.url.path == ACTIVITIES]
        assert "order_id" in queries[0] and "after" not in queries[0]
        assert "after" in queries[1] and "until" in queries[1] and "order_id" not in queries[1]
        assert router.unrouted == []
    finally:
        await broker.aclose()


ORDER_FIELDS = (
    "client_order_id",
    "symbol",
    "side",
    "type",
    "time_in_force",
    "qty",
    "limit_price",
)


async def test_echo_route_copies_the_order_fields_from_the_request() -> None:
    template = {**probe("E-entry")["json"], "symbol": "OTHER", "qty": "9", "limit_price": "9"}
    router = Router()
    router.add("POST", "/v2/orders", 200, template, echo=True)
    router.add("POST", "/v2/orders", 200, template, echo=True)
    http = AlpacaHttp(base_url=PAPER_URL, key_id=KEY, secret_key=SECRET, transport=router.transport)
    try:
        limit = {
            "client_order_id": "cid-1",
            "symbol": "BTC/USD",
            "side": "buy",
            "type": "limit",
            "time_in_force": "ioc",
            "qty": "0.5",
            "limit_price": "70000.5",
        }
        market = {k: v for k, v in limit.items() if k != "limit_price"} | {"type": "market"}
        for body in (limit, market):
            result = await http.post("/orders", "/orders", body)
            assert isinstance(result.body, dict)
            assert {k: result.body[k] for k in ORDER_FIELDS} == {
                **{k: None for k in ORDER_FIELDS},
                **body,
            }
            assert result.body["id"] == template["id"]  # the rest is the queued template
        assert router.unrouted == []
    finally:
        await http.aclose()


async def test_entry_and_exit_200_acks_pass_through_the_engine(
    sessions: async_sessionmaker[AsyncSession], gate: ControlGate
) -> None:
    ack = {**probe("E-entry")["json"], "status": "new", "filled_qty": "0"}
    router = Router()
    router.add(
        "GET",
        "/v2/account",
        200,
        {**ACCOUNT, "equity": "1000", "cash": "1000", "non_marginable_buying_power": "1000"},
        repeat=True,
    )
    router.add("GET", "/v2/positions", 200, [], repeat=True)
    router.add("GET", "/v2/assets/BTC/USD", 200, probe("0-asset")["json"], repeat=True)
    router.add("POST", "/v2/orders", 200, {**ack, "id": ack["id"][:-1] + "1"}, echo=True)
    router.add("POST", "/v2/orders", 200, {**ack, "id": ack["id"][:-1] + "2"}, echo=True)
    broker = spy(router)
    try:
        rig = _Rig(sessions, gate, broker)
        engine = rig.engine
        await seed_baseline(sessions, NOW)  # the day-start equity the entry is measured against
        entry = await engine.check(te.intent(await te.new_cycle(sessions)))
        assert entry.decision.approved and entry.status == "new"
        (buy,) = await te.orders(sessions)
        assert (buy.side, buy.broker_order_id, buy.status) == ("buy", ack["id"][:-1] + "1", "new")
        # A broker holding for the exit.
        router._routes[("GET", "/v2/positions")].clear()
        router.add("GET", "/v2/positions", 200, probe("H-pos-before")["json"], repeat=True)
        exited = await engine.exit(ExitRequest(symbol=BTC, reason="stop"))
        assert exited.decision.approved and exited.status == "new"
        (sell,) = [o for o in await te.orders(sessions) if o.side == "sell"]
        assert (sell.type, sell.broker_order_id, sell.status) == (
            "market",
            ack["id"][:-1] + "2",
            "new",
        )
        assert broker.raised == []
        assert router.unrouted == []
    finally:
        await broker.aclose()
