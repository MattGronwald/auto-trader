"""Final orders whose fills stay missing (WP 1.6b spec 6.1, plan calls 5, 6, 13): the read step
detects a shortfall (`risk.fills_pending`), the sync loop's resolver raises `fills_missing` at
`submitted_at + order_resolution_timeout_s`, and the ledger writes it under its third guard.

Reuses the order resolver rig (`tests/unit/risk/test_resolver.py`): SimBroker, a migrated
SQLite journal, the engine `Clock`/`Mono`, and `ledger.apply_all(await engine.sync_orders())`
as one sync pass. The rig's clock starts at `NOW`, so an entry's `submitted_at` is `NOW` and its
bound is `NOW + 80 s`.
"""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, MutableMapping
from datetime import datetime
from decimal import Decimal as D
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

import tests.unit.risk.test_engine as te
import tests.unit.risk.test_resolver as tr
from autotrader.broker.base import BrokerError, BrokerOrder, Fill
from autotrader.broker.sim import FillPlan, FillStep, SimBroker
from autotrader.core.kill import ControlGate
from autotrader.journal import models as m
from autotrader.journal import repo
from autotrader.risk.types import OrderUpdate, SyncResult

BTC, ETH, NOW, SEC = tr.BTC, tr.ETH, tr.NOW, tr.SEC
Rig = tr.Rig


class Fills(SimBroker):
    """Hides, fails or hangs `order_fills` per broker order id; `hidden_fills` drops single
    executions by fill id from the read."""

    def __init__(self, **kw: Any) -> None:
        super().__init__(**kw)
        self.hidden: set[str] = set()
        self.failing: set[str] = set()
        self.hanging: set[str] = set()
        self.hidden_fills: set[str] = set()
        # Runs inside `order_fills` after the read, before it returns (Codex round 2 P2).
        self.during_read: Callable[[], Awaitable[None]] | None = None

    async def order_fills(
        self, order_id: str, *, since: datetime | None = None, filled_qty: D | None = None
    ) -> list[Fill]:
        if order_id in self.hanging:
            await asyncio.Event().wait()
        if order_id in self.failing:
            raise BrokerError("fills read failed")
        if order_id in self.hidden:
            return []
        read = [
            f for f in await super().order_fills(order_id) if f.fill_id not in self.hidden_fills
        ]
        if self.during_read is not None:
            await self.during_read()
        return read


@pytest.fixture
def db_url(tmp_path: Path) -> str:
    return tr.migrated(tmp_path / "a.db")


@pytest.fixture
async def sessions(db_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    async for s in tr._journal(db_url):
        yield s


@pytest.fixture
def gate(tmp_path: Path, sessions: async_sessionmaker[AsyncSession]) -> ControlGate:
    return ControlGate(tmp_path / "KILL", sessions)


@pytest.fixture
def r(sessions: async_sessionmaker[AsyncSession], gate: ControlGate) -> Rig:
    return tr.rig(tr.make_sim(Fills), sessions, gate)


def sim(r: Rig) -> Fills:
    assert isinstance(r.sim, Fills)
    return r.sim


async def hidden_entry(r: Rig, symbol: str = BTC) -> tuple[int, str]:
    """An entry that fills at the broker while its fills stay hidden from the read."""
    result = await r.entry(symbol)
    assert result.decision.approved and result.broker_order_id is not None
    sim(r).hidden.add(result.broker_order_id)
    r.sim.process_bar(tr.bar(31, symbol))
    assert (await r.sim.get_order(result.broker_order_id)).status == "filled"
    assert result.order_row_id is not None
    return result.order_row_id, result.broker_order_id


def fills_missing(result: SyncResult) -> list[int]:
    return [x.order_row_id for x in result.resolutions if x.reason == "fills_missing"]


def pending_logs(logs: list[MutableMapping[str, Any]]) -> list[MutableMapping[str, Any]]:
    return [e for e in logs if e["event"] == "risk.fills_pending"]


async def gtc_row(r: Rig, *plan: FillStep) -> tuple[int, str]:
    """A GTC limit buy on the sim (not `r.entry()`: entries are IOC, so a partial fill ends
    canceled), journaled as already linked (a dry run). `plan` scripts its slices."""
    if plan:
        r.sim.script(BTC, "buy", FillPlan(plan))
    ack = await r.sim.submit_order(
        BrokerOrder(
            symbol=BTC,
            side="buy",
            qty=D("0.01"),
            type="limit",
            limit_price=D("101"),
            time_in_force="gtc",
        )
    )
    row = await tr.insert_row(
        r.sessions,
        cid=None,
        status="new",
        type_="limit",
        limit_price=D("101"),
        broker_order_id=ack.order_id,
    )
    return row, ack.order_id


async def a_booked_then_b_canceled(r: Rig) -> tuple[int, str]:
    """A GTC order fills A (booked by a pass), then B, then is canceled: final with A + B."""
    row, oid = await gtc_row(r, D("0.4"), D("0.4"))
    r.sim.process_bar(tr.bar(31, BTC))  # A
    await r.sync_at(2)
    assert [f.broker_fill_id for f in await tr.fills(r.sessions, row)] == [f"{oid}:1"]
    r.sim.process_bar(tr.bar(32, BTC))  # B
    await r.sim.cancel_order(oid)
    final = await r.sim.get_order(oid)
    assert (final.status, final.filled_qty) == ("canceled", D("0.008"))
    return row, oid


# --- detection --------------------------------------------------------------------------


async def test_a_final_shortfall_warns_and_raises_no_incident_before_the_bound(r: Rig) -> None:
    row, oid = await hidden_entry(r)
    with capture_logs() as logs:
        result = await r.sync_at(10)
        await r.sync_at(12)  # same monotonic second: not logged again
        r.mono.t += 60
        await r.sync_at(14)
    assert fills_missing(result) == []
    kept = await tr.order(r.sessions, row)
    assert (kept.settled_at, kept.incident, kept.status) == (None, None, "filled")
    pending = pending_logs(logs)
    assert len(pending) == 2
    assert pending[0]["log_level"] == "warning"
    assert {
        k: pending[0][k] for k in ("order_row", "broker_order_id", "filled_qty", "seen_qty")
    } == {
        "order_row": row,
        "broker_order_id": oid,
        "filled_qty": str(kept.qty),
        "seen_qty": "0",
    }


async def test_fills_missing_is_raised_80_s_after_submitted_at(r: Rig) -> None:
    row, oid = await hidden_entry(r)
    await r.sync_at(2)  # books the final status
    assert (await tr.order(r.sessions, row)).status == "filled"
    assert fills_missing(await r.sync_at(79)) == []
    assert (await tr.order(r.sessions, row)).incident is None
    with capture_logs() as logs:
        result = await r.sync_at(80)
    (decision,) = [x for x in result.resolutions if x.reason == "fills_missing"]
    assert (decision.order_row_id, decision.action, decision.broker_order_id, decision.at) == (
        row,
        "incident",
        oid,
        NOW + 80 * SEC,
    )
    marked = await tr.order(r.sessions, row)
    assert (marked.incident, marked.incident_at, marked.settled_at) == (
        "fills_missing",
        NOW + 80 * SEC,
        None,
    )
    (event,) = await tr.events(r.sessions, "OrderIncident")
    assert (event.payload["reason"], event.payload["broker_order_id"]) == ("fills_missing", oid)
    (reminder,) = [e for e in logs if e["event"] == "risk.order_incident_open"]
    assert reminder["order_rows"] == [{"order_row": row, "reason": "fills_missing"}]


async def test_a_first_final_read_past_the_bound_raises_one_pass_later(r: Rig) -> None:
    row, _ = await hidden_entry(r)  # plan call 13: no pass before 90 s (e.g. a restart)
    first = await r.sync_at(90)
    assert fills_missing(first) == [row]  # decided, but the journal row is not final yet
    booked = await tr.order(r.sessions, row)
    assert (booked.status, booked.incident) == ("filled", None)
    assert await tr.events(r.sessions, "OrderIncident") == []
    await r.sync_at(92)
    assert (await tr.order(r.sessions, row)).incident == "fills_missing"


async def test_check_reads_but_never_raises_fills_missing(r: Rig) -> None:
    row, _ = await hidden_entry(r)
    await r.sync_at(2)
    r.clock.now = NOW + 120 * SEC
    r.mono.t += 60  # past the rate limit of the pass's own `risk.fills_pending`
    with capture_logs() as logs:
        btc = await r.entry(BTC)
    assert not btc.decision.approved
    assert not btc.decision.reasons[0].startswith("state unavailable")
    assert len(pending_logs(logs)) == 1  # check() read it
    assert (await tr.order(r.sessions, row)).incident is None
    assert await tr.events(r.sessions, "OrderIncident") == []


async def test_a_caught_up_row_is_no_candidate(r: Rig) -> None:
    row, oid = await hidden_entry(r)
    await r.sync_at(2)
    sim(r).hidden.discard(oid)  # the fills become visible before the bound
    await r.sync_at(40)
    assert (await tr.order(r.sessions, row)).settled_at is not None
    with capture_logs() as logs:
        assert fills_missing(await r.sync_at(80)) == []
    assert pending_logs(logs) == []
    assert await tr.events(r.sessions, "OrderIncident") == []


async def test_a_read_that_omits_a_booked_fill_but_brings_the_rest_is_no_candidate(
    r: Rig,
) -> None:
    row, oid = await a_booked_then_b_canceled(r)
    sim(r).hidden_fills.add(f"{oid}:1")  # the read returns only B
    with capture_logs() as logs:
        result = await r.sync_at(85)
    assert fills_missing(result) == []
    assert pending_logs(logs) == []
    assert await tr.events(r.sessions, "OrderIncident") == []
    ids = sorted(f.broker_fill_id for f in await tr.fills(r.sessions, row))
    assert ids == [f"{oid}:1", f"{oid}:2"]
    assert (await tr.order(r.sessions, row)).settled_at is not None


async def test_a_read_that_omits_a_booked_fill_and_a_new_one_is_a_candidate(r: Rig) -> None:
    row, oid = await a_booked_then_b_canceled(r)
    sim(r).hidden_fills.add(f"{oid}:2")  # the read brings nothing new
    with capture_logs() as logs:
        assert fills_missing(await r.sync_at(79)) == []
    (pending,) = pending_logs(logs)
    assert (pending["filled_qty"], pending["seen_qty"]) == ("0.008", "0.004")
    assert fills_missing(await r.sync_at(80)) == [row]
    assert (await tr.order(r.sessions, row)).incident == "fills_missing"


async def test_a_fill_booked_during_the_broker_read_is_no_shortfall(r: Rig) -> None:
    row, _ = await a_booked_then_b_canceled(r)
    a, b = r.sim.fills()

    async def book_b() -> None:  # the ledger books B while the engine waits on the read
        sim(r).during_read = None
        update = OrderUpdate(
            order_row_id=row,
            status="canceled",
            filled_qty=a.qty + b.qty,
            fills=(b,),
            min_qty=te.RULES.min_qty,
            fees=te.FEES,
        )
        assert await r.ledger.apply(update) == "applied"

    sim(r).during_read = book_b
    with capture_logs() as logs:
        result = await r.sync_at(85)
    assert sim(r).during_read is None  # the hook ran
    assert fills_missing(result) == []
    assert pending_logs(logs) == []
    assert await tr.events(r.sessions, "OrderIncident") == []
    assert (await tr.order(r.sessions, row)).settled_at is not None


async def test_booked_fills_maps_each_fill_id_to_its_qty(r: Rig) -> None:
    mine = await tr.insert_row(r.sessions, cid=None, status="new", broker_order_id="b-1")
    other = await tr.insert_row(r.sessions, cid=None, status="new", broker_order_id="b-2")
    async with r.sessions() as s:
        for row, fid, qty in ((mine, "f-1", "0.004"), (mine, "f-2", "0.003"), (other, "f-3", "1")):
            s.add(
                m.Fill(
                    order_id=row,
                    broker_fill_id=fid,
                    side="buy",
                    fee_asset="quote",
                    qty=D(qty),
                    price=D("100"),
                    fee=D(0),
                    ts=NOW,
                )
            )
        await s.commit()
    async with r.sessions() as s:
        assert await repo.booked_fills(s, mine) == {"f-1": D("0.004"), "f-2": D("0.003")}
        assert await repo.booked_fills(s, 999) == {}


async def test_a_non_final_shortfall_is_no_candidate(r: Rig) -> None:
    row, oid = await gtc_row(r, D("0.4"))
    sim(r).hidden.add(oid)
    r.sim.process_bar(tr.bar(31, BTC))
    assert (await r.sim.get_order(oid)).status == "partially_filled"
    with capture_logs() as logs:
        await r.sync_at(2)
        result = await r.sync_at(85)
    assert fills_missing(result) == []
    assert pending_logs(logs) == []
    assert (await tr.order(r.sessions, row)).incident is None


async def test_a_failing_read_is_failed_not_a_shortfall(r: Rig) -> None:
    row, oid = await hidden_entry(r)
    sim(r).hidden.discard(oid)
    sim(r).failing.add(oid)
    with capture_logs() as logs:
        result = await r.sync_at(85)
    assert result.failed == (row,)
    assert fills_missing(result) == []
    assert pending_logs(logs) == []
    assert (await tr.order(r.sessions, row)).incident is None


async def test_entries_on_other_symbols_go_on(r: Rig) -> None:
    row, _ = await hidden_entry(r)
    await r.sync_at(2)
    await r.sync_at(80)
    assert (await tr.order(r.sessions, row)).incident == "fills_missing"
    r.clock.now = NOW + 82 * SEC
    btc = await r.entry(BTC)
    assert not btc.decision.approved
    assert not btc.decision.reasons[0].startswith("state unavailable")
    eth = await r.entry(ETH)
    assert eth.decision.approved, eth.decision.reasons
