"""Final orders whose fills stay missing (WP 1.6b spec 6.1, plan calls 5, 6, 13): the read step
detects a shortfall (`risk.fills_pending`), the sync loop's resolver raises `fills_missing` at
`submitted_at + order_resolution_timeout_s`, and the ledger writes it under its third guard.
While it is open (Task 8, plan calls 7 and 14) only the sync loop re-reads it, at most every
30 s and after every other row and the resolver; it holds its symbol, and its fills appearing
book, settle and clear it. A sell row flagged by `repair fills-missing` (Task 11, spec 6.2)
settles from its status alone, also when its fills read fails or hangs.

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
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

import tests.unit.risk.test_engine as te
import tests.unit.risk.test_resolver as tr
from autotrader.broker.base import AssetRules, BrokerError, BrokerOrder, Fill, OrderStatus
from autotrader.broker.sim import FillPlan, FillStep
from autotrader.core.bus import EventBus
from autotrader.core.kill import ControlGate
from autotrader.core.repair import commit, prepare_fills_missing, prepare_oversell
from autotrader.journal import models as m
from autotrader.journal import repo
from autotrader.risk.engine import read_order_status
from autotrader.risk.types import ExitRequest, OrderUpdate, SyncResult

BTC, ETH, NOW, SEC = tr.BTC, tr.ETH, tr.NOW, tr.SEC
Rig = tr.Rig


class Fills(tr.LookupSpy):
    """Hides, fails or hangs `order_fills` per broker order id; `hidden_fills` drops single
    executions by fill id from the read. Records every `get_order` (`reads`), client-id
    lookup (`lookups`) and `order_fills` call (`fill_reads`), and the order of the asset
    rules and fills reads (`trace`: `rules:<symbol>`, `fills:<order id>`)."""

    def __init__(self, **kw: Any) -> None:
        super().__init__(**kw)
        self.hidden: set[str] = set()
        self.failing: set[str] = set()
        self.hanging: set[str] = set()
        self.hidden_fills: set[str] = set()
        self.fill_reads: list[str] = []
        self.trace: list[str] = []
        # Runs inside `order_fills` after the read, before it returns (Codex round 2 P2).
        self.during_read: Callable[[], Awaitable[None]] | None = None
        # Runs when a hanging read is cancelled: a test moves its budget clock by the time
        # the hang spent (Task 8).
        self.after_hang: Callable[[], None] | None = None

    async def asset_rules(self, symbol: str) -> AssetRules:
        self.trace.append(f"rules:{symbol}")
        return await super().asset_rules(symbol)

    async def order_fills(
        self, order_id: str, *, since: datetime | None = None, filled_qty: D | None = None
    ) -> list[Fill]:
        self.fill_reads.append(order_id)
        self.trace.append(f"fills:{order_id}")
        if order_id in self.hanging:
            try:
                await asyncio.Event().wait()
            finally:
                if self.after_hang is not None:
                    self.after_hang()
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


async def hidden_entry(r: Rig, symbol: str = BTC, bar: int = 31) -> tuple[int, str]:
    """An entry that fills at the broker on bar `bar` while its fills stay hidden from the
    read (the sim stamps a submit with its latest bar of any symbol)."""
    result = await r.entry(symbol)
    assert result.decision.approved and result.broker_order_id is not None
    sim(r).hidden.add(result.broker_order_id)
    r.sim.process_bar(tr.bar(bar, symbol))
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


# --- living with an open incident (Task 8, spec 6.1, plan calls 7 and 14) ---------------


async def at(r: Rig, seconds: float) -> SyncResult:
    """One sync pass with the clock at `NOW + seconds` and the budget clock at `seconds`."""
    r.mono.t = seconds
    return await r.sync_at(seconds)


async def open_incident(r: Rig, symbol: str = BTC) -> tuple[int, str]:
    """A hidden entry whose `fills_missing` incident is written by the pass at 80 s, which
    also records the row's read for the 30 s cadence."""
    row, oid = await hidden_entry(r, symbol)
    await at(r, 2)
    await at(r, 80)
    assert (await tr.order(r.sessions, row)).incident == "fills_missing"
    return row, oid


async def later_sell(r: Rig) -> int:
    """A BTC exit journaled after the incident row; its fills are visible."""
    sold = await r.engine.exit(ExitRequest(symbol=BTC, reason="stop"))
    assert sold.order_row_id is not None and sold.status == "new"
    r.sim.process_bar(tr.bar(32, BTC))
    assert r.sim.fills()[-1].order_id == sold.broker_order_id
    return sold.order_row_id


def updated(result: SyncResult) -> list[int]:
    return [u.order_row_id for u in result.updates]


def lean(r: Rig, mono: te.Mono, io_timeout_s: float = 0.05) -> Callable[[], Awaitable[SyncResult]]:
    """A fresh engine (nothing recorded, as after a restart) on the rig's broker, journal and
    clock with a small budget; returns one sync pass through the rig's ledger."""
    engine = te.make_engine_(
        r.sim,
        r.sessions,
        r.gate,
        view=tr.View(),
        clock=r.clock,
        monotonic=mono,
        io_timeout_s=io_timeout_s,
        ledger=r.ledger,
    )

    async def sync() -> SyncResult:
        result = await engine.sync_orders()
        await r.ledger.apply_all(result)
        return result

    return sync


async def test_an_open_fills_missing_row_is_read_at_most_every_30_s(r: Rig) -> None:
    row, oid = await hidden_entry(r)
    await at(r, 2)
    sim(r).reads.clear()
    with capture_logs() as logs:
        await at(r, 80)  # reads it, raises the incident and records the read
        assert sim(r).reads.count(oid) == 1
        assert (await tr.order(r.sessions, row)).incident == "fills_missing"
        for s in range(82, 110, 2):
            result = await at(r, s)
            assert row not in updated(result) and row not in result.failed
        assert sim(r).reads.count(oid) == 1
        read = await r.engine._read(r.mono() + 10)
        assert read.incidents == {row: "fills_missing"} and read.due_incidents == []
        result = await at(r, 110)
        assert sim(r).reads.count(oid) == 2
        assert row in updated(result)
    reminders = [e for e in logs if e["event"] == "risk.order_incident_open"]
    assert reminders[0]["order_rows"] == [{"order_row": row, "reason": "fills_missing"}]
    assert len(reminders) == 1  # 60 s apart: at 80 s only


async def test_a_held_shortfall_is_read_every_30_s_and_never_named_an_incident(r: Rig) -> None:
    """A shortfall row behind an earlier incident row on its symbol: its update never books,
    so its journal status never turns final and the ledger never writes `fills_missing` on it.
    It keeps the 30 s cadence (also in `check()`, which still blocks its symbol), a failed
    read does not restart it, the reminder names only the incident the journal holds, and once
    nothing is ahead of it the next pass reads it."""
    first = await tr.insert_row(r.sessions, cid=None)  # no ownership proof: an incident at once
    row, oid = await gtc_row(r)
    sim(r).hidden.add(oid)
    r.sim.process_bar(tr.bar(31, BTC))
    assert (await r.sim.get_order(oid)).status == "filled"
    for s in range(2, 80, 2):  # inside the bound: read every pass, as any row
        await at(r, s)
    held = await tr.order(r.sessions, first)
    assert held.incident is not None
    sim(r).reads.clear()

    async def passes(seconds: range, reads: int) -> None:
        for s in seconds:
            await at(r, s)
        assert sim(r).reads.count(oid) == reads

    with capture_logs() as logs:
        await passes(range(80, 110, 2), 1)  # read at 80 s only
        r.engine._incident_logged_at = None  # the reminder is due on the 110 s read pass
        await passes(range(110, 140, 2), 2)
        assert r.engine._fills_missing_read_at == {row: 110.0}  # kept across passes
        sim(r).failing.add(oid)
        await passes(range(140, 142, 2), 3)  # a failed read records nothing
        assert r.engine._fills_missing_read_at == {row: 110.0}
        sim(r).failing.discard(oid)
        await passes(range(142, 172, 2), 4)  # still due at 142 s, then 30 s again
        r.mono.t, r.clock.now = 171, NOW + 171 * SEC  # inside the 30 s
        btc = await r.entry(BTC)
        assert not btc.decision.approved
        assert not btc.decision.reasons[0].startswith("state unavailable")
        assert sim(r).reads.count(oid) == 4  # check() did not read it either
        r.mono.t, r.clock.now = 173, NOW + 173 * SEC  # due: check() reads it and records it
        assert not (await r.entry(BTC)).decision.approved
        assert sim(r).reads.count(oid) == 5
        assert r.engine._fills_missing_read_at == {row: 173.0}
        await passes(range(174, 176, 2), 5)
    kept = await tr.order(r.sessions, row)
    assert (kept.status, kept.incident, kept.filled_qty) == ("new", None, D(0))
    reminders = [e for e in logs if e["event"] == "risk.order_incident_open"]
    assert len(reminders) >= 2 and all(
        e["order_rows"] == [{"order_row": first, "reason": held.incident}] for e in reminders
    )
    async with r.sessions() as s_:  # the earlier row is resolved: nothing is ahead any more
        await s_.execute(
            update(m.Order).where(m.Order.id == first).values(settled_at=NOW + 175 * SEC)
        )
        await s_.commit()
    await passes(range(176, 178, 2), 6)  # read on the very next pass
    assert (await tr.order(r.sessions, row)).status == "filled"


async def test_a_shortfall_whose_booking_raises_keeps_failing_check(r: Rig) -> None:
    """Nothing is ahead of it, so it is not held: a past-bound shortfall whose booking raises
    is read on every `check()` and keeps rejecting entries on every symbol (fail closed)."""
    row, _ = await hidden_entry(r)
    book = r.ledger.apply

    async def apply(u: OrderUpdate) -> Any:
        if u.order_row_id == row:
            raise RuntimeError("journal fault")
        return await book(u)

    r.ledger.apply = apply  # type: ignore[method-assign, assignment]
    await at(r, 80)  # first read past the bound: stamped; its booking raises
    assert (await tr.order(r.sessions, row)).status != "filled"
    for s in (82, 100):
        r.mono.t, r.clock.now = s, NOW + s * SEC
        eth = await r.entry(ETH)
        assert not eth.decision.approved
        assert eth.decision.reasons[0].startswith("state unavailable"), eth.decision.reasons


async def test_a_shortfall_behind_a_row_that_books_is_not_held(r: Rig) -> None:
    """An earlier unsettled row on the symbol that gets an update (a resting GTC buy, a noop
    every pass) holds nothing in the ledger, so the shortfall behind it is not held: read every
    pass, its raising booking keeps rejecting entries on every symbol (fail closed)."""
    ack = await r.sim.submit_order(
        BrokerOrder(
            symbol=BTC,
            side="buy",
            qty=D("0.5"),
            type="limit",
            limit_price=D("10"),  # far below the market: it rests
            time_in_force="gtc",
        )
    )
    first = await tr.insert_row(
        r.sessions,
        cid=None,
        status="new",
        type_="limit",
        limit_price=D("10"),
        broker_order_id=ack.order_id,
    )
    row, oid = await gtc_row(r)
    sim(r).hidden.add(oid)
    r.sim.process_bar(tr.bar(32, BTC))
    assert (await r.sim.get_order(ack.order_id)).status == "new"
    assert (await r.sim.get_order(oid)).status == "filled"
    book = r.ledger.apply

    async def apply(u: OrderUpdate) -> Any:
        if u.order_row_id == row:
            raise RuntimeError("journal fault")
        return await book(u)

    r.ledger.apply = apply  # type: ignore[method-assign, assignment]
    await at(r, 80)  # first read past the bound: stamped; its booking raises
    assert (await tr.order(r.sessions, first)).incident is None
    assert row in r.engine._fills_missing_read_at
    for s in (82, 84, 100, 111):
        r.mono.t, r.clock.now = s, NOW + s * SEC
        eth = await r.entry(ETH)
        assert not eth.decision.approved, s
        assert eth.decision.reasons[0].startswith("state unavailable"), eth.decision.reasons


async def test_it_holds_its_symbol_on_every_pass_also_on_a_noop(r: Rig) -> None:
    row, _ = await open_incident(r)
    # A later BTC buy (journaled, fills visible): unlike a sell, nothing else defers it.
    later, _ = await gtc_row(r)
    r.sim.process_bar(tr.bar(32, BTC))
    for s in range(82, 142, 2):  # skipped passes and the read passes at 110 s and 140 s
        result = await at(r, s)
        assert await tr.fills(r.sessions, later) == []
        assert (await tr.order(r.sessions, later)).settled_at is None
        if s in (110, 140):
            assert row in updated(result)  # read and applied: nothing to book (noop)
    assert (await tr.order(r.sessions, row)).incident == "fills_missing"


async def test_its_fills_appearing_book_settle_and_clear_the_incident(r: Rig) -> None:
    row, oid = await open_incident(r)
    sell = await later_sell(r)
    sim(r).hidden.discard(oid)
    with capture_logs() as logs:
        await at(r, 110)
    cleared = await tr.order(r.sessions, row)
    assert cleared.settled_at is not None
    assert (cleared.incident, cleared.incident_at) == (None, None)
    assert [f.broker_fill_id for f in await tr.fills(r.sessions, row)] == [f"{oid}:1"]
    (event,) = await tr.events(r.sessions, "OrderIncidentCleared")
    assert event.payload["order_row_id"] == row
    assert (event.payload["reason"], event.payload["broker_order_id"]) == ("fills_missing", oid)
    (line,) = [e for e in logs if e["event"] == "risk.order_incident_cleared"]
    assert (line["log_level"], line["order_row"], line["reason"]) == ("info", row, "fills_missing")
    assert await tr.fills(r.sessions, sell) == []  # held on the pass that cleared it (call 7)
    await at(r, 112)
    assert (await tr.order(r.sessions, sell)).settled_at is not None
    assert len(await tr.fills(r.sessions, sell)) == 1


async def test_a_buy_row_stays_open_with_nothing_booked_while_fills_stay_missing(
    r: Rig,
) -> None:
    row, oid = await open_incident(r)
    sim(r).reads.clear()
    rig = r
    for s in (120, 160, 200, 240, 280):  # five read passes over 200 s
        if s == 200:
            rig = rig.restart()
        await at(rig, s)
        kept = await tr.order(r.sessions, row)
        assert (kept.incident, kept.settled_at, kept.filled_qty) == ("fills_missing", None, D(0))
        assert await tr.fills(r.sessions, row) == []
        async with r.sessions() as s_:
            assert await repo.open_position_symbols(s_) == set()
    assert sim(r).reads == [oid] * 5  # every pass was due


async def test_check_never_reads_an_open_fills_missing_row(r: Rig) -> None:
    row, oid = await open_incident(r)
    r.mono.t, r.clock.now = 110, NOW + 110 * SEC  # the row is due
    sim(r).reads.clear()
    sim(r).fill_reads.clear()
    eth = await r.entry(ETH)
    assert eth.decision.approved, eth.decision.reasons
    btc = await r.entry(BTC)
    assert not btc.decision.approved
    assert not btc.decision.reasons[0].startswith("state unavailable")
    assert oid not in sim(r).reads and oid not in sim(r).fill_reads
    assert r.engine._fills_missing_read_at == {row: 80.0}  # check() records nothing


async def test_a_hanging_incident_reread_does_not_starve_a_healthy_order(r: Rig) -> None:
    btc_row, btc_oid = await open_incident(r)
    eth = await r.entry(ETH)
    assert eth.order_row_id is not None and eth.order_row_id > btc_row
    r.sim.process_bar(tr.bar(32, ETH))
    sim(r).hanging.add(btc_oid)
    r.clock.now = NOW + 82 * SEC
    result = await lean(r, te.Mono())()
    assert eth.order_row_id in updated(result)
    assert result.failed == (btc_row,)
    assert (await tr.order(r.sessions, eth.order_row_id)).settled_at is not None
    assert btc_oid in sim(r).fill_reads  # the incident read did start, and hung


async def test_a_hanging_incident_reread_does_not_starve_the_resolver(r: Rig) -> None:
    btc_row, btc_oid = await open_incident(r)
    cid = await tr.next_entry_cid(r.sessions)
    ack = await r.sim.submit_order(
        BrokerOrder(symbol=ETH, side="buy", qty=D("0.01"), type="market", client_order_id=cid)
    )
    submitted = tr.bar(31, ETH).ts  # the sim's created_at: its latest bar
    eth_row = await tr.insert_row(r.sessions, cid=cid, symbol=ETH, submitted_at=submitted)
    sim(r).hanging.add(btc_oid)
    mono = te.Mono()
    sim(r).after_hang = lambda: setattr(mono, "t", mono.t + 0.05)  # the hang spends it all
    r.clock.now = submitted + 90 * SEC  # past the ETH row's bound: unlooked-up = incident
    result = await lean(r, mono)()
    assert tr.actions(result) == [(eth_row, "link", None)]
    (link,) = result.resolutions
    assert link.broker_order_id == ack.order_id
    assert result.failed == (btc_row,)
    assert (await tr.order(r.sessions, btc_row)).incident == "fills_missing"
    assert btc_oid in sim(r).fill_reads  # the incident read ran after the lookup


async def test_a_spent_budget_leaves_unattempted_incident_reads_due(r: Rig) -> None:
    btc_row, btc_oid = await hidden_entry(r)
    eth_row, eth_oid = await hidden_entry(r, ETH, bar=32)
    await at(r, 2)
    await at(r, 80)
    for row in (btc_row, eth_row):
        assert (await tr.order(r.sessions, row)).incident == "fills_missing"
    sim(r).hidden.discard(eth_oid)
    sim(r).hanging.add(btc_oid)
    mono = te.Mono()
    sim(r).after_hang = lambda: setattr(mono, "t", mono.t + 0.05)
    sync = lean(r, mono)
    sim(r).reads.clear()
    r.clock.now = NOW + 82 * SEC
    first = await sync()
    assert first.failed == (btc_row, eth_row)
    assert sim(r).reads == [btc_oid]  # no broker call for ETH: the budget was spent
    mono.t += 2
    r.clock.now = NOW + 84 * SEC
    second = await sync()
    assert sim(r).reads == [btc_oid, eth_oid]  # BTC is not due again, ETH still is
    assert second.failed == ()
    cleared = await tr.order(r.sessions, eth_row)
    assert cleared.settled_at is not None and cleared.incident is None
    assert len(await tr.fills(r.sessions, eth_row)) == 1


async def test_its_failing_read_is_failed_and_never_a_type_b_candidate(r: Rig) -> None:
    row, oid = await open_incident(r)
    r.sim.forget(oid)
    with capture_logs() as logs:
        result = await at(r, 110)
    assert result.failed == (row,)
    assert tr.actions(result) == []  # no start_clock, no incident
    assert sim(r).lookups == []
    assert r.engine._status_unknown == set()
    kept = await tr.order(r.sessions, row)
    assert (kept.incident, kept.resolve_since) == ("fills_missing", None)
    assert [e["order_row"] for e in logs if e["event"] == "risk.order_sync_failed"] == [row]


async def test_a_restart_neither_delays_nor_resets_fills_missing(r: Rig) -> None:
    """Review Focus 3."""
    row, oid = await hidden_entry(r)
    await at(r, 2)
    await at(r, 60)
    first = r.restart()  # (a) inside the window: the bound counts from submitted_at
    assert fills_missing(await at(first, 80)) == [row]
    assert (await tr.order(r.sessions, row)).incident == "fills_missing"
    await at(first, 82)
    second = first.restart()  # (b) with the incident open: no read recorded
    sim(r).reads.clear()
    result = await at(second, 84)
    assert sim(r).reads == [oid]
    assert row in updated(result)


async def test_a_fills_missing_sell_oversell_is_repaired_by_repair_oversell(r: Rig) -> None:
    entry, _ = await tr.acked_entry(r)
    r.sim.process_bar(tr.bar(31, BTC))
    await at(r, 2)
    assert (await tr.order(r.sessions, entry)).settled_at is not None
    await r.sim.submit_order(  # coins bought outside the journal, above the min notional
        BrokerOrder(symbol=BTC, side="buy", qty=D("0.05"), type="market", client_order_id="x-1")
    )
    r.sim.process_bar(tr.bar(32, BTC))
    sold = await r.engine.exit(ExitRequest(symbol=BTC, reason="stop"))  # submitted at +2 s
    assert sold.order_row_id is not None and sold.broker_order_id is not None
    sell, oid = sold.order_row_id, sold.broker_order_id
    sim(r).hidden.add(oid)
    r.sim.process_bar(tr.bar(33, BTC))
    await at(r, 4)
    await at(r, 82)
    assert (await tr.order(r.sessions, sell)).incident == "fills_missing"
    sim(r).hidden.discard(oid)
    await at(r, 112)  # the late fill sells more than the position: rolled back
    async with r.sessions() as s:
        assert await repo.last_anomaly_kinds(s, [sell]) == {sell: "oversell"}
    kept = await tr.order(r.sessions, sell)
    assert (kept.incident, kept.settled_at) == ("fills_missing", None)
    assert await tr.fills(r.sessions, sell) == []
    plan = await prepare_oversell(r.sessions, sell)
    await commit(EventBus(r.sessions), plan, evidence="checked", operator="op", now=r.clock.now)
    await at(r, 142)
    booked = await tr.order(r.sessions, sell)
    assert booked.settled_at is not None and booked.excess_external
    assert (booked.incident, booked.incident_at) == (None, None)
    (external,) = await tr.events(r.sessions, "ExternalHoldingSold")
    assert external.payload["external_qty"] == "0.05"
    assert len(await tr.events(r.sessions, "OrderIncidentCleared")) == 1


# --- a flagged row (Task 11, spec 6.2 "Reading a flagged row", plan call 14) -------------


async def flagged_sell(r: Rig) -> tuple[int, str]:
    """An exit whose fills stay hidden: `fills_missing` by the pass at 82 s, which also
    records its read (so it is due again at 112 s), then flagged by `repair fills-missing`
    (`prepare_fills_missing` + `commit`) reading the rig's broker."""
    entry, _ = await tr.acked_entry(r)
    r.sim.process_bar(tr.bar(31, BTC))
    await at(r, 2)
    assert (await tr.order(r.sessions, entry)).settled_at is not None
    sold = await r.engine.exit(ExitRequest(symbol=BTC, reason="stop"))  # submitted at +2 s
    assert sold.order_row_id is not None and sold.broker_order_id is not None
    row, oid = sold.order_row_id, sold.broker_order_id
    sim(r).hidden.add(oid)
    r.sim.process_bar(tr.bar(32, BTC))
    assert (await r.sim.get_order(oid)).status == "filled"
    await at(r, 4)
    await at(r, 82)
    assert (await tr.order(r.sessions, row)).incident == "fills_missing"

    async def read(broker_id: str) -> OrderStatus:
        return await read_order_status(r.sim, broker_id, timeout_s=1.0)

    plan = await prepare_fills_missing(r.sessions, row, read)
    await commit(EventBus(r.sessions), plan, evidence="broker UI", operator="op", now=r.clock.now)
    assert (await tr.order(r.sessions, row)).fills_override
    return row, oid


async def assert_settled_by_override(r: Rig, row: int, oid: str) -> None:
    settled = await tr.order(r.sessions, row)
    assert settled.settled_at is not None
    assert (settled.incident, settled.incident_at) == (None, None)
    (fill,) = await tr.fills(r.sessions, row)
    assert fill.broker_fill_id == f"override:{oid}"
    assert fill.qty == (await r.sim.get_order(oid)).filled_qty
    assert await tr.events(r.sessions, "LedgerAnomaly") == []


def unread(logs: list[MutableMapping[str, Any]]) -> list[MutableMapping[str, Any]]:
    return [e for e in logs if e["event"] == "risk.override_fills_unread"]


async def test_a_flagged_row_settles_from_the_status_alone(r: Rig) -> None:
    row, oid = await flagged_sell(r)
    with capture_logs() as logs:
        early = await at(r, 111)  # read at 82 s: not due yet
        assert row not in updated(early) and row not in early.failed
        result = await at(r, 112)
    (update_,) = [u for u in result.updates if u.order_row_id == row]
    status = await r.sim.get_order(oid)
    assert status.avg_fill_price is not None
    assert (update_.status, update_.fills, update_.avg_fill_price) == (
        "filled",
        (),
        status.avg_fill_price,
    )
    assert result.failed == ()
    assert unread(logs) == []  # an empty read is no failure
    await assert_settled_by_override(r, row, oid)


async def test_a_flagged_row_settles_when_order_fills_raises(r: Rig) -> None:
    row, oid = await flagged_sell(r)
    sim(r).failing.add(oid)
    sim(r).fill_reads.clear()
    with capture_logs() as logs:
        result = await at(r, 112)
    assert result.failed == ()
    assert sim(r).fill_reads == [oid]
    (line,) = unread(logs)
    assert (line["log_level"], line["order_row"], line["error"]) == (
        "warning",
        row,
        "BrokerError",
    )
    await assert_settled_by_override(r, row, oid)


async def test_a_flagged_row_settles_when_order_fills_hangs_to_the_deadline(r: Rig) -> None:
    row, oid = await flagged_sell(r)
    sim(r).hanging.add(oid)
    sim(r).trace.clear()
    r.clock.now = NOW + 84 * SEC
    with capture_logs() as logs:
        # a fresh engine: nothing recorded, so the row is due at once; its budget clock
        # stays put, so `_within` gives the hang the whole 0.05 s
        result = await lean(r, te.Mono())()
    assert result.failed == ()
    assert sim(r).trace == [f"rules:{BTC}", f"fills:{oid}"]  # rules before the fills read
    (line,) = unread(logs)
    assert (line["log_level"], line["order_row"], line["error"]) == (
        "warning",
        row,
        "TimeoutError",
    )
    await assert_settled_by_override(r, row, oid)


async def test_a_flagged_row_whose_get_order_fails_stays_failed(r: Rig) -> None:
    row, oid = await flagged_sell(r)
    r.sim.forget(oid)
    sim(r).fill_reads.clear()
    with capture_logs() as logs:
        result = await at(r, 112)
    assert result.failed == (row,)
    assert oid not in sim(r).fill_reads
    assert unread(logs) == []
    kept = await tr.order(r.sessions, row)
    assert (kept.incident, kept.settled_at, kept.fills_override) == ("fills_missing", None, True)
    assert await tr.fills(r.sessions, row) == []


async def test_a_settled_row_is_not_read_again(r: Rig) -> None:
    row, oid = await flagged_sell(r)
    await at(r, 112)
    await assert_settled_by_override(r, row, oid)
    sim(r).reads.clear()
    sim(r).fill_reads.clear()
    for s in (142, 172, 202):
        result = await at(r, s)
        assert row not in updated(result) and row not in result.failed
    assert oid not in sim(r).reads and oid not in sim(r).fill_reads


async def test_a_stale_real_fill_update_after_the_override_settled_is_ignored(r: Rig) -> None:
    row, oid = await flagged_sell(r)
    flagged = await tr.order(r.sessions, row)
    sim(r).hidden.discard(oid)
    captured = await r.engine._read_order(flagged, oid, {}, r.mono() + 10)
    assert [f.fill_id for f in captured.fills] == [f"{oid}:1"]
    sim(r).hidden.add(oid)
    await at(r, 112)
    await assert_settled_by_override(r, row, oid)
    with capture_logs() as logs:
        await r.ledger.apply_all(SyncResult(updates=(captured,)))  # (a) settled: skipped
        assert [e for e in logs if e["event"] == "ledger.late_fill_after_override"] == []
        assert await r.ledger.apply(captured) == "noop"  # (b) direct
    (line,) = [e for e in logs if e["event"] == "ledger.late_fill_after_override"]
    assert (line["log_level"], line["order_row"], line["fill_ids"]) == (
        "warning",
        row,
        [f"{oid}:1"],
    )
    await assert_settled_by_override(r, row, oid)  # nothing booked, no anomaly (no pause)


async def test_an_incident_row_without_a_broker_id_fails_without_a_broker_call(r: Rig) -> None:
    row = await tr.insert_row(r.sessions, cid=None, status="filled")
    async with r.sessions() as s:
        await s.execute(
            update(m.Order)
            .where(m.Order.id == row)
            .values(incident="fills_missing", incident_at=NOW)
        )
        await s.commit()
    with capture_logs() as logs:
        result = await at(r, 2)
    assert result.failed == (row,)
    assert sim(r).reads == [] and sim(r).fill_reads == []
    (line,) = [e for e in logs if e["event"] == "risk.order_sync_failed"]
    assert (line["log_level"], line["order_row"], line["error"]) == (
        "error",
        row,
        "no broker order id",
    )
