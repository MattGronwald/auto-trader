"""Order reads that fail deterministically (WP 1.6d-1 spec 4.1, plan calls 6-8): a direct read
whose answer cannot be used (`MalformedResponse` from `get_order` or `order_fills`) makes a
linked row a type (b) candidate, evidence of that sync pass only; at the bound it becomes the
incident `unreadable_order`, which books, is re-read every 30 s and clears itself like
`fills_missing`. `risk.order_sync_failed` logs its traceback once per row and exception type,
then at most once per 60 s per row.

Reuses the order resolver rig (`tests/unit/risk/test_resolver.py`): SimBroker, a migrated
SQLite journal, the engine `Clock`/`Mono`, and `ledger.apply_all(await engine.sync_orders())`
as one sync pass. The rig's clock starts at `NOW`, so an entry's `submitted_at` is `NOW`.
"""

import asyncio
from collections.abc import AsyncIterator, MutableMapping
from datetime import datetime
from decimal import Decimal as D
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

import tests.unit.risk.test_engine as te
import tests.unit.risk.test_resolver as tr
from autotrader.broker.base import (
    Account,
    AssetRules,
    BrokerError,
    BrokerOrder,
    BrokerOrderView,
    Fill,
    MalformedResponse,
    OrderNotFound,
    OrderStatus,
    UnknownOrderStatus,
)
from autotrader.broker.sim import FillPlan, SimBroker
from autotrader.core.bus import EventBus
from autotrader.core.kill import ControlGate
from autotrader.core.ledger import CashGuard, CashResult, Ledger, verify_unit
from autotrader.core.repair import commit, prepare_fills_missing
from autotrader.core.runtime import _snapshot_step
from autotrader.journal import models as m
from autotrader.risk.engine import read_order_status
from autotrader.risk.resolve import SELF_CLEARING_INCIDENTS, entry_client_id
from autotrader.risk.types import ExitRequest, SyncResult

BTC, ETH, NOW, SEC = tr.BTC, tr.ETH, tr.NOW, tr.SEC
Rig = tr.Rig


def malformed(what: str) -> MalformedResponse:
    return MalformedResponse(f"alpaca {what}: unparseable body (request rid-9)")


class Unreadable(SimBroker):
    """Per broker id: `get_order` (`bad_reads`) or `order_fills` (`bad_fills`) raises
    `MalformedResponse`; `hidden` ids read no fills. `read_steps` scripts the next `get_order`
    calls of any id (an exception is raised, None reads for real). The asset rules raise
    `MalformedResponse` while `bad_rules` is set; the client-id lookup raises a 429
    (`lookup_fails`), `MalformedResponse` (`lookup_malformed`) or `lookup_raise`, and with
    `lookup_gate` (started, go) it sets `started` and waits for `go` first; so does `get_order` with
    `read_gate`, and the first `asset_rules` after a `get_order` once `rules_gate_next` is set
    (`rules_gate`). Records every `get_order`
    (`reads`), `order_fills` (`fill_reads`) and lookup (`lookups`)."""

    def __init__(self, **kw: Any) -> None:
        super().__init__(**kw)
        self.bad_reads: set[str] = set()
        self.bad_fills: set[str] = set()
        self.hidden: set[str] = set()
        self.read_steps: list[Exception | None] = []
        self.bad_rules = False
        self.lookup_fails = False
        self.lookup_malformed = False
        self.lookup_raise: Exception | None = None
        self.lookup_gate: tuple[asyncio.Event, asyncio.Event] | None = None
        self.read_gate: tuple[asyncio.Event, asyncio.Event] | None = None
        self.rules_gate: tuple[asyncio.Event, asyncio.Event] | None = None
        self.rules_gate_next = False
        self._rules_armed = False
        self.reads: list[str] = []
        self.fill_reads: list[str] = []
        self.lookups: list[str] = []

    async def get_order(self, order_id: str) -> OrderStatus:
        self.reads.append(order_id)
        if self.read_gate is not None:
            started, go = self.read_gate
            started.set()
            await go.wait()
        step = self.read_steps.pop(0) if self.read_steps else None
        if step is not None:
            raise step
        if order_id in self.bad_reads:
            raise malformed(f"GET /orders/{order_id}")
        status = await super().get_order(order_id)
        if self.rules_gate_next:
            self.rules_gate_next, self._rules_armed = False, True
        return status

    async def order_fills(
        self, order_id: str, *, since: datetime | None = None, filled_qty: D | None = None
    ) -> list[Fill]:
        self.fill_reads.append(order_id)
        if order_id in self.bad_fills:
            raise malformed("GET /account/activities")
        if order_id in self.hidden:
            return []
        return await super().order_fills(order_id)

    async def asset_rules(self, symbol: str) -> AssetRules:
        if self.bad_rules:
            raise malformed(f"GET /assets/{symbol}")
        if self._rules_armed and self.rules_gate is not None:
            self._rules_armed = False
            started, go = self.rules_gate
            started.set()
            await go.wait()
        return await super().asset_rules(symbol)

    async def get_order_by_client_id(self, client_order_id: str) -> BrokerOrderView | None:
        self.lookups.append(client_order_id)
        if self.lookup_gate is not None:
            started, go = self.lookup_gate
            started.set()
            await go.wait()
        if self.lookup_fails:
            raise BrokerError("alpaca GET /orders:by_client_order_id returned 429 (request r)")
        if self.lookup_malformed:
            raise malformed("GET /orders:by_client_order_id")
        if self.lookup_raise is not None:
            raise self.lookup_raise
        return await super().get_order_by_client_id(client_order_id)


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
    return tr.rig(tr.make_sim(Unreadable), sessions, gate)


def sim(r: Rig) -> Unreadable:
    assert isinstance(r.sim, Unreadable)
    return r.sim


async def at(r: Rig, seconds: float) -> SyncResult:
    """One sync pass with the clock at `NOW + seconds` and the budget clock at `seconds`."""
    r.mono.t = seconds
    return await r.sync_at(seconds)


async def unreadable_entry(r: Rig) -> tuple[int, str]:
    """A linked entry (journal status `new`) whose every `get_order` is malformed; the pass at
    0 s starts its clock."""
    row, oid = await tr.acked_entry(r)
    assert (await tr.order(r.sessions, row)).status == "new"
    sim(r).bad_reads.add(oid)
    first = await at(r, 0)
    assert row in first.failed and tr.actions(first) == [(row, "start_clock", None)]
    return row, oid


async def unreadable_incident(r: Rig) -> tuple[int, str]:
    """`unreadable_entry`, then the incident written by the pass at 80 s."""
    row, oid = await unreadable_entry(r)
    assert tr.actions(await at(r, 80)) == [(row, "incident", "unreadable_order")]
    return row, oid


def updated(result: SyncResult) -> list[int]:
    return [u.order_row_id for u in result.updates]


def sync_failed(logs: list[MutableMapping[str, Any]]) -> list[MutableMapping[str, Any]]:
    return [e for e in logs if e["event"] == "risk.order_sync_failed"]


def superseded(logs: list[MutableMapping[str, Any]]) -> list[tuple[int, str]]:
    return [
        (e["order_row"], e["decision"]) for e in logs if e["event"] == "risk.decision_superseded"
    ]


def test_self_clearing_incidents() -> None:
    assert frozenset({"fills_missing", "unreadable_order"}) == SELF_CLEARING_INCIDENTS


# --- creation ---------------------------------------------------------------------------


async def test_malformed_read_of_a_new_row_ends_in_one_unreadable_order_incident(r: Rig) -> None:
    with capture_logs() as logs:
        row, oid = await unreadable_entry(r)
    (line,) = sync_failed(logs)
    assert line["order_row"] == row and line["error_type"] == "MalformedResponse"
    assert (await tr.order(r.sessions, row)).resolve_since == NOW
    for t in (40, 79):
        result = await at(r, t)
        assert tr.actions(result) == [] and result.failed == (row,)
    last = await at(r, 80)
    assert tr.actions(last) == [(row, "incident", "unreadable_order")]
    assert last.failed == ()
    marked = await tr.order(r.sessions, row)
    assert (marked.incident, marked.status, marked.settled_at) == ("unreadable_order", "new", None)
    assert marked.incident_at == NOW + 80 * SEC
    for t in (82, 112, 142):
        await at(r, t)
    (incident,) = await tr.events(r.sessions, "OrderIncident")
    assert incident.payload["reason"] == "unreadable_order"
    assert incident.payload["broker_order_id"] == oid


async def test_a_decision_with_an_outdated_clock_writes_no_unreadable_incident(r: Rig) -> None:
    row, oid = await unreadable_entry(r)
    r.clock.now = NOW + 80 * SEC
    decided = await r.engine.sync_orders()
    assert tr.actions(decided) == [(row, "incident", "unreadable_order")]
    sim(r).bad_reads.discard(oid)
    await r.entry(ETH)  # check()'s read succeeds: it clears the clock first
    assert (await tr.order(r.sessions, row)).resolve_since is None
    await r.ledger.apply_all(decided)
    kept = await tr.order(r.sessions, row)
    assert (kept.incident, kept.resolve_since) == (None, None)
    assert await tr.events(r.sessions, "OrderIncident") == []


async def test_a_check_reading_the_row_during_the_lookup_leaves_the_pass_its_evidence(
    r: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex r1 on PR #59, WP 1.6d-2 spec 6.2: at the bound the sync pass's direct read is
    malformed and it awaits the client-id lookup; a concurrent `check()` reads the row cleanly
    (a full read) and pauses before its `ledger.apply_all`. The newer full read supersedes the
    pass's decision: no incident (never `lookup_inconsistent` either), the row stays failed,
    and it books and settles from the check's read."""
    row, oid = await unreadable_entry(r)
    r.clock.now, r.mono.t = NOW + 80 * SEC, 80
    lookup_started, lookup_go = asyncio.Event(), asyncio.Event()
    sim(r).lookup_gate = (lookup_started, lookup_go)
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(lookup_started.wait(), 1.0)  # malformed read, lookup in flight
    sim(r).lookup_gate = None
    sim(r).bad_reads.discard(oid)
    r.sim.process_bar(tr.bar(31, BTC))  # filled: the check's read sees it final
    real = r.ledger.apply_all
    at_ledger, ledger_go = asyncio.Event(), asyncio.Event()

    async def paused(result: SyncResult) -> frozenset[str]:
        at_ledger.set()
        await ledger_go.wait()
        return await real(result)

    monkeypatch.setattr(r.ledger, "apply_all", paused)
    check = asyncio.create_task(r.entry(ETH))
    await asyncio.wait_for(at_ledger.wait(), 1.0)  # the check read the row cleanly
    lookup_go.set()
    with capture_logs() as logs:
        decided = await asyncio.wait_for(sync, 1.0)
    assert tr.actions(decided) == [] and decided.failed == (row,)
    assert superseded(logs) == [(row, "unreadable_order")]
    await real(decided)
    ledger_go.set()
    await asyncio.wait_for(check, 1.0)
    booked = await tr.order(r.sessions, row)
    assert booked.settled_at is not None
    assert (booked.incident, booked.resolve_since) == (None, None)
    assert await tr.events(r.sessions, "OrderIncident") == []
    assert await tr.events(r.sessions, "OrderIncidentCleared") == []


async def test_decoded_status_then_malformed_fills_ends_unreadable_not_unknown_status(
    r: Rig,
) -> None:
    row, oid = await tr.acked_entry(r)
    r.sim.process_bar(tr.bar(31, BTC))  # filled: the read wants its executions
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    sim(r).bad_fills.add(oid)
    assert tr.actions(await at(r, 0)) == [(row, "start_clock", None)]
    assert r.engine._status_unknown == {row}
    second = await at(r, 40)  # the status decodes, the executions read is malformed
    assert second.failed == (row,) and tr.actions(second) == []
    assert r.engine._status_unknown == set()
    last = await at(r, 80)
    assert tr.actions(last) == [(row, "incident", "unreadable_order")]
    assert (await tr.order(r.sessions, row)).incident == "unreadable_order"


async def test_a_malformed_status_read_keeps_the_unknown_status_evidence(r: Rig) -> None:
    """A malformed `get_order` decodes no status: the unmapped-status marker stands and keeps
    its precedence at the bound."""
    row, _ = await tr.acked_entry(r)
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1"), malformed("GET /orders/x")]
    await at(r, 0)
    await at(r, 40)
    assert r.engine._status_unknown == {row}
    sim(r).read_steps = [malformed("GET /orders/x")]
    assert tr.actions(await at(r, 80)) == [(row, "incident", "unknown_status")]


async def test_not_found_after_a_malformed_read_ends_not_found(r: Rig) -> None:
    row, oid = await unreadable_entry(r)
    cid = (await tr.order(r.sessions, row)).client_order_id
    assert cid is not None
    sim(r).bad_reads.discard(oid)
    r.sim.rekey(oid)  # the old id now raises OrderNotFound
    r.sim.hide(cid, lambda: False)  # and the lookup finds nothing
    second = await at(r, 40)
    assert second.failed == (row,)
    assert tr.actions(await at(r, 80)) == [(row, "incident", "not_found")]


async def test_entries_reject_on_all_symbols_before_the_bound_and_only_its_symbol_after(
    r: Rig,
) -> None:
    assert r.engine.cash_fault is None  # a reconciled core
    row, _ = await unreadable_entry(r)
    for t in (10, 79):
        r.clock.now = NOW + t * SEC
        eth = await r.entry(ETH)
        assert eth.decision.reasons == ("state unavailable: SyncIncomplete",)
        assert (await at(r, t)).failed == (row,)
    result = await at(r, 80)
    assert tr.actions(result) == [(row, "incident", "unreadable_order")] and result.failed == ()
    eth = await r.entry(ETH)
    assert eth.decision.approved, eth.decision.reasons
    btc = await r.entry(BTC)
    assert not btc.decision.approved
    assert not btc.decision.reasons[0].startswith("state unavailable")


class CashSpy(Ledger):
    """The real ledger, recording what each cash check reported."""

    def __init__(self, *a: Any, **kw: Any) -> None:
        super().__init__(*a, **kw)
        self.results: list[CashResult] = []

    async def check_cash(self, account: Account, guard: CashGuard) -> CashResult:
        result = await super().check_cash(account, guard)
        self.results.append(result)
        return result


async def test_after_restart_the_cash_fault_stays_and_admission_stays_closed(r: Rig) -> None:
    row, _ = await unreadable_incident(r)
    bus = EventBus(r.sessions)
    ledger = CashSpy(bus, r.sessions, clock=r.clock)
    engine = te.make_engine_(  # a new process: unhealthy until its first snapshot step
        r.sim,
        r.sessions,
        r.gate,
        view=tr.View(),
        clock=r.clock,
        monotonic=r.mono,
        ledger=ledger,
        healthy=False,
    )
    assert engine.cash_fault == "not yet reconciled"
    again = Rig(r.sim, r.sessions, r.clock, r.mono, ledger, engine, r.gate, bus)
    await again.sync_at(82)
    assert (await tr.order(r.sessions, row)).settled_at is None
    await _snapshot_step(engine, ledger)
    assert ledger.results == ["skipped"]  # an unsettled row: the check skips (D20 (5))
    assert engine.cash_fault == "not yet reconciled"  # kept, not just present
    assert engine.health_faults() == ("cash reconciliation failed",)
    for symbol in (ETH, BTC):
        result = await again.entry(symbol)
        assert result.decision.reasons == ("cash reconciliation failed",)


# --- an open incident: booking, re-read and clearing ------------------------------------


async def test_clean_reread_books_and_the_settling_unit_clears_the_incident(r: Rig) -> None:
    cid = entry_client_id(await tr.jid_of(r.sessions), 1)
    r.sim.script(BTC, "buy", FillPlan((D("0.4"), D("0.4"))))
    ack = await r.sim.submit_order(
        BrokerOrder(
            symbol=BTC,
            side="buy",
            qty=D("0.01"),
            type="limit",
            limit_price=D("101"),
            time_in_force="gtc",
            client_order_id=cid,
        )
    )
    oid = ack.order_id
    row = await tr.insert_row(
        r.sessions,
        cid=cid,
        status="new",
        type_="limit",
        limit_price=D("101"),
        broker_order_id=oid,
    )
    sim(r).bad_reads.add(oid)
    sim(r).lookup_fails = True  # inconclusive lookups: the bound decides
    await at(r, 0)
    assert tr.actions(await at(r, 80)) == [(row, "incident", "unreadable_order")]
    r.sim.process_bar(tr.bar(31, BTC))  # A fills; the order stays open
    sim(r).bad_reads.discard(oid)
    first = await at(r, 82)  # due at once: no read recorded yet
    assert row in updated(first)
    kept = await tr.order(r.sessions, row)
    assert (kept.incident, kept.settled_at) == ("unreadable_order", None)
    assert [f.broker_fill_id for f in await tr.fills(r.sessions, row)] == [f"{oid}:1"]
    r.sim.process_bar(tr.bar(32, BTC))  # B fills, then the order is canceled: final
    await r.sim.cancel_order(oid)
    with capture_logs() as logs:
        await at(r, 112)
    cleared = await tr.order(r.sessions, row)
    assert cleared.settled_at is not None
    assert (cleared.incident, cleared.incident_at) == (None, None)
    assert len(await tr.fills(r.sessions, row)) == 2
    (event,) = await tr.events(r.sessions, "OrderIncidentCleared")
    assert (event.payload["reason"], event.payload["broker_order_id"]) == ("unreadable_order", oid)
    (line,) = [e for e in logs if e["event"] == "risk.order_incident_cleared"]
    assert (line["order_row"], line["reason"]) == (row, "unreadable_order")


async def test_unreadable_rows_are_reread_every_30_s_not_every_pass(r: Rig) -> None:
    row, oid = await unreadable_incident(r)
    sim(r).reads.clear()
    await at(r, 82)  # due at once, recorded
    assert sim(r).reads.count(oid) == 1
    for s in range(84, 112, 2):
        result = await at(r, s)
        assert row not in updated(result) and row not in result.failed
    assert sim(r).reads.count(oid) == 1
    await at(r, 112)
    assert sim(r).reads.count(oid) == 2


async def test_check_never_reads_an_open_unreadable_order_row(r: Rig) -> None:
    _, oid = await unreadable_incident(r)
    sim(r).reads.clear()
    r.clock.now = NOW + 82 * SEC
    eth = await r.entry(ETH)
    assert eth.decision.approved, eth.decision.reasons
    assert oid not in sim(r).reads


async def test_a_failing_reread_of_an_unreadable_row_is_failed_only(r: Rig) -> None:
    row, oid = await unreadable_incident(r)
    sim(r).lookups.clear()
    steps: list[Exception] = [
        malformed(f"GET /orders/{oid}"),
        OrderNotFound(oid),
        UnknownOrderStatus("held", "rid-2"),
    ]
    for s, step in zip((82, 112, 142), steps, strict=True):
        sim(r).read_steps = [step]
        result = await at(r, s)
        assert result.failed == (row,)
        assert tr.actions(result) == []  # no clock, no candidate, no incident
        assert r.engine._status_unknown == set()
        kept = await tr.order(r.sessions, row)
        assert (kept.incident, kept.resolve_since) == ("unreadable_order", None)
    assert sim(r).lookups == []
    assert len(await tr.events(r.sessions, "OrderIncident")) == 1


async def test_final_status_with_a_fill_shortfall_keeps_unreadable_order(r: Rig) -> None:
    row, oid = await unreadable_incident(r)
    r.sim.process_bar(tr.bar(31, BTC))  # filled, but its executions stay hidden
    sim(r).bad_reads.discard(oid)
    sim(r).hidden.add(oid)
    for s in (82, 112, 142):
        result = await at(r, s)
        assert row in updated(result) and result.failed == ()
        assert [x for x in result.resolutions if x.order_row_id == row] == []
        kept = await tr.order(r.sessions, row)
        assert (kept.incident, kept.settled_at) == ("unreadable_order", None)
    assert [e.payload["reason"] for e in await tr.events(r.sessions, "OrderIncident")] == [
        "unreadable_order"
    ]
    sim(r).hidden.discard(oid)  # the fills show up: the row books, settles and clears
    await at(r, 172)
    cleared = await tr.order(r.sessions, row)
    assert cleared.settled_at is not None and cleared.incident is None


async def test_restart_inside_the_window_forgets_unreadable(r: Rig) -> None:
    row, _ = await unreadable_entry(r)
    again = r.restart()
    assert tr.actions(await at(again, 40)) == []  # its own read, no memory
    assert (await tr.order(r.sessions, row)).resolve_since == NOW  # the persisted clock
    assert tr.actions(await at(again, 80)) == [(row, "incident", "unreadable_order")]


async def test_asset_rules_failure_is_not_a_candidate(r: Rig) -> None:
    row, _ = await tr.acked_entry(r)
    sim(r).bad_rules = True
    for t in (0, 80, 200):
        result = await at(r, t)
        assert result.failed == (row,) and tr.actions(result) == []
    assert sim(r).lookups == []
    assert (await tr.order(r.sessions, row)).incident is None


async def test_a_malformed_lookup_is_lookup_failed_not_unreadable(r: Rig) -> None:
    row, oid = await tr.acked_entry(r)
    r.sim.forget(oid)  # direct reads: OrderNotFound, a type (b) candidate
    sim(r).lookup_malformed = True
    for t in (0, 40):
        assert row in (await at(r, t)).failed
    assert tr.actions(await at(r, 80)) == [(row, "incident", "lookup_failed")]


# --- the rate-limited sync-failure log (plan call 8) ------------------------------------


async def test_sync_failure_traceback_once_per_row_and_type_then_every_60_s(r: Rig) -> None:
    row, _ = await tr.acked_entry(r)
    busy = BrokerError("alpaca GET /orders/x returned 429 (request rid-5)")

    async def failing(s: float, error: Exception) -> list[MutableMapping[str, Any]]:
        sim(r).read_steps = [error]
        with capture_logs() as logs:
            await at(r, s)
        return sync_failed(logs)

    (first,) = await failing(0, busy)
    assert (first["log_level"], first["order_row"], first["error_type"]) == (
        "error",
        row,
        "BrokerError",
    )
    assert first["exc_info"] is busy and "429" in first["error"]
    assert await failing(2, busy) == []  # same type, inside 60 s
    (other,) = await failing(4, ConnectionError("read down"))  # a new type: at once
    assert other["exc_info"] is not None and other["error_type"] == "ConnectionError"
    assert await failing(63, busy) == []  # 59 s after the last line
    (again,) = await failing(64, busy)  # 60 s after it: a line, no traceback
    assert "exc_info" not in again and again["error_type"] == "BrokerError"
    assert await failing(70, busy) == []
    assert r.engine._sync_failed_logged_at == {row: 64.0}
    r.sim.process_bar(tr.bar(31, BTC))
    await at(r, 72)  # read and settled
    assert (await tr.order(r.sessions, row)).settled_at is not None
    await at(r, 74)  # pruned to unsettled rows
    assert (r.engine._sync_failed_logged_at, r.engine._sync_failed_types) == ({}, {})


# --- repair fills-missing on an unreadable_order sell row (spec 4.1 "Repair") -----------


async def test_repair_fills_missing_books_a_final_unreadable_order_sell(r: Rig) -> None:
    entry, _ = await tr.acked_entry(r)
    r.sim.process_bar(tr.bar(31, BTC))
    await at(r, 2)
    assert (await tr.order(r.sessions, entry)).settled_at is not None
    sold = await r.engine.exit(ExitRequest(symbol=BTC, reason="stop"))  # submitted at +2 s
    assert sold.order_row_id is not None and sold.broker_order_id is not None
    row, oid = sold.order_row_id, sold.broker_order_id
    sim(r).bad_fills.add(oid)  # its status decodes, its executions never do
    r.sim.process_bar(tr.bar(32, BTC))
    assert (await r.sim.get_order(oid)).status == "filled"
    assert tr.actions(await at(r, 4)) == [(row, "start_clock", None)]
    assert tr.actions(await at(r, 84)) == [(row, "incident", "unreadable_order")]

    async def read(broker_id: str) -> OrderStatus:
        return await read_order_status(r.sim, broker_id, timeout_s=1.0)

    plan = await prepare_fills_missing(r.sessions, row, read)
    await commit(EventBus(r.sessions), plan, evidence="broker UI", operator="op", now=r.clock.now)
    assert (await tr.order(r.sessions, row)).fills_override
    with capture_logs() as logs:
        result = await at(r, 86)
    assert result.failed == ()
    assert [e["error"] for e in logs if e["event"] == "risk.override_fills_unread"] == [
        "MalformedResponse"
    ]
    settled = await tr.order(r.sessions, row)
    assert settled.settled_at is not None
    assert (settled.incident, settled.incident_at) == (None, None)
    (fill,) = await tr.fills(r.sessions, row)
    assert fill.broker_fill_id == f"override:{oid}"
    (event,) = await tr.events(r.sessions, "OrderIncidentCleared")
    assert event.payload["reason"] == "unreadable_order"


# --- a linked row without a client id (spec 4.2) ----------------------------------------


async def linked_without_client_id(r: Rig) -> tuple[int, str]:
    """A linked entry (it has a broker id) whose client id is gone (an exit sent without one,
    `risk.journal_id_missing`)."""
    row, oid = await tr.acked_entry(r)
    async with r.sessions() as s, s.begin():
        await s.execute(update(m.Order).where(m.Order.id == row).values(client_order_id=None))
    return row, oid


async def test_b_row_without_client_id_and_unmapped_status_waits_then_unknown_status(
    r: Rig,
) -> None:
    row, _ = await linked_without_client_id(r)
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    assert tr.actions(await at(r, 0)) == [(row, "start_clock", None)]
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-2")]
    assert tr.actions(await at(r, 40)) == []
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-3")]
    assert tr.actions(await at(r, 79)) == []
    assert (await tr.order(r.sessions, row)).incident is None
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-4")]
    assert tr.actions(await at(r, 80)) == [(row, "incident", "unknown_status")]
    assert sim(r).lookups == []  # no lookup call at any pass


async def test_b_row_without_client_id_and_malformed_read_waits_then_unreadable_order(
    r: Rig,
) -> None:
    row, oid = await linked_without_client_id(r)
    sim(r).bad_reads.add(oid)
    assert tr.actions(await at(r, 0)) == [(row, "start_clock", None)]
    assert tr.actions(await at(r, 79)) == []
    assert tr.actions(await at(r, 80)) == [(row, "incident", "unreadable_order")]
    assert sim(r).lookups == []


async def test_b_row_without_client_id_cleared_by_a_successful_read(r: Rig) -> None:
    row, _ = await linked_without_client_id(r)
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    assert tr.actions(await at(r, 0)) == [(row, "start_clock", None)]
    assert r.engine._status_unknown == {row}
    second = await at(r, 80)  # the read succeeds: the evidence is gone, the clock is cleared
    assert tr.actions(second) == [(row, "clear_clock", None)]
    assert r.engine._status_unknown == set()
    assert (await tr.order(r.sessions, row)).incident is None
    assert tr.actions(await at(r, 120)) == []


async def test_b_row_without_client_id_from_not_found_is_no_ownership_proof_at_once(
    r: Rig,
) -> None:
    row, oid = await linked_without_client_id(r)
    r.sim.forget(oid)  # OrderNotFound on the direct read
    assert tr.actions(await at(r, 0)) == [
        (row, "start_clock", None),
        (row, "incident", "no_ownership_proof"),
    ]
    assert sim(r).lookups == []


async def test_unmapped_status_of_the_pass_survives_a_concurrent_clean_read(
    r: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex r2 on PR #59: a row without a client id meets an unmapped status at 0 s; the sync
    pass pauses in `_resolve` (at `_journal_id`) while a `check()` reads the row cleanly, which
    clears `_status_unknown`. The pass never turns that into `no_ownership_proof` (its own read
    is the evidence), and the newer full read supersedes its clock start (WP 1.6d-2 spec 6.2):
    nothing is decided, and the row books and settles on a later clean read with no clock to
    clear."""
    row, _ = await linked_without_client_id(r)
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    real = r.engine._journal_id
    paused, go = asyncio.Event(), asyncio.Event()

    async def journal_id() -> str | None:
        if not paused.is_set():  # the sync pass's call, after its read
            paused.set()
            await go.wait()
        return await real()

    monkeypatch.setattr(r.engine, "_journal_id", journal_id)
    r.clock.now, r.mono.t = NOW, 0
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(paused.wait(), 1.0)
    await r.entry(ETH)  # reads the row cleanly: `_status_unknown` loses it
    assert r.engine._status_unknown == set()
    with capture_logs() as logs:
        go.set()
        decided = await asyncio.wait_for(sync, 1.0)
    assert tr.actions(decided) == []
    assert superseded(logs) == [(row, "start_clock")]  # never `no_ownership_proof`
    await r.ledger.apply_all(decided)
    unclocked = await tr.order(r.sessions, row)
    assert (unclocked.incident, unclocked.resolve_since) == (None, None)
    r.sim.process_bar(tr.bar(31, BTC))
    second = await at(r, 2)  # a clean read: books and settles, no clock to clear
    assert tr.actions(second) == []
    booked = await tr.order(r.sessions, row)
    assert (booked.incident, booked.resolve_since) == (None, None)
    assert booked.settled_at is not None
    assert await tr.events(r.sessions, "OrderIncident") == []


async def test_unmapped_status_at_the_bound_survives_a_read_during_the_lookup(r: Rig) -> None:
    """Codex r2 on PR #59, at the bound: the pass's direct read meets an unmapped status and it
    awaits the client-id lookup; a `check()` reads the row cleanly meanwhile. That newer full
    read supersedes the pass's decision (WP 1.6d-2 spec 6.2): no incident, neither
    `unknown_status` nor `lookup_inconsistent`; the row stays failed."""
    row, _ = await tr.acked_entry(r)
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    assert tr.actions(await at(r, 0)) == [(row, "start_clock", None)]
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-2")]
    r.clock.now, r.mono.t = NOW + 80 * SEC, 80
    lookup_started, lookup_go = asyncio.Event(), asyncio.Event()
    sim(r).lookup_gate = (lookup_started, lookup_go)
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(lookup_started.wait(), 1.0)
    sim(r).lookup_gate = None
    await r.entry(ETH)  # reads the row cleanly: `_status_unknown` loses it
    assert r.engine._status_unknown == set()
    with capture_logs() as logs:
        lookup_go.set()
        decided = await asyncio.wait_for(sync, 1.0)
    assert tr.actions(decided) == [] and decided.failed == (row,)
    assert superseded(logs) == [(row, "unknown_status")]  # never `lookup_inconsistent`


async def test_unmapped_status_of_the_pass_survives_a_check_whose_fills_read_fails(
    r: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex r2 on PR #59 with no full read: as above, but the `check()` decodes the status
    (clearing `_status_unknown`) and its fills read is malformed, so it stamps nothing. The
    pass's decision stands on its own evidence (`_Read.unknown`): its clock starts, never
    `no_ownership_proof`."""
    row, oid = await linked_without_client_id(r)
    r.sim.process_bar(tr.bar(31, BTC))  # filled: a read wants its executions
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    real = r.engine._journal_id
    paused, go = asyncio.Event(), asyncio.Event()

    async def journal_id() -> str | None:
        if not paused.is_set():  # the sync pass's call, after its read
            paused.set()
            await go.wait()
        return await real()

    monkeypatch.setattr(r.engine, "_journal_id", journal_id)
    r.clock.now, r.mono.t = NOW, 0
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(paused.wait(), 1.0)
    sim(r).bad_fills.add(oid)
    await r.entry(ETH)  # the status decodes, the fills read is malformed
    assert r.engine._status_unknown == set()
    with capture_logs() as logs:
        go.set()
        decided = await asyncio.wait_for(sync, 1.0)
        await r.ledger.apply_all(decided)
    assert tr.actions(decided) == [(row, "start_clock", None)]
    assert superseded(logs) == []
    clocked = await tr.order(r.sessions, row)
    assert (clocked.incident, clocked.resolve_since) == (None, NOW)


async def test_unmapped_status_at_the_bound_survives_a_check_whose_fills_read_fails(
    r: Rig,
) -> None:
    """Codex r2 on PR #59 at the bound with no full read: the `check()` during the lookup
    decodes the status and fails on its fills, so nothing supersedes the pass. Its incident
    commits with its own evidence: `unknown_status`, never `lookup_inconsistent`."""
    row, oid = await tr.acked_entry(r)
    r.sim.process_bar(tr.bar(31, BTC))  # filled: a read wants its executions
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    assert tr.actions(await at(r, 0)) == [(row, "start_clock", None)]
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-2")]
    r.clock.now, r.mono.t = NOW + 80 * SEC, 80
    lookup_started, lookup_go = asyncio.Event(), asyncio.Event()
    sim(r).lookup_gate = (lookup_started, lookup_go)
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(lookup_started.wait(), 1.0)
    sim(r).lookup_gate = None
    sim(r).bad_fills.add(oid)
    await r.entry(ETH)  # the status decodes, the fills read is malformed
    assert r.engine._status_unknown == set()
    with capture_logs() as logs:
        lookup_go.set()
        decided = await asyncio.wait_for(sync, 1.0)
        await r.ledger.apply_all(decided)
    assert tr.actions(decided) == [(row, "incident", "unknown_status")]
    assert superseded(logs) == []
    assert (await tr.order(r.sessions, row)).incident == "unknown_status"


async def test_b_row_without_client_id_unknown_then_not_found_is_no_ownership_proof(
    r: Rig,
) -> None:
    row, oid = await linked_without_client_id(r)
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    assert tr.actions(await at(r, 0)) == [(row, "start_clock", None)]
    assert r.engine._status_unknown == {row}
    r.sim.forget(oid)  # pass 2: OrderNotFound; `_status_unknown` still remembers pass 1
    assert tr.actions(await at(r, 40)) == [(row, "incident", "no_ownership_proof")]
    assert sim(r).lookups == []


async def test_owned_row_keeps_remembered_unknown_status_across_a_not_found_pass(
    r: Rig,
) -> None:
    row, oid = await tr.acked_entry(r)
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    assert tr.actions(await at(r, 0)) == [(row, "start_clock", None)]
    cid = (await tr.order(r.sessions, row)).client_order_id
    assert cid is not None
    r.sim.forget(oid)  # pass 2: OrderNotFound; the lookup still finds the order
    assert tr.actions(await at(r, 40)) == []
    assert r.engine._status_unknown == {row}
    assert tr.actions(await at(r, 80)) == [(row, "incident", "unknown_status")]


# --- a newer full read supersedes a type (b) decision (WP 1.6d-2 spec 6.2) ----------------

EVIDENCE = ["not_found_unknown", "malformed_status", "malformed_fills"]
REASON = {
    "not_found_unknown": "unknown_status",
    "malformed_status": "unreadable_order",
    "malformed_fills": "unreadable_order",
}


def arm(r: Rig, evidence: str, oid: str) -> None:
    """The next direct read of `oid` fails with `evidence`: `OrderNotFound` (one `get_order`),
    a malformed `get_order`, or a decoded `get_order` and a malformed `order_fills`."""
    if evidence == "not_found_unknown":
        sim(r).read_steps = [OrderNotFound(f"{oid} (request rid-5)")]
    elif evidence == "malformed_status":
        sim(r).bad_reads.add(oid)
    else:
        sim(r).bad_fills.add(oid)


def disarm(r: Rig, oid: str) -> None:
    """Every later read of `oid` is full."""
    sim(r).read_steps = []
    sim(r).bad_reads.discard(oid)
    sim(r).bad_fills.discard(oid)


async def decision_ahead(r: Rig, evidence: str, unit: str) -> tuple[int, str, float]:
    """A linked entry filled at the broker (so a full read books and settles it, and reads its
    fills) and the time of the armed pass that decides `unit` from `evidence`: the clock start
    at 0 s, or the incident at 80 s after a pass at 0 s started the clock. For
    `not_found_unknown` an earlier pass the ledger never applied met an unmapped status, so the
    row is in `_status_unknown` with no clock."""
    row, oid = await tr.acked_entry(r)
    r.sim.process_bar(tr.bar(31, BTC))
    if evidence == "not_found_unknown":
        sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
        r.clock.now, r.mono.t = NOW, 0
        await r.engine.sync_orders()  # not applied: no clock
        assert r.engine._status_unknown == {row}
    if unit == "start_clock":
        arm(r, evidence, oid)
        return row, oid, 0
    arm(r, evidence, oid)
    assert tr.actions(await at(r, 0)) == [(row, "start_clock", None)]
    arm(r, evidence, oid)
    return row, oid, 80


def decision(evidence: str, unit: str) -> str:
    return "start_clock" if unit == "start_clock" else REASON[evidence]


def check_paused_at_ledger(
    r: Rig, monkeypatch: pytest.MonkeyPatch
) -> tuple[asyncio.Event, asyncio.Event, Any]:
    """The next `ledger.apply_all` (a `check()`'s, after its read) sets the first event and
    waits for the second; returns them and the real `apply_all`."""
    real = r.ledger.apply_all
    at_ledger, go = asyncio.Event(), asyncio.Event()

    async def paused(result: SyncResult) -> frozenset[str]:
        at_ledger.set()
        await go.wait()
        return await real(result)

    monkeypatch.setattr(r.ledger, "apply_all", paused)
    return at_ledger, go, real


@pytest.mark.parametrize("unit", ["incident", "start_clock"])
@pytest.mark.parametrize("evidence", EVIDENCE)
async def test_full_read_before_decide_drops_the_decision(
    r: Rig, monkeypatch: pytest.MonkeyPatch, evidence: str, unit: str
) -> None:
    """Case (1): a `check()` reads the row in full between the pass's read and `_decide`."""
    row, oid, t = await decision_ahead(r, evidence, unit)
    real = r.engine._journal_id
    paused, go = asyncio.Event(), asyncio.Event()

    async def journal_id() -> str | None:
        if not paused.is_set():  # the sync pass's call, after its read
            paused.set()
            await go.wait()
        return await real()

    monkeypatch.setattr(r.engine, "_journal_id", journal_id)
    r.clock.now, r.mono.t = NOW + t * SEC, t
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(paused.wait(), 1.0)
    disarm(r, oid)
    await r.entry(ETH)  # a full read of the row: books and settles it
    with capture_logs() as logs:
        go.set()
        decided = await asyncio.wait_for(sync, 1.0)
    assert [a for a in tr.actions(decided) if a[0] == row] == []
    assert row in decided.failed
    # the check's read also dropped the row from `_status_unknown`: the dropped incident's
    # reason is what the lookup then says
    expected = decision(evidence, unit)
    if (evidence, unit) == ("not_found_unknown", "incident"):
        expected = "lookup_inconsistent"
    assert superseded(logs) == [(row, expected)]
    await r.ledger.apply_all(decided)
    booked = await tr.order(r.sessions, row)
    assert (booked.incident, booked.resolve_since) == (None, None)
    assert booked.settled_at is not None
    assert await tr.events(r.sessions, "OrderIncident") == []


@pytest.mark.parametrize("unit", ["incident", "start_clock"])
@pytest.mark.parametrize("evidence", EVIDENCE)
async def test_full_read_between_decide_and_apply_drops_at_ledger(
    r: Rig, monkeypatch: pytest.MonkeyPatch, evidence: str, unit: str
) -> None:
    """Case (2): the pass has decided; a `check()` reads the row in full and pauses before its
    own ledger apply (so its `clear_clock` has not run); then the pass's decision is applied:
    the ledger drops it."""
    row, oid, t = await decision_ahead(r, evidence, unit)
    before = (await tr.order(r.sessions, row)).resolve_since
    r.clock.now, r.mono.t = NOW + t * SEC, t
    decided = await r.engine.sync_orders()
    assert [a for a in tr.actions(decided) if a[0] == row] == [
        (row, unit, None if unit == "start_clock" else REASON[evidence])
    ]
    (made,) = (x for x in decided.resolutions if x.order_row_id == row)
    assert made.read_seq is not None
    disarm(r, oid)
    at_ledger, ledger_go, real = check_paused_at_ledger(r, monkeypatch)
    check = asyncio.create_task(r.entry(ETH))
    await asyncio.wait_for(at_ledger.wait(), 1.0)  # the check read the row in full
    with capture_logs() as logs:
        await real(decided)
    assert superseded(logs) == [(row, decision(evidence, unit))]
    kept = await tr.order(r.sessions, row)
    assert (kept.incident, kept.resolve_since, kept.settled_at) == (None, before, None)
    assert await tr.events(r.sessions, "OrderIncident") == []
    ledger_go.set()
    await asyncio.wait_for(check, 1.0)
    booked = await tr.order(r.sessions, row)
    assert (booked.incident, booked.resolve_since) == (None, None)
    assert booked.settled_at is not None


@pytest.mark.parametrize("unit", ["incident", "start_clock"])
@pytest.mark.parametrize("evidence", EVIDENCE)
async def test_full_read_while_build_waits_for_bus_lock_drops(
    r: Rig, monkeypatch: pytest.MonkeyPatch, evidence: str, unit: str
) -> None:
    """Case (3): the decision's unit waits for the bus lock (held by a gated unit) while a
    `check()` reads the row in full; once the lock is free, the build drops the decision."""
    row, oid, t = await decision_ahead(r, evidence, unit)
    before = (await tr.order(r.sessions, row)).resolve_since
    r.clock.now, r.mono.t = NOW + t * SEC, t
    decided = await r.engine.sync_orders()
    disarm(r, oid)
    held, release = asyncio.Event(), asyncio.Event()

    async def hold(session: AsyncSession) -> None:
        held.set()
        await release.wait()

    holder = asyncio.create_task(r.bus.publish_tx(hold, verify_unit))
    await asyncio.wait_for(held.wait(), 1.0)
    apply = asyncio.create_task(r.ledger.apply_resolutions(decided.resolutions))
    for _ in range(5):
        await asyncio.sleep(0)
    assert not apply.done()  # waiting for the bus lock
    at_ledger, ledger_go, _ = check_paused_at_ledger(r, monkeypatch)
    check = asyncio.create_task(r.entry(ETH))
    await asyncio.wait_for(at_ledger.wait(), 1.0)  # the check read the row in full
    with capture_logs() as logs:
        release.set()
        assert await asyncio.wait_for(holder, 1.0) is None
        await asyncio.wait_for(apply, 1.0)
    assert superseded(logs) == [(row, decision(evidence, unit))]
    kept = await tr.order(r.sessions, row)
    assert (kept.incident, kept.resolve_since) == (None, before)
    assert await tr.events(r.sessions, "OrderIncident") == []
    ledger_go.set()
    await asyncio.wait_for(check, 1.0)
    assert (await tr.order(r.sessions, row)).settled_at is not None


@pytest.mark.parametrize("evidence", EVIDENCE)
async def test_full_read_after_build_started_does_not_drop(r: Rig, evidence: str) -> None:
    """Case (4): a `check()` read that loaded the row before the incident committed and
    completes after the build ran does not supersede it: the incident stands (fail closed),
    and the check's `clear_clock` finds no clock to clear, as today."""
    row, oid, t = await decision_ahead(r, evidence, "incident")
    r.clock.now, r.mono.t = NOW + t * SEC, t
    decided = await r.engine.sync_orders()
    disarm(r, oid)
    started, go = asyncio.Event(), asyncio.Event()
    sim(r).read_gate = (started, go)
    check = asyncio.create_task(r.entry(ETH))
    await asyncio.wait_for(started.wait(), 1.0)  # the check's read of the row is in flight
    sim(r).read_gate = None
    with capture_logs() as logs:
        await r.ledger.apply_all(decided)
        go.set()
        await asyncio.wait_for(check, 1.0)
    assert superseded(logs) == []
    (incident,) = await tr.events(r.sessions, "OrderIncident")
    assert incident.payload["reason"] == REASON[evidence]
    assert (await tr.order(r.sessions, row)).resolve_since is None


async def test_own_decode_before_malformed_fills_never_supersedes_itself(r: Rig) -> None:
    """The pass's own `get_order` decodes, its `order_fills` is malformed: a status without
    fills is no full read, so the pass's decision stands, `unreadable_order` at the bound."""
    row, _, t = await decision_ahead(r, "malformed_fills", "incident")
    with capture_logs() as logs:
        last = await at(r, t)
    assert tr.actions(last) == [(row, "incident", "unreadable_order")]
    assert superseded(logs) == []
    assert (await tr.order(r.sessions, row)).incident == "unreadable_order"


async def test_concurrent_check_with_failing_fills_does_not_supersede(
    r: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A `check()` that reads the row between the pass's read and `_decide` decodes its status
    but its fills read is malformed too: no full read, the pass's incident commits."""
    row, _, t = await decision_ahead(r, "malformed_fills", "incident")
    real = r.engine._journal_id
    paused, go = asyncio.Event(), asyncio.Event()

    async def journal_id() -> str | None:
        if not paused.is_set():
            paused.set()
            await go.wait()
        return await real()

    monkeypatch.setattr(r.engine, "_journal_id", journal_id)
    r.clock.now, r.mono.t = NOW + t * SEC, t
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(paused.wait(), 1.0)
    await r.entry(ETH)  # its read of the row fails on the fills
    with capture_logs() as logs:
        go.set()
        decided = await asyncio.wait_for(sync, 1.0)
        await r.ledger.apply_all(decided)
    assert tr.actions(decided) == [(row, "incident", "unreadable_order")]
    assert superseded(logs) == []
    assert (await tr.order(r.sessions, row)).incident == "unreadable_order"


async def test_superseded_clock_start_leaves_resolve_since_unset(r: Rig) -> None:
    """A clock start decided from a malformed read, then a full read before the ledger
    applies it: no clock; an unsuperseded one persists with no event."""
    row, oid, _ = await decision_ahead(r, "malformed_status", "start_clock")
    r.clock.now, r.mono.t = NOW, 0
    decided = await r.engine.sync_orders()
    assert tr.actions(decided) == [(row, "start_clock", None)]
    disarm(r, oid)
    r.engine.reads.full_read(row)  # a full read completed after the pass's read started
    await r.ledger.apply_resolutions(decided.resolutions)
    assert (await tr.order(r.sessions, row)).resolve_since is None
    events = await event_count(r)
    arm(r, "malformed_status", oid)
    assert tr.actions(await at(r, 1)) == [(row, "start_clock", None)]
    assert (await tr.order(r.sessions, row)).resolve_since == NOW + 1 * SEC
    assert await event_count(r) == events


async def event_count(r: Rig) -> int:
    async with r.sessions() as s:
        return len(list(await s.scalars(select(m.Event.id))))


async def test_waiting_row_logs_no_superseded(r: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    """A clocked row inside its window decides nothing: a concurrent full read drops nothing,
    so nothing is logged."""
    row, oid, _ = await decision_ahead(r, "malformed_status", "incident")
    real = r.engine._journal_id
    paused, go = asyncio.Event(), asyncio.Event()

    async def journal_id() -> str | None:
        if not paused.is_set():
            paused.set()
            await go.wait()
        return await real()

    monkeypatch.setattr(r.engine, "_journal_id", journal_id)
    r.clock.now, r.mono.t = NOW + 40 * SEC, 40
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(paused.wait(), 1.0)
    disarm(r, oid)
    await r.entry(ETH)
    with capture_logs() as logs:
        go.set()
        decided = await asyncio.wait_for(sync, 1.0)
    assert [a for a in tr.actions(decided) if a[0] == row] == []
    assert superseded(logs) == []


# --- a superseded read restores no evidence a newer full read cleared ----------------------


async def superseded_unknown_at_0(r: Rig, source: str) -> tuple[int, str]:
    """A linked `new` entry; the sync pass at 0 s meets an unmapped status after a `check()`
    read the row in full: from its paused direct read (`source == "read"`), or from its client-id
    lookup, paused after a malformed direct read (`source == "lookup"`). The pass's clock start
    is dropped; the ledger applies the rest."""
    row, oid = await tr.acked_entry(r)
    started, go = asyncio.Event(), asyncio.Event()
    if source == "read":
        sim(r).read_gate = (started, go)
    else:
        sim(r).bad_reads.add(oid)
        sim(r).lookup_gate = (started, go)
    r.clock.now, r.mono.t = NOW, 0
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(started.wait(), 1.0)
    sim(r).read_gate = sim(r).lookup_gate = None
    sim(r).bad_reads.discard(oid)
    await r.entry(ETH)  # a full read of the row: clears `_status_unknown`, still `new`
    assert (await tr.order(r.sessions, row)).status == "new"
    if source == "read":
        sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    else:
        sim(r).lookup_raise = UnknownOrderStatus("held", "rid-1")
    with capture_logs() as logs:
        go.set()
        decided = await asyncio.wait_for(sync, 1.0)
    sim(r).lookup_raise = None
    assert [a for a in tr.actions(decided) if a[0] == row] == []
    assert superseded(logs) == [(row, "start_clock")]
    assert [e["order_row"] for e in logs if e["event"] == "risk.order_status_unknown"] == [row]
    await r.ledger.apply_all(decided)
    assert r.engine._status_unknown == set()
    return row, oid


@pytest.mark.parametrize("source", ["read", "lookup"])
async def test_a_superseded_unmapped_status_leaves_malformed_reads_unreadable_order(
    r: Rig, source: str
) -> None:
    """The older read (or its lookup) meets an unmapped status after a newer full read cleared
    the evidence: nothing is remembered, so later malformed direct reads end
    `unreadable_order` at the bound, not `unknown_status` (which stops the automatic
    re-reads)."""
    row, oid = await superseded_unknown_at_0(r, source)
    sim(r).bad_reads.add(oid)
    assert tr.actions(await at(r, 2)) == [(row, "start_clock", None)]
    assert tr.actions(await at(r, 82)) == [(row, "incident", "unreadable_order")]
    (incident,) = await tr.events(r.sessions, "OrderIncident")
    assert incident.payload["reason"] == "unreadable_order"
    assert (await tr.order(r.sessions, row)).incident == "unreadable_order"


async def not_found_without_budget(r: Rig, t: float) -> SyncResult:
    """A sync pass at `t` whose direct read is `OrderNotFound` and spends the whole budget, so
    no lookup runs."""
    started, go = asyncio.Event(), asyncio.Event()
    sim(r).read_gate = (started, go)
    sim(r).read_steps = [OrderNotFound("gone (request rid-6)")]
    r.mono.t = t
    sync = asyncio.create_task(r.sync_at(t))
    await asyncio.wait_for(started.wait(), 1.0)
    sim(r).read_gate = None
    r.mono.t = t + 60  # past the pass's budget: no lookup
    go.set()
    return await asyncio.wait_for(sync, 1.0)


async def test_a_superseded_lookup_outcome_is_not_the_later_reason(r: Rig) -> None:
    """The superseded pass's lookup met an unmapped status: its outcome is not remembered, so a
    pass at the bound that could not look up falls back to `lookup_failed`."""
    row, _ = await superseded_unknown_at_0(r, "lookup")
    assert r.engine._last_outcome == {}
    assert tr.actions(await not_found_without_budget(r, 2)) == [(row, "start_clock", None)]
    assert tr.actions(await not_found_without_budget(r, 82)) == [(row, "incident", "lookup_failed")]


@pytest.mark.parametrize("stamp_first", [True, False])
async def test_unmapped_status_inside_the_newer_reads_rules_read_is_cleared_at_its_stamp(
    r: Rig, stamp_first: bool
) -> None:
    """The older sync read returns an unmapped status after a `check()` decoded the row's
    status but before it stamped its full read (it still awaits the asset rules): the guard
    sees no stamp yet and remembers it, and the stamp clears it again. The pass's clock start
    is dropped when the stamp comes first and stands when the ledger wrote it first (fail
    closed); either way later malformed reads end `unreadable_order`."""
    row, oid = await tr.acked_entry(r)
    a_started, a_go = asyncio.Event(), asyncio.Event()
    sim(r).read_gate = (a_started, a_go)
    r.clock.now, r.mono.t = NOW, 0
    sync = asyncio.create_task(r.engine.sync_orders())
    await asyncio.wait_for(a_started.wait(), 1.0)
    sim(r).read_gate = None
    b_started, b_go = asyncio.Event(), asyncio.Event()
    sim(r).rules_gate, sim(r).rules_gate_next = (b_started, b_go), True
    check = asyncio.create_task(r.entry(ETH))
    await asyncio.wait_for(b_started.wait(), 1.0)  # decoded, in its asset rules read
    assert r.engine._status_unknown == set()
    sim(r).read_steps = [UnknownOrderStatus("held", "rid-1")]
    with capture_logs() as logs:
        a_go.set()
        decided = await asyncio.wait_for(sync, 1.0)
        assert r.engine._status_unknown == {row}  # no stamp yet: remembered
        if stamp_first:
            b_go.set()
            await asyncio.wait_for(check, 1.0)
            await r.ledger.apply_all(decided)
        else:
            await r.ledger.apply_all(decided)
            b_go.set()
            await asyncio.wait_for(check, 1.0)
    assert superseded(logs) == ([(row, "start_clock")] if stamp_first else [])
    assert r.engine._status_unknown == set()
    since = (await tr.order(r.sessions, row)).resolve_since
    assert since == (None if stamp_first else NOW)
    sim(r).bad_reads.add(oid)
    start = 2 if stamp_first else 0
    assert tr.actions(await at(r, 2)) == ([(row, "start_clock", None)] if stamp_first else [])
    assert tr.actions(await at(r, start + 80)) == [(row, "incident", "unreadable_order")]
    assert (await tr.order(r.sessions, row)).incident == "unreadable_order"


async def test_a_full_read_drops_the_last_lookup_outcome(r: Rig) -> None:
    """A pass's lookup outcome is forgotten once a later full read shows the row readable: a
    pass at the bound that cannot look up ends `lookup_failed`, not the old outcome."""
    row, oid = await unreadable_entry(r)  # its lookup finds the order
    assert r.engine._last_outcome == {row: "lookup_inconsistent"}
    sim(r).bad_reads.discard(oid)
    await r.entry(ETH)  # a full read of the row, which stays `new`
    assert r.engine._last_outcome == {}
    assert tr.actions(await not_found_without_budget(r, 2)) == [(row, "start_clock", None)]
    assert tr.actions(await not_found_without_budget(r, 82)) == [(row, "incident", "lookup_failed")]
