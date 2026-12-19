"""Cycle Runner on a real RiskEngine + SimBroker (WP 1.4; spec §10).

SimBroker acks every accepted order `new` (fills happen on a later bar), so an approved
cycle ends in SUBMITTED here unless a test syncs: the ledger (WP 1.5b) completes the cycle
from the entry order's outcome when `check()` syncs orders.
"""

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D
from pathlib import Path
from typing import Any

import pytest
import yaml
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from autotrader.broker.base import AssetRules, BrokerOrder, FeeSchedule, OrderAck
from autotrader.broker.sim import SimBroker
from autotrader.core.bus import EventBus
from autotrader.core.config import OPERATOR_RULE_ID, OrdersMode, StrategyProfile, parse_profile
from autotrader.core.cycle import CycleRunner, EntryChecker
from autotrader.core.kill import ControlGate
from autotrader.core.ledger import Ledger
from autotrader.core.operator import Admitted, Dropped, EntryRequest
from autotrader.core.scanner import CandidateSignal
from autotrader.core.types import Bar, Quote
from autotrader.journal import models as m
from autotrader.journal import repo
from autotrader.journal.db import make_engine, make_sessionmaker, upgrade
from autotrader.risk.engine import OrderResult, RiskEngine
from autotrader.risk.resolve import entry_client_id
from autotrader.risk.types import EntryIntent
from tests.health import seed_baseline

PROFILE_PATH = Path(__file__).resolve().parents[2] / "strategies" / "fast_momentum_v1.yaml"
BTC = "BTC/USD"
NOW = datetime(2026, 10, 9, 12, 0, tzinfo=UTC)
FIVE = timedelta(minutes=5)
RULES = AssetRules(
    min_qty=D("0.0001"),
    qty_increment=D("0.0001"),
    min_notional=D("1"),
    price_increment=D("0.01"),
)
FEES = FeeSchedule(maker_bps=D("15"), taker_bps=D("25"), buy_fee_asset="quote")


def profile() -> StrategyProfile:
    data: dict[str, Any] = yaml.safe_load(PROFILE_PATH.read_text())
    return parse_profile(data)


def five(i: int) -> Bar:  # high - low = 2 -> ATR 2
    return Bar(
        symbol=BTC,
        timeframe="5m",
        ts=NOW - (30 - i) * FIVE,
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.0,
        volume=1.0,
    )


class View:
    """Feed stand-in for both the runner and the engine."""

    def history(self, symbol: str, timeframe: str) -> list[Bar]:
        return [five(i) for i in range(30)] if (symbol, timeframe) == (BTC, "5m") else []

    def quote(self, symbol: str) -> Quote | None:
        return Quote(symbol=BTC, ts=NOW, bid=99.98, ask=100.0) if symbol == BTC else None

    def last_price(self, symbol: str) -> float | None:
        return 100.0 if symbol == BTC else None

    def last_trade(self, symbol: str) -> tuple[float, datetime] | None:
        return (100.0, NOW) if symbol == BTC else None

    def is_stale(self, symbol: str) -> bool:
        return False


def candidate() -> CandidateSignal:
    return CandidateSignal(
        ts=NOW,
        symbol=BTC,
        direction="long",
        rule_id="breakout",
        score=0.8,
        timeframe="5m",
        bar_ts=NOW - FIVE,
        features={"close": 100.0},
    )


class AcceptThenHang(SimBroker):
    """The broker accepts the order, but the acknowledgement never comes back."""

    def __init__(self) -> None:
        super().__init__(
            cash=D("1000"), fees=FEES, slippage_bps=D("0"), asset_rules={BTC: RULES}, timeframe="5m"
        )
        self.accepted = asyncio.Event()
        self.submits = 0

    async def submit_order(self, order: BrokerOrder) -> OrderAck:
        self.submits += 1
        await super().submit_order(order)  # now it exists at the broker
        self.accepted.set()
        await asyncio.Event().wait()  # ...but the ack never reaches the engine
        raise AssertionError("unreachable")


def sim_broker() -> SimBroker:
    sim = SimBroker(
        cash=D("1000"), fees=FEES, slippage_bps=D("0"), asset_rules={BTC: RULES}, timeframe="5m"
    )
    return sim


@pytest.fixture
def db_url(tmp_path: Path) -> str:
    # Sync fixture: Alembic's upgrade runs its own event loop (asyncio.run), which fails
    # inside an async fixture's running loop.
    url = f"sqlite+aiosqlite:///{tmp_path / 'test.db'}"
    upgrade(url)
    return url


@pytest.fixture
async def sessions(db_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = make_engine(db_url)
    sessions = make_sessionmaker(engine)
    # Here, not in wire(): one test wires twice and equity_snapshots.ts is unique.
    await seed_baseline(sessions, NOW)
    yield sessions
    await engine.dispose()


async def wire(
    tmp_path: Path,
    sessions: async_sessionmaker[AsyncSession],
    broker: SimBroker,
    *,
    orders: OrdersMode = "on",
    risk: Callable[[RiskEngine], EntryChecker] | None = None,
) -> tuple[CycleRunner, EventBus, RiskEngine, Ledger]:
    prof = profile()
    async with sessions() as s:
        strategy_id = (await repo.register_strategy(s, prof, "yaml")).id
    broker.process_bar(five(29))
    gate = ControlGate(tmp_path / "KILL", sessions)
    view = View()
    bus = EventBus(sessions)
    ledger = Ledger(bus, sessions, clock=lambda: NOW)
    engine = RiskEngine(
        broker,
        profile=prof,
        strategy_id=strategy_id,
        mode="paper",
        gate=gate,
        market=view,
        sessions=sessions,
        ledger=ledger,
        clock=lambda: NOW,
    )
    engine.last_snapshot_at = time.monotonic()
    engine.cash_reconciled()
    runner = CycleRunner(
        profile=prof,
        strategy_id=strategy_id,
        market=view,
        gate=gate,
        risk=engine if risk is None else risk(engine),
        bus=bus,
        sessions=sessions,
        clock=lambda: NOW,
        orders=orders,
    )
    await runner.recover()
    runner.open_admission()
    return runner, bus, engine, ledger


@pytest.fixture
async def wired(
    tmp_path: Path, sessions: async_sessionmaker[AsyncSession]
) -> AsyncIterator[tuple[CycleRunner, SimBroker]]:
    sim = sim_broker()
    runner, bus, _, _ = await wire(tmp_path, sessions, sim)
    yield runner, sim
    await runner.close(budget_s=5)
    await bus.close()


async def test_candidate_reaches_the_broker_and_waits_in_submitted(
    wired: tuple[CycleRunner, SimBroker], sessions: async_sessionmaker[AsyncSession]
) -> None:
    runner, _ = wired
    await runner.on_candidate(candidate())
    await runner.join()
    async with sessions() as s:
        (cycle,) = list(await s.scalars(select(m.Cycle)))
        (order,) = list(await s.scalars(select(m.Order)))
        jid = await repo.journal_id(s)
        events = list(
            await s.scalars(
                select(m.Event).where(m.Event.cycle_id == cycle.id).order_by(m.Event.id)
            )
        )
    assert cycle.state == "SUBMITTED"
    assert (order.cycle_id, order.status, order.client_order_id) == (
        cycle.id,
        "new",
        entry_client_id(str(jid), cycle.id),
    )
    assert [e.payload["to_state"] for e in events if e.type == "CycleTransitioned"] == [
        "NEW",
        "ENRICHING",
        "ANALYZING",
        "DECIDING",
        "RISK_CHECK",
        "SUBMITTED",
    ]


async def test_broker_accepts_then_the_ack_write_fails(
    wired: tuple[CycleRunner, SimBroker],
    sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner, sim = wired

    async def lost(*a: Any, **kw: Any) -> None:
        raise OperationalError("UPDATE orders", None, Exception("disk I/O error"))

    monkeypatch.setattr(repo, "update_order", lost)  # after submit_order() succeeded
    await runner.on_candidate(candidate())
    await runner.join()

    async with sessions() as s:
        (cycle,) = list(await s.scalars(select(m.Cycle)))
        (order,) = list(await s.scalars(select(m.Order)))
        jid = await repo.journal_id(s)
    assert (cycle.state, cycle.reject_reason) == ("ERROR", "RISK_CHECK: OperationalError")
    assert (order.status, order.client_order_id) == ("pending", entry_client_id(str(jid), cycle.id))
    assert (await sim.get_order("sim-1")).status == "new"  # it really is at the broker

    with capture_logs() as logs:
        await runner.on_candidate(candidate())
    assert [e["reason"] for e in logs if e["event"] == "cycle.dropped"] == [
        "open entry order on symbol"
    ]


async def test_forced_shutdown_after_broker_acceptance_keeps_the_order_recoverable(
    tmp_path: Path, sessions: async_sessionmaker[AsyncSession]
) -> None:
    """Spec §8: forcing check() is safe because the order row is durable before submit."""
    broker = AcceptThenHang()
    runner, bus, _, _ = await wire(tmp_path, sessions, broker)  # engine io budget: 10 s default
    await runner.on_candidate(candidate())
    await broker.accepted.wait()  # at the broker; the ack write has not happened

    with capture_logs() as logs:
        report = await runner.close(budget_s=0.1, cancel_wait_s=0.05)
    await bus.close()
    assert report.abandoned == ()
    assert any(e["event"] == "cycle.forced_cancel" for e in logs)

    async with sessions() as s:
        (cycle,) = list(await s.scalars(select(m.Cycle)))
        (order,) = list(await s.scalars(select(m.Order)))
        jid = await repo.journal_id(s)
    assert cycle.state == "RISK_CHECK"
    assert (order.status, order.client_order_id, order.broker_order_id) == (
        "pending",
        entry_client_id(str(jid), cycle.id),
        None,
    )
    assert broker.submits == 1
    assert (await broker.get_order("sim-1")).status == "new"  # really at the broker

    # Next start: recovery must not end it, and the symbol stays reserved.
    runner2, bus2, _, _ = await wire(tmp_path, sessions, broker)
    async with sessions() as s:
        assert await repo.cycle_state(s, cycle.id) == "RISK_CHECK"
    with capture_logs() as logs:
        await runner2.on_candidate(candidate())
    assert [e["reason"] for e in logs if e["event"] == "cycle.dropped"] == ["open cycle on symbol"]
    assert broker.submits == 1  # no second submission
    await runner2.close(budget_s=5)
    await bus2.close()


# --- operator entries (WP 1.6d-2, spec 2026-12-19 5.3) -------------------------------


def entry_request() -> EntryRequest:
    return EntryRequest(
        request_id="e" * 32,
        symbol=BTC,
        stop_pct=D("3"),
        tp_pct=D("9"),
        size_fraction=D("1"),
        reason="acceptance",
        source="cli",
        ts=NOW,
        mono=time.monotonic(),
        core_instance="core-1",
    )


class Recording:
    """The real engine's check(), recording the intents it was given."""

    def __init__(self, engine: RiskEngine) -> None:
        self.engine = engine
        self.intents: list[EntryIntent] = []

    async def check(self, intent: EntryIntent) -> OrderResult:
        self.intents.append(intent)
        return await self.engine.check(intent)


async def test_operator_entry_admitted_and_filled_through_check(
    tmp_path: Path, sessions: async_sessionmaker[AsyncSession]
) -> None:
    sim = sim_broker()
    recorded: list[Recording] = []

    def recording(engine: RiskEngine) -> EntryChecker:
        recorded.append(Recording(engine))
        return recorded[-1]

    runner, bus, engine, ledger = await wire(
        tmp_path, sessions, sim, orders="operator", risk=recording
    )
    try:
        request = entry_request()
        answer = await runner.on_operator(request)
        await runner.join()
        assert isinstance(answer, Admitted)
        async with sessions() as s:
            cycle = await s.get(m.Cycle, answer.cycle_id)
            (order,) = list(await s.scalars(select(m.Order)))
        assert cycle is not None and cycle.state == "SUBMITTED"
        assert (order.cycle_id, order.status) == (cycle.id, "new")
        assert cycle.rule_id == OPERATOR_RULE_ID
        assert cycle.signal_features["_request_id"] == request.request_id

        (intent,) = recorded[0].intents
        est_entry = D("100") * (1 + D("10") / D(10_000))  # ask 100, entry_slippage_bps 10
        assert intent.not_after == request.expires_at
        assert intent.not_after_mono == request.expires_mono
        assert (intent.stop, intent.take_profit) == (est_entry * D("0.97"), est_entry * D("1.09"))

        sim.process_bar(five(30))  # the next 5m bar trades through the limit
        assert await ledger.apply_all(await engine.sync_orders()) == frozenset()
        async with sessions() as s:
            assert await repo.cycle_state(s, cycle.id) == "FILLED"
    finally:
        await runner.close(budget_s=5)
        await bus.close()


async def test_operator_entry_dropped_under_orders_off(
    tmp_path: Path, sessions: async_sessionmaker[AsyncSession]
) -> None:
    sim = sim_broker()
    runner, bus, _, _ = await wire(tmp_path, sessions, sim, orders="off")
    try:
        assert sim.can_place_orders() and runner.admission_open  # only the switch says no
        assert await runner.on_operator(entry_request()) == Dropped("broker.orders is off")
        async with sessions() as s:
            assert list(await s.scalars(select(m.Cycle))) == []
    finally:
        await runner.close(budget_s=5)
        await bus.close()
