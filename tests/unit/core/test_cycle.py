"""Cycle Runner (WP 1.4; spec 2026-10-11-cycle-runner-design.md)."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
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

from autotrader.agents.stub import StubBuy, StubSkip
from autotrader.core import cycle as cycle_module
from autotrader.core.bus import CommitUncertain, EventBus
from autotrader.core.config import (
    OPERATOR_RULE_ID,
    RUNNER_CLOSE_BUDGET_S,
    OrdersMode,
    StrategyProfile,
    parse_profile,
)
from autotrader.core.cycle import CycleRunner, CycleSnapshot, CycleState, Decision, _Cursor
from autotrader.core.kill import ControlGate, ControlStatus, write_kill_file
from autotrader.core.operator import Admitted, Dropped, EntryRequest
from autotrader.core.scanner import CandidateSignal
from autotrader.core.types import Bar, Quote
from autotrader.journal import models as m
from autotrader.journal import repo
from autotrader.journal.db import make_engine, make_sessionmaker, upgrade
from autotrader.risk.engine import OrderResult
from autotrader.risk.resolve import entry_client_id
from autotrader.risk.types import EntryIntent, RiskDecision
from tests.dbhooks import CommitHook, hooked_sessionmaker

PROFILE_PATH = Path(__file__).resolve().parents[3] / "strategies" / "fast_momentum_v1.yaml"
BTC, ETH, SOL = "BTC/USD", "ETH/USD", "SOL/USD"
NOW = datetime(2026, 10, 9, 12, 0, tzinfo=UTC)
FIVE = timedelta(minutes=5)


def profile(max_cycles: int = 2) -> StrategyProfile:
    data: dict[str, Any] = yaml.safe_load(PROFILE_PATH.read_text())
    data["scanner"] = {**data["scanner"], "max_concurrent_cycles": max_cycles}
    return parse_profile(data)


def bars(symbol: str, spread: float = 1.0) -> list[Bar]:
    """30 flat 5m bars ending at NOW; high - low = 2 x spread, so ATR14 = 2 x spread."""
    return [
        Bar(
            symbol=symbol,
            timeframe="5m",
            ts=NOW - (30 - i) * FIVE,
            open=100.0,
            high=100.0 + spread,
            low=100.0 - spread,
            close=100.0,
            volume=1.0,
        )
        for i in range(30)
    ]


@dataclass
class Market:
    stale: set[str] = field(default_factory=set)
    quotes: dict[str, Quote | None] = field(
        default_factory=lambda: {
            s: Quote(symbol=s, ts=NOW, bid=99.98, ask=100.0) for s in (BTC, ETH, SOL)
        }
    )
    series: dict[str, list[Bar]] = field(
        default_factory=lambda: {s: bars(s) for s in (BTC, ETH, SOL)}
    )

    def history(self, symbol: str, timeframe: str) -> list[Bar]:
        return list(self.series.get(symbol, [])) if timeframe == "5m" else []

    def quote(self, symbol: str) -> Quote | None:
        return self.quotes.get(symbol)

    def last_price(self, symbol: str) -> float | None:
        q = self.quotes.get(symbol)
        return None if q is None else q.ask

    def is_stale(self, symbol: str) -> bool:
        return symbol in self.stale


class Clock:
    def __init__(self, now: datetime = NOW) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


class Mono:
    """The runner's monotonic clock, independent of the wall `Clock`."""

    def __init__(self, now: float = 5000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def approved(status: str | None) -> OrderResult:
    return OrderResult(
        RiskDecision(approved=True, reasons=(), qty=D("1")),
        order_row_id=1,
        status=status,
        broker_order_id="b-1",
    )


class FakeRisk:
    """`EntryChecker` double: records calls, optionally blocks until `release` is set."""

    def __init__(self, result: OrderResult | Exception | None = None) -> None:
        self.result: OrderResult | Exception = result if result is not None else approved("new")
        self.calls: list[EntryIntent] = []
        self.release: asyncio.Event | None = None
        self.swallow_cancel = False
        self.started = asyncio.Event()
        self.finished = asyncio.Event()

    async def check(self, intent: EntryIntent) -> OrderResult:
        self.calls.append(intent)
        self.started.set()
        try:
            while self.release is not None:
                try:
                    await self.release.wait()
                    break
                except asyncio.CancelledError:
                    if not self.swallow_cancel:
                        raise
            if isinstance(self.result, Exception):
                raise self.result
            return self.result
        finally:
            self.finished.set()


def candidate(
    symbol: str = BTC, score: float = 0.8, bar_ts: datetime = NOW - FIVE
) -> CandidateSignal:
    return CandidateSignal(
        ts=NOW,
        symbol=symbol,
        direction="long",
        rule_id="r1",
        score=score,
        timeframe="5m",
        bar_ts=bar_ts,
        features={"close": 100.0, "vol_z": None},
    )


@pytest.fixture
def db_url(tmp_path: Path) -> str:
    url = f"sqlite+aiosqlite:///{tmp_path / 'test.db'}"
    upgrade(url)
    return url


@pytest.fixture
async def sessions(db_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = make_engine(db_url)
    yield make_sessionmaker(engine)
    await engine.dispose()


@pytest.fixture
async def bus(sessions: async_sessionmaker[AsyncSession]) -> AsyncIterator[EventBus]:
    b = EventBus(sessions)
    yield b
    await b.close()


@pytest.fixture
def hook() -> CommitHook:
    return CommitHook()


@pytest.fixture
async def hbus(db_url: str, hook: CommitHook) -> AsyncIterator[EventBus]:
    engine = make_engine(db_url)
    b = EventBus(hooked_sessionmaker(engine, hook))
    yield b
    await b.close()
    await engine.dispose()


@pytest.fixture
def gate(tmp_path: Path, sessions: async_sessionmaker[AsyncSession]) -> ControlGate:
    return ControlGate(tmp_path / "KILL", sessions)


@pytest.fixture
async def strategy_id(sessions: async_sessionmaker[AsyncSession]) -> int:
    async with sessions() as s:
        return (await repo.register_strategy(s, profile(), "yaml")).id


async def make_runner(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: Any,
    risk: Any,
    strategy_id: int,
    *,
    max_cycles: int = 2,
    market: Market | None = None,
    clock: Clock | None = None,
    decide: Callable[[CandidateSignal, CycleSnapshot], Awaitable[Decision]] | None = None,
    step_timeout_s: float = 30.0,
    admit: bool = True,
    orders: OrdersMode = "on",
    monotonic: Callable[[], float] | None = None,
) -> CycleRunner:
    runner = CycleRunner(
        profile=profile(max_cycles),
        strategy_id=strategy_id,
        market=market or Market(),
        gate=gate,
        risk=risk,
        bus=bus,
        sessions=sessions,
        decide=decide,
        clock=clock or Clock(),
        step_timeout_s=step_timeout_s,
        orders=orders,
        monotonic=monotonic or Mono(),
    )
    if admit:
        await runner.recover()
        runner.open_admission()
    return runner


async def new_cycle(
    sessions: async_sessionmaker[AsyncSession],
    strategy_id: int,
    symbol: str = BTC,
    state: str = "NEW",
) -> int:
    async with sessions() as s:
        row = await repo.insert_cycle(
            s,
            strategy_id=strategy_id,
            symbol=symbol,
            rule_id="r1",
            signal_features={},
            state=state,
            now=NOW,
        )
        await s.commit()
        return row.id


async def cycle_row(sessions: async_sessionmaker[AsyncSession], cycle_id: int) -> m.Cycle:
    async with sessions() as s:
        row = await s.get(m.Cycle, cycle_id, populate_existing=True)
        assert row is not None
        return row


async def transitions(
    sessions: async_sessionmaker[AsyncSession], cycle_id: int
) -> list[dict[str, Any]]:
    async with sessions() as s:
        rows = await s.scalars(
            select(m.Event)
            .where(m.Event.type == "CycleTransitioned", m.Event.cycle_id == cycle_id)
            .order_by(m.Event.id)
        )
        return [r.payload for r in rows]


def edges(payloads: list[dict[str, Any]]) -> list[tuple[str | None, str]]:
    return [(p["from_state"], p["to_state"]) for p in payloads]


# --- FSM (Task 5) --------------------------------------------------------------------

PATH_TO_SUBMITTED = [
    ("NEW", "ENRICHING"),
    ("ENRICHING", "ANALYZING"),
    ("ANALYZING", "DECIDING"),
    ("DECIDING", "RISK_CHECK"),
    ("RISK_CHECK", "SUBMITTED"),
]


async def test_approved_entry_ends_submitted_with_a_full_audit_trail(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk(approved("new"))
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    cid = await new_cycle(sessions, strategy_id)

    await runner._run(cid, runner._scanner_entry(candidate()))

    assert (await cycle_row(sessions, cid)).state == "SUBMITTED"
    trail = await transitions(sessions, cid)
    assert edges(trail) == PATH_TO_SUBMITTED
    assert trail[2]["details"] == {"skipped": "no analyst in phase 1"}
    intent_details = trail[3]["details"]
    assert D(intent_details["stop"]) == D("97.1")
    assert D(intent_details["take_profit"]) == D("106.1")
    assert trail[4]["details"]["status"] == "new"
    (intent,) = risk.calls
    assert (intent.cycle_id, intent.symbol, intent.confidence) == (cid, BTC, D("0.50"))


@pytest.mark.parametrize(
    ("status", "final", "reason"),
    [
        ("filled", "FILLED", None),
        ("rejected", "REJECTED", "order rejected"),
        ("not_submitted", "REJECTED", "order not_submitted"),
        ("new", "SUBMITTED", None),
        ("unknown", "SUBMITTED", None),
        ("canceled", "SUBMITTED", None),  # an IOC cancel may follow a partial fill
    ],
)
async def test_order_status_mapping(
    status: str,
    final: str,
    reason: str | None,
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(approved(status)), strategy_id)
    cid = await new_cycle(sessions, strategy_id)
    await runner._run(cid, runner._scanner_entry(candidate()))
    row = await cycle_row(sessions, cid)
    assert (row.state, row.reject_reason) == (final, reason)


async def test_risk_rejection_ends_rejected_with_the_first_reason(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    rejected = OrderResult(RiskDecision(approved=False, reasons=("expectancy -1 <= 0", "x")))
    runner = await make_runner(sessions, bus, gate, FakeRisk(rejected), strategy_id)
    cid = await new_cycle(sessions, strategy_id)
    await runner._run(cid, runner._scanner_entry(candidate()))
    row = await cycle_row(sessions, cid)
    assert (row.state, row.reject_reason) == ("REJECTED", "expectancy -1 <= 0")


async def test_check_exception_is_error_and_never_retried(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk(RuntimeError("boom"))
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    cid = await new_cycle(sessions, strategy_id)
    await runner._run(cid, runner._scanner_entry(candidate()))
    row = await cycle_row(sessions, cid)
    assert (row.state, row.reject_reason) == ("ERROR", "RISK_CHECK: RuntimeError")
    assert len(risk.calls) == 1


async def test_stub_skip_is_rejected(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    cid = await new_cycle(sessions, strategy_id)
    await runner._run(cid, runner._scanner_entry(candidate(score=0.3)))
    row = await cycle_row(sessions, cid)
    assert row.state == "REJECTED"
    assert row.reject_reason is not None and row.reject_reason.startswith("decision: skip (")
    assert risk.calls == []


@pytest.mark.parametrize(
    ("tweak", "reason"),
    [
        ("stale", "symbol stale"),
        ("no_quote", "no ask"),
        ("zero_ask", "no ask"),
        ("nan_ask", "no ask"),
        ("no_bars", "ATR missing"),
        ("flat_bars", "ATR not positive"),
    ],
)
async def test_enrichment_failures_expire(
    tweak: str,
    reason: str,
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    market = Market()
    if tweak == "stale":
        market.stale.add(BTC)
    elif tweak == "no_quote":
        market.quotes[BTC] = None
    elif tweak == "zero_ask":
        market.quotes[BTC] = Quote(symbol=BTC, ts=NOW, bid=0.0, ask=0.0)
    elif tweak == "nan_ask":
        market.quotes[BTC] = Quote(symbol=BTC, ts=NOW, bid=99.0, ask=float("nan"))
    elif tweak == "no_bars":
        market.series[BTC] = []
    else:
        market.series[BTC] = bars(BTC, spread=0.0)
    risk = FakeRisk()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id, market=market)
    cid = await new_cycle(sessions, strategy_id)
    await runner._run(cid, runner._scanner_entry(candidate()))
    row = await cycle_row(sessions, cid)
    assert (row.state, row.reject_reason) == ("EXPIRED", reason)
    assert risk.calls == []


async def test_signal_gone_stale_while_deciding_expires_without_check(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    clock = Clock()

    async def slow_decide(c: CandidateSignal, snap: CycleSnapshot) -> Decision:
        clock.now = NOW + timedelta(minutes=6)  # > one period after the bar ended
        return StubBuy(
            stop=D("97"), take_profit=D("106"), confidence=D("0.5"), size_fraction=D("1")
        )

    risk = FakeRisk()
    runner = await make_runner(
        sessions, bus, gate, risk, strategy_id, clock=clock, decide=slow_decide
    )
    cid = await new_cycle(sessions, strategy_id)
    await runner._run(cid, runner._scanner_entry(candidate()))
    row = await cycle_row(sessions, cid)
    assert (row.state, row.reject_reason) == ("EXPIRED", "signal stale")
    assert edges(await transitions(sessions, cid))[-1] == ("RISK_CHECK", "EXPIRED")
    assert risk.calls == []


async def test_step_timeout_is_error_and_not_retried(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    calls = 0

    async def hang(c: CandidateSignal, snap: CycleSnapshot) -> Decision:
        nonlocal calls
        calls += 1
        await asyncio.Event().wait()
        return StubSkip("unreachable")

    # 1.0 s: real-time headroom for the non-hanging steps; only decide should time out.
    runner = await make_runner(
        sessions, bus, gate, FakeRisk(), strategy_id, decide=hang, step_timeout_s=1.0
    )
    cid = await new_cycle(sessions, strategy_id)
    await runner._run(cid, runner._scanner_entry(candidate()))
    row = await cycle_row(sessions, cid)
    assert (row.state, row.reject_reason) == ("ERROR", "DECIDING: timeout")
    assert calls == 1


def fail_transition_to(monkeypatch: pytest.MonkeyPatch, to_state: str) -> None:
    """The first write of a transition into `to_state` fails; later writes are real."""
    real = repo.transition_cycle
    failed = False

    async def flaky(session: AsyncSession, cycle_id: int, **kw: Any) -> None:
        nonlocal failed
        if kw["to_state"] == to_state and not failed:
            failed = True
            raise RuntimeError("disk I/O error")
        await real(session, cycle_id, **kw)

    monkeypatch.setattr(repo, "transition_cycle", flaky)


async def test_write_failure_before_check_falls_back_to_error(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fail_transition_to(monkeypatch, "ANALYZING")
    risk = FakeRisk()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    cid = await new_cycle(sessions, strategy_id)
    await runner._run(cid, runner._scanner_entry(candidate()))
    row = await cycle_row(sessions, cid)
    assert (row.state, row.reject_reason) == ("ERROR", "transition write failed")
    assert risk.calls == []


@pytest.mark.parametrize(
    ("status", "failing", "stays"),
    [("new", "SUBMITTED", "RISK_CHECK"), ("filled", "FILLED", "SUBMITTED")],
)
async def test_write_failure_after_check_keeps_the_last_committed_state(
    status: str,
    failing: str,
    stays: str,
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fail_transition_to(monkeypatch, failing)
    runner = await make_runner(sessions, bus, gate, FakeRisk(approved(status)), strategy_id)
    cid = await new_cycle(sessions, strategy_id)
    with capture_logs() as logs:
        await runner._run(cid, runner._scanner_entry(candidate()))
    assert (await cycle_row(sessions, cid)).state == stays
    assert all(p["to_state"] != "ERROR" for p in await transitions(sessions, cid))
    assert any(e["event"] == "cycle.stuck" for e in logs)


async def test_uncertain_commit_on_a_transition_suspends_admission_without_fallback(
    sessions: async_sessionmaker[AsyncSession],
    hbus: EventBus,
    hook: CommitHook,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, hbus, gate, FakeRisk(), strategy_id)
    cid = await new_cycle(sessions, strategy_id)
    hook.fail_before = 1  # NEW -> ENRICHING does not commit; read-back sees NEW
    await runner._run(cid, runner._scanner_entry(candidate()))
    assert runner.admission_suspended
    assert (await cycle_row(sessions, cid)).state == "NEW"
    assert await transitions(sessions, cid) == []  # no fallback ERROR write


# --- admission (Task 6) --------------------------------------------------------------


async def all_cycles(sessions: async_sessionmaker[AsyncSession]) -> list[m.Cycle]:
    async with sessions() as s:
        return list(await s.scalars(select(m.Cycle).order_by(m.Cycle.id)))


def dropped(logs: Sequence[Mapping[str, Any]]) -> list[str]:
    return [e["reason"] for e in logs if e["event"] == "cycle.dropped"]


class OpenGate:
    """Gate double without I/O: race tests need admission to reach its lock in a few
    event-loop turns, which a DB-backed gate read (aiosqlite thread) doesn't guarantee."""

    async def status(self, now: datetime | None = None) -> ControlStatus:
        return ControlStatus(killed=False, reasons=())


def hold_admission(monkeypatch: pytest.MonkeyPatch) -> tuple[asyncio.Event, asyncio.Event]:
    """The first admission blocks inside its transaction until `release` is set."""
    entered, release = asyncio.Event(), asyncio.Event()
    real = repo.open_cycle_symbols
    first = True

    async def held(session: AsyncSession) -> list[str]:
        nonlocal first
        if first:
            first = False
            entered.set()
            await release.wait()
        return await real(session)

    monkeypatch.setattr(repo, "open_cycle_symbols", held)
    return entered, release


async def test_admitted_candidate_gets_a_row_an_event_and_a_task(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(approved("new")), strategy_id)
    await runner.on_candidate(candidate())
    await runner.join()

    (row,) = await all_cycles(sessions)
    assert (row.symbol, row.rule_id, row.state) == (BTC, "r1", "SUBMITTED")
    assert row.signal_features["_timeframe"] == "5m"
    assert row.signal_features["_bar_ts"] == (NOW - FIVE).isoformat()
    first = (await transitions(sessions, row.id))[0]
    assert (first["from_state"], first["to_state"]) == (None, "NEW")


async def test_concurrency_cap_holds_for_simultaneous_candidates(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered, release = hold_admission(monkeypatch)
    runner = await make_runner(
        sessions, bus, OpenGate(), FakeRisk(approved("new")), strategy_id, max_cycles=1
    )
    with capture_logs() as logs:
        first = asyncio.create_task(runner.on_candidate(candidate(BTC)))
        await entered.wait()
        second = asyncio.create_task(runner.on_candidate(candidate(ETH)))
        for _ in range(20):
            await asyncio.sleep(0)
        assert not second.done()  # parked on the admission lock, not already dropped
        release.set()
        await asyncio.gather(first, second)
        await runner.join()
    assert [c.symbol for c in await all_cycles(sessions)] == [BTC]
    assert dropped(logs) == ["max_concurrent_cycles"]


async def test_one_open_cycle_per_symbol(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(approved("new")), strategy_id)
    with capture_logs() as logs:
        await runner.on_candidate(candidate(BTC))
        await runner.on_candidate(candidate(BTC))
        await runner.join()
    assert len(await all_cycles(sessions)) == 1
    assert dropped(logs) == ["open cycle on symbol"]


async def test_open_entry_order_of_an_error_cycle_blocks_its_symbol(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    cid = await new_cycle(sessions, strategy_id, state="ERROR")
    async with sessions() as s:
        await repo.insert_order(
            s,
            cycle_id=cid,
            client_order_id=entry_client_id(str(await repo.journal_id(s)), cid),
            symbol=BTC,
            mode="paper",
            type_="limit",
            side="buy",
            qty=D("1"),
            limit_price=D("100.1"),
            stop_price=None,
            tp_price=None,
            status="pending",
            now=NOW,
        )
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id)
    with capture_logs() as logs:
        await runner.on_candidate(candidate(BTC))
    assert dropped(logs) == ["open entry order on symbol"]
    assert len(await all_cycles(sessions)) == 1


async def test_stale_candidate_is_dropped(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id)
    with capture_logs() as logs:
        await runner.on_candidate(candidate(bar_ts=NOW - 3 * FIVE))
    assert dropped(logs) == ["signal stale"]
    assert await all_cycles(sessions) == []


class BrokenGate:
    def __init__(self, hang: bool) -> None:
        self.hang = hang

    async def status(self, now: datetime | None = None) -> ControlStatus:
        if self.hang:
            await asyncio.Event().wait()
        raise RuntimeError("control state unreadable")


@pytest.mark.parametrize(
    ("gate_kind", "reason_prefix"),
    [
        ("killed", "entries blocked"),
        ("raises", "gate unavailable: RuntimeError"),
        ("hangs", "gate unavailable: TimeoutError"),
    ],
)
async def test_gate_blocks_admission_fail_closed(
    gate_kind: str,
    reason_prefix: str,
    tmp_path: Path,
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    use: Any = gate
    if gate_kind == "killed":
        write_kill_file(tmp_path / "KILL", source="cli", reason="test", now=NOW)
    else:
        use = BrokenGate(hang=gate_kind == "hangs")
    # Only the gate that never answers needs the tiny budget; the real gate (kill file + DB)
    # and the raising gate get the default budget, so only the hung read can time out.
    budget = 0.01 if gate_kind == "hangs" else 30.0
    runner = await make_runner(sessions, bus, use, FakeRisk(), strategy_id, step_timeout_s=budget)
    with capture_logs() as logs:
        await runner.on_candidate(candidate())
    (reason,) = dropped(logs)
    assert reason.startswith(reason_prefix)
    assert await all_cycles(sessions) == []


async def test_db_error_at_admission_is_logged_not_raised(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def broken(*a: Any, **kw: Any) -> m.Cycle:
        raise OperationalError("INSERT", None, Exception("database is locked"))

    monkeypatch.setattr(repo, "insert_cycle", broken)
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id)
    with capture_logs() as logs:
        await runner.on_candidate(candidate())  # must not raise
    assert any(e["event"] == "cycle.admission_failed" for e in logs)
    assert await all_cycles(sessions) == []


async def test_uncertain_admission_suspends_and_a_late_landing_insert_never_breaks_the_cap(
    sessions: async_sessionmaker[AsyncSession],
    hbus: EventBus,
    hook: CommitHook,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk(approved("filled"))
    risk.release = asyncio.Event()
    runner = await make_runner(sessions, hbus, gate, risk, strategy_id, max_cycles=2)

    await runner.on_candidate(candidate(SOL))  # a running cycle, held inside check()
    await risk.started.wait()

    hook.fail_before = 1  # BTC's insert does not commit; the read-back sees nothing
    with capture_logs() as logs:
        await runner.on_candidate(candidate(BTC))
        assert runner.admission_suspended
        await runner.on_candidate(candidate(ETH))  # would be admitted without suspension
    assert dropped(logs) == ["admission suspended: commit uncertain"]

    await new_cycle(sessions, strategy_id, symbol=BTC)  # the uncertain insert "lands"
    open_ = [c for c in await all_cycles(sessions) if c.state not in repo.TERMINAL_CYCLE_STATES]
    assert len(open_) <= 2

    risk.release.set()  # cycles already running are unaffected
    await runner.join()
    sol = next(c for c in await all_cycles(sessions) if c.symbol == SOL)
    assert sol.state == "FILLED"


async def test_suspension_is_checked_inside_the_admission_lock(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered, release = hold_admission(monkeypatch)
    runner = await make_runner(sessions, bus, OpenGate(), FakeRisk(approved("new")), strategy_id)
    real_publish = runner._bus.publish_tx
    publish_calls = 0

    async def counted(*a: Any, **kw: Any) -> Any:
        nonlocal publish_calls
        if "_admit" in a[0].__qualname__:  # admission units only, not cycle transitions
            publish_calls += 1
        return await real_publish(*a, **kw)

    monkeypatch.setattr(runner._bus, "publish_tx", counted)
    with capture_logs() as logs:
        first = asyncio.create_task(runner.on_candidate(candidate(BTC)))
        await entered.wait()
        second = asyncio.create_task(runner.on_candidate(candidate(ETH)))
        for _ in range(20):
            await asyncio.sleep(0)  # `second` passed the pre-lock checks and waits
        assert runner._admission_lock.locked() and not second.done()
        runner._suspend(CommitUncertain("elsewhere"))
        release.set()
        await asyncio.gather(first, second)
        await runner.join()
    assert [c.symbol for c in await all_cycles(sessions)] == [BTC]
    assert dropped(logs) == ["admission suspended: commit uncertain"]
    assert publish_calls == 1  # `second` was stopped by the in-lock check, never reached the bus


async def test_suspension_by_a_surviving_unit_stops_an_admission_queued_on_the_bus(
    sessions: async_sessionmaker[AsyncSession],
    hbus: EventBus,
    hook: CommitHook,
    strategy_id: int,
) -> None:
    """Review P1 (2026-10-11): an admission that passed the admission-lock check and
    waits for the bus lock must still see a suspension set by the unit ahead of it."""
    runner = await make_runner(sessions, hbus, OpenGate(), FakeRisk(approved("new")), strategy_id)
    sol = await new_cycle(sessions, strategy_id, symbol=SOL)
    release = asyncio.Event()
    hook.block_before = release  # SOL's NEW -> ENRICHING unit parks holding the bus lock
    hook.fail_before = 1  # ... and then does not commit; the read-back sees NEW
    running = asyncio.create_task(runner._run(sol, runner._scanner_entry(candidate(SOL))))
    await hook.reached.wait()
    running.cancel()  # the publishing caller goes away; the bus-owned unit survives
    with pytest.raises(asyncio.CancelledError):
        await running

    admitting = asyncio.create_task(runner.on_candidate(candidate(BTC)))
    for _ in range(20):
        await asyncio.sleep(0)  # BTC passed both flag checks; its unit waits for the bus
    assert not runner.admission_suspended and not admitting.done()

    with capture_logs() as logs:
        release.set()
        await admitting
    assert runner.admission_suspended
    assert dropped(logs) == ["admission suspended: commit uncertain"]
    assert [c.symbol for c in await all_cycles(sessions)] == [SOL]


# --- recovery (Task 6) ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("state", "with_order", "after", "reason"),
    [
        ("NEW", False, "ERROR", "interrupted"),
        ("ENRICHING", False, "ERROR", "interrupted"),
        ("ANALYZING", False, "ERROR", "interrupted"),
        ("DECIDING", False, "ERROR", "interrupted"),
        ("RISK_CHECK", False, "ERROR", "interrupted"),
        ("RISK_CHECK", True, "RISK_CHECK", None),
        ("SUBMITTED", True, "SUBMITTED", None),
        ("FILLED", True, "FILLED", None),
    ],
)
async def test_recover(
    state: str,
    with_order: bool,
    after: str,
    reason: str | None,
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    cid = await new_cycle(sessions, strategy_id, state=state)
    if with_order:
        async with sessions() as s:
            await repo.insert_order(
                s,
                cycle_id=cid,
                client_order_id=entry_client_id(str(await repo.journal_id(s)), cid),
                symbol=BTC,
                mode="paper",
                type_="limit",
                side="buy",
                qty=D("1"),
                limit_price=D("100.1"),
                stop_price=None,
                tp_price=None,
                status="pending",
                now=NOW,
            )
    await (await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)).recover()
    row = await cycle_row(sessions, cid)
    assert (row.state, row.reject_reason) == (after, reason)


# --- shutdown (Task 7) ---------------------------------------------------------------


async def test_close_cancels_a_cycle_before_check_and_recover_ends_it(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    deciding = asyncio.Event()

    async def hang(c: CandidateSignal, snap: CycleSnapshot) -> Decision:
        deciding.set()
        await asyncio.Event().wait()
        return StubSkip("unreachable")

    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, decide=hang)
    await runner.on_candidate(candidate())
    await deciding.wait()
    report = await runner.close(budget_s=5)
    assert report.abandoned == ()
    (row,) = await all_cycles(sessions)
    assert row.state == "DECIDING"

    await (await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)).recover()
    assert (await cycle_row(sessions, row.id)).state == "ERROR"


async def test_close_drains_a_check_that_finishes_in_time(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk(approved("new"))
    risk.release = asyncio.Event()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    await runner.on_candidate(candidate())
    await risk.started.wait()
    closing = asyncio.create_task(runner.close(budget_s=5, cancel_wait_s=1))
    for _ in range(20):
        await asyncio.sleep(0)
    assert not closing.done()  # draining the check
    risk.release.set()
    report = await closing
    assert report.abandoned == ()
    (row,) = await all_cycles(sessions)
    assert row.state == "SUBMITTED"


async def test_close_forces_a_check_past_the_drain_deadline(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk(approved("new"))
    risk.release = asyncio.Event()  # never set: check() only ends by cancellation
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    await runner.on_candidate(candidate())
    await risk.started.wait()
    with capture_logs() as logs:
        report = await runner.close(budget_s=0.05, cancel_wait_s=0.04)
    assert report.abandoned == ()
    assert any(e["event"] == "cycle.forced_cancel" for e in logs)
    (row,) = await all_cycles(sessions)
    assert row.state == "RISK_CHECK"
    # FakeRisk writes no order row, so this test proves the forced cancel only; that a
    # forced cycle keeps a durable, recoverable order is proven on the real engine
    # (Task 8, test_forced_shutdown_after_broker_acceptance_keeps_the_order_recoverable).


async def test_close_reports_a_task_that_ignores_cancellation(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk(approved("new"))
    risk.release = asyncio.Event()
    risk.swallow_cancel = True
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    await runner.on_candidate(candidate())
    await risk.started.wait()
    with capture_logs() as logs:
        report = await runner.close(budget_s=0.05, cancel_wait_s=0.04)
    (cid,) = report.abandoned
    assert any(e["event"] == "cycle.task_abandoned" and e["cycle_id"] == cid for e in logs)
    risk.release.set()  # clean up the abandoned check
    await risk.finished.wait()


async def test_close_does_not_wait_for_an_admission_and_that_cycle_never_starts(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered, release = hold_admission(monkeypatch)
    risk = FakeRisk()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    admitting = asyncio.create_task(runner.on_candidate(candidate(BTC)))
    await entered.wait()
    report = await asyncio.wait_for(runner.close(budget_s=5), timeout=5)  # safety net only
    assert report.abandoned == ()
    with capture_logs() as logs:
        release.set()
        await admitting
        await runner.on_candidate(candidate(ETH))
    assert any(e["event"] == "cycle.not_started" for e in logs)
    assert dropped(logs) == ["shutting down"]
    (row,) = await all_cycles(sessions)
    assert row.state == "NEW" and risk.calls == []
    await (await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)).recover()
    assert (await cycle_row(sessions, row.id)).state == "ERROR"


async def test_a_step_that_swallows_cancellation_never_starts_check_after_close(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    deciding, swallowed, proceed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def stubborn(c: CandidateSignal, snap: CycleSnapshot) -> Decision:
        deciding.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:  # e.g. an SDK call that eats the cancellation
            swallowed.set()
        await proceed.wait()
        return StubBuy(D("98"), D("104"), D("0.6"), D("1"))

    risk = FakeRisk()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id, decide=stubborn)
    await runner.on_candidate(candidate())
    await deciding.wait()
    closing = asyncio.create_task(runner.close(budget_s=5))
    await swallowed.wait()
    proceed.set()  # decide returns after close() began
    report = await closing
    assert report.abandoned == ()
    assert risk.calls == []
    (row,) = await all_cycles(sessions)
    assert row.state == "DECIDING"  # RISK_CHECK was never written

    await (await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)).recover()
    assert (await cycle_row(sessions, row.id)).state == "ERROR"


async def test_risk_check_entered_after_close_started_never_calls_check(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    cid = await new_cycle(sessions, strategy_id, state="RISK_CHECK")
    intent = EntryIntent(
        cycle_id=cid,
        symbol=BTC,
        stop=D("98"),
        take_profit=D("104"),
        confidence=D("0.6"),
        size_fraction=D("1"),
    )
    await runner.close(budget_s=1)
    await runner._risk_check(_Cursor(cid, CycleState.RISK_CHECK), intent)
    assert risk.calls == []
    assert (await cycle_row(sessions, cid)).state == "RISK_CHECK"
    await (await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)).recover()
    assert (await cycle_row(sessions, cid)).state == "ERROR"


async def test_recover_must_run_before_admission(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk()
    risk.release = asyncio.Event()  # keeps the admitted cycle's task alive
    runner = await make_runner(sessions, bus, gate, risk, strategy_id)
    await runner.on_candidate(candidate())
    await risk.started.wait()
    with pytest.raises(RuntimeError, match="before admission"):
        await runner.recover()
    risk.release.set()
    await runner.join()


class LedgerFirstRisk(FakeRisk):
    """check() returns after another check's sync already completed this cycle (WP 1.5b)."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        super().__init__(approved("new"))
        self.sessions = sessions

    async def check(self, intent: EntryIntent) -> OrderResult:
        result = await super().check(intent)
        async with self.sessions() as s:
            await repo.transition_cycle(
                s, intent.cycle_id, from_state="RISK_CHECK", to_state="FILLED", now=NOW
            )
            await s.commit()
        return result


async def test_a_cycle_the_ledger_completed_first_is_not_stuck(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, LedgerFirstRisk(sessions), strategy_id)
    cid = await new_cycle(sessions, strategy_id)
    with capture_logs() as logs:
        await runner._run(cid, runner._scanner_entry(candidate()))
    assert (await cycle_row(sessions, cid)).state == "FILLED"
    names = [e["event"] for e in logs]
    assert "cycle.completed_elsewhere" in names
    assert "cycle.stuck" not in names and "bus.unit_failed" not in names


# --- startup admission (WP 1.5d-3) ---------------------------------------------------


def admission_opened(logs: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    return [e for e in logs if e["event"] == "cycle.admission_open"]


async def test_new_runner_drops_with_reconciliation_pending(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)
    with capture_logs() as logs:
        await runner.on_candidate(candidate())
    assert dropped(logs) == ["startup reconciliation pending"]
    assert await all_cycles(sessions) == []


async def test_disabled_runner_drops_with_all_reasons(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)
    await runner.recover()
    runner.disable_admission("backfill failed")
    runner.disable_admission("recover failed")
    runner.disable_admission("backfill failed")
    runner.open_admission()
    assert runner.admission_disabled == ("backfill failed", "recover failed")
    assert not runner.admission_open
    with capture_logs() as logs:
        await runner.on_candidate(candidate())
    assert dropped(logs) == ["admission disabled: backfill failed, recover failed"]
    assert await all_cycles(sessions) == []


async def test_open_admission_requires_a_clean_recover(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)
    with pytest.raises(RuntimeError, match="clean recover"):
        runner.open_admission()

    async def broken(session: AsyncSession) -> list[m.Cycle]:
        raise OperationalError("SELECT", None, Exception("database is locked"))

    monkeypatch.setattr(repo, "open_cycles", broken)
    with pytest.raises(OperationalError):
        await runner.recover()
    with pytest.raises(RuntimeError, match="clean recover"):
        runner.open_admission()
    assert not runner.admission_open


async def test_open_admission_is_idempotent_and_logs_once(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)
    await runner.recover()
    with capture_logs() as logs:
        runner.open_admission()
        runner.open_admission()
    assert len(admission_opened(logs)) == 1
    assert runner.admission_open is True


async def test_open_admission_after_close_is_a_noop(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)
    await runner.recover()
    await runner.close(budget_s=1)
    with capture_logs() as logs:
        runner.open_admission()
        await runner.on_candidate(candidate())
    assert admission_opened(logs) == []
    assert dropped(logs) == ["shutting down"]


async def test_recover_after_a_closed_runner_dropped_a_candidate_raises(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, admit=False)
    await runner.on_candidate(candidate())
    with pytest.raises(RuntimeError, match="before admission"):
        await runner.recover()


def test_runner_uses_the_config_close_budget() -> None:
    assert cycle_module.CLOSE_BUDGET_S == RUNNER_CLOSE_BUDGET_S


# --- broker.orders and operator entries (WP 1.6d-2, spec 2026-12-19 4, 5.3) ---------


def entry_request(symbol: str = BTC, ts: datetime = NOW, mono: float = 5000.0) -> EntryRequest:
    return EntryRequest(
        request_id="f" * 32,
        symbol=symbol,
        stop_pct=D("2"),
        tp_pct=D("4"),
        size_fraction=D("0.5"),
        reason="manual test",
        source="cli",
        ts=ts,
        mono=mono,
        core_instance="core-1",
    )


class SteppingGate:
    """Open gate that runs `step` while admission awaits it (time passes in the gate)."""

    def __init__(self, step: Callable[[], None]) -> None:
        self.step = step

    async def status(self, now: datetime | None = None) -> ControlStatus:
        self.step()
        return ControlStatus(killed=False, reasons=())


@pytest.mark.parametrize("orders", ["off", "operator"])
async def test_scanner_candidate_dropped_unless_orders_on(
    orders: OrdersMode,
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id, orders=orders)
    with capture_logs() as logs:
        await runner.on_candidate(candidate())
    assert dropped(logs) == [f"scanner admission off (broker.orders: {orders})"]
    (drop,) = [e for e in logs if e["event"] == "cycle.dropped"]
    assert drop["source"] == "scanner"
    assert await all_cycles(sessions) == []
    assert risk.calls == []


async def test_scanner_candidate_admitted_with_orders_on(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, orders="on")
    with capture_logs() as logs:
        await runner.on_candidate(candidate())
        await runner.join()
    assert dropped(logs) == []
    (row,) = await all_cycles(sessions)
    assert (row.rule_id, row.state) == ("r1", "SUBMITTED")


async def test_operator_entry_admitted_with_its_request_on_the_row(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk(approved("new"))
    runner = await make_runner(sessions, bus, gate, risk, strategy_id, orders="operator")
    request = entry_request()
    answer = await runner.on_operator(request)
    await runner.join()
    (row,) = await all_cycles(sessions)
    assert answer == Admitted(row.id)
    assert (row.symbol, row.rule_id, row.state) == (BTC, OPERATOR_RULE_ID, "SUBMITTED")
    assert row.signal_features == {
        "_source": "operator",
        "_request_id": request.request_id,
        "_request_ts": NOW.isoformat(),
        "stop_pct": "2",
        "tp_pct": "4",
        "size_fraction": "0.5",
        "reason": "manual test",
    }
    (intent,) = risk.calls
    assert (intent.not_after, intent.not_after_mono) == (request.expires_at, 5030.0)
    est_entry = D("100") * (1 + D("10") / D(10_000))  # profile entry_slippage_bps 10
    assert intent.stop == est_entry * D("0.98")
    assert intent.take_profit == est_entry * D("1.04")
    assert intent.size_fraction == D("0.5")


async def test_operator_admitted_when_closing_after_commit(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered, release = hold_admission(monkeypatch)
    risk = FakeRisk()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id, orders="operator")
    admitting = asyncio.create_task(runner.on_operator(entry_request()))
    await entered.wait()
    report = await asyncio.wait_for(runner.close(budget_s=5), timeout=5)  # safety net only
    assert report.abandoned == ()
    with capture_logs() as logs:
        release.set()
        answer = await admitting
    (row,) = await all_cycles(sessions)
    assert answer == Admitted(row.id)
    assert any(e["event"] == "cycle.not_started" for e in logs)
    assert not any(e["event"] == "cycle.admitted" for e in logs)
    assert runner._tasks == {}
    assert row.state == "NEW" and risk.calls == []


async def test_operator_entry_blocked_by_closed_admission(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(
        sessions, bus, gate, FakeRisk(), strategy_id, orders="operator", admit=False
    )
    request = entry_request()
    with capture_logs() as logs:
        answer = await runner.on_operator(request)
    assert answer == Dropped("startup reconciliation pending")
    (drop,) = [e for e in logs if e["event"] == "cycle.dropped"]
    assert (drop["source"], drop["request_id"]) == ("operator", request.request_id)
    assert await all_cycles(sessions) == []
    with pytest.raises(RuntimeError, match="before admission"):  # the recover() guard
        await runner.recover()


async def test_operator_entry_blocked_by_gate(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    async with sessions() as s:
        await repo.set_control(s, "paused", True)
        await s.commit()
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, orders="operator")
    answer = await runner.on_operator(entry_request())
    assert answer == Dropped("entries blocked: trading paused (manual resume required)")
    assert await all_cycles(sessions) == []


async def test_operator_entry_caps_apply(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    risk = FakeRisk()
    runner = await make_runner(sessions, bus, gate, risk, strategy_id, orders="operator")
    await new_cycle(sessions, strategy_id, symbol=BTC)  # after recover(), which would end it
    assert await runner.on_operator(entry_request(BTC)) == Dropped("open cycle on symbol")
    assert len(await all_cycles(sessions)) == 1
    assert risk.calls == []


async def test_operator_request_expired_after_gate_await(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    strategy_id: int,
) -> None:
    clock = Clock()
    request = entry_request()

    def step() -> None:
        clock.now = request.expires_at + timedelta(microseconds=1)

    runner = await make_runner(
        sessions, bus, SteppingGate(step), FakeRisk(), strategy_id, clock=clock, orders="operator"
    )
    assert await runner.on_operator(request) == Dropped("request stale")
    assert await all_cycles(sessions) == []


async def test_operator_request_expired_after_gate_await_never_reaches_the_insert_unit(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only the re-check right after the gate await stops the request before the bus."""
    clock = Clock()
    request = entry_request()

    def step() -> None:
        clock.now = request.expires_at + timedelta(microseconds=1)

    runner = await make_runner(
        sessions, bus, SteppingGate(step), FakeRisk(), strategy_id, clock=clock, orders="operator"
    )
    published: list[Any] = []
    real_publish = runner._bus.publish_tx

    async def spy(*a: Any, **kw: Any) -> Any:
        published.append(a)
        return await real_publish(*a, **kw)

    monkeypatch.setattr(runner._bus, "publish_tx", spy)
    assert await runner.on_operator(request) == Dropped("request stale")
    assert published == []


async def test_operator_request_expired_inside_build(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    strategy_id: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Clock()
    request = entry_request()
    runner = await make_runner(
        sessions, bus, OpenGate(), FakeRisk(), strategy_id, clock=clock, orders="operator"
    )
    real_publish = runner._bus.publish_tx

    async def slow_bus(*a: Any, **kw: Any) -> Any:
        clock.now = request.expires_at + timedelta(microseconds=1)  # waited on the bus lock
        return await real_publish(*a, **kw)

    monkeypatch.setattr(runner._bus, "publish_tx", slow_bus)
    assert await runner.on_operator(request) == Dropped("request stale")
    assert await all_cycles(sessions) == []


async def test_operator_monotonic_deadline_survives_wall_step_back(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    strategy_id: int,
) -> None:
    clock, mono = Clock(), Mono()
    request = entry_request()

    def step() -> None:
        clock.now = NOW - timedelta(hours=1)  # the wall clock is stepped back...
        mono.now = request.expires_mono + 0.001  # ...but 30 s really passed

    runner = await make_runner(
        sessions,
        bus,
        SteppingGate(step),
        FakeRisk(),
        strategy_id,
        clock=clock,
        monotonic=mono,
        orders="operator",
    )
    assert await runner.on_operator(request) == Dropped("request stale")
    assert await all_cycles(sessions) == []


async def test_operator_cycle_expires_after_risk_check_advance(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    clock = Clock()
    request = entry_request()
    risk = FakeRisk()
    runner = await make_runner(
        sessions, bus, gate, risk, strategy_id, clock=clock, orders="operator"
    )
    cid = await new_cycle(sessions, strategy_id)
    clock.now = request.expires_at + timedelta(microseconds=1)  # expired after admission
    await runner._run(cid, runner._operator_entry(request))
    row = await cycle_row(sessions, cid)
    assert (row.state, row.reject_reason) == ("EXPIRED", "request stale")
    assert edges(await transitions(sessions, cid))[-1] == ("RISK_CHECK", "EXPIRED")
    assert risk.calls == []


async def test_cycle_admitted_log_carries_source(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    gate: ControlGate,
    strategy_id: int,
) -> None:
    runner = await make_runner(sessions, bus, gate, FakeRisk(), strategy_id, orders="on")
    request = entry_request(ETH)
    with capture_logs() as logs:
        await runner.on_candidate(candidate(BTC))
        await runner.on_operator(request)
        await runner.join()
    admitted = [e for e in logs if e["event"] == "cycle.admitted"]
    assert [(e["symbol"], e["source"]) for e in admitted] == [(BTC, "scanner"), (ETH, "operator")]
    assert admitted[1]["rule_id"] == OPERATOR_RULE_ID
    assert admitted[1]["request_id"] == request.request_id
