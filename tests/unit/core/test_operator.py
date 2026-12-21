"""Operator entry requests and the operator decision (spec 2026-12-19 5.2, 5.3)."""

from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D
from pathlib import Path
from typing import Any

import pytest
import structlog
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autotrader.agents.stub import StubBuy, StubSkip
from autotrader.core import operator
from autotrader.core.config import RiskLimits, load_profile
from autotrader.core.operator import (
    CORE_INSTANCE_KEY,
    ENTRY_POLL_S,
    ENTRY_REQUEST_FUTURE_S,
    ENTRY_REQUEST_MAX_AGE_S,
    ENTRY_REQUESTED_KEY,
    ENTRY_RESULT_KEY,
    Admitted,
    Dropped,
    EntryAnswer,
    EntryRequest,
    EntryRequestRefused,
    OperatorEntries,
    clear_own_request,
    operator_decide,
    parse_entry_request,
    read_entry_result,
    request_entry,
)
from autotrader.journal import repo
from autotrader.journal.db import make_engine, make_sessionmaker, upgrade

PROFILE_PATH = Path(__file__).resolve().parents[3] / "strategies" / "fast_momentum_v1.yaml"
TS = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)


def limits(**update: object) -> RiskLimits:
    return load_profile(PROFILE_PATH).risk.model_copy(update=update)


def request(
    stop_pct: str = "1", tp_pct: str = "3", size_fraction: str = "0.5", mono: float = 1000.0
) -> EntryRequest:
    return EntryRequest(
        request_id="a" * 32,
        symbol="BTC/USD",
        stop_pct=D(stop_pct),
        tp_pct=D(tp_pct),
        size_fraction=D(size_fraction),
        reason="test",
        source="cli",
        ts=TS,
        mono=mono,
        core_instance="core-1",
    )


def test_entry_request_deadlines_json_and_staleness() -> None:
    req = request()
    assert ENTRY_REQUEST_MAX_AGE_S == 30.0
    assert req.expires_at == TS + timedelta(seconds=30)
    assert req.expires_mono == 1030.0
    assert req.as_json() == {
        "request_id": "a" * 32,
        "symbol": "BTC/USD",
        "stop_pct": "1",
        "tp_pct": "3",
        "size_fraction": "0.5",
        "reason": "test",
        "source": "cli",
        "ts": TS.isoformat(),
        "mono": 1000.0,
        "core_instance": "core-1",
    }
    assert not req.stale(req.expires_at, req.expires_mono)  # the deadline itself still counts
    assert req.stale(req.expires_at + timedelta(microseconds=1), 1000.0)  # wall passed
    assert req.stale(TS, 1030.001)  # monotonic passed, wall even stepped back
    assert req.stale(TS - timedelta(hours=1), 1030.001)


def test_operator_decide_geometry_and_confidence() -> None:
    lim = limits(entry_slippage_bps=D("10"), default_win_rate_prior=D("0.40"))
    decision = operator_decide(D("100"), request(), lim)
    assert decision == StubBuy(
        stop=D("99.099"),  # est_entry 100.1 x 0.99
        take_profit=D("103.103"),  # 100.1 x 1.03
        confidence=D("0.50"),  # prior 0.40 + stub margin 0.10
        size_fraction=D("0.5"),
    )


def test_operator_decide_confidence_is_capped_at_one() -> None:
    lim = limits(default_win_rate_prior=D("0.95"))
    decision = operator_decide(D("100"), request(), lim)
    assert isinstance(decision, StubBuy) and decision.confidence == D(1)


def test_operator_decide_skips_non_positive_stop() -> None:
    decision = operator_decide(D("100"), request(stop_pct="100"), limits())
    assert isinstance(decision, StubSkip)
    assert decision.reason.startswith("stop ") and decision.reason.endswith(" <= 0")
    assert D(decision.reason.split()[1]) == 0


# --- request protocol and the core's poll loop (spec 5.2) -------------------------------

START = datetime(2026, 12, 19, 12, 0, 10, tzinfo=UTC)
MONO = 5000.0
Behaviour = Callable[[EntryRequest], Awaitable[EntryAnswer]]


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


class Clocks:
    def __init__(self) -> None:
        self.now = START
        self.mono = MONO

    def wall(self) -> datetime:
        return self.now

    def monotonic(self) -> float:
        return self.mono


class FakeAdmitter:
    """Records each request and the journal's entry state at the call."""

    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], behaviour: Behaviour | None = None
    ) -> None:
        self.sessions = sessions
        self.behaviour = behaviour or self.admit
        self.calls: list[EntryRequest] = []
        self.seen: list[tuple[Any, Any]] = []

    async def on_operator(self, request: EntryRequest) -> EntryAnswer:
        self.calls.append(request)
        async with self.sessions() as s:
            self.seen.append(
                (
                    await repo.get_control(s, ENTRY_REQUESTED_KEY),
                    await repo.get_control(s, ENTRY_RESULT_KEY),
                )
            )
        return await self.behaviour(request)

    async def admit(self, request: EntryRequest) -> EntryAnswer:
        return Admitted(await commit_cycle(self.sessions, request.request_id))


async def commit_cycle(sessions: async_sessionmaker[AsyncSession], request_id: str) -> int:
    async with sessions() as s:
        sid = (await repo.register_strategy(s, load_profile(PROFILE_PATH), "y", now=TS)).id
        row = await repo.insert_cycle(
            s,
            strategy_id=sid,
            symbol="BTC/USD",
            rule_id="operator",
            signal_features={"_source": "operator", "_request_id": request_id},
            state="NEW",
            now=TS,
        )
        await s.commit()
        return row.id


class LockFault:
    """Wraps `lock_entry_state`; raises while `failing` > 0 (a DB outage at that write)."""

    def __init__(self) -> None:
        self.failing = 0
        self.calls = 0
        self.fail_at: set[int] = set()  # call numbers (counted from `calls`) that fail

    async def __call__(self, session: AsyncSession) -> None:
        self.calls += 1
        if self.failing > 0 or self.calls in self.fail_at:
            self.failing = max(0, self.failing - 1)
            raise OperationalError("UPDATE", {}, Exception("database is locked"))
        await _real_lock(session)


_real_lock = operator.lock_entry_state


@pytest.fixture
def fault(monkeypatch: pytest.MonkeyPatch) -> LockFault:
    spy = LockFault()
    monkeypatch.setattr(operator, "lock_entry_state", spy)
    return spy


async def started(
    sessions: async_sessionmaker[AsyncSession],
    admitter: FakeAdmitter,
    clocks: Clocks,
) -> OperatorEntries:
    core = OperatorEntries(sessions, admitter, clock=clocks.wall, monotonic=clocks.monotonic)
    await core.start()
    return core


async def ask(
    sessions: async_sessionmaker[AsyncSession], clocks: Clocks, symbol: str = "BTC/USD"
) -> EntryRequest:
    return await request_entry(
        sessions,
        symbol=symbol,
        stop_pct=D("1"),
        tp_pct=D("3"),
        size_fraction=D("0.5"),
        reason="test",
        now=clocks.now,
        mono=clocks.mono,
    )


async def result(sessions: async_sessionmaker[AsyncSession]) -> dict[str, Any] | None:
    async with sessions() as s:
        return await read_entry_result(s)


async def pending(sessions: async_sessionmaker[AsyncSession]) -> Any:
    async with sessions() as s:
        return await repo.get_control(s, ENTRY_REQUESTED_KEY)


async def put(sessions: async_sessionmaker[AsyncSession], key: str, value: Any) -> None:
    async with sessions() as s:
        await repo.set_control(s, key, value)


def taken(req: EntryRequest) -> dict[str, Any]:
    return {"request_id": req.request_id, "request_ts": req.ts.isoformat(), "outcome": "taken"}


def answer(req: EntryRequest, outcome: str, **extra: Any) -> dict[str, Any]:
    return {"request_id": req.request_id, "request_ts": req.ts.isoformat(), "outcome": outcome} | (
        extra
    )


async def raise_runtime(request: EntryRequest) -> EntryAnswer:
    raise RuntimeError("boom")


def test_protocol_constants() -> None:
    assert (ENTRY_REQUESTED_KEY, ENTRY_RESULT_KEY, CORE_INSTANCE_KEY) == (
        "entry_requested",
        "entry_result",
        "core_instance",
    )
    assert (ENTRY_REQUEST_FUTURE_S, ENTRY_POLL_S) == (2.0, 1.0)


async def test_request_entry_requires_a_core_instance(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    with pytest.raises(EntryRequestRefused, match=r"^no core has run against this journal$"):
        await ask(sessions, Clocks())
    assert await pending(sessions) is None


async def test_request_entry_never_replaces_a_pending_request(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    core = await started(sessions, FakeAdmitter(sessions), clocks)
    first = await ask(sessions, clocks)
    assert first.core_instance == core.instance and len(first.request_id) == 32
    assert (first.ts, first.mono, first.source) == (START, MONO, "cli")
    with pytest.raises(EntryRequestRefused) as refused:
        await ask(sessions, clocks, symbol="ETH/USD")
    assert str(refused.value) == f"an entry request is pending (ts {START.isoformat()})"
    assert await pending(sessions) == first.as_json()
    assert parse_entry_request(first.as_json()) == first


async def test_take_is_at_most_once(sessions: async_sessionmaker[AsyncSession]) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    await ask(sessions, clocks)
    with structlog.testing.capture_logs() as logs:
        await core.step()
        await core.step()
    assert len(admitter.calls) == 1
    assert await pending(sessions) is None
    events = [e["event"] for e in logs]
    assert events == ["operator.request_taken", "operator.request_answered"]


async def test_take_writes_taken_before_admission(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)
    await core.step()
    assert admitter.calls == [req]
    assert admitter.seen == [(None, taken(req))]


async def test_admitted_answer_written_by_request_id(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)
    with structlog.testing.capture_logs() as logs:
        await core.step()
    async with sessions() as s:
        cycle_id = await repo.cycle_for_request(s, req.request_id)
    assert cycle_id is not None
    assert await result(sessions) == answer(req, "admitted", cycle_id=cycle_id)
    answered = [e for e in logs if e["event"] == "operator.request_answered"]
    assert answered[0]["outcome"] == "admitted" and answered[0]["cycle_id"] == cycle_id


async def test_dropped_answer_carries_the_reason(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def drop(request: EntryRequest) -> EntryAnswer:
        return Dropped("paused")

    clocks = Clocks()
    core = await started(sessions, FakeAdmitter(sessions, drop), clocks)
    req = await ask(sessions, clocks)
    await core.step()
    assert await result(sessions) == answer(req, "dropped", reason="paused")


@pytest.mark.parametrize("case", ["wall_old", "wall_future", "mono_old", "mono_future"])
async def test_expired_at_take_is_never_run(
    sessions: async_sessionmaker[AsyncSession], case: str
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)
    if case == "wall_old":
        clocks.now = START + timedelta(seconds=30.001)
    elif case == "wall_future":
        clocks.now = START - timedelta(seconds=2.001)
    elif case == "mono_old":
        clocks.mono = MONO + 30.001
    else:
        clocks.mono = MONO - 2.001
    await core.step()
    assert admitter.calls == []
    got = await result(sessions)
    assert got is not None and got["outcome"] == "expired"
    assert got["request_id"] == req.request_id and await pending(sessions) is None


async def test_within_the_future_tolerance_runs(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    await ask(sessions, clocks)
    clocks.now = START - timedelta(seconds=2)
    clocks.mono = MONO - 2
    await core.step()
    assert len(admitter.calls) == 1


async def test_wall_step_back_before_take_does_not_extend(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)
    clocks.now = START + timedelta(seconds=5)  # the wall clock was stepped back
    clocks.mono = MONO + 31
    await core.step()
    assert admitter.calls == []
    assert await result(sessions) == answer(req, "expired", reason="request stale")


@pytest.mark.parametrize("ts_vs_start", ["equal", "earlier", "later_within_2s"])
async def test_request_for_previous_instance_expires(
    sessions: async_sessionmaker[AsyncSession], ts_vs_start: str
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    old = await started(sessions, admitter, clocks)
    offset = {"equal": 0.0, "earlier": -5.0, "later_within_2s": 1.5}[ts_vs_start]
    clocks.now = START + timedelta(seconds=offset)
    req = await ask(sessions, clocks)  # written for the old core, which then stops
    clocks.now = START
    new = await started(sessions, admitter, clocks)  # a restart within 30 s of the write
    assert new.instance != old.instance == req.core_instance
    await new.step()
    assert admitter.calls == []
    assert await result(sessions) == answer(req, "expired", reason="not for this core")


async def test_request_without_instance_expires(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)
    value = req.as_json()
    del value["core_instance"]
    await put(sessions, ENTRY_REQUESTED_KEY, value)
    await core.step()
    assert admitter.calls == []
    assert await result(sessions) == answer(req, "expired", reason="not for this core")


async def test_step_before_start_runs_nothing(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    await started(sessions, admitter, clocks)
    await ask(sessions, clocks)
    fresh = OperatorEntries(sessions, admitter, clock=clocks.wall, monotonic=clocks.monotonic)
    await fresh.step()
    assert admitter.calls == []
    got = await result(sessions)
    assert got is not None and got["reason"] == "not for this core"


async def test_next_request_waits_until_previous_final(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    clocks = Clocks()
    second: list[EntryRequest] = []

    async def admit_and_ask_again(request: EntryRequest) -> EntryAnswer:
        if not second:
            second.append(await ask(sessions, clocks, symbol="ETH/USD"))  # accepted meanwhile
            fault.failing = 1  # the first answer's write fails
        return Admitted(await commit_cycle(sessions, request.request_id))

    admitter = FakeAdmitter(sessions, admit_and_ask_again)
    core = await started(sessions, admitter, clocks)
    first = await ask(sessions, clocks)
    await core.step()
    assert await result(sessions) == taken(first)
    assert await pending(sessions) == second[0].as_json()  # waits its turn
    await core.step()  # reconciles the first, takes nothing
    got = await result(sessions)
    assert got is not None and (got["request_id"], got["outcome"]) == (first.request_id, "admitted")
    assert await pending(sessions) == second[0].as_json()
    await core.step()
    assert [c.request_id for c in admitter.calls] == [first.request_id, second[0].request_id]


async def test_failed_admitted_write_reconciled_to_admitted_and_order_once(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)
    fault.calls = 0

    async def admit_then_fail_write(request: EntryRequest) -> EntryAnswer:
        fault.failing = 1
        return await admitter.admit(request)

    admitter.behaviour = admit_then_fail_write
    with structlog.testing.capture_logs() as logs:
        await core.step()
    assert "operator.answer_write_failed" in [e["event"] for e in logs]
    assert await result(sessions) == taken(req)
    await core.step()
    async with sessions() as s:
        cycle_id = await repo.cycle_for_request(s, req.request_id)
    assert await result(sessions) == answer(req, "admitted", cycle_id=cycle_id)
    assert len(admitter.calls) == 1


async def test_failed_write_with_nothing_remembered_reads_the_journal(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    """A different instance (empty memory) settles a `taken` from the cycle row."""
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)

    async def admit_then_fail_write(request: EntryRequest) -> EntryAnswer:
        fault.failing = 1
        return await admitter.admit(request)

    admitter.behaviour = admit_then_fail_write
    await core.step()
    other = OperatorEntries(sessions, admitter, clock=clocks.wall, monotonic=clocks.monotonic)
    await other.step()
    async with sessions() as s:
        cycle_id = await repo.cycle_for_request(s, req.request_id)
    assert cycle_id is not None
    assert await result(sessions) == answer(req, "admitted", cycle_id=cycle_id)


async def test_db_outage_spans_result_write_and_retries(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    first = await ask(sessions, clocks)

    async def admit_then_outage(request: EntryRequest) -> EntryAnswer:
        fault.failing = 4  # the answer write and three retries
        return await admitter.admit(request)

    admitter.behaviour = admit_then_outage
    await core.step()
    admitter.behaviour = admitter.admit
    second = None
    for _ in range(3):
        if second is None and fault.failing == 2:
            fault.failing = 0  # the CLI gets through between two failed retries
            second = await ask(sessions, clocks, symbol="ETH/USD")
            fault.failing = 2
        await core.step()
        assert await result(sessions) == taken(first)
    assert second is not None and await pending(sessions) == second.as_json()
    await core.step()
    got = await result(sessions)
    assert got is not None and (got["request_id"], got["outcome"]) == (first.request_id, "admitted")
    assert len(admitter.calls) == 1
    await core.step()
    assert [c.request_id for c in admitter.calls] == [first.request_id, second.request_id]


async def test_admission_exception_reconciled_to_dropped(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    core = await started(sessions, FakeAdmitter(sessions, raise_runtime), clocks)
    req = await ask(sessions, clocks)
    with structlog.testing.capture_logs() as logs:
        await core.step()
    assert await result(sessions) == answer(req, "dropped", reason="admission failed: RuntimeError")
    assert "operator.step_failed" not in [e["event"] for e in logs]


async def test_admission_exception_with_failed_write_keeps_its_type(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    clocks = Clocks()

    async def fail_write_and_raise(request: EntryRequest) -> EntryAnswer:
        fault.failing = 1
        raise ValueError("bad")

    core = await started(sessions, FakeAdmitter(sessions, fail_write_and_raise), clocks)
    req = await ask(sessions, clocks)
    await core.step()
    assert await result(sessions) == taken(req)
    await core.step()
    assert await result(sessions) == answer(req, "dropped", reason="admission failed: ValueError")


async def test_admitter_commits_cycle_then_raises_is_admitted(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def commit_then_raise(request: EntryRequest) -> EntryAnswer:
        await commit_cycle(sessions, request.request_id)
        raise RuntimeError("after commit")

    clocks = Clocks()
    core = await started(sessions, FakeAdmitter(sessions, commit_then_raise), clocks)
    req = await ask(sessions, clocks)
    await core.step()
    async with sessions() as s:
        cycle_id = await repo.cycle_for_request(s, req.request_id)
    assert cycle_id is not None
    assert await result(sessions) == answer(req, "admitted", cycle_id=cycle_id)


async def crash_after_take(
    sessions: async_sessionmaker[AsyncSession], clocks: Clocks, *, with_cycle: bool
) -> tuple[EntryRequest, int | None]:
    """A core took a request and died before answering; a cycle was committed or not."""
    await started(sessions, FakeAdmitter(sessions), clocks)
    req = await ask(sessions, clocks)
    await put(sessions, ENTRY_REQUESTED_KEY, None)
    await put(sessions, ENTRY_RESULT_KEY, taken(req))
    cycle_id = await commit_cycle(sessions, req.request_id) if with_cycle else None
    return req, cycle_id


async def test_crash_after_take_with_committed_cycle_startup_admitted(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    req, cycle_id = await crash_after_take(sessions, clocks, with_cycle=True)
    admitter = FakeAdmitter(sessions)
    await started(sessions, admitter, clocks)
    assert await result(sessions) == answer(req, "admitted", cycle_id=cycle_id)
    assert admitter.calls == []


async def test_crash_after_take_without_cycle_startup_dropped_core_restarted(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    req, _ = await crash_after_take(sessions, clocks, with_cycle=False)
    admitter = FakeAdmitter(sessions)
    await started(sessions, admitter, clocks)
    assert await result(sessions) == answer(req, "dropped", reason="core restarted")
    assert admitter.calls == []


async def test_failed_start_raises(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    fault.failing = 1
    core = OperatorEntries(sessions, FakeAdmitter(sessions))
    with pytest.raises(OperationalError):
        await core.start()
    async with sessions() as s:
        assert await repo.get_control(s, CORE_INSTANCE_KEY) is None


@pytest.mark.parametrize(
    "case",
    ["failed_write", "admission_exception", "commit_then_raise", "crash_cycle", "crash_no_cycle"],
)
async def test_fresh_request_runs_after_each_reconciliation(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault, case: str
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    if case.startswith("crash"):
        await crash_after_take(sessions, clocks, with_cycle=case == "crash_cycle")
        core = await started(sessions, admitter, clocks)
    else:
        core = await started(sessions, admitter, clocks)
        await ask(sessions, clocks)

        async def once(request: EntryRequest) -> EntryAnswer:
            admitter.behaviour = admitter.admit
            if case == "failed_write":
                fault.failing = 1
                return await admitter.admit(request)
            if case == "commit_then_raise":
                await commit_cycle(sessions, request.request_id)
            raise RuntimeError("boom")

        admitter.behaviour = once
        await core.step()
        await core.step()  # reconciles where the first step could not
    got = await result(sessions)
    assert got is not None and got["outcome"] in ("admitted", "dropped")
    calls = len(admitter.calls)
    fresh = await ask(sessions, clocks)
    await core.step()
    assert len(admitter.calls) == calls + 1 and admitter.calls[-1] == fresh
    got = await result(sessions)
    assert got is not None and (got["request_id"], got["outcome"]) == (fresh.request_id, "admitted")


async def test_result_write_is_compare_and_set(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    other = {"request_id": "b" * 32, "request_ts": TS.isoformat(), "outcome": "taken"}

    async def overwritten(request: EntryRequest) -> EntryAnswer:
        await put(sessions, ENTRY_RESULT_KEY, other)
        return Dropped("paused")

    core = await started(sessions, FakeAdmitter(sessions, overwritten), clocks)
    await ask(sessions, clocks)
    await core.step()
    assert await result(sessions) == other


async def test_result_write_keeps_a_final_answer_of_the_same_request(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    final: dict[str, Any] = {}

    async def answered_elsewhere(request: EntryRequest) -> EntryAnswer:
        final.update(answer(request, "admitted", cycle_id=7))
        await put(sessions, ENTRY_RESULT_KEY, final)  # same request id, no longer `taken`
        return Dropped("paused")

    core = await started(sessions, FakeAdmitter(sessions, answered_elsewhere), clocks)
    await ask(sessions, clocks)
    await core.step()
    assert await result(sessions) == final


async def test_take_rechecks_a_taken_result_inside_the_lock(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)
    other = {"request_id": "b" * 32, "request_ts": TS.isoformat(), "outcome": "taken"}
    calls = 0

    async def becomes_taken(session: AsyncSession) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:  # the take's lock: the unlocked read above saw no `taken`
            await put(sessions, ENTRY_RESULT_KEY, other)
        await _real_lock(session)

    monkeypatch.setattr(operator, "lock_entry_state", becomes_taken)
    await core.step()
    assert admitter.calls == []
    assert await result(sessions) == other
    assert await pending(sessions) == req.as_json()  # not consumed


async def test_idle_poll_opens_no_write_transaction(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    fault.calls = 0
    await core.step()  # nothing ever requested
    assert fault.calls == 0
    await ask(sessions, clocks)
    await core.step()
    fault.calls = 0
    await core.step()  # a final answer is present, no request
    await core.step()
    assert fault.calls == 0


@pytest.mark.parametrize(
    ("value", "request_id"),
    [
        ({"request_id": "x" * 32, "symbol": "BTC/USD", "ts": "junk"}, "x" * 32),
        (["junk"], None),
        ({"request_id": 7}, None),
    ],
)
async def test_malformed_request_is_taken_and_dropped(
    sessions: async_sessionmaker[AsyncSession], value: Any, request_id: str | None
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    await put(sessions, ENTRY_REQUESTED_KEY, value)
    await core.step()
    assert admitter.calls == []
    assert await pending(sessions) is None
    got = await result(sessions)
    assert got is not None
    assert (got["request_id"], got["outcome"], got["reason"]) == (
        request_id,
        "dropped",
        "malformed request",
    )
    req = await ask(sessions, clocks)
    await core.step()
    assert admitter.calls == [req]


async def test_request_whose_mono_overflows_a_float_is_dropped_as_malformed(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    """A `mono` too large for a float is malformed: the take answers it and clears the key,
    never a take that raises and rolls back on every poll while new requests stay refused."""
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    await put(sessions, ENTRY_REQUESTED_KEY, request().as_json() | {"mono": 10**310})
    await core.step()
    assert admitter.calls == []
    assert await pending(sessions) is None
    got = await result(sessions)
    assert got is not None
    assert (got["request_id"], got["outcome"], got["reason"]) == (
        request().request_id,
        "dropped",
        "malformed request",
    )
    req = await ask(sessions, clocks)  # `request_entry` accepts the next request
    await core.step()
    assert admitter.calls == [req]


def test_parse_entry_request_refuses_bad_fields() -> None:
    good = request().as_json()
    assert parse_entry_request(good) == request()
    bad: list[object] = [
        "junk",
        good | {"stop_pct": "x"},
        good | {"stop_pct": "NaN"},
        good | {"tp_pct": 3},
        good | {"ts": "2026-12-19T12:00:00"},  # naive
        good | {"mono": True},
        good | {"mono": "1.0"},
        good | {"mono": 10**310},  # too large for a float: OverflowError, never raised
        good | {"reason": 5},
        good | {"symbol": None},
        good | {"core_instance": 5},
    ]
    with structlog.testing.capture_logs() as logs:
        for value in bad:
            assert parse_entry_request(value) is None, value
    assert [e["event"] for e in logs] == ["operator.request_malformed"] * len(bad)
    assert parse_entry_request(good | {"reason": None, "mono": 7}) == replace(
        request(mono=7.0), reason=None
    )


async def test_clear_own_request_compare_and_clear(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    clocks = Clocks()
    await started(sessions, FakeAdmitter(sessions), clocks)
    assert await clear_own_request(sessions, "a" * 32) is False  # nothing pending
    req = await ask(sessions, clocks)
    assert await clear_own_request(sessions, "b" * 32) is False
    assert await pending(sessions) == req.as_json()
    assert await clear_own_request(sessions, req.request_id) is True
    assert await pending(sessions) is None
    assert await clear_own_request(sessions, req.request_id) is False


async def test_take_commit_raises_after_committing_is_reconciled(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)
    real_commit = AsyncSession.commit
    raised: list[bool] = []

    async def commit_then_raise(self: AsyncSession) -> None:
        await real_commit(self)
        if not raised:
            raised.append(True)
            raise OperationalError("COMMIT", {}, Exception("disk I/O error"))

    monkeypatch.setattr(AsyncSession, "commit", commit_then_raise)
    with structlog.testing.capture_logs() as logs:
        await core.step()  # the take commits, then raises
    assert "operator.step_failed" in [e["event"] for e in logs]
    assert admitter.calls == []
    assert await result(sessions) == taken(req)
    await core.step()
    assert await result(sessions) == answer(req, "dropped", reason="admission failed: unknown")
    assert admitter.calls == []
    fresh = await ask(sessions, clocks)
    await core.step()
    assert admitter.calls == [fresh]


async def test_expired_answer_write_fails_once_then_written(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    req = await ask(sessions, clocks)
    clocks.mono = MONO + 31
    fault.calls = 0
    fault.fail_at = {2}  # the take passes, the expired answer's write fails
    await core.step()
    assert await result(sessions) == taken(req)
    await core.step()
    assert await result(sessions) == answer(req, "expired", reason="request stale")
    fresh = await ask(sessions, clocks)
    await core.step()
    assert admitter.calls == [fresh]


async def test_malformed_drop_write_fails_once_then_written(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    clocks = Clocks()
    admitter = FakeAdmitter(sessions)
    core = await started(sessions, admitter, clocks)
    await put(sessions, ENTRY_REQUESTED_KEY, {"request_id": "m" * 32})
    fault.calls = 0
    fault.fail_at = {2}  # the take passes, the answer's write fails
    await core.step()
    got = await result(sessions)
    assert got is not None and got["outcome"] == "taken"
    await core.step()
    got = await result(sessions)
    assert got is not None
    assert (got["request_id"], got["outcome"], got["reason"]) == (
        "m" * 32,
        "dropped",
        "malformed request",
    )
    fresh = await ask(sessions, clocks)
    await core.step()
    assert admitter.calls == [fresh]


async def test_malformed_request_logged_once_per_take(
    sessions: async_sessionmaker[AsyncSession], fault: LockFault
) -> None:
    clocks = Clocks()
    core = await started(sessions, FakeAdmitter(sessions), clocks)
    await put(sessions, ENTRY_REQUESTED_KEY, ["junk"])
    fault.calls = 0
    fault.fail_at = {2}  # the take passes, the answer's write fails
    with structlog.testing.capture_logs() as logs:
        for _ in range(3):
            await core.step()
    events = [e["event"] for e in logs]
    assert events.count("operator.request_malformed") == 1
    assert events.count("operator.answer_write_failed") == 1
    assert events.count("operator.request_answered") == 1


async def test_step_never_raises(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    clocks = Clocks()
    core = await started(sessions, FakeAdmitter(sessions), clocks)

    async def broken(session: AsyncSession) -> None:
        raise OperationalError("SELECT", {}, Exception("unable to open database file"))

    monkeypatch.setattr(operator, "read_entry_result", broken)
    with structlog.testing.capture_logs() as logs:
        await core.step()
    assert [e["event"] for e in logs] == ["operator.step_failed"]
