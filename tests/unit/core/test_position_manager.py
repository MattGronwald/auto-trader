"""Position Manager (WP 1.5c, spec 2026-10-19 sections 4.3-4.4) on SimBroker, the real
RiskEngine and Ledger and a migrated SQLite journal.

Prices: entry 100, stop 95, TP 110, ATR 2, R 5, trailing activation 105, trail distance 3,
quote fees 25 bps."""

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable, MutableMapping
from datetime import datetime, timedelta
from decimal import Decimal as D
from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from autotrader.broker.base import (
    BrokerOrder,
    DustRemainder,
    OrderAck,
    OrderMethodsUnavailable,
    OrderRejected,
    RequestNotSent,
)
from autotrader.broker.sim import FillPlan, SimBroker
from autotrader.core.bus import DomainEvent, EventBus
from autotrader.core.feed import MarketFeed
from autotrader.core.position_manager import PositionCheck, PositionManager, StepReport
from autotrader.core.types import Bar, Quote
from autotrader.journal import models as m
from autotrader.journal import repo
from autotrader.journal.db import make_engine, make_sessionmaker, upgrade
from autotrader.risk.engine import OrderResult, RiskEngine
from autotrader.risk.types import ExitRequest
from tests.dbhooks import CommitHook, hooked_sessionmaker
from tests.pm_harness import (
    BASE_FEES,
    BTC,
    ETH,
    PROFILE,
    RULES,
    T0,
    Clock,
    Harness,
    View,
    app_config,
    event_payloads,
    make_sim,
)
from tests.unit.core.test_feed import FakeSource

Logs = list[MutableMapping[str, Any]]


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


def named(logs: Logs, event: str) -> Logs:
    return [line for line in logs if line["event"] == event]


async def exit_decisions(sessions: async_sessionmaker[AsyncSession]) -> int:
    async with sessions() as s:
        n = await s.scalar(
            select(func.count()).select_from(m.RiskDecision).where(m.RiskDecision.kind == "exit")
        )
    return int(n or 0)


class RejectingClose(SimBroker):
    async def submit_order(self, order: BrokerOrder) -> OrderAck:
        if order.side == "sell":
            raise OrderRejected(f"no {order.symbol} today")
        return await super().submit_order(order)


class UnavailableClose(SimBroker):
    async def submit_order(self, order: BrokerOrder) -> OrderAck:
        if order.side == "sell":
            raise OrderMethodsUnavailable("stub")
        return await super().submit_order(order)


class LostClose(SimBroker):
    async def submit_order(self, order: BrokerOrder) -> OrderAck:
        if order.side == "sell":
            raise RuntimeError("connection reset")
        return await super().submit_order(order)


class DustClose(SimBroker):
    async def submit_order(self, order: BrokerOrder) -> OrderAck:
        if order.side == "sell":
            raise DustRemainder(BTC, D("0.00005"), RULES.min_qty)
        return await super().submit_order(order)


class CannotTrade(SimBroker):
    def can_place_orders(self) -> bool:
        return False


class BtcExitRaises(RiskEngine):
    async def exit(self, request: ExitRequest) -> OrderResult:
        if request.symbol == BTC:
            raise RuntimeError("journal down")
        return await super().exit(request)


class SlowExit(RiskEngine):
    """Every exit call takes 2 s on the injected clock."""

    async def exit(self, request: ExitRequest) -> OrderResult:
        cast(Clock, self._clock).advance(2)
        return await super().exit(request)


# --- triggers --------------------------------------------------------------------------


async def test_a_stop_exit_end_to_end(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    pos = await h.position(pid)
    assert (pos.exit_trigger, pos.exit_triggered_at) == ("stop", T0)
    assert pos.time_limit_at == pos.opened_at + timedelta(minutes=PROFILE.risk.max_hold_min)
    h.bar(BTC, 95.0)
    await h.sync()
    pos = await h.position(pid)
    assert (pos.closed_at is not None, pos.exit_reason, pos.realized_pnl) == (
        True,
        "stop",
        D("-5.4875"),  # -100.25 + 95 - 0.2375
    )
    (triggered,) = await event_payloads(sessions, "ExitTriggered")
    assert (triggered["reason"], D(triggered["bid"])) == ("stop", D("95"))


async def test_a_take_profit_exit(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 110.0)
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger == "take_profit"
    h.bar(BTC, 110.0)
    await h.sync()
    pos = await h.position(pid)
    assert (pos.closed_at is not None, pos.exit_reason) == (True, "take_profit")


async def test_a_time_exit_needs_no_price(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    await h.pm.step()
    pos = await h.position(pid)
    assert pos.time_limit_at is not None
    assert pos.exit_trigger is None
    h.clock.now = pos.time_limit_at - timedelta(seconds=1)
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger is None
    h.clock.now = pos.time_limit_at
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger == "time"


async def test_a_trailing_exit_after_activation_and_pullback(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 106.0)
    await h.pm.step()
    pos = await h.position(pid)
    assert (pos.trail_high, pos.trail_stop, pos.exit_trigger) == (D("106"), D("103"), None)
    h.quote(BTC, 104.0)
    await h.pm.step()
    pos = await h.position(pid)
    assert (pos.trail_high, pos.trail_stop, pos.exit_trigger) == (D("106"), D("103"), None)
    h.quote(BTC, 103.0)
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger == "trailing"


async def test_a_stale_exit_only_when_enabled(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.view.ages[BTC] = 301.0
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger is None
    h.config = app_config(stale_exit=True)
    h.pm = h.new_pm()
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger == "stale"


async def test_a_never_priced_symbol_gets_the_cold_start_grace(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus, config=app_config(stale_exit=True))
    pid = await h.open_position()
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger is None
    h.clock.advance(301)
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger == "stale"


async def test_an_old_quote_on_a_fresh_symbol_triggers_nothing(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 95.0, age_s=61)  # stale_alert_s is 60; the feed says the symbol is fresh
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger is None
    h.quote(BTC, 95.0, age_s=60)
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger == "stop"


async def test_quote_freshness_is_judged_at_the_decision_time_not_the_step_start(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    """D18: a quote older than stale_alert_s never triggers, even if it was fresh when the
    step started and earlier awaited work (here BTC's exit) aged it."""
    h = Harness(sessions, bus, engine_cls=SlowExit)
    btc = await h.open_position(BTC)
    eth = await h.open_position(ETH)
    h.quote(BTC, 95.0, age_s=59)  # stale_alert_s is 60
    h.quote(ETH, 95.0, age_s=59)
    with capture_logs() as logs:
        await h.pm.step()  # BTC's exit takes 2 s: ETH's quote is 61 s old when judged
    pos = await h.position(btc)
    assert (pos.exit_trigger, pos.exit_triggered_at) == ("stop", T0)
    assert (await h.position(eth)).exit_trigger is None
    assert [line["symbol"] for line in named(logs, "positions.exit_triggered")] == [BTC]
    assert await h.sells(ETH) == []


async def test_a_time_exit_fires_at_the_decision_time(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    """Without a trusted price the time exit still applies, judged and stamped at the
    decision time: ETH's limit passes while BTC's exit runs."""
    h = Harness(sessions, bus, engine_cls=SlowExit)
    await h.open_position(BTC)
    eth = await h.open_position(ETH)
    async with sessions() as s:
        await repo.set_time_limit(s, eth, T0 + timedelta(seconds=1))
    h.quote(BTC, 95.0)
    await h.pm.step()
    pos = await h.position(eth)
    assert (pos.exit_trigger, pos.exit_triggered_at) == ("time", T0 + timedelta(seconds=2))
    (_, triggered) = await event_payloads(sessions, "ExitTriggered")
    assert (triggered["symbol"], triggered["bid"]) == (ETH, None)


# --- the exit path ---------------------------------------------------------------------


async def test_a_partial_entry_is_protected_and_a_late_fill_is_exited(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    h.sim.script(BTC, "buy", FillPlan((D("0.5"),)))
    pid = await h.open_position()
    assert (await h.position(pid)).qty == D("0.5")
    h.quote(BTC, 95.0)
    await h.pm.step()
    assert [s.qty for s in await h.sells()] == [D("0.5")]
    h.bar(BTC, 95.0)  # the entry remainder and the sell both fill
    await h.sync()
    pos = await h.position(pid)
    assert (pos.qty, pos.closed_at) == (D("0.5"), None)
    await h.pm.step()
    assert len(await h.sells()) == 2
    h.bar(BTC, 95.0)
    await h.sync()
    pos = await h.position(pid)
    assert (pos.closed_at is not None, pos.exit_reason) == (True, "stop")
    assert len(await h.sells()) == 2


async def test_a_latched_stop_still_exits_after_the_price_recovers(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    h.sim.script(BTC, "sell", FillPlan(("reject",)))
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    h.bar(BTC, 95.0)
    await h.sync()  # the sell is rejected and settled
    h.quote(BTC, 100.0)
    await h.pm.step()
    assert len(await h.sells()) == 1  # the settled zero fill counted one failure: 1 s
    h.clock.advance(1)
    await h.pm.step()
    assert len(await h.sells()) == 2
    h.bar(BTC, 100.0)
    await h.sync()
    pos = await h.position(pid)
    assert (pos.closed_at is not None, pos.exit_reason) == (True, "stop")


async def test_accepted_then_rejected_exits_back_off_and_alert_after_three(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    for _ in range(3):
        h.sim.script(BTC, "sell", FillPlan(("reject",)))
    await h.open_position()
    h.quote(BTC, 95.0)
    created: list[float] = []
    elapsed = 0.0

    async def step_at(t: float) -> None:
        nonlocal elapsed
        h.clock.advance(t - elapsed)
        elapsed = t
        before = len(await h.sells())
        await h.pm.step()
        if len(await h.sells()) > before:
            created.append(t)

    with capture_logs() as logs:
        for boundary, next_boundary in ((0.0, 1.0), (1.0, 3.0), (3.0, None)):
            await step_at(boundary)  # a sell, acknowledged "new"
            assert (await h.sells())[-1].status == "new"
            h.bar(BTC, 95.0)
            await h.sync()  # rejected and settled
            await step_at(boundary)  # judges the settled row: one failure
            if next_boundary is not None:
                await step_at(next_boundary - 0.5)
        await h.sync()
        await step_at(elapsed)
        await step_at(elapsed + 0.5)
    assert created == [0.0, 1.0, 3.0]
    (failing,) = named(logs, "positions.exit_failing")
    assert (failing["failures"], failing["status"]) == (3, "rejected")
    assert failing["order_row"] == (await h.sells())[-1].id
    assert len(await h.sells()) == 3


async def test_a_filled_exit_resets_the_failure_count(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    h.sim.script(BTC, "sell", FillPlan(("reject",)))
    h.sim.script(BTC, "sell", FillPlan((D("0.5"), "cancel")))
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    h.bar(BTC, 95.0)
    await h.sync()  # accepted, then rejected
    await h.pm.step()  # one failure: the next attempt waits 1 s
    assert len(await h.sells()) == 1
    h.clock.advance(1)
    await h.pm.step()
    assert len(await h.sells()) == 2
    h.bar(BTC, 95.0)  # fills 0.5
    h.bar(BTC, 95.0)  # cancels the rest
    await h.sync()
    assert (await h.position(pid)).qty == D("0.5")
    await h.pm.step()  # real progress resets the backoff: due at once
    sells = await h.sells()
    assert [s.qty for s in sells] == [D("1"), D("1"), D("0.5")]
    h.bar(BTC, 95.0)
    await h.sync()
    pos = await h.position(pid)
    assert (pos.closed_at is not None, pos.exit_reason) == (True, "stop")
    await h.pm.step()  # a closed position is forgotten, never exited again
    assert len(await h.sells()) == 3


async def test_a_restart_honours_the_latch_and_never_double_sells(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    (sell,) = await h.sells()
    assert sell.status == "new"
    limit = (await h.position(pid)).time_limit_at
    short = PROFILE.model_copy(
        update={"risk": PROFILE.risk.model_copy(update={"max_hold_min": 10})}
    )
    pm2 = h.new_pm(profile=short)
    await pm2.step()
    await pm2.step()
    assert len(await h.sells()) == 1
    assert (await h.position(pid)).time_limit_at == limit
    h.bar(BTC, 95.0)
    await h.sync()
    assert (await h.position(pid)).closed_at is not None


async def test_a_restart_re_attempts_at_once(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus, sim=make_sim(cls=RejectingClose))
    await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    await h.pm.step()  # backoff 1 s: nothing
    assert len(await h.sells()) == 1
    await h.new_pm().step()
    assert [s.status for s in await h.sells()] == ["rejected", "rejected"]


async def test_failed_exits_back_off_and_alert_after_three(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus, sim=make_sim(cls=UnavailableClose))
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    counts: list[int] = []
    with capture_logs() as logs:
        for t in (0.0, 0.5, 1.0, 2.0, 3.0):
            h.clock.now = T0 + timedelta(seconds=t)
            await h.pm.step()
            counts.append(len(await h.sells()))
    assert counts == [1, 1, 2, 2, 3]
    (failing,) = named(logs, "positions.exit_failing")
    assert (failing["failures"], failing["position_id"], failing["status"]) == (
        3,
        pid,
        "not_submitted",
    )
    assert failing["reasons"] == ["exit: stop"]


class UnsentOnce(SimBroker):
    sent = False

    async def submit_order(self, order: BrokerOrder) -> OrderAck:
        if order.side == "sell" and not self.sent:
            self.sent = True
            raise RequestNotSent("stub")
        return await super().submit_order(order)


async def test_an_unsent_exit_is_retried_after_its_backoff(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus, sim=make_sim(cls=UnsentOnce))
    await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    assert [s.status for s in await h.sells()] == ["not_submitted"]
    await h.pm.step()  # within the 1 s backoff: nothing
    assert len(await h.sells()) == 1
    h.clock.advance(1)
    await h.pm.step()
    assert [s.status for s in await h.sells()] == ["not_submitted", "new"]


async def test_an_unknown_exit_without_a_broker_id_is_never_retried(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus, sim=make_sim(cls=LostClose))
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    with capture_logs() as logs:
        for t in (1, 30, 61):
            h.clock.now = T0 + timedelta(seconds=t)
            await h.pm.step()
    (sell,) = await h.sells()
    assert (sell.status, sell.broker_order_id) == ("unknown", None)
    lines = named(logs, "positions.exit_unresolved")
    assert len(lines) == 2
    assert all(line["order_rows"] == [sell.id] and not line["external"] for line in lines)
    assert all(line["position_id"] == pid and "key" not in line for line in lines)


async def test_an_in_flight_exit_alerts_when_stuck(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    with capture_logs() as logs:
        h.clock.now = T0 + timedelta(seconds=30)
        await h.pm.step()
        assert not named(logs, "positions.exit_stuck")
        h.clock.now = T0 + timedelta(seconds=61)
        await h.pm.step()
    (stuck,) = named(logs, "positions.exit_stuck")
    assert stuck["order_rows"] == [(await h.sells())[0].id]
    assert stuck["position_id"] == pid
    assert stuck["external"] is False and "key" not in stuck
    assert len(await h.sells()) == 1


async def test_an_incident_exit_is_unresolved_not_stuck(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    # A type (b) incident keeps its broker id and a non-final status, but it waits for the
    # operator, not the sync loop: report it as unresolved, never as stuck in flight.
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    (sell,) = await h.sells()
    assert sell.broker_order_id is not None
    async with sessions() as s:
        await s.execute(
            update(m.Order)
            .where(m.Order.id == sell.id)
            .values(incident="lookup_inconsistent", incident_at=T0)
        )
        await s.commit()
    with capture_logs() as logs:
        for t in (1, 30, 61):  # unresolved alerts at +1 and +61; stuck would fire at +61
            h.clock.now = T0 + timedelta(seconds=t)
            await h.pm.step()
    assert not named(logs, "positions.exit_stuck")
    lines = named(logs, "positions.exit_unresolved")
    assert [line["order_rows"] for line in lines] == [[sell.id], [sell.id]]
    assert all(line["position_id"] == pid for line in lines)
    assert len(await h.sells()) == 1  # never retried


async def test_dust_holds_back_until_a_late_fill_rearms_the_latched_exit(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus, sim=make_sim(BASE_FEES))
    h.sim.script(BTC, "buy", FillPlan((D("0.0001"),)))
    pid = await h.open_position()
    assert (await h.position(pid)).qty == D("0.00009975")
    h.quote(BTC, 95.0)
    with capture_logs() as logs:
        await h.pm.step()
    assert await h.sells() == []
    assert len(named(logs, "positions.exit_dust")) == 1
    assert await exit_decisions(sessions) == 1
    await h.pm.step()
    assert await exit_decisions(sessions) == 1
    h.bar(BTC, 95.0)  # the entry remainder fills
    await h.sync()
    await h.pm.step()
    assert len(await h.sells()) == 1
    assert len(await event_payloads(sessions, "ExitTriggered")) == 1
    await h.pm.step()
    assert len(await h.sells()) == 1
    h.bar(BTC, 95.0)
    await h.sync()
    pos = await h.position(pid)
    assert (pos.closed_at is not None, pos.exit_reason) == (True, "stop")


async def test_dust_while_the_journal_holds_a_sellable_qty_counts_as_a_failure(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus, sim=make_sim(cls=DustClose))
    await h.open_position()
    h.quote(BTC, 95.0)
    with capture_logs() as logs:
        for t in (0, 1, 3):
            h.clock.now = T0 + timedelta(seconds=t)
            await h.pm.step()
    assert len(await h.sells()) == 3
    assert not named(logs, "positions.exit_dust")
    (failing,) = named(logs, "positions.exit_failing")
    assert failing["failures"] == 3


async def test_a_broker_that_cannot_trade_latches_but_attempts_nothing(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus, sim=make_sim(cls=CannotTrade))
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    with capture_logs() as logs:
        await h.pm.step()
        await h.pm.step()
    assert (await h.position(pid)).exit_trigger == "stop"
    assert await h.sells() == []
    assert len(named(logs, "positions.broker_cannot_trade")) == 1


async def test_an_unprotected_position_is_reported_once_and_still_times_out(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position(stop=None, tp=None)
    with capture_logs() as logs:
        await h.pm.step()
        await h.pm.step()
    assert len(named(logs, "positions.unprotected")) == 1
    limit = (await h.position(pid)).time_limit_at
    assert limit is not None
    h.clock.now = limit
    await h.pm.step()
    assert (await h.position(pid)).exit_trigger == "time"


async def test_stale_held_alerts_once_per_episode(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    await h.open_position()
    with capture_logs() as logs:
        h.view.stale = {BTC}
        await h.pm.step()
        await h.pm.step()
        assert len(named(logs, "positions.stale_held")) == 1
        h.view.stale = set()
        await h.pm.step()
        h.view.stale = {BTC}
        await h.pm.step()
    assert len(named(logs, "positions.stale_held")) == 2


async def test_a_failing_position_never_stops_the_others(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus, engine_cls=BtcExitRaises)
    await h.open_position(BTC)
    await h.open_position(ETH)
    h.quote(BTC, 95.0)
    h.quote(ETH, 95.0)
    with capture_logs() as logs:
        await h.pm.step()
    (failed,) = named(logs, "positions.step_failed")
    assert failed["symbol"] == BTC
    assert len(await h.sells(ETH)) == 1


async def test_an_uncertain_latch_commit_is_retried_next_step(db_url: str) -> None:
    engine = make_engine(db_url)
    hook = CommitHook()
    sessions = hooked_sessionmaker(engine, hook)
    bus = EventBus(sessions)
    try:
        h = Harness(sessions, bus)
        pid = await h.open_position()
        h.quote(BTC, 100.0)
        await h.pm.step()  # writes time_limit_at
        h.quote(BTC, 95.0)
        hook.fail_before = 1
        with capture_logs() as logs:
            await h.pm.step()
        assert len(named(logs, "positions.latch_uncertain")) == 1
        assert (await h.position(pid)).exit_trigger is None
        await h.pm.step()
        assert (await h.position(pid)).exit_trigger == "stop"
    finally:
        await bus.close()
        await engine.dispose()


# --- paths the dry run left unreached ---------------------------------------------------


async def test_a_settling_exit_waits_for_the_ledger(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    (sell,) = await h.sells()
    h.bar(BTC, 95.0)  # filled at the sim
    async with sessions() as s:  # the status read landed, the fills are not booked yet
        await repo.update_order(s, sell.id, status="filled", now=h.clock.now)
    await h.pm.step()
    assert len(await h.sells()) == 1
    assert await exit_decisions(sessions) == 1


async def test_a_fully_sold_position_is_not_exited_again(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    h.sim.script(BTC, "buy", FillPlan((D("0.5"), D("0.00001"))))
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    h.bar(BTC, 95.0)  # the sell fills 0.5; the entry's slice rounds to 0
    await h.sync()
    pos = await h.position(pid)
    assert (pos.qty, pos.closed_at) == (D("0"), None)
    await h.pm.step()
    assert await exit_decisions(sessions) == 1
    assert len(await h.sells()) == 1


async def test_an_unknown_trigger_value_is_a_step_failure(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    btc = await h.open_position(BTC)
    await h.open_position(ETH)
    async with sessions() as s:
        await s.execute(update(m.Position).where(m.Position.id == btc).values(exit_trigger="bogus"))
        await s.commit()
    h.quote(ETH, 95.0)
    with capture_logs() as logs:
        await h.pm.step()
    (failed,) = named(logs, "positions.step_failed")
    assert (failed["position_id"], failed["symbol"]) == (btc, BTC)
    assert await h.sells(BTC) == []
    assert len(await h.sells(ETH)) == 1


# --- step report (WP 1.5d-3) ------------------------------------------------------------


async def test_report_evaluated_with_a_bid_and_no_trigger(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 100.0)
    report = await h.pm.step()
    assert report.positions == (PositionCheck(pid, BTC, "evaluated"),)
    assert report.complete


async def test_report_evaluated_when_a_trigger_fires_and_latches(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    report = await h.pm.step()
    assert report.positions == (PositionCheck(pid, BTC, "evaluated"),)
    assert (await h.position(pid)).exit_trigger == "stop"


async def test_report_latched_for_an_already_latched_position(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 95.0)
    await h.pm.step()
    report = await h.pm.step()
    assert report.positions == (PositionCheck(pid, BTC, "latched"),)
    assert report.complete


async def test_report_no_bid_without_a_trusted_quote(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    report = await h.pm.step()
    assert report.positions == (PositionCheck(pid, BTC, "no_bid"),)
    assert not report.complete


async def test_report_latched_for_a_time_exit_without_a_bid(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    await h.pm.step()
    limit = (await h.position(pid)).time_limit_at
    assert limit is not None
    h.clock.now = limit
    report = await h.pm.step()
    assert report.positions == (PositionCheck(pid, BTC, "latched"),)
    assert (await h.position(pid)).exit_trigger == "time"


async def test_report_failed_when_manage_raises(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = Harness(sessions, bus)
    pid = await h.open_position()
    h.quote(BTC, 106.0)  # above the trailing activation: a trailing update is written

    async def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("journal down")

    monkeypatch.setattr(repo, "update_trailing", boom)
    with capture_logs() as logs:
        report = await h.pm.step()
    assert report.positions == (PositionCheck(pid, BTC, "failed"),)
    assert not report.complete
    assert len(named(logs, "positions.step_failed")) == 1


async def test_report_failed_when_the_latch_is_uncertain(db_url: str) -> None:
    engine = make_engine(db_url)
    hook = CommitHook()
    sessions = hooked_sessionmaker(engine, hook)
    bus = EventBus(sessions)
    try:
        h = Harness(sessions, bus)
        pid = await h.open_position()
        h.quote(BTC, 100.0)
        await h.pm.step()  # writes time_limit_at
        h.quote(BTC, 95.0)
        hook.fail_before = 1
        report = await h.pm.step()
        assert report.positions == (PositionCheck(pid, BTC, "failed"),)
    finally:
        await bus.close()
        await engine.dispose()


async def test_report_is_empty_without_positions(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    report = await h.pm.step()
    assert report == StepReport()
    assert report.complete


# --- the latch and the feed's delivery worker (WP 1.6d-1 spec 2 anti-goals) -----------


class Marker(DomainEvent):
    """A non-feed event from a third publisher."""


async def _until(predicate: Callable[[], bool]) -> None:
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.001)


async def test_latch_waits_for_at_most_one_feed_publish(
    sessions: async_sessionmaker[AsyncSession],
    bus: EventBus,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Codex on PR #58: the bus lock is FIFO, so a latch waits for whatever holds or queued for
    # the lock first, but never for the feed's queue: one feed publish at most.
    h = Harness(sessions, bus)
    pid = await h.open_position()
    feed = MarketFeed(
        FakeSource(),
        sessions,
        bus,
        symbols=[BTC],
        timeframes=["5m"],
        stale_alert_s=60,
        clock=h.clock,
        publish_retry_s=0.01,
    )
    worker = asyncio.create_task(feed.deliver())
    pm = PositionManager(
        h.engine, feed, sessions, bus, h.controls, profile=PROFILE, config=h.config, clock=h.clock
    )
    commits: list[str] = []
    held, release = asyncio.Event(), asyncio.Event()
    real_append = repo.append_event

    async def append_event(session: AsyncSession, event_type: str, *a: Any, **kw: Any) -> Any:
        if event_type == "SymbolFresh" and not held.is_set():
            held.set()
            await release.wait()
        row = await real_append(session, event_type, *a, **kw)
        commits.append(event_type)
        return row

    def lock_waiters() -> int:
        return len(bus._lock._waiters or ())

    try:
        await feed.tick()  # never observed: BTC goes stale
        await feed.delivered()
        monkeypatch.setattr(repo, "append_event", append_event)
        bar = Bar(symbol=BTC, timeframe="1m", ts=T0, open=95, high=95, low=95, close=95, volume=1)
        await feed.on_bar(bar)  # queues SymbolFresh, then BarClosed behind it
        await feed.on_quote(Quote(symbol=BTC, ts=h.clock.now, bid=95.0, ask=95.01))
        await asyncio.wait_for(held.wait(), timeout=5)  # the worker holds the lock
        third = asyncio.create_task(bus.publish(Marker()))
        await _until(lambda: lock_waiters() == 1)
        step = asyncio.create_task(pm.step())  # the stop fires at bid 95 and queues its latch
        await _until(lambda: lock_waiters() == 2)
        assert commits == []
        assert (await h.position(pid)).exit_trigger is None  # not committed while held

        release.set()
        await asyncio.wait_for(step, timeout=5)
        await third
        await feed.delivered()
        assert commits[:4] == ["SymbolFresh", "Marker", "ExitTriggered", "BarClosed"]
        assert (await h.position(pid)).exit_trigger == "stop"
        assert len(await h.sells()) == 1  # and the step went on to exit()
    finally:  # drain before cancelling: never cancel the worker inside a SQLite publish
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(feed.stop_delivery(), 1.0)
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


# --- exit-side quote age (spec 3.2): the real feed supplies the effective timestamp -------


def _feed_on(h: Harness, sessions: async_sessionmaker[AsyncSession], bus: EventBus) -> MarketFeed:
    """A real feed on the harness clock as the Position Manager's market."""
    feed = MarketFeed(
        FakeSource(),
        sessions,
        bus,
        symbols=[BTC],
        timeframes=["5m"],
        stale_alert_s=60,
        clock=h.clock,
        publish_retry_s=0.01,
    )
    h.market = feed
    h.pm = h.new_pm()
    return feed


async def _bar_now(feed: MarketFeed, h: Harness) -> None:
    ts = h.clock.now.replace(second=0, microsecond=0)
    await feed.on_bar(
        Bar(symbol=BTC, timeframe="1m", ts=ts, open=95, high=95, low=95, close=95, volume=1)
    )


async def test_host_clock_30_s_behind_keeps_bids_and_stops_working(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    feed = _feed_on(h, sessions, bus)
    pid = await h.open_position()
    # The host clock is 30 s behind the exchange: every real quote looks 30 s ahead.
    await feed.on_quote(
        Quote(symbol=BTC, ts=h.clock.now + timedelta(seconds=30), bid=95.0, ask=95.01)
    )
    assert feed.quote(BTC) is not None  # kept, not refused as a future timestamp

    await h.pm.step()

    assert (await h.position(pid)).exit_trigger == "stop"


async def test_quote_60_s_ahead_is_trusted_at_once_and_expires_60_s_after_receipt(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    feed = _feed_on(h, sessions, bus)
    await _bar_now(feed, h)
    await feed.on_quote(
        Quote(symbol=BTC, ts=h.clock.now + timedelta(seconds=60), bid=95.0, ask=95.01)
    )
    assert h.pm._trusted_bid(BTC, h.clock.now) == D("95.0")

    h.clock.advance(60)
    await _bar_now(feed, h)  # bars keep the symbol fresh
    assert h.pm._trusted_bid(BTC, h.clock.now) == D("95.0")
    h.clock.advance(0.001)
    assert h.pm._trusted_bid(BTC, h.clock.now) is None


async def test_replayed_identical_quote_does_not_extend_trust(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    feed = _feed_on(h, sessions, bus)
    await _bar_now(feed, h)
    quote = Quote(symbol=BTC, ts=h.clock.now + timedelta(seconds=60), bid=95.0, ask=95.01)
    await feed.on_quote(quote)

    h.clock.advance(45)
    await _bar_now(feed, h)
    await feed.on_quote(quote)  # the same book again: no new observation
    assert h.pm._trusted_bid(BTC, h.clock.now) == D("95.0")

    h.clock.advance(15.001)  # receipt + 60.001 s
    await _bar_now(feed, h)
    assert h.pm._trusted_bid(BTC, h.clock.now) is None


class _EffectiveView(View):
    def __init__(self, clock: Clock) -> None:
        super().__init__(clock)
        self.effective: dict[str, datetime] = {}

    def quote_effective_ts(self, symbol: str) -> datetime | None:
        return self.effective.get(symbol)


async def test_trusted_bid_ages_the_effective_timestamp(
    sessions: async_sessionmaker[AsyncSession], bus: EventBus
) -> None:
    h = Harness(sessions, bus)
    view = _EffectiveView(h.clock)
    h.view = view
    h.pm = h.new_pm()
    h.quote(BTC, 95.0)  # Quote.ts is now: fresh by the raw timestamp
    view.effective[BTC] = h.clock.now - timedelta(seconds=60)
    assert h.pm._trusted_bid(BTC, h.clock.now) == D("95.0")
    view.effective[BTC] = h.clock.now - timedelta(seconds=60.001)
    assert h.pm._trusted_bid(BTC, h.clock.now) is None
    del view.effective[BTC]  # no effective timestamp: no bid
    assert h.pm._trusted_bid(BTC, h.clock.now) is None
