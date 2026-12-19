"""Position Manager (WP 1.5c; spec 2026-10-19 sections 4.3-4.4.1, 4.7; D18 decisions 1-13).

`step()` runs every second in `run core`'s supervised `positions.manage` loop. Per open
journal position, each in its own `try` (a failure is logged `positions.step_failed` and
never stops the others): write `time_limit_at` once, evaluate the pure exit rules
(`core/exit_rules.py`) against the trusted bid, persist a trailing update, latch a fired
trigger in one `publish_tx` unit with its `ExitTriggered` event, then (when the broker can
place orders) work the exit path: judge settled sells, classify the unsettled ones, and call
`risk.exit()` when the latest state allows an attempt and the backoff is due. The manager
never holds a broker: it talks to the Risk Engine only.

Durable (journal): the latch (`exit_trigger`, `exit_triggered_at`), `time_limit_at` and the
trailing values. A latched trigger is never re-evaluated and a restart honours it.

`step()` returns a `StepReport` (one `PositionCheck` outcome per open position it read) for
the admission readiness check (WP 1.5d-3); the supervised loop discards it.

In memory (per process, forgotten on restart): the retry backoff, the pending sell rows
whose outcome is still to be judged (clarification 5: each settled row counts once by id;
an accepted order never resets the backoff, a settled fill does), the dust hold-back and
the alert throttles. A restart therefore re-attempts a due exit at once (D7).

Clocks. Throttles, backoff, alerts and the flat check use the step-start reading. Every exit
decision takes its own fresh reading at the decision point and uses it for quote trust, the
price age, the exit rules (incl. the time exit) and the latch timestamp and event: awaited
work earlier in the step (the control phase, journal writes, another position's exit) must
not let a quote older than `stale_alert_s` count as trusted (D18).

Control phase (start of each step; spec 4.4 kill handling, 4.4.1, 4.7 steps 1-3). While
killed or a flatten request is pending, and the broker can trade, open entries are cancelled
through `risk.cancel_open_entries()`, skipping rows whose cancel the broker already accepted;
an id-less entry is logged `positions.entry_unresolved` once. With `kill.flatten` a kill
latches `kill` on every open position without a trigger, otherwise a flatten request latches
`flatten` (the kill takes precedence); latching happens even when the broker cannot trade
(decision 10). With the same reason, broker holdings with no open journal position are sold
as external holdings (`ExitRequest(external=True)`), but only for a symbol with no open
position and no unsettled order row of either side (4.4.1); per-symbol backoff and pending
outcomes live in the position maps under the key `("ext", symbol)`. A failed external
attempt leaves an unsettled row, so the symbol waits for the ledger to settle it before the
next try (clarification 15). Clearing the kill stops cancels and new latches; triggers already
latched stay latched and are exited. The whole phase and each external sale are contained
(`positions.control_failed`, `positions.external_failed`): they never stop the position loop
(clarification 17). Every step, whatever the control state, unsettled external sells are
monitored (`positions.exit_unresolved` / `positions.exit_stuck` with `external=True`) and their
settled outcomes judged; monitoring never submits anything.

Positions reads (WP 1.6d-1 spec 6). A step reads `sellable_positions()` at most once, in the
control phase after the latching: an ordinary step and a kill without `kill.flatten` read none;
a kill-only step with `kill.flatten` reads once (when the broker can trade) for its external
sales; a step with a pending request reads once, shared by the external sales and the flat
check. A failed read logs `positions.flatten_read_failed` and stays unavailable for the rest of
the step (no external sale, never flat); the next step reads again. Each `risk.exit()` still
reads its own sizing qty.

Flat check (end of a step with a pending request; spec 4.7 step 4). Flat means no non-dust
broker holding, no unparsed broker positions row (it may be a holding; reported as
`{"unparsed": n}` under `remaining.holdings`), no open journal position and no unsettled order
row. The holdings are the control phase's read, and the order/fill generation (`g1`) is read
there just before it; the journal reads follow at the end of the step. The completion commits
in one `publish_tx` unit with `FlattenCompleted`, which takes the flatten-state lock first
(clarification 16) and writes only if `g1` and the request's `ts` are both unchanged; otherwise
the next step runs another pass. A step that sent an external sale cannot read flat anyway (its
read showed the holding); a holding that appears after the read is caught by the next step.
While not flat, `positions.flatten_pending` and a `flat: false` `flatten_result` refresh run at
most every 10 s, the refresh guarded by the same lock and request identity, so it never
overwrites a `--cancel` record or a newer request.
"""

import math
import typing
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal, Protocol, cast

import structlog
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autotrader.core.bus import CommitUncertain, EventBus
from autotrader.core.config import AppConfig, StrategyProfile
from autotrader.core.exit_rules import (
    Backoff,
    ExitRules,
    ExitState,
    classify_sells,
    evaluate,
)
from autotrader.core.flatten import (
    FLATTEN_REQUESTED_KEY,
    FLATTEN_RESULT_KEY,
    FlattenRequest,
    lock_flatten_state,
    read_request,
)
from autotrader.core.kill import ControlStatus
from autotrader.core.ledger import LedgerEvent, verify_unit
from autotrader.core.logging import bind_cycle
from autotrader.core.types import Quote
from autotrader.journal import repo
from autotrader.journal.models import ControlState, Order, Position
from autotrader.risk.engine import OrderResult
from autotrader.risk.types import FINAL, CancelResult, ExitReason, ExitRequest, Sellable

log = structlog.get_logger(__name__)

Key = int | tuple[str, str]  # a position id, or ("ext", symbol) for external sales (4.4.1)
ALERT_EVERY = timedelta(seconds=60)
STUCK_AFTER = timedelta(seconds=60)
PENDING_EVERY = timedelta(seconds=10)
_REASONS = frozenset(typing.get_args(ExitReason))

PositionOutcome = Literal["evaluated", "latched", "no_bid", "failed"]


@dataclass(frozen=True)
class PositionCheck:
    position_id: int
    symbol: str
    outcome: PositionOutcome


@dataclass(frozen=True)
class StepReport:
    positions: tuple[PositionCheck, ...] = ()

    @property
    def complete(self) -> bool:
        """True when every position was evaluated or already latched (empty: True)."""
        return all(p.outcome in ("evaluated", "latched") for p in self.positions)


class ExitTriggered(LedgerEvent):
    position_id: int
    symbol: str
    reason: str
    bid: Decimal | None


class FlattenCompleted(LedgerEvent):
    request_ts: str
    dust: dict[str, str]
    external_sales: list[dict[str, Any]]


@dataclass(frozen=True)
class _Control:
    """What the control phase hands the rest of the step (WP 1.6d-1 spec 6): the pending
    request, the fill generation read before the holdings (`None`: not read, so the step is
    not flat) and the step's single holdings read (`None`: not read or failed, unavailable)."""

    request: FlattenRequest | None
    generation: tuple[int, int] | None
    holdings: Sellable | None


class ExitEngine(Protocol):
    async def exit(self, request: ExitRequest) -> OrderResult: ...
    async def cancel_open_entries(self, exclude: Collection[int] = ()) -> CancelResult: ...
    async def sellable_positions(self) -> Sellable: ...
    def can_place_orders(self) -> bool: ...


class ExitMarketView(Protocol):
    def quote(self, symbol: str) -> Quote | None: ...
    def quote_effective_ts(self, symbol: str) -> datetime | None: ...
    def is_stale(self, symbol: str) -> bool: ...
    def price_age_s(self, symbol: str) -> float | None: ...


class ControlSource(Protocol):
    @property
    def latest(self) -> ControlStatus | None: ...


def _as_reason(value: str) -> ExitReason:
    if value not in _REASONS:
        raise ValueError(f"unknown exit trigger {value!r}")
    return cast(ExitReason, value)


def _key_fields(key: Key) -> dict[str, Any]:
    if isinstance(key, int):
        return {"position_id": key, "external": False}
    return {"symbol": key[1], "external": True}


def _holdings_report(holdings: Sellable) -> list[dict[str, Any]]:
    """`remaining.holdings` of a not-flat result: each parsed holding, then an
    `{"unparsed": n}` entry while positions rows could not be parsed (spec 5.1)."""
    report: list[dict[str, Any]] = [{"symbol": h.symbol, "qty": str(h.qty)} for h in holdings.held]
    if holdings.unparsed:
        report.append({"unparsed": holdings.unparsed})
    return report


class PositionManager:
    def __init__(
        self,
        risk: ExitEngine,
        market: ExitMarketView,
        sessions: async_sessionmaker[AsyncSession],
        bus: EventBus,
        controls: ControlSource,
        *,
        profile: StrategyProfile,
        config: AppConfig,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._risk = risk
        self._market = market
        self._sessions = sessions
        self._bus = bus
        self._controls = controls
        self._profile = profile
        self._config = config
        self._clock = clock
        self._rules = ExitRules(
            profile.risk.trailing, config.feed_stale_exit_enabled, config.feed.stale_exit_s
        )
        self._started = clock()  # cold-start grace for never-priced symbols
        self._backoff: dict[Key, Backoff] = {}
        self._pending: dict[Key, set[int]] = {}
        self._reads_holdings = False
        self._dust: dict[int, tuple[Decimal, Decimal]] = {}  # position id -> (held, min_qty)
        self._last_unresolved_log: dict[Key, datetime] = {}
        self._last_stuck_log: dict[Key, datetime] = {}
        self._unprotected: set[int] = set()
        self._stale_held: set[str] = set()
        self._cannot_trade_logged = False
        self._cancel_requested: set[int] = set()  # entry rows whose cancel was accepted
        self._cancel_backoff: dict[int, Backoff] = {}  # entry rows whose cancel keeps failing
        self._entry_unresolved: set[int] = set()  # id-less entry rows already logged
        self._last_pending: tuple[str, datetime] | None = None  # (request ts, last refresh)

    async def step(self) -> StepReport:
        """Run one pass. Returns a per-position report for the admission readiness check
        (WP 1.5d-3); the supervised loop discards it."""
        now = self._clock()
        can_trade = self._risk.can_place_orders()
        if not can_trade and not self._cannot_trade_logged:
            log.warning("positions.broker_cannot_trade")
            self._cannot_trade_logged = True
        control = await self._control_phase(now, can_trade)
        async with self._sessions() as session:
            positions = await repo.open_positions(session)
            unsettled = await repo.unsettled_orders(session)
        await self._monitor_external(unsettled, now)
        checks: list[PositionCheck] = []
        for pos in positions:
            with bind_cycle(pos.cycle_id):
                outcome: PositionOutcome
                try:
                    outcome = await self._manage(pos, unsettled, now, can_trade)
                except Exception:
                    log.exception("positions.step_failed", position_id=pos.id, symbol=pos.symbol)
                    outcome = "failed"
                checks.append(PositionCheck(pos.id, pos.symbol, outcome))
        self._alert_stale_held({p.symbol for p in positions})
        self._forget({p.id for p in positions})
        if control.request is not None:
            await self._flat_check(control.request, control, now, can_trade)
        return StepReport(tuple(checks))

    @property
    def reads_holdings_every_step(self) -> bool:
        """True while the last step's control phase found a flatten request pending, or a kill
        active with `kill.flatten`: each step then reads the holdings (spec 2026-12-19 7.3). An
        in-memory flag only; reading it never raises and never waits."""
        return self._reads_holdings

    # --- control: kill handling, flatten passes, external sales -----------------------

    async def _control_phase(self, now: datetime, can_trade: bool) -> _Control:
        """Cancel entries, latch `kill`/`flatten` and sell external holdings (spec 4.4, 4.4.1,
        4.7 steps 1-3). Returns the pending flatten request with the step's single holdings
        read (WP 1.6d-1 spec 6). Never raises (clarification 17).

        The latch comes first and never waits on a broker read. With a pending request the
        fill generation is read next, then the holdings, once for the whole step: the flat
        check reuses both. A kill-only step reads the holdings only for its external sales
        (`kill.flatten` and the broker can trade); any other step reads none. A failed read
        stays "unavailable" for the step: no external sale and never flat. A failed generation
        read (logged `positions.flatten_read_failed`, `what="generation"`) leaves it `None`:
        the step is never flat, but the holdings read and the external sales go ahead."""
        request: FlattenRequest | None = None
        generation: tuple[int, int] | None = None
        holdings: Sellable | None = None
        try:
            async with self._sessions() as session:
                request = await read_request(session)
            latest = self._controls.latest
            killed = latest is not None and latest.killed
            self._reads_holdings = request is not None or (killed and self._config.kill_flatten)
            if (killed or request is not None) and can_trade:
                await self._cancel_entries(now)
            reason: ExitReason | None = None
            if killed and self._config.kill_flatten:
                reason = "kill"
            elif request is not None:
                reason = "flatten"
            if reason is not None:
                await self._latch_all(reason)
            if request is not None:
                try:  # a failed generation read never blocks the holdings read or the sales
                    async with self._sessions() as session:
                        generation = await repo.order_fill_generation(session)
                except Exception:
                    log.exception("positions.flatten_read_failed", what="generation")
            if request is not None or (reason is not None and can_trade):
                try:
                    holdings = await self._risk.sellable_positions()
                except Exception:
                    log.exception("positions.flatten_read_failed")
            if reason is not None and can_trade and holdings is not None:
                await self._sell_external(reason, now, holdings)
        except Exception:
            log.exception("positions.control_failed")
        return _Control(request, generation, holdings)

    async def _cancel_entries(self, now: datetime) -> None:
        exclude = self._cancel_requested | {
            rid for rid, backoff in self._cancel_backoff.items() if not backoff.due(now)
        }
        try:
            result = await self._risk.cancel_open_entries(exclude=exclude)
        except Exception:
            log.exception("positions.control_failed", action="cancel_open_entries")
            return
        self._cancel_requested.update(result.requested)
        for row_id in result.requested:
            self._cancel_backoff.pop(row_id, None)
        for row_id in result.failed:
            backoff = self._cancel_backoff.setdefault(row_id, Backoff())
            if backoff.fail(now):
                log.error(
                    "positions.cancel_failed_repeatedly",
                    order_row=row_id,
                    failures=backoff.failures,
                )
        for row_id in result.unresolved:
            if row_id not in self._entry_unresolved:
                self._entry_unresolved.add(row_id)
                log.error("positions.entry_unresolved", order_row=row_id)

    async def _latch_all(self, reason: ExitReason) -> None:
        """Latch `reason` on every open position without a trigger, also when the broker
        cannot trade (decision 10). Each latch reads the clock at its decision point."""
        async with self._sessions() as session:
            positions = await repo.open_positions(session)
        for pos in positions:
            if pos.exit_trigger is None:
                with bind_cycle(pos.cycle_id):
                    try:  # a failure on one position never stops the others (spec 4.3)
                        now = self._clock()
                        await self._latch(pos, reason, self._trusted_bid(pos.symbol, now), now)
                    except Exception:
                        log.exception(
                            "positions.step_failed", position_id=pos.id, symbol=pos.symbol
                        )

    async def _sell_external(self, reason: ExitReason, now: datetime, holdings: Sellable) -> None:
        """Sell each qualifying broker holding the journal has no position for (4.4.1), from
        the step's holdings read. Rows the broker read could not parse (`Sellable.unparsed`,
        spec 5.1) are not sold; the parsed ones are."""
        async with self._sessions() as session:
            blocked = await repo.open_position_symbols(session)
            blocked |= {o.symbol for o in await repo.unsettled_orders(session) if o.symbol}
        for held in holdings.held:
            if held.symbol in blocked:
                continue
            key: Key = ("ext", held.symbol)
            backoff = self._backoff.setdefault(key, Backoff())
            await self._judge_outcomes(key, backoff, now)
            if not backoff.due(now):
                continue
            try:
                result = await self._risk.exit(
                    ExitRequest(symbol=held.symbol, reason=reason, external=True)
                )
            except Exception:
                log.exception("positions.external_failed", symbol=held.symbol)
                self._external_failed(key, backoff, now, reasons=[], status=None)
                continue
            if result.dust or result.no_position:
                continue  # sold or dust since the read: the next pass re-reads it
            if result.broker_order_id is not None and result.status not in (
                "rejected",
                "not_submitted",
            ):
                if result.order_row_id is not None:  # accepted: judged once it settles
                    self._pending.setdefault(key, set()).add(result.order_row_id)
                continue
            if result.status in ("pending", "unknown"):
                continue  # the monitoring alerts on the id-less row
            self._external_failed(
                key, backoff, now, reasons=list(result.decision.reasons), status=result.status
            )

    @staticmethod
    def _external_failed(
        key: Key, backoff: Backoff, now: datetime, *, reasons: list[str], status: str | None
    ) -> None:
        if backoff.fail(now):
            log.error(
                "positions.exit_failing",
                failures=backoff.failures,
                reasons=reasons,
                status=status,
                **_key_fields(key),
            )

    async def _monitor_external(self, unsettled: Sequence[Order], now: datetime) -> None:
        """Alert on unresolved or stuck external sells and judge their settled outcomes,
        whatever the kill/flatten state; never submits anything."""
        try:
            by_symbol: dict[str, list[Order]] = {}
            for row in unsettled:
                if row.external and row.side == "sell" and row.symbol:
                    by_symbol.setdefault(row.symbol, []).append(row)
            for symbol, rows in by_symbol.items():
                self._alert_unsettled(("ext", symbol), rows, now)
            for key in [k for k, ids in self._pending.items() if isinstance(k, tuple) and ids]:
                await self._judge_outcomes(key, self._backoff.setdefault(key, Backoff()), now)
        except Exception:
            log.exception("positions.control_failed", action="monitor_external")

    # --- flatten: the guarded flat check (spec 4.7 step 4) ----------------------------

    async def _flat_check(
        self, request: FlattenRequest, control: _Control, now: datetime, can_trade: bool
    ) -> None:
        """Judge flat from the control phase's generation (`g1`) and holdings read, then the
        journal reads. A generation or holdings the phase could not read is never flat."""
        g1 = control.generation
        holdings = control.holdings
        async with self._sessions() as session:
            positions = await repo.open_positions(session)
            unsettled = await repo.unsettled_orders(session)
        # An unparsed positions row counts like a holding (spec 5.1): it may be one.
        flat_holdings = holdings is not None and holdings.held == () and holdings.unparsed == 0
        if g1 is not None and flat_holdings and not positions and not unsettled:
            await self._complete(request, g1, now)
            return
        if not self._due_pending(request, now):
            return
        async with self._sessions() as session:
            anomalies = await repo.last_anomaly_kinds(session, [o.id for o in unsettled])
        remaining: dict[str, Any] = {
            "positions": [
                {"position_id": p.id, "symbol": p.symbol, "qty": str(p.qty)} for p in positions
            ],
            "holdings": "unavailable" if holdings is None else _holdings_report(holdings),
            "orders": [
                {
                    "order_row_id": o.id,
                    "symbol": o.symbol,
                    "side": o.side,
                    "status": o.status,
                    "age_s": (now - o.submitted_at).total_seconds(),
                    "unresolved": o.incident is not None
                    or (o.broker_order_id is None and o.status in ("pending", "unknown")),
                    "incident": o.incident,
                    "anomaly": anomalies.get(o.id),
                }
                for o in unsettled
            ],
        }
        log.warning("positions.flatten_pending", request_ts=request.ts, remaining=remaining)
        result: dict[str, Any] = {
            "request_ts": request.ts,
            "flat": False,
            "remaining": remaining,
            "ts": now.isoformat(),
        }
        if not can_trade:
            result["reason"] = "broker cannot place orders"
        async with self._sessions() as session:
            await lock_flatten_state(session)
            current = await read_request(session)
            if current is None or current.ts != request.ts:
                await session.rollback()  # cancelled or replaced meanwhile: keep that record
                return
            await session.merge(ControlState(key=FLATTEN_RESULT_KEY, value=result))
            await session.commit()

    def _due_pending(self, request: FlattenRequest, now: datetime) -> bool:
        """At most every 10 s per request, the first at once (clarification 14)."""
        last = self._last_pending
        if last is not None and last[0] == request.ts and now - last[1] < PENDING_EVERY:
            return False
        self._last_pending = (request.ts, now)
        return True

    async def _complete(self, request: FlattenRequest, g1: tuple[int, int], now: datetime) -> None:
        """Commit the completion only if the generation and the request are unchanged."""

        async def build(session: AsyncSession) -> FlattenCompleted | None:
            await lock_flatten_state(session)  # clarification 16: lock before the guard reads
            if await repo.order_fill_generation(session) != g1:
                return None
            current = await read_request(session)
            if current is None or current.ts != request.ts:
                return None
            dust = {s: str(q) for s, q in (await repo.symbol_dust_balances(session)).items()}
            sales = await repo.external_sales_since(session, datetime.fromisoformat(request.ts))
            await session.merge(
                ControlState(
                    key=FLATTEN_RESULT_KEY,
                    value={
                        "request_ts": request.ts,
                        "flat": True,
                        "dust": dust,
                        "external_sales": sales,
                        "ts": now.isoformat(),
                    },
                )
            )
            await session.merge(ControlState(key=FLATTEN_REQUESTED_KEY, value=None))
            return FlattenCompleted(ts=now, request_ts=request.ts, dust=dust, external_sales=sales)

        try:
            event = await self._bus.publish_tx(build, verify_unit)
        except CommitUncertain:
            log.error("positions.flatten_uncertain", request_ts=request.ts)
            return
        if isinstance(event, FlattenCompleted):
            log.info("positions.flat", request_ts=request.ts, dust=event.dust)

    # --- per position ----------------------------------------------------------------

    async def _manage(
        self, pos: Position, unsettled: Sequence[Order], now: datetime, can_trade: bool
    ) -> PositionOutcome:
        time_limit = pos.time_limit_at
        if time_limit is None:
            time_limit = pos.opened_at + timedelta(minutes=self._profile.risk.max_hold_min)
            async with self._sessions() as session:
                await repo.set_time_limit(session, pos.id, time_limit)
        if pos.stop is None and pos.id not in self._unprotected:
            log.warning("positions.unprotected", position_id=pos.id, symbol=pos.symbol)
            self._unprotected.add(pos.id)
        trigger = pos.exit_trigger
        outcome: PositionOutcome = "latched"
        if trigger is None:
            trigger, outcome = await self._evaluate(pos, time_limit)
            if trigger is None:
                return outcome
        if can_trade:
            sells = [o for o in unsettled if o.symbol == pos.symbol and o.side == "sell"]
            await self._exit_path(pos, trigger, sells, now)
        return outcome

    async def _evaluate(
        self, pos: Position, time_limit: datetime
    ) -> tuple[str | None, PositionOutcome]:
        """The fired and latched reason (or None: nothing fired, or the latch failed) and the
        outcome for the report. Judged at a fresh clock reading, not the step start (D18: see
        the module docstring)."""
        state = ExitState(
            entry_price=pos.entry_price,
            stop=pos.stop,
            tp=pos.tp,
            time_limit_at=time_limit,
            atr_at_entry=pos.atr_at_entry,
            trail_high=pos.trail_high,
            trail_stop=pos.trail_stop,
        )
        now = self._clock()
        bid = self._trusted_bid(pos.symbol, now)
        reason, trail = evaluate(state, bid, self._price_age(pos.symbol, now), now, self._rules)
        if trail is not None:
            async with self._sessions() as session:
                await repo.update_trailing(
                    session, pos.id, trail_high=trail.trail_high, trail_stop=trail.trail_stop
                )
        if reason is None:
            return None, "evaluated" if bid is not None else "no_bid"
        if not await self._latch(pos, reason, bid, now):
            return None, "failed"
        return reason, "evaluated" if bid is not None else "latched"

    def _trusted_bid(self, symbol: str, now: datetime) -> Decimal | None:
        quote = self._market.quote(symbol)
        effective = self._market.quote_effective_ts(symbol)
        if (
            quote is None
            or effective is None
            or self._market.is_stale(symbol)
            or (now - effective).total_seconds() > self._config.feed.stale_alert_s
        ):
            return None
        return Decimal(str(quote.bid))

    def _price_age(self, symbol: str, now: datetime) -> float | None:
        age = self._market.price_age_s(symbol)
        if age is None and (now - self._started).total_seconds() > self._config.feed.stale_exit_s:
            return math.inf
        return age

    async def _latch(
        self, pos: Position, reason: ExitReason, bid: Decimal | None, now: datetime
    ) -> bool:
        async def build(session: AsyncSession) -> ExitTriggered | None:
            if not await repo.latch_exit(session, pos.id, reason=reason, at=now):
                return None
            return ExitTriggered(
                ts=now,
                cycle_id=pos.cycle_id,
                position_id=pos.id,
                symbol=pos.symbol,
                reason=reason,
                bid=bid,
            )

        try:
            event = await self._bus.publish_tx(build, verify_unit)
        except CommitUncertain:
            log.error("positions.latch_uncertain", position_id=pos.id, symbol=pos.symbol)
            return False
        if event is None:  # already latched or closed elsewhere: skip this step
            return False
        log.warning(
            "positions.exit_triggered",
            position_id=pos.id,
            symbol=pos.symbol,
            reason=reason,
            bid=None if bid is None else str(bid),
        )
        return True

    # --- exit path -------------------------------------------------------------------

    async def _exit_path(
        self, pos: Position, trigger: str, sells: Sequence[Order], now: datetime
    ) -> None:
        backoff = self._backoff.setdefault(pos.id, Backoff())
        await self._judge_outcomes(pos.id, backoff, now)
        state = classify_sells(sells)
        if state in ("unresolved", "in_flight"):
            self._alert_unsettled(pos.id, sells, now)
            return
        if state == "settling":
            return
        if pos.qty == 0:  # all sold; waits for its other orders to settle (clarification 6)
            return
        hold = self._dust.get(pos.id)
        if hold is not None:
            held_qty, min_qty = hold
            if not (pos.qty > held_qty and pos.qty >= min_qty):
                return
            del self._dust[pos.id]
        if not backoff.due(now):
            return
        result = await self._risk.exit(
            ExitRequest(symbol=pos.symbol, reason=_as_reason(trigger), cycle_id=pos.cycle_id)
        )
        if result.dust and not (result.min_qty is not None and pos.qty >= result.min_qty):
            self._dust[pos.id] = (pos.qty, result.min_qty or pos.qty)
            log.warning(
                "positions.exit_dust", position_id=pos.id, symbol=pos.symbol, qty=str(pos.qty)
            )
            return
        if not result.dust:
            if result.broker_order_id is not None and result.status not in (
                "rejected",
                "not_submitted",
            ):
                if result.order_row_id is not None:  # accepted: judged once it settles
                    self._pending.setdefault(pos.id, set()).add(result.order_row_id)
                return
            if result.status in ("pending", "unknown"):
                return  # the next step classifies the row
        if backoff.fail(now):
            log.error(
                "positions.exit_failing",
                position_id=pos.id,
                symbol=pos.symbol,
                failures=backoff.failures,
                reasons=list(result.decision.reasons),
                status=result.status,
            )

    async def _judge_outcomes(self, key: Key, backoff: Backoff, now: datetime) -> None:
        """Judge each settled pending sell once by its row id (clarification 5): a zero fill
        counts one failure, any fill resets the backoff; unsettled rows stay pending."""
        pending = self._pending.get(key)
        if not pending:
            return
        async with self._sessions() as session:
            rows = await repo.orders_by_id(session, pending)
        for row in rows:
            if row.settled_at is None:
                continue
            pending.discard(row.id)
            if row.filled_qty > 0:
                backoff.reset()
            elif backoff.fail(now):
                log.error(
                    "positions.exit_failing",
                    order_row=row.id,
                    status=row.status,
                    failures=backoff.failures,
                    **_key_fields(key),
                )

    def _alert_unsettled(self, key: Key, sells: Sequence[Order], now: datetime) -> None:
        # An incident row (WP 1.5d-2) is unresolved whatever its broker id, so it is never
        # reported as in flight: most reasons wait for the operator, and a self-clearing one
        # (`fills_missing`, WP 1.6b spec 6.1; `unreadable_order`, WP 1.6d-1 spec 4.1) waits for
        # a readable order and fills that may never show up; the sync loop books and clears it
        # if they do.
        unresolved = [
            r.id
            for r in sells
            if r.incident is not None
            or (r.broker_order_id is None and r.status not in ("not_submitted", "rejected"))
        ]
        if unresolved and self._due(self._last_unresolved_log, key, now):
            log.error("positions.exit_unresolved", order_rows=unresolved, **_key_fields(key))
        in_flight = [
            r
            for r in sells
            if r.incident is None and r.broker_order_id is not None and r.status not in FINAL
        ]
        if (
            in_flight
            and now - min(r.submitted_at for r in in_flight) > STUCK_AFTER
            and self._due(self._last_stuck_log, key, now)
        ):
            log.error(
                "positions.exit_stuck",
                order_rows=[r.id for r in in_flight],
                **_key_fields(key),
            )

    @staticmethod
    def _due(last: dict[Key, datetime], key: Key, now: datetime) -> bool:
        previous = last.get(key)
        if previous is not None and now - previous < ALERT_EVERY:
            return False
        last[key] = now
        return True

    # --- housekeeping ----------------------------------------------------------------

    def _alert_stale_held(self, symbols: set[str]) -> None:
        for symbol in sorted(symbols):
            age = self._market.price_age_s(symbol)
            stale = self._market.is_stale(symbol) or (
                age is not None and age > self._config.feed.stale_alert_s
            )
            if stale and symbol not in self._stale_held:
                log.warning("positions.stale_held", symbol=symbol, price_age_s=age)
                self._stale_held.add(symbol)
            elif not stale:
                self._stale_held.discard(symbol)
        self._stale_held &= symbols

    def _forget(self, open_ids: set[int]) -> None:
        """Drop the in-memory state of positions that are no longer open. External keys
        `("ext", symbol)` are kept: their backoff and pending ids outlive any position."""
        for state in (
            self._backoff,
            self._pending,
            self._dust,
            self._last_unresolved_log,
            self._last_stuck_log,
        ):
            for key in [k for k in state if isinstance(k, int) and k not in open_ids]:
                del state[key]
