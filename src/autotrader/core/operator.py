"""Operator entries (spec 2026-12-19-paper-enablement-design.md 5; decisions.md D29).

An `EntryRequest` is what `autotrader accept entry` writes; the Cycle Runner admits it through
the same path as a scanner candidate (`CycleRunner.on_operator`), with the request's expiry in
place of the signal-staleness rule. `operator_decide` replaces the stub's decision for it.

Request protocol (spec 5.2) in `control_state`: the CLI writes `entry_requested` (never
replacing a pending one); the core's `OperatorEntries` takes it at most once (one transaction
sets the request to JSON null and writes `entry_result` outcome `taken`), then answers
`admitted` / `dropped` / `expired`. Every answer write is a compare-and-set on the request's
`request_id` and the outcome still being `taken`; the next request waits until the previous
one is final. A `taken` whose answer write did not happen is reconciled from the journal
(`repo.cycle_for_request`), never by replaying admission. Every read-check-write of this state
starts with `lock_entry_state` (SQLite takes the write lock only at the first DML otherwise).
"""

import math
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Final, Protocol

import structlog
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autotrader.agents import stub
from autotrader.agents.stub import StubBuy, StubSkip
from autotrader.core.config import RiskLimits
from autotrader.journal import repo
from autotrader.journal.models import ControlState

ENTRY_REQUESTED_KEY: Final = "entry_requested"
ENTRY_RESULT_KEY: Final = "entry_result"
CORE_INSTANCE_KEY: Final = "core_instance"
ENTRY_REQUEST_MAX_AGE_S: Final = 30.0
ENTRY_REQUEST_FUTURE_S: Final = 2.0  # a ts or mono further ahead than this is expired
ENTRY_POLL_S: Final = 1.0  # the core's poll interval
_BPS = Decimal(10_000)
_PCT = Decimal(100)


@dataclass(frozen=True)
class EntryRequest:
    request_id: str  # uuid4 hex; the identity
    symbol: str
    stop_pct: Decimal
    tp_pct: Decimal
    size_fraction: Decimal
    reason: str | None
    source: str  # "cli"
    ts: datetime  # aware; wall-clock expiry
    mono: float  # the CLI's time.monotonic() at the write; monotonic expiry
    core_instance: str

    def as_json(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "symbol": self.symbol,
            "stop_pct": str(self.stop_pct),
            "tp_pct": str(self.tp_pct),
            "size_fraction": str(self.size_fraction),
            "reason": self.reason,
            "source": self.source,
            "ts": self.ts.isoformat(),
            "mono": self.mono,
            "core_instance": self.core_instance,
        }

    @property
    def expires_at(self) -> datetime:
        return self.ts + timedelta(seconds=ENTRY_REQUEST_MAX_AGE_S)

    @property
    def expires_mono(self) -> float:
        return self.mono + ENTRY_REQUEST_MAX_AGE_S

    def stale(self, now: datetime, mono: float) -> bool:
        """Either deadline has passed (spec 5.2); neither can be extended."""
        return now > self.expires_at or mono > self.expires_mono


@dataclass(frozen=True)
class Admitted:
    cycle_id: int


@dataclass(frozen=True)
class Dropped:
    reason: str


EntryAnswer = Admitted | Dropped


def operator_decide(ask: Decimal, req: EntryRequest, limits: RiskLimits) -> StubBuy | StubSkip:
    """The operator's stop and target as percentages of the stub's estimated entry (spec 5.3).

    The confidence is the stub's value; the operator cannot set it.
    """
    est_entry = ask * (1 + limits.entry_slippage_bps / _BPS)
    stop = est_entry * (1 - req.stop_pct / _PCT)
    if stop <= 0:
        return StubSkip(f"stop {stop} <= 0")
    take_profit = est_entry * (1 + req.tp_pct / _PCT)
    confidence = min(Decimal(1), limits.default_win_rate_prior + stub.CONFIDENCE_MARGIN)
    return StubBuy(stop, take_profit, confidence, req.size_fraction)


# --- request protocol (spec 5.2) ------------------------------------------------------

log = structlog.get_logger(__name__)


class EntryRequestRefused(Exception):
    """The CLI's request was not written; the message is the CLI's text."""


def _decimal(value: object) -> Decimal | None:
    if not isinstance(value, str):
        return None
    try:
        number = Decimal(value)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def _aware(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        ts = datetime.fromisoformat(value)
    except ValueError:
        return None
    return ts if ts.tzinfo is not None else None


def _finite(value: object) -> float | None:
    """A finite JSON number as a float; None for anything else, an int too large for a float
    included (`float()` raises `OverflowError` on it)."""
    if not isinstance(value, int | float) or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


def parse_entry_request(value: object) -> EntryRequest | None:
    """Parse a non-null `entry_requested` value; None (logged) when malformed.

    A missing or null `core_instance` parses as "" so the request expires as not for this core.
    """
    if isinstance(value, dict):
        stop_pct = _decimal(value.get("stop_pct"))
        tp_pct = _decimal(value.get("tp_pct"))
        size_fraction = _decimal(value.get("size_fraction"))
        ts = _aware(value.get("ts"))
        mono = _finite(value.get("mono"))
        instance = value.get("core_instance", "")
        if (
            isinstance(value.get("request_id"), str)
            and isinstance(value.get("symbol"), str)
            and isinstance(value.get("source"), str)
            and isinstance(value.get("reason"), str | None)
            and isinstance(instance, str | None)
            and mono is not None
            and stop_pct is not None
            and tp_pct is not None
            and size_fraction is not None
            and ts is not None
        ):
            return EntryRequest(
                request_id=value["request_id"],
                symbol=value["symbol"],
                stop_pct=stop_pct,
                tp_pct=tp_pct,
                size_fraction=size_fraction,
                reason=value["reason"],
                source=value["source"],
                ts=ts,
                mono=mono,
                core_instance=instance or "",
            )
    log.error("operator.request_malformed", value=repr(value))
    return None


async def lock_entry_state(session: AsyncSession) -> None:
    """Take SQLite's write lock before the caller's guard reads; does not commit."""
    await session.execute(
        update(ControlState)
        .where(ControlState.key == ENTRY_REQUESTED_KEY)
        .values(key=ControlState.key)
    )


async def read_entry_result(session: AsyncSession) -> dict[str, Any] | None:
    value = await repo.get_control(session, ENTRY_RESULT_KEY)
    return value if isinstance(value, dict) else None


async def request_entry(
    sessions: async_sessionmaker[AsyncSession],
    *,
    symbol: str,
    stop_pct: Decimal,
    tp_pct: Decimal,
    size_fraction: Decimal,
    reason: str | None,
    now: datetime,
    mono: float,
) -> EntryRequest:
    """Write a request for the core instance in the journal; never replaces a pending one.

    `mono` is the CLI's `time.monotonic()` taken with `now`.
    """
    async with sessions() as session:
        await lock_entry_state(session)
        instance = await repo.get_control(session, CORE_INSTANCE_KEY)
        if not isinstance(instance, str):
            raise EntryRequestRefused("no core has run against this journal")
        pending = await repo.get_control(session, ENTRY_REQUESTED_KEY)
        if pending is not None:
            ts = pending.get("ts") if isinstance(pending, dict) else None
            raise EntryRequestRefused(f"an entry request is pending (ts {ts})")
        request = EntryRequest(
            request_id=uuid.uuid4().hex,
            symbol=symbol,
            stop_pct=stop_pct,
            tp_pct=tp_pct,
            size_fraction=size_fraction,
            reason=reason,
            source="cli",
            ts=now,
            mono=mono,
            core_instance=instance,
        )
        await session.merge(ControlState(key=ENTRY_REQUESTED_KEY, value=request.as_json()))
        await session.commit()
        return request


async def clear_own_request(sessions: async_sessionmaker[AsyncSession], request_id: str) -> bool:
    """Clear the pending request only if it is `request_id`'s; True when cleared."""
    async with sessions() as session:
        await lock_entry_state(session)
        pending = await repo.get_control(session, ENTRY_REQUESTED_KEY)
        if not isinstance(pending, dict) or pending.get("request_id") != request_id:
            await session.rollback()
            return False
        await session.merge(ControlState(key=ENTRY_REQUESTED_KEY, value=None))
        await session.commit()
        return True


class OperatorAdmitter(Protocol):
    async def on_operator(self, request: EntryRequest) -> EntryAnswer: ...


@dataclass(frozen=True)
class _Final:
    outcome: str  # admitted | dropped | expired
    cycle_id: int | None = None
    reason: str | None = None


class OperatorEntries:
    """The core's side of the protocol: `start()` once before the first poll, then `step()`
    once per `ENTRY_POLL_S`, awaited inline by its own loop task (so no admission is in flight
    when a step starts)."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        runner: OperatorAdmitter,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sessions = sessions
        self._runner = runner
        self._clock = clock
        self._monotonic = monotonic
        self.instance = ""  # set by start(); "" matches no request
        self._answers: dict[str | None, _Final] = {}  # final answers whose write failed
        self._failures: dict[str | None, str] = {}  # admission exception types

    async def start(self) -> None:
        """Write a fresh core instance id, then settle a stranded `taken`. Raises on failure."""
        instance = uuid.uuid4().hex
        async with self._sessions() as session:
            await lock_entry_state(session)
            await session.merge(ControlState(key=CORE_INSTANCE_KEY, value=instance))
            await session.commit()
        self.instance = instance
        async with self._sessions() as session:
            result = await read_entry_result(session)
        if result is not None and result.get("outcome") == "taken":
            await self._finalise(result, restarted=True)

    async def step(self) -> None:
        """One poll. Never raises."""
        try:
            await self._step()
        except Exception:
            log.exception("operator.step_failed")

    async def _step(self) -> None:
        async with self._sessions() as session:
            result = await read_entry_result(session)
            raw = await repo.get_control(session, ENTRY_REQUESTED_KEY)
        if result is not None and result.get("outcome") == "taken":
            await self._settle(result)
            return
        self._answers.clear()  # nothing is taken: no remembered answer is still needed
        self._failures.clear()
        if raw is None:
            return
        async with self._sessions() as session:
            await lock_entry_state(session)
            raw = await repo.get_control(session, ENTRY_REQUESTED_KEY)
            result = await read_entry_result(session)
            if raw is None or (result is not None and result.get("outcome") == "taken"):
                await session.rollback()
                return
            request = parse_entry_request(raw)
            if request is not None:
                request_id: str | None = request.request_id
                request_ts: object = request.ts.isoformat()
            else:
                fields = raw if isinstance(raw, dict) else {}
                request_id = rid if isinstance(rid := fields.get("request_id"), str) else None
                request_ts = ts if isinstance(ts := fields.get("ts"), str) else None
            taken = {"request_id": request_id, "request_ts": request_ts, "outcome": "taken"}
            await session.merge(ControlState(key=ENTRY_REQUESTED_KEY, value=None))
            await session.merge(ControlState(key=ENTRY_RESULT_KEY, value=taken))
            await session.commit()
        log.info("operator.request_taken", request_id=request_id)
        if request is None:
            self._answers[request_id] = _Final("dropped", reason="malformed request")
        elif (reason := self._expired(request)) is not None:
            self._answers[request_id] = _Final("expired", reason=reason)
        else:
            try:
                answer = await self._runner.on_operator(request)
            except Exception as exc:
                log.exception("operator.admission_failed", request_id=request_id)
                self._failures[request_id] = type(exc).__name__
            else:
                self._answers[request_id] = (
                    _Final("admitted", cycle_id=answer.cycle_id)
                    if isinstance(answer, Admitted)
                    else _Final("dropped", reason=answer.reason)
                )
        await self._settle(taken)

    def _expired(self, request: EntryRequest) -> str | None:
        now, mono = self._clock(), self._monotonic()
        if request.stale(now, mono):
            return "request stale"
        if request.ts > now + timedelta(seconds=ENTRY_REQUEST_FUTURE_S) or (
            request.mono > mono + ENTRY_REQUEST_FUTURE_S
        ):
            return "request ahead of the core's clock"
        if not request.core_instance or request.core_instance != self.instance:
            return "not for this core"
        return None

    async def _settle(self, taken: dict[str, Any]) -> None:
        """Finalise a settled `taken`; a failed write is retried at the next step."""
        try:
            await self._finalise(taken, restarted=False)
        except Exception:
            log.exception("operator.answer_write_failed", request_id=taken.get("request_id"))

    async def _finalise(self, taken: dict[str, Any], *, restarted: bool) -> None:
        """Write the final answer for `taken` by compare-and-set under the state lock.

        A remembered final answer is written as it is. Otherwise the journal decides: a cycle
        for the request means `admitted`; only without one is it `dropped` (`core restarted`
        at startup, else `admission failed: <remembered type or unknown>`).
        """
        request_id = taken.get("request_id")
        async with self._sessions() as session:
            await lock_entry_state(session)
            current = await read_entry_result(session)
            if (
                current is None
                or current.get("outcome") != "taken"
                or current.get("request_id") != request_id
            ):
                await session.rollback()
                return
            final = self._answers.get(request_id)
            if final is None:
                cycle_id = (
                    await repo.cycle_for_request(session, request_id)
                    if isinstance(request_id, str)
                    else None
                )
                if cycle_id is not None:
                    final = _Final("admitted", cycle_id=cycle_id)
                elif restarted:
                    final = _Final("dropped", reason="core restarted")
                else:
                    failure = self._failures.get(request_id, "unknown")
                    final = _Final("dropped", reason=f"admission failed: {failure}")
            value: dict[str, Any] = {
                "request_id": request_id,
                "request_ts": current.get("request_ts"),
                "outcome": final.outcome,
            }
            if final.cycle_id is not None:
                value["cycle_id"] = final.cycle_id
            if final.reason is not None:
                value["reason"] = final.reason
            await session.merge(ControlState(key=ENTRY_RESULT_KEY, value=value))
            await session.commit()
        self._answers.pop(request_id, None)
        self._failures.pop(request_id, None)
        log.info(
            "operator.request_answered",
            request_id=request_id,
            outcome=final.outcome,
            reason=final.reason,
            cycle_id=final.cycle_id,
        )
