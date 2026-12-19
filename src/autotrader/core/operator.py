"""Operator entries (spec 2026-12-19-paper-enablement-design.md 5; decisions.md D29).

An `EntryRequest` is what `autotrader accept entry` writes; the Cycle Runner admits it through
the same path as a scanner candidate (`CycleRunner.on_operator`), with the request's expiry in
place of the signal-staleness rule. `operator_decide` replaces the stub's decision for it.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Final

from autotrader.agents import stub
from autotrader.agents.stub import StubBuy, StubSkip
from autotrader.core.config import RiskLimits

ENTRY_REQUEST_MAX_AGE_S: Final = 30.0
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
