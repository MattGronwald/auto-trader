"""Operator entry requests and the operator decision (spec 2026-12-19 5.2, 5.3)."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal as D
from pathlib import Path

from autotrader.agents.stub import StubBuy, StubSkip
from autotrader.core.config import RiskLimits, load_profile
from autotrader.core.operator import ENTRY_REQUEST_MAX_AGE_S, EntryRequest, operator_decide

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
