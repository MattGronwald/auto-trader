"""Pure risk checks (spec §4, §5). Base case: entry 100.1 (ask 100 + 10 bps), stop 98
(d = 2.1), ATR 2, equity 1000 -> qty 2.997 bound by the 30 % position cap."""

from datetime import UTC, datetime, timedelta
from decimal import ROUND_FLOOR
from decimal import Decimal as D
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from autotrader.broker.base import AssetRules, FeeSchedule
from autotrader.core.config import StrategyProfile, load_profile
from autotrader.core.kill import ControlStatus
from autotrader.risk.checks import (
    check_entry,
    check_exit,
    entry_limit,
    last_trade_age_fault,
    market_age_faults,
)
from autotrader.risk.types import (
    EntryIntent,
    ExitRequest,
    HeldPosition,
    MarketSnapshot,
    OpenEntry,
    PortfolioState,
    RiskDecision,
)

PROFILE: StrategyProfile = load_profile(
    Path(__file__).resolve().parents[3] / "strategies" / "fast_momentum_v1.yaml"
)
BTC, ETH, SOL = "BTC/USD", "ETH/USD", "SOL/USD"
NOW = datetime(2026, 10, 9, 12, 0, tzinfo=UTC)
SEC = timedelta(seconds=1)
RULES = AssetRules(
    min_qty=D("0.0001"),
    qty_increment=D("0.0001"),
    min_notional=D("1"),
    price_increment=D("0.01"),
)
FEES = FeeSchedule(maker_bps=D("15"), taker_bps=D("25"), buy_fee_asset="quote")
ALLOWED = ControlStatus(killed=False, reasons=())

INTENT = EntryIntent(
    cycle_id=7,
    symbol=BTC,
    stop=D("98"),
    take_profit=D("106"),
    confidence=D("0.6"),
    size_fraction=D("1"),
)
PORTFOLIO = PortfolioState(
    equity=D("1000"),
    cash=D("1000"),
    buying_power=D("1000"),
    day_start_equity=D("1000"),
    hwm=D("1000"),
)
MARKET = MarketSnapshot(
    last_trade=D("100"),
    last_trade_ts=NOW,
    quote_ts=NOW,
    bid=D("99.98"),
    ask=D("100"),
    atr=D("2"),
    stale=False,
    rules=RULES,
    fees=FEES,
)


def run(
    intent: dict[str, Any] | None = None,
    portfolio: dict[str, Any] | None = None,
    market: dict[str, Any] | None = None,
    *,
    control: ControlStatus = ALLOWED,
    mode_matches: bool = True,
    risk: dict[str, Any] | None = None,
    faults: tuple[str, ...] = (),
    journal_id: str = "0123abcd",
    now: datetime = NOW,
) -> RiskDecision:
    profile = PROFILE.model_copy(update={"risk": PROFILE.risk.model_copy(update=risk or {})})
    return check_entry(
        INTENT.model_copy(update=intent or {}),
        PORTFOLIO.model_copy(update=portfolio or {}),
        MARKET.model_copy(update=market or {}),
        profile=profile,
        control=control,
        mode_matches=mode_matches,
        faults=faults,
        journal_id=journal_id,
        now=now,
    )


def held(
    symbol: str,
    qty: str = "1",
    value: str | None = "100",
    available: str | None = None,
    price_ts: datetime | None = NOW,
) -> HeldPosition:
    return HeldPosition(
        symbol=symbol,
        qty=D(qty),
        qty_available=D(qty if available is None else available),
        market_value=None if value is None else D(value),
        price_ts=price_ts,
        avg_entry_price=D("100"),
        min_qty=D("0.001"),
    )


def test_entry_limit_rounds_up_to_price_increment() -> None:
    assert entry_limit(D("100"), D("10"), D("0.01")) == D("100.10")
    assert entry_limit(D("100.003"), D("10"), D("0.01")) == D("100.11")  # 100.103003 up


def test_base_case_is_approved_as_marketable_ioc_limit() -> None:
    d = run()
    assert d.approved, d.reasons
    assert d.qty == D("2.997")
    assert d.adjusted["bound_by"] == "position"
    assert d.order is not None
    assert (d.order.type, d.order.time_in_force, d.order.limit_price) == (
        "limit",
        "ioc",
        D("100.10"),
    )
    assert (d.order.side, d.order.qty, d.order.client_order_id) == (
        "buy",
        D("2.997"),
        "at-0123abcd-c7-e",
    )


@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        # 1 control and mode
        ({"control": ControlStatus(killed=True, reasons=("kill file present",))}, "control"),
        ({"mode_matches": False}, "mode"),
        # 2 market
        ({"intent": {"symbol": "DOGE/USD"}}, "universe"),
        ({"market": {"stale": True}}, "stale"),
        ({"market": {"bid": None}}, "no quote"),
        ({"market": {"ask": None}}, "no quote"),
        ({"market": {"last_trade": None}}, "no quote"),
        ({"market": {"bid": D("100.01")}}, "invalid quote"),  # crossed
        ({"market": {"bid": D("0")}}, "invalid quote"),
        ({"market": {"bid": D("-1"), "ask": D("-0.5")}}, "invalid quote"),
        ({"market": {"last_trade": D("0")}}, "invalid quote"),
        ({"market": {"bid": D("99.92"), "ask": D("100.075")}}, "spread"),  # 15.5 bps
        # 5 positions
        ({"portfolio": {"positions": (held(BTC),)}}, "already"),
        ({"portfolio": {"open_entries": (OpenEntry(symbol=BTC, notional=D("1")),)}}, "already"),
        (
            {
                "portfolio": {
                    "positions": (held(ETH),),
                    "open_entries": (OpenEntry(symbol=SOL, notional=D("1")),),
                }
            },
            "max_positions",
        ),
        # 6 stop
        ({"market": {"atr": None}}, "ATR"),
        ({"intent": {"stop": D("100.10")}}, "below entry"),
        ({"intent": {"stop": D("98.51")}}, "stop distance"),  # d = 1.59 < 0.8 x 2
        ({"intent": {"stop": D("94.09")}}, "stop distance"),  # d = 6.01 > 3.0 x 2
    ],
)
def test_entry_rejections_checks_1_to_6(kwargs: dict[str, Any], reason: str) -> None:
    d = run(**kwargs)
    assert not d.approved
    assert reason in d.reasons[0]
    assert d.order is None and d.pause is None


@pytest.mark.parametrize(
    "kwargs",
    [
        {"market": {"bid": D("99.925"), "ask": D("100.075")}},  # exactly 15 bps: at the limit
        {"market": {"bid": D("100"), "ask": D("100")}},  # locked book: spread 0 is valid
        {"intent": {"stop": D("98.5")}},  # d = 1.6 = 0.8 x ATR
        # d = 6.0 = 3.0 x ATR; tp 120 keeps expectancy positive once Task 5 adds check 11
        {"intent": {"stop": D("94.1"), "take_profit": D("120")}},
        # dust ETH is ignored: 1 open entry (SOL) < 2
        {
            "portfolio": {
                "positions": (held(ETH, qty="0.0005"),),
                "open_entries": (OpenEntry(symbol=SOL, notional=D("1")),),
            }
        },
        {"portfolio": {"positions": (held(BTC, qty="0.0005"),)}},  # dust in the same symbol
    ],
)
def test_entry_boundaries_pass_checks_1_to_6(kwargs: dict[str, Any]) -> None:
    d = run(**kwargs)
    assert d.approved, d.reasons


def test_daily_loss_rejects_and_pauses_until_next_day() -> None:
    assert run(portfolio={"equity": D("970.01")}).approved  # loss 29.99 < 30
    d = run(portfolio={"equity": D("970")})  # loss 30 = 3 % of 1000
    assert not d.approved and "daily loss" in d.reasons[0]
    assert d.pause == "until_next_day"


def test_fault_rejects_after_control_without_pause() -> None:
    faults = ("equity snapshot overdue", "cash reconciliation failed")
    d = run(faults=faults)
    assert not d.approved and d.reasons == ("equity snapshot overdue",)
    assert d.pause is None
    killed = ControlStatus(killed=True, reasons=("kill file present",))
    assert run(faults=faults, control=killed).reasons == ("control: kill file present",)


def test_missing_baseline_rejects_without_pause() -> None:
    d = run(portfolio={"day_start_equity": None})
    assert not d.approved and d.reasons == ("daily-loss baseline unavailable",)
    assert d.pause is None


def test_unsettled_sell_rejects_its_symbol_only() -> None:
    d = run(portfolio={"unsettled_sells": frozenset({BTC})})
    assert not d.approved and d.reasons == ("unsettled sell on BTC/USD",)
    assert d.pause is None
    # 5a symbols are not "busy": one held position (limit 2 - 1) still leaves room for BTC.
    ok = {"positions": (held(SOL),), "unsettled_sells": frozenset({ETH})}
    assert run(portfolio=ok).approved


def test_drawdown_rejects_and_pauses_manually() -> None:
    ok = {"equity": D("990.01"), "day_start_equity": D("990.01"), "hwm": D("1100")}
    assert run(portfolio=ok).approved  # 109.99 < 110
    d = run(portfolio={**ok, "equity": D("990"), "day_start_equity": D("990")})
    assert not d.approved and "drawdown" in d.reasons[0]
    assert d.pause == "manual"


def test_size_below_broker_minimum_is_rejected() -> None:
    d = run(portfolio={"cash": D("0.01")})  # cash cap floors to 0
    assert not d.approved and "below broker minimum" in d.reasons[0]


BASE_FEES = FEES.model_copy(update={"buy_fee_asset": "base"})


def _min_qty(value: str) -> dict[str, Any]:
    return {"rules": RULES.model_copy(update={"min_qty": D(value)})}


def test_base_fee_entry_whose_net_qty_is_dust_is_rejected() -> None:
    # Gross 2.997 >= 2.9896, but the coin fee ceil(2.997 x 0.0025 = 0.0074925, 0.0001)
    # = 0.0075 leaves 2.9895 < 2.9896: the filled position would be unexitable dust.
    d = run(market={"fees": BASE_FEES, **_min_qty("2.9896")})
    assert not d.approved
    assert d.reasons == ("net qty 2.9895 after coin fee below broker minimum 2.9896",)


def test_base_fee_entry_whose_net_qty_equals_the_minimum_is_approved() -> None:
    d = run(market={"fees": BASE_FEES, **_min_qty("2.9895")})
    assert d.approved, d.reasons
    assert d.qty == D("2.997")


def test_quote_fee_entry_is_not_reduced_by_a_coin_fee() -> None:
    d = run(market=_min_qty("2.9896"))  # FEES is quote: the full 2.997 coins are held
    assert d.approved, d.reasons
    assert d.qty == D("2.997")


# --- exit ----------------------------------------------------------------------------


def test_exit_sizes_from_free_qty() -> None:
    d = check_exit(
        ExitRequest(symbol=BTC, reason="stop"),
        [held(BTC, qty="3", available="2.5")],
        mode_matches=True,
    )
    assert d.approved and d.qty == D("2.5")


def test_fully_reserved_exit_rejects_without_dust() -> None:
    position = held(BTC, qty="1", available="0")
    assert not position.is_dust
    d = check_exit(ExitRequest(symbol=BTC, reason="stop"), [position], mode_matches=True)
    assert not d.approved and d.qty is None
    assert d.reasons == ("reserved by pending sells in BTC/USD",)


def test_exposure_counts_the_full_qty_of_a_reserved_holding() -> None:
    # 300.01 + 2.997 x 100.1 = 600.0097 > 600 even though nothing of ETH is free to sell
    d = run(portfolio={"positions": (held(ETH, value="300.01", available="0"),)})
    assert not d.approved and "exposure" in d.reasons[0]


def test_exit_approved_for_held_position_with_broker_qty() -> None:
    d = check_exit(
        ExitRequest(symbol=BTC, reason="stop"), [held(BTC, qty="2.9895")], mode_matches=True
    )
    assert d.approved and d.qty == D("2.9895") and d.reasons == ("exit: stop",)


@pytest.mark.parametrize(
    ("positions", "mode_matches", "reason"),
    [
        ([held(BTC)], False, "mode"),
        ([], True, "no position"),
        ([held(ETH)], True, "no position"),
        ([held(BTC, qty="0.0005")], True, "dust only in BTC/USD"),
    ],
)
def test_exit_rejections(positions: list[HeldPosition], mode_matches: bool, reason: str) -> None:
    d = check_exit(ExitRequest(symbol=BTC, reason="kill"), positions, mode_matches=mode_matches)
    assert not d.approved and reason in d.reasons[0]


def test_an_approved_entry_records_the_atr_it_was_sized_with() -> None:
    d = run()
    assert d.approved and d.adjusted["atr"] == "2"


# --- checks 7-11 -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        # 7 size: 1e-5 x 2.997 rounds down to 0
        ({"intent": {"size_fraction": D("0.00001")}}, "below broker minimum"),
        # 8 exposure: 300.01 + 2.997 x 100.1 = 600.0097 > 600
        ({"portfolio": {"positions": (held(ETH, value="300.01"),)}}, "exposure"),
        # 9 rate
        ({"portfolio": {"entries_last_hour": 6}}, "per hour"),
        ({"portfolio": {"entries_today": 30}}, "per day"),
        # 10 price sanity: |100.1 - 99| = 1.1 > 0.99
        ({"market": {"last_trade": D("99")}}, "deviates"),
        ({"intent": {"take_profit": D("100.10")}}, "take profit"),
        # 11 expectancy: tp too close
        ({"intent": {"take_profit": D("101")}}, "expectancy"),
        # 11 with history: 20 trades at 20 % -> p = 0.3 -> negative
        ({"portfolio": {"strategy_trades_n": 20, "strategy_win_rate": D("0.2")}}, "expectancy"),
    ],
)
def test_entry_rejections_checks_7_to_11(kwargs: dict[str, Any], reason: str) -> None:
    d = run(**kwargs)
    assert not d.approved
    assert reason in d.reasons[0]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"portfolio": {"positions": (held(ETH, value="300"),)}},  # 599.9997 <= 600
        {"portfolio": {"entries_last_hour": 5, "entries_today": 29}},
        # 19 trades: still the 0.40 prior, p = min(0.6, 0.5) = 0.5 -> positive
        {"portfolio": {"strategy_trades_n": 19, "strategy_win_rate": D("0.2")}},
    ],
)
def test_entry_boundaries_pass_checks_7_to_11(kwargs: dict[str, Any]) -> None:
    assert run(**kwargs).approved


def test_unpriced_held_position_rejects_at_the_exposure_check() -> None:
    """Check 8 cannot be computed without a current price; cost basis would undercount."""
    d = run(portfolio={"positions": (held(ETH, value=None),)})
    assert not d.approved
    assert d.reasons == (f"held position {ETH} has no current price",)


def test_unpriced_dust_is_ignored_and_priced_dust_still_counts() -> None:
    assert run(portfolio={"positions": (held(ETH, qty="0.0005", value=None),)}).approved
    # 300.01 of priced dust + 2.997 x 100.1 > 600: dust is skipped by check 5 only
    d = run(portfolio={"positions": (held(ETH, qty="0.0005", value="300.01"),)})
    assert not d.approved and "exposure" in d.reasons[0]


@pytest.mark.parametrize(
    ("price_ts", "fault"),
    [
        (None, "last trade timestamp missing"),
        (NOW - 121 * SEC, "last trade 121.0 s old > 120 s"),
        (NOW + 3 * SEC, "last trade timestamp 3.0 s ahead of clock"),
    ],
    ids=["missing", "old", "ahead"],
)
def test_held_position_age_in_check_8(price_ts: datetime | None, fault: str) -> None:
    """Spec 5.10: a held mark failing the last-trade age rule is unpriced at check 8."""
    d = run(portfolio={"positions": (held(ETH, price_ts=price_ts),)})
    assert not d.approved
    assert d.reasons == (f"held position {ETH} has no current price ({fault})",)
    # As dust it is ignored and not counted: 300.01 counted would breach the exposure limit.
    dust = held(ETH, qty="0.0005", value="300.01", price_ts=price_ts)
    assert run(portfolio={"positions": (dust,)}).approved


def test_last_trade_age_fault_is_the_held_mark_rule() -> None:
    assert last_trade_age_fault(NOW - 120 * SEC, NOW, PROFILE.risk) is None
    assert last_trade_age_fault(NOW + 2 * SEC, NOW, PROFILE.risk) is None
    assert last_trade_age_fault(None, NOW, PROFILE.risk) == "last trade timestamp missing"


# --- D25: price age, buying power, notional bounds -------------------------------------


@pytest.mark.parametrize(
    ("market", "reason"),
    [
        ({"quote_ts": None}, "quote timestamp missing"),
        ({"quote_ts": NOW - timedelta(seconds=60.1)}, "quote 60.1 s old > 60 s"),
        ({"quote_ts": NOW - 60 * SEC}, None),  # exactly at the bound passes
        ({"quote_ts": NOW + timedelta(seconds=2.5)}, "quote timestamp 2.5 s ahead of clock"),
        ({"quote_ts": NOW + 2 * SEC}, None),  # within the skew tolerance
        ({"last_trade_ts": None}, "last trade timestamp missing"),
        ({"last_trade_ts": NOW - timedelta(seconds=120.1)}, "last trade 120.1 s old > 120 s"),
        ({"last_trade_ts": NOW - 120 * SEC}, None),
        (
            {"last_trade_ts": NOW + timedelta(seconds=2.5)},
            "last trade timestamp 2.5 s ahead of clock",
        ),
        ({"last_trade_ts": NOW + 2 * SEC}, None),
        # Just past a strict bound: the shown age is rounded up, never down onto the bound.
        ({"quote_ts": NOW - timedelta(seconds=60.01)}, "quote 60.1 s old > 60 s"),
        ({"last_trade_ts": NOW - timedelta(seconds=120.01)}, "last trade 120.1 s old > 120 s"),
        ({"quote_ts": NOW - timedelta(microseconds=60_000_001)}, "quote 60.1 s old > 60 s"),
        ({"quote_ts": NOW + timedelta(seconds=2.01)}, "quote timestamp 2.1 s ahead of clock"),
        (
            {"last_trade_ts": NOW + timedelta(microseconds=2_000_001)},
            "last trade timestamp 2.1 s ahead of clock",
        ),
        # Exact tenths render unchanged (no float artefact rounds them up a tenth).
        ({"quote_ts": NOW - timedelta(seconds=61)}, "quote 61.0 s old > 60 s"),
        ({"quote_ts": NOW - timedelta(seconds=60.3)}, "quote 60.3 s old > 60 s"),
        ({"last_trade_ts": NOW - timedelta(seconds=120.7)}, "last trade 120.7 s old > 120 s"),
        ({"quote_ts": NOW + timedelta(seconds=2.3)}, "quote timestamp 2.3 s ahead of clock"),
    ],
)
def test_age_faults(market: dict[str, Any], reason: str | None) -> None:
    d = run(market=market)
    if reason is None:
        assert d.approved, d.reasons
    else:
        assert not d.approved and d.reasons == (reason,)
        assert d.pause is None


def test_market_age_faults_lists_the_quote_first() -> None:
    market = MARKET.model_copy(update={"quote_ts": None, "last_trade_ts": NOW - 200 * SEC})
    assert market_age_faults(market, NOW, PROFILE.risk) == (
        "quote timestamp missing",
        "last trade 200.0 s old > 120 s",
    )
    assert market_age_faults(MARKET, NOW, PROFILE.risk) == ()


def test_age_is_checked_before_the_book() -> None:
    d = run(market={"quote_ts": NOW - 61 * SEC, "bid": D("100.01")})  # also crossed
    assert d.reasons == ("quote 61.0 s old > 60 s",)


def test_stale_flag_still_rejects_with_fresh_timestamps() -> None:
    assert run(market={"stale": True}).reasons == ("symbol stale",)


def test_buying_power_none_rejects_before_sizing() -> None:
    d = run(portfolio={"buying_power": None})
    assert not d.approved and d.reasons == ("buying power unavailable",)
    assert d.qty is None and d.pause is None


CASH_CAPPED = (D(200) / (D("100.1") * D("1.0025"))).quantize(D("0.0001"), rounding=ROUND_FLOOR)


def test_buying_power_below_cash_bounds_the_cash_cap() -> None:
    d = run(portfolio={"buying_power": D("200")})  # cash 1000
    assert d.approved, d.reasons
    assert d.adjusted["bound_by"] == "cash" and d.qty == CASH_CAPPED


def test_cash_below_buying_power_bounds_it() -> None:
    d = run(portfolio={"cash": D("200"), "buying_power": D("1000")})
    assert d.approved, d.reasons
    assert d.adjusted["bound_by"] == "cash" and d.qty == CASH_CAPPED


def test_min_notional_boundary() -> None:
    # Entry 100.00 (no slippage), position cap 3.0: 0.03334 x 3 -> 0.1000 x 100 = 10 exactly.
    rules = {"rules": RULES.model_copy(update={"min_notional": D("10")})}
    flat = {"entry_slippage_bps": D(0)}
    d = run(intent={"size_fraction": D("0.03334")}, market=rules, risk=flat)
    assert d.approved, d.reasons
    assert d.qty == D("0.1000") and d.qty * D("100.00") == D("10")
    d = run(intent={"size_fraction": D("0.03333")}, market=rules, risk=flat)
    assert d.reasons == ("size 0.0999 below broker minimum",)


def test_max_notional_rejects_not_shrinks() -> None:
    # Base case: 2.997 x 100.10 = 299.9997.
    at_bound = {"rules": RULES.model_copy(update={"max_notional": D("299.9997")})}
    assert run(market=at_bound).approved
    below = {"rules": RULES.model_copy(update={"max_notional": D("299")})}
    d = run(market=below)
    assert not d.approved and d.qty is None
    assert d.reasons == ("notional 300.00 above broker maximum 299",)


def test_exit_does_not_need_a_price() -> None:
    d = check_exit(
        ExitRequest(symbol=BTC, reason="stale"), [held(BTC, value=None)], mode_matches=True
    )
    assert d.approved and d.qty == D("1")


def test_open_entry_notional_counts_toward_exposure() -> None:
    d = run(portfolio={"open_entries": (OpenEntry(symbol=ETH, notional=D("300.01")),)})
    assert not d.approved and "exposure" in d.reasons[0]


WIDE = {"stop": D("94.1"), "take_profit": D("120")}  # d = 6: risk-bound, positive EV


def test_sizing_caps_choose_the_smallest() -> None:
    assert run(portfolio={"cash": D("100")}).adjusted["bound_by"] == "cash"
    d = run(intent=WIDE)
    # D16, USD buy fee: loss/unit = 100.1 x 1.0025 - 94.1 x 0.999 x 0.9975 = 6.57936475
    # -> 10 / 6.579... = 1.5199 (the old price-distance cap gave 10 / 6 = 1.6666)
    assert d.adjusted["bound_by"] == "risk" and d.qty == D("1.5199")
    assert D(d.adjusted["initial_risk"]) == D("1.5199") * 6  # price-distance R, unchanged
    assert D(d.adjusted["est_net_stop_loss"]) == D("1.5199") * D("6.57936475")


def test_coin_denominated_buy_fee_uses_its_own_cash_flow() -> None:
    # Alpaca: the buy fee comes out of the coin, so only 0.9975 x qty is sold at the stop:
    # loss/unit = 100.1 - 0.9975 x 94.1 x 0.999 x 0.9975 = 6.563541963125 -> 1.5235
    base = FEES.model_copy(update={"buy_fee_asset": "base"})
    d = run(intent=WIDE, market={"fees": base})
    assert d.adjusted["bound_by"] == "risk" and d.qty == D("1.5235")
    assert D(d.adjusted["est_net_stop_loss"]) == D("1.5235") * D("6.563541963125")


def test_without_fees_and_exit_slippage_sizing_is_the_price_distance() -> None:
    free = FeeSchedule(maker_bps=D(0), taker_bps=D(0), buy_fee_asset="quote")
    d = run(intent=WIDE, market={"fees": free}, risk={"exit_slippage_bps": D(0)})
    assert d.adjusted["bound_by"] == "risk" and d.qty == D("1.6666")
    assert d.adjusted["initial_risk"] == d.adjusted["est_net_stop_loss"]


def test_expected_value_is_reported() -> None:
    # D16 cash flows, p = 0.5, both exits with 10 bps adverse slippage and 25 bps taker:
    # gain at TP 106 x 0.999 x 0.9975 - 100.1 x 1.0025 = 5.279015
    # loss at stop 2.693005 -> per unit 0.5 x 5.279015 - 0.5 x 2.693005 = 1.29300500
    d = run()
    assert D(d.adjusted["expected_value"]) == D("2.997") * D("1.29300500")


money = st.decimals(min_value=D("10"), max_value=D("100000"), places=2)


def test_sizing_invariants() -> None:
    approved = 0

    @settings(max_examples=300, derandomize=True)
    @given(
        equity=money,
        cash_share=st.decimals(min_value=D("0"), max_value=D("1"), places=3),
        bp_share=st.decimals(min_value=D("0"), max_value=D("1"), places=3),
        max_notional=st.none() | st.decimals(min_value=D("1"), max_value=D("1000000"), places=2),
        ask=st.decimals(min_value=D("10"), max_value=D("100000"), places=2),
        stop_atr=st.decimals(min_value=D("0.8"), max_value=D("3"), places=2),
        reward=st.decimals(min_value=D("1.5"), max_value=D("10"), places=2),
        fraction=st.decimals(min_value=D("0.01"), max_value=D("1"), places=2),
        confidence=st.decimals(min_value=D("0.45"), max_value=D("1"), places=2),
        fee_asset=st.sampled_from(["base", "quote"]),
    )
    def check(
        equity: D,
        cash_share: D,
        bp_share: D,
        max_notional: D | None,
        ask: D,
        stop_atr: D,
        reward: D,
        fraction: D,
        confidence: D,
        fee_asset: str,
    ) -> None:
        entry = entry_limit(ask, PROFILE.risk.entry_slippage_bps, RULES.price_increment)
        atr = ask / 50
        stop = (entry - stop_atr * atr).quantize(D("0.0001"))
        if stop <= 0:
            return
        distance = entry - stop
        tp = entry + reward * distance
        cash, buying_power = equity * cash_share, equity * bp_share
        d = run(
            intent={
                "stop": stop,
                "take_profit": tp,
                "confidence": confidence,
                "size_fraction": fraction,
            },
            portfolio={
                "equity": equity,
                "cash": cash,
                "buying_power": buying_power,
                "day_start_equity": equity,
                "hwm": equity,
            },
            market={
                "rules": RULES.model_copy(update={"max_notional": max_notional}),
                "bid": ask - D("0.01"),
                "ask": ask,
                "last_trade": ask,
                "atr": atr,
                "fees": FEES.model_copy(update={"buy_fee_asset": fee_asset}),
            },
        )
        if not d.approved:
            return
        nonlocal approved
        approved += 1
        assert d.qty is not None and d.order is not None
        qty, taker = d.qty, FEES.taker_bps / D(10_000)
        tiny = D("1e-18") * equity  # Decimal division rounds to 28 digits
        assert qty > 0 and qty % RULES.qty_increment == 0
        budget = PROFILE.risk.risk_per_trade_pct / 100 * equity
        assert qty * distance <= budget + tiny
        # D16, restated as cash flows: buy, then sell everything held at the stop less the
        # exit slippage allowance. The estimated net loss never exceeds the budget.
        exit_price = stop * (1 - PROFILE.risk.exit_slippage_bps / D(10_000))
        if fee_asset == "base":  # fee taken from the coin received
            spent, held_qty = qty * entry, qty * (1 - taker)
        else:  # fee paid in USD on top
            spent, held_qty = qty * entry * (1 + taker), qty
        net_loss = spent - held_qty * exit_price * (1 - taker)
        assert D(0) < net_loss <= budget + tiny
        assert D(d.adjusted["est_net_stop_loss"]) == net_loss
        assert qty * entry <= PROFILE.risk.max_position_pct / 100 * equity + tiny
        assert qty * entry * (1 + taker) <= min(cash, buying_power) + tiny
        if max_notional is not None:
            assert qty * entry <= max_notional
        assert stop < entry < tp
        assert D(d.adjusted["expected_value"]) > 0

    check()
    assert approved >= 50, f"only {approved}/300 examples reached the approved path"
