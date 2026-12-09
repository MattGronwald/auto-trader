"""Pure Risk Engine checks (SPEC §4.5, spec 2026-10-11 §4-5). No I/O; the caller passes
the clock reading (`now`).

`check_entry` evaluates the checks in order and stops at the first failure; that
reason is what gets persisted. Order: 1 control and mode, the caller's fault reasons
(first one wins), 2 market, 3 daily loss (a missing baseline rejects), 4 drawdown,
5a unsettled sell on the symbol, 5 positions, 6 stop, 7-11 sizing and limits. The
fault, baseline and unsettled-sell rejections never set a pause.
Check 2 (D25, spec 2026-12-07 5.2): universe, stale flag, missing quote or last trade,
then the age rule (`market_age_faults`: quote, then last trade; a missing timestamp, one
more than `CLOCK_SKEW_TOLERANCE_S` ahead of `now`, or an age above the profile bound
rejects), then the book. Check 7: buying power unavailable rejects before any sizing; the
cash cap is `min(cash, buying_power)`; below the broker minimum (qty, buy notional) or
above the broker's maximum notional rejects, never shrinks. Check 8 treats a holding whose
mark fails the last-trade age rule as unpriced.
`check_exit` is reduce-only (G1): it never looks at control state,
pauses or rate limits, so a stop-out can't be blocked. It sizes from the free qty
(`qty_available`, held minus open sells), so it never asks to sell what a pending sell
already reserves; a holding reserved in full is refused, not treated as dust. Entry
client ids carry the journal id (`at-{jid}-c{cycle}-e`, `resolve.entry_client_id`).
"""

from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from autotrader.broker.base import BrokerOrder, FeeSchedule
from autotrader.core.config import RiskLimits, StrategyProfile
from autotrader.core.kill import ControlStatus
from autotrader.risk.resolve import entry_client_id
from autotrader.risk.types import (
    EntryIntent,
    ExitRequest,
    HeldPosition,
    MarketSnapshot,
    Pause,
    PortfolioState,
    RiskDecision,
)

_BPS = Decimal(10_000)
_PCT = Decimal(100)
WIN_RATE_MARGIN = Decimal("0.10")  # SPEC §4.5 #11: confidence capped at win rate + 10 pp
# A feed timestamp up to this far ahead of the engine clock counts as age 0 (D25); further
# ahead rejects. A module constant, not config (spec 2026-12-07 5.2).
CLOCK_SKEW_TOLERANCE_S = 2.0


def _tenths_up(delta: timedelta) -> Decimal:
    """`delta` in seconds, rounded up to 0.1 s. From integer microseconds, so an exact
    tenth (61.0 s, 60.3 s) stays exact; both age bounds are strict, so a reason shown
    with this figure never reads as if it rejected at the bound (60.01 s -> 60.1)."""
    micros = Decimal(delta // timedelta(microseconds=1)).scaleb(-6)
    return micros.quantize(Decimal("0.1"), rounding=ROUND_CEILING)


def _age_fault(name: str, ts: datetime | None, now: datetime, bound_s: float) -> str | None:
    if ts is None:
        return f"{name} timestamp missing"
    age = (now - ts).total_seconds()
    if -age > CLOCK_SKEW_TOLERANCE_S:
        return f"{name} timestamp {_tenths_up(ts - now)} s ahead of clock"
    if age > bound_s:  # at the bound passes
        return f"{name} {_tenths_up(now - ts)} s old > {bound_s:g} s"
    return None


def last_trade_age_fault(ts: datetime | None, now: datetime, limits: RiskLimits) -> str | None:
    """The last-trade age rule alone (check 2, and held marks in check 8)."""
    return _age_fault("last trade", ts, now, limits.max_last_trade_age_s)


def market_age_faults(market: MarketSnapshot, now: datetime, limits: RiskLimits) -> tuple[str, ...]:
    """Every age fault of the snapshot's prices: the quote's, then the last trade's."""
    faults = (
        _age_fault("quote", market.quote_ts, now, limits.max_quote_age_s),
        last_trade_age_fault(market.last_trade_ts, now, limits),
    )
    return tuple(f for f in faults if f is not None)


def _reject(reason: str, pause: Pause | None = None) -> RiskDecision:
    return RiskDecision(approved=False, reasons=(reason,), pause=pause)


def _step(value: Decimal, step: Decimal, rounding: str) -> Decimal:
    return (value / step).to_integral_value(rounding=rounding) * step


def entry_limit(ask: Decimal, slippage_bps: Decimal, price_increment: Decimal) -> Decimal:
    """Marketable IOC limit (D14): ask plus the allowance, rounded up to the price step."""
    return _step(ask * (1 + slippage_bps / _BPS), price_increment, ROUND_CEILING)


def net_pnl_per_unit(
    entry: Decimal, exit_price: Decimal, fees: FeeSchedule, exit_slippage_bps: Decimal
) -> Decimal:
    """Estimated net cash result per unit bought at `entry` (D16): the exit fills at
    `exit_price` less the adverse slippage allowance, both legs pay the taker fee (IOC
    entry, market exit). A buy fee in the coin (`base`, Alpaca) leaves fewer units to
    sell; one in USD (`quote`) is paid on top. Never both deductions at once."""
    fee = fees.taker_bps / _BPS
    proceeds_per_unit = exit_price * (1 - exit_slippage_bps / _BPS) * (1 - fee)
    if fees.buy_fee_asset == "base":
        return (1 - fee) * proceeds_per_unit - entry
    return proceeds_per_unit - entry * (1 + fee)


def check_entry(
    intent: EntryIntent,
    portfolio: PortfolioState,
    market: MarketSnapshot,
    *,
    profile: StrategyProfile,
    control: ControlStatus,
    mode_matches: bool,
    journal_id: str,
    now: datetime,
    faults: tuple[str, ...] = (),
) -> RiskDecision:
    limits = profile.risk
    # 1. control and mode
    if not control.entries_allowed:
        return _reject("control: " + "; ".join(control.reasons))
    if not mode_matches:
        return _reject("mode mismatch between config and broker")
    # Caller-detected faults (e.g. overdue snapshot): reject on the first, no pause.
    if faults:
        return _reject(faults[0])
    # 2. market
    if intent.symbol not in profile.universe:
        return _reject(f"{intent.symbol} not in universe")
    if market.stale:
        return _reject("symbol stale")
    bid, ask, last_trade = market.bid, market.ask, market.last_trade
    if bid is None or ask is None or last_trade is None:
        return _reject("no quote or last trade")
    if age := market_age_faults(market, now, limits):  # before the book (spec 5.2)
        return _reject(age[0])
    # Second line behind the feed's own filter: never size off a crossed or empty book.
    # A locked book (bid == ask) is a valid price.
    if bid <= 0 or ask <= 0 or last_trade <= 0 or bid > ask:
        return _reject(f"invalid quote: bid {bid}, ask {ask}, last trade {last_trade}")
    # Derived here from the same bid/ask, so the spread can't disagree with the prices.
    spread_bps = (ask - bid) / ((ask + bid) / 2) * _BPS
    if spread_bps > profile.scanner.max_spread_bps:
        return _reject(f"spread {spread_bps:.2f} bps > {profile.scanner.max_spread_bps}")
    # 3. daily loss
    baseline = portfolio.day_start_equity
    if baseline is None:
        return _reject("daily-loss baseline unavailable")
    loss = baseline - portfolio.equity
    if loss >= limits.max_daily_loss_pct / _PCT * baseline:
        return _reject(f"daily loss {loss} >= {limits.max_daily_loss_pct} %", "until_next_day")
    # 4. drawdown
    drawdown = portfolio.hwm - portfolio.equity
    if drawdown >= limits.max_drawdown_pct / _PCT * portfolio.hwm:
        return _reject(f"drawdown {drawdown} >= {limits.max_drawdown_pct} %", "manual")
    # 5a. a sell on this symbol has not settled: its cash is not spendable yet. Only the
    # symbol itself is blocked; these symbols do not count toward max_positions.
    if intent.symbol in portfolio.unsettled_sells:
        return _reject(f"unsettled sell on {intent.symbol}")
    # 5. positions (dust ignored)
    held = {p.symbol for p in portfolio.positions if not p.is_dust}
    busy = held | {o.symbol for o in portfolio.open_entries}
    if intent.symbol in busy:
        return _reject(f"{intent.symbol} already has a position or open entry order")
    if len(busy) >= limits.max_positions:
        return _reject(f"{len(busy)} positions/open entries >= max_positions")
    # 6. stop
    entry = entry_limit(ask, limits.entry_slippage_bps, market.rules.price_increment)
    if market.atr is None:
        return _reject("ATR unavailable")
    if intent.stop >= entry:
        return _reject(f"stop {intent.stop} not below entry {entry}")
    distance = entry - intent.stop
    if not limits.min_stop_atr * market.atr <= distance <= limits.max_stop_atr * market.atr:
        return _reject(
            f"stop distance {distance} outside {limits.min_stop_atr}-"
            f"{limits.max_stop_atr} x ATR {market.atr}"
        )
    return _size_and_finish(
        intent, portfolio, market, profile, entry, distance, last_trade, journal_id, now
    )


def _size_and_finish(
    intent: EntryIntent,
    portfolio: PortfolioState,
    market: MarketSnapshot,
    profile: StrategyProfile,
    entry: Decimal,
    distance: Decimal,
    last_trade: Decimal,
    journal_id: str,
    now: datetime,
) -> RiskDecision:
    limits, rules = profile.risk, market.rules
    taker = market.fees.taker_bps / _BPS
    # 7. size (G4 + cash cap, D14). D16: the risk budget bounds the estimated *net* loss
    # at the stop (fees on both legs + exit slippage), not just the price distance.
    # Positive: stop < entry (check 6), 0 <= fee < 100 % (FeeSchedule), 0 <= slip < 100 %.
    # D25: buying power bounds the cash cap; unknown, it rejects before any cap is computed.
    if portfolio.buying_power is None:
        return _reject("buying power unavailable")
    unit_loss = -net_pnl_per_unit(entry, intent.stop, market.fees, limits.exit_slippage_bps)
    caps = {
        "risk": limits.risk_per_trade_pct / _PCT * portfolio.equity / unit_loss,
        "position": limits.max_position_pct / _PCT * portfolio.equity / entry,
        "cash": min(portfolio.cash, portfolio.buying_power) / (entry * (1 + taker)),
    }
    bound_by = min(caps, key=caps.__getitem__)
    qty = _step(intent.size_fraction * caps[bound_by], rules.qty_increment, ROUND_FLOOR)
    # Both notional bounds are buy-side, at qty x limit price (Alpaca's rule, D25).
    if qty < rules.min_qty or qty * entry < rules.min_notional:
        return _reject(f"size {qty} below broker minimum")
    if rules.max_notional is not None and qty * entry > rules.max_notional:  # reject, no shrink
        return _reject(f"notional {qty * entry:.2f} above broker maximum {rules.max_notional}")
    # A coin buy fee shrinks the held qty; below min_qty a FULLY filled position would be
    # dust (not exitable, frees its slot). Fee rounded up to the qty step: never
    # under-estimated. A small partial IOC fill can still leave dust (the ledger writes it off at
    # close, WP 1.5b).
    if market.fees.buy_fee_asset == "base":
        net = qty - _step(qty * taker, rules.qty_increment, ROUND_CEILING)
        if net < rules.min_qty:
            return _reject(f"net qty {net} after coin fee below broker minimum {rules.min_qty}")
    notional = qty * entry
    # 8. exposure (reject, never shrink). An unpriced non-dust holding (no or stale feed
    # price, or a mark failing the last-trade age rule at `now`, spec 2026-12-07 5.10) makes
    # the sum unknowable; cost basis would undercount, so reject. Dust is ignored when
    # unpriced (an aged mark included) and counted when priced.
    marks = Decimal(0)
    for pos in portfolio.positions:
        aged = None if pos.market_value is None else last_trade_age_fault(pos.price_ts, now, limits)
        if pos.market_value is not None and aged is None:
            marks += pos.market_value
        elif not pos.is_dust:
            reason = f"held position {pos.symbol} has no current price"
            return _reject(reason if aged is None else f"{reason} ({aged})")
    exposure = marks + sum((o.notional for o in portfolio.open_entries), Decimal(0)) + notional
    if exposure > limits.max_gross_exposure_pct / _PCT * portfolio.equity:
        return _reject(f"exposure {exposure} > {limits.max_gross_exposure_pct} % of equity")
    # 9. order rate (entries only; exits never count)
    if portfolio.entries_last_hour >= limits.max_orders_per_hour:
        return _reject(f"{portfolio.entries_last_hour} entry orders per hour >= limit")
    if portfolio.entries_today >= limits.max_orders_per_day:
        return _reject(f"{portfolio.entries_today} entry orders per day >= limit")
    # 10. price sanity
    if abs(entry - last_trade) > limits.max_price_deviation_pct / _PCT * last_trade:
        return _reject(
            f"entry {entry} deviates > {limits.max_price_deviation_pct} % from {last_trade}"
        )
    if intent.take_profit <= entry:
        return _reject(f"take profit {intent.take_profit} not above entry {entry}")
    # 11. fee-adjusted expectancy (G3, D4)
    # `strategy_win_rate is None` falls back to the prior even when the trade count is high
    # (cannot happen via the engine, which derives the rate from the count).
    rate = portfolio.strategy_win_rate
    if rate is None or portfolio.strategy_trades_n < profile.learning.min_trades_for_evidence:
        rate = limits.default_win_rate_prior
    p = min(intent.confidence, rate + WIN_RATE_MARGIN)
    # Same cash-flow model as the size (D16); the TP exit also gets the adverse slippage.
    unit_gain = net_pnl_per_unit(entry, intent.take_profit, market.fees, limits.exit_slippage_bps)
    ev = qty * (p * unit_gain - (1 - p) * unit_loss)
    if ev <= 0:
        return _reject(f"expectancy {ev} <= 0 after fees (p = {p})")
    order = BrokerOrder(
        symbol=intent.symbol,
        side="buy",
        qty=qty,
        type="limit",
        limit_price=entry,
        time_in_force="ioc",
        client_order_id=entry_client_id(journal_id, intent.cycle_id),
    )
    return RiskDecision(
        approved=True,
        reasons=(f"sized by {bound_by} cap",),
        adjusted={
            "entry": str(entry),
            "bound_by": bound_by,
            "expected_value": str(ev),
            # R stays the price distance; the D16 estimate is reported next to it.
            "initial_risk": str(qty * distance),
            "atr": str(market.atr),
            "est_net_stop_loss": str(qty * unit_loss),
        },
        qty=qty,
        order=order,
    )


def check_exit(
    request: ExitRequest, positions: Sequence[HeldPosition], *, mode_matches: bool
) -> RiskDecision:
    if not mode_matches:
        return _reject("mode mismatch between config and broker")
    position = next((p for p in positions if p.symbol == request.symbol), None)
    if position is None:
        return _reject(f"no position to exit in {request.symbol}")
    if position.is_dust:
        return _reject(f"dust only in {request.symbol}")
    # Sell only what is free: open sells already reserve the rest (the broker refuses more).
    if position.qty_available < position.min_qty:
        return _reject(f"reserved by pending sells in {request.symbol}")
    return RiskDecision(
        approved=True, reasons=(f"exit: {request.reason}",), qty=position.qty_available
    )
