"""Journal tables (SPEC §7). Nothing is deleted; `events` is append-only.

Money and quantities use `Money` (exact Decimal), timestamps `UTCDateTime`. Bar prices
and model-estimated probabilities stay float (indicator / statistics inputs).
"""

from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import JSON, CheckConstraint, ForeignKey, MetaData, String, Text, false
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from autotrader.journal.types import Money, UTCDateTime

# Named constraints: Alembic batch mode (SQLite ALTER) cannot touch unnamed ones.
NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)
    type_annotation_map = {  # noqa: RUF012 - SQLAlchemy reads this class attribute
        datetime: UTCDateTime,
        Decimal: Money,
        dict[str, Any]: JSON,
        list[Any]: JSON,
    }


Json = dict[str, Any]
Mode = String(8)


class Strategy(Base):
    __tablename__ = "strategies"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(64))
    yaml: Mapped[str] = mapped_column(Text)
    hash: Mapped[str] = mapped_column(String(64), unique=True)
    active_from: Mapped[datetime]
    active_to: Mapped[datetime | None]


class Cycle(Base):
    __tablename__ = "cycles"

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(ForeignKey("strategies.id"))
    symbol: Mapped[str] = mapped_column(String(32))
    rule_id: Mapped[str] = mapped_column(String(64))
    signal_features: Mapped[Json]
    state: Mapped[str] = mapped_column(String(16))
    created_at: Mapped[datetime] = mapped_column(index=True)
    finished_at: Mapped[datetime | None]
    outcome: Mapped[str | None] = mapped_column(String(16))
    reject_reason: Mapped[str | None] = mapped_column(Text)


class AgentCall(Base):
    __tablename__ = "agent_calls"

    id: Mapped[int] = mapped_column(primary_key=True)
    # Nullable: the Journal Reviewer runs outside any cycle.
    cycle_id: Mapped[int | None] = mapped_column(ForeignKey("cycles.id"), index=True)
    agent: Mapped[str] = mapped_column(String(32))
    model: Mapped[str] = mapped_column(String(64))
    prompt_version: Mapped[str] = mapped_column(String(16))
    prompt_hash: Mapped[str] = mapped_column(String(64))
    input: Mapped[Json]
    # Nullable: a malformed/failed response is still recorded (and still costs money).
    output: Mapped[Json | None]
    tokens_in: Mapped[int]
    tokens_out: Mapped[int]
    cost_usd: Mapped[Decimal]
    latency_ms: Mapped[int]
    ts: Mapped[datetime]


class OrderIntent(Base):
    __tablename__ = "order_intents"

    id: Mapped[int] = mapped_column(primary_key=True)
    cycle_id: Mapped[int] = mapped_column(ForeignKey("cycles.id"))
    json: Mapped[Json]
    confidence: Mapped[float]
    thesis: Mapped[str] = mapped_column(Text)
    strongest_counter: Mapped[str] = mapped_column(Text)
    learnings_applied: Mapped[list[Any]]


class RiskDecision(Base):
    __tablename__ = "risk_decisions"
    __table_args__ = (CheckConstraint("kind IN ('entry', 'exit')", name="kind"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    # Nullable: reduce-only exits (G1) for kill/flatten are not tied to a cycle.
    cycle_id: Mapped[int | None] = mapped_column(ForeignKey("cycles.id"))
    kind: Mapped[str] = mapped_column(String(8))  # check() = entry, exit() = exit (G1)
    approved: Mapped[bool]
    reasons: Mapped[list[Any]]
    adjusted: Mapped[Json]
    computed_size: Mapped[Decimal | None]
    ts: Mapped[datetime]


class Order(Base):
    __tablename__ = "orders"
    __table_args__ = (CheckConstraint("mode IN ('paper', 'live')", name="mode"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    cycle_id: Mapped[int | None] = mapped_column(ForeignKey("cycles.id"))
    broker_order_id: Mapped[str | None] = mapped_column(String(64), unique=True)
    client_order_id: Mapped[str | None] = mapped_column(String(64), unique=True)  # D14
    # SPEC §7 has no symbol on orders, but exits from a kill/flatten have no cycle to
    # take it from, and open entry orders must block their symbol (check 5).
    symbol: Mapped[str | None] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(Mode)
    type: Mapped[str] = mapped_column(String(16))
    side: Mapped[str] = mapped_column(String(8))
    qty: Mapped[Decimal]
    limit_price: Mapped[Decimal | None]
    stop_price: Mapped[Decimal | None]
    tp_price: Mapped[Decimal | None]
    status: Mapped[str] = mapped_column(String(16))
    submitted_at: Mapped[datetime]
    updated_at: Mapped[datetime]
    # WP 1.5b (spec 2026-10-15): the applied fill qty (never the broker's figure), the
    # settlement time (NULL = effects unapplied = still reserving), the trade it belongs to
    # (kill/flatten exits have no cycle) and, for exits, why.
    filled_qty: Mapped[Decimal] = mapped_column(default=Decimal(0), server_default="0")
    settled_at: Mapped[datetime | None]
    position_id: Mapped[int | None] = mapped_column(ForeignKey("positions.id"))
    exit_reason: Mapped[str | None] = mapped_column(String(16))
    # WP 1.5c: a sell of a broker holding with no journal position (decision 13).
    external: Mapped[bool] = mapped_column(default=False, server_default=false())
    # WP 1.5d-2: order resolver. `incident` is the reason an unresolved order needs an
    # operator (NULL = none), `incident_at` when it was raised, `resolve_since` the start of
    # the type (b) resolution clock (the first `OrderNotFound` or, since WP 1.6a, unmapped-
    # status read). `excess_external`: the sell exceeds the journal position (the excess is a
    # broker holding without a journal position).
    incident: Mapped[str | None] = mapped_column(String(24))
    incident_at: Mapped[datetime | None]
    resolve_since: Mapped[datetime | None]
    excess_external: Mapped[bool] = mapped_column(default=False, server_default=false())
    # WP 1.6b (spec 2026-12-04-alpaca-fills-ledger-design.md 6.2): an operator
    # (`repair fills-missing`) authorised booking the sell's missing fills from its order
    # status; the ledger books one synthetic fill for the shortfall.
    fills_override: Mapped[bool] = mapped_column(default=False, server_default=false())


class Fill(Base):
    """One broker execution, booked once (`broker_fill_id`, WP 1.5b). `fee` stays in the
    asset that paid it (`fee_asset`); qty/price/fee are written by value."""

    __tablename__ = "fills"
    __table_args__ = (
        CheckConstraint("side IN ('buy', 'sell')", name="side"),
        CheckConstraint("fee_asset IN ('base', 'quote')", name="fee_asset"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    order_id: Mapped[int] = mapped_column(ForeignKey("orders.id"))
    broker_fill_id: Mapped[str] = mapped_column(String(64), unique=True)
    side: Mapped[str] = mapped_column(String(8))
    fee_asset: Mapped[str] = mapped_column(String(8))
    qty: Mapped[Decimal]
    price: Mapped[Decimal]
    fee: Mapped[Decimal]
    ts: Mapped[datetime]
    # WP 1.5d-2: the part of a sell fill that came from a broker holding without a journal
    # position (excess_external orders); 0 for every other fill.
    external_qty: Mapped[Decimal] = mapped_column(default=Decimal(0), server_default="0")
    # WP 1.6b: the fee was estimated (rounded-up fee rule), not reported by the broker.
    fee_estimated: Mapped[bool] = mapped_column(default=False, server_default=false())


class Position(Base):
    __tablename__ = "positions"

    id: Mapped[int] = mapped_column(primary_key=True)
    cycle_id: Mapped[int | None] = mapped_column(ForeignKey("cycles.id"))
    symbol: Mapped[str] = mapped_column(String(32))
    side: Mapped[str] = mapped_column(String(8))
    qty: Mapped[Decimal]
    entry_price: Mapped[Decimal]
    stop: Mapped[Decimal | None]
    tp: Mapped[Decimal | None]
    time_limit_at: Mapped[datetime | None]
    opened_at: Mapped[datetime]
    closed_at: Mapped[datetime | None] = mapped_column(index=True)
    exit_reason: Mapped[str | None] = mapped_column(String(32))
    realized_pnl: Mapped[Decimal | None]
    fees: Mapped[Decimal | None]
    mae: Mapped[Decimal | None]
    mfe: Mapped[Decimal | None]
    r_multiple: Mapped[Decimal | None]
    llm_cost_usd: Mapped[Decimal | None]
    benchmark_return: Mapped[Decimal | None]
    # WP 1.5b: `qty` is the open (remaining) qty. The R denominator at entry (never changed
    # by trailing), the remainder written off at close, and carried dust of earlier trades
    # that this trade's sells consumed (D17).
    initial_risk: Mapped[Decimal | None]
    dust_qty: Mapped[Decimal | None]
    dust_consumed: Mapped[Decimal] = mapped_column(default=Decimal(0), server_default="0")
    # WP 1.5c: durable exit state. The ATR at entry (trailing distance), the trailing high
    # and stop, and the latched exit trigger with the time it fired.
    atr_at_entry: Mapped[Decimal | None]
    trail_high: Mapped[Decimal | None]
    trail_stop: Mapped[Decimal | None]
    exit_trigger: Mapped[str | None] = mapped_column(String(16))
    exit_triggered_at: Mapped[datetime | None]
    # WP 1.6b: the sell excess this position's own coin-fee rounding allowance absorbed.
    fee_rounding_qty: Mapped[Decimal] = mapped_column(default=Decimal(0), server_default="0")


class SymbolDust(Base):
    """Dust the broker still holds per symbol after write-off closes (WP 1.5b, D17). A close
    adds its remainder; a later sell beyond its open qty consumes it."""

    __tablename__ = "symbol_dust"

    symbol: Mapped[str] = mapped_column(String(32), primary_key=True)
    qty: Mapped[Decimal]
    updated_at: Mapped[datetime]
    # WP 1.6b: rounding allowance carried with the dust (see Position.fee_rounding_qty).
    rounding_allowance: Mapped[Decimal] = mapped_column(default=Decimal(0), server_default="0")


class BarRow(Base):
    """Persisted 1m bars; other timeframes are derived (G5)."""

    __tablename__ = "bars"

    symbol: Mapped[str] = mapped_column(String(32), primary_key=True)
    timeframe: Mapped[str] = mapped_column(String(8), primary_key=True)
    ts: Mapped[datetime] = mapped_column(primary_key=True)
    o: Mapped[float]
    h: Mapped[float]
    l: Mapped[float]  # noqa: E741 - SPEC column name
    c: Mapped[float]
    v: Mapped[float]


class EquitySnapshot(Base):
    __tablename__ = "equity_snapshots"

    ts: Mapped[datetime] = mapped_column(primary_key=True)
    equity: Mapped[Decimal]
    cash: Mapped[Decimal]
    exposure: Mapped[Decimal | None]  # NULL: unknown (account observed, positions not read)
    hwm: Mapped[Decimal]
    daily_pnl: Mapped[Decimal]
    benchmark_equity: Mapped[Decimal | None]


class Event(Base):
    """Append-only. The repo layer exposes no update or delete."""

    __tablename__ = "events"

    id: Mapped[int] = mapped_column(primary_key=True)
    ts: Mapped[datetime] = mapped_column(index=True)
    type: Mapped[str] = mapped_column(String(64), index=True)
    cycle_id: Mapped[int | None] = mapped_column(ForeignKey("cycles.id"))
    payload: Mapped[Json]


class Review(Base):
    __tablename__ = "reviews"

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(ForeignKey("strategies.id"))
    period_start: Mapped[datetime]
    period_end: Mapped[datetime]
    report: Mapped[Json]
    cost_usd: Mapped[Decimal]
    ts: Mapped[datetime]


class Hypothesis(Base):
    __tablename__ = "hypotheses"
    __table_args__ = (
        CheckConstraint("status IN ('proposed', 'active', 'retired', 'rejected')", name="status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    strategy_id: Mapped[int] = mapped_column(ForeignKey("strategies.id"))
    text: Mapped[str] = mapped_column(Text)
    kind: Mapped[str] = mapped_column(String(16))
    status: Mapped[str] = mapped_column(String(16))
    created_by_review_id: Mapped[int | None] = mapped_column(ForeignKey("reviews.id"))
    evidence: Mapped[Json]
    trades_n: Mapped[int]
    win_rate: Mapped[float | None]
    avg_r: Mapped[float | None]
    p_value: Mapped[float | None]
    promoted_at: Mapped[datetime | None]
    retired_at: Mapped[datetime | None]


class ControlState(Base):
    """Keys: paused, paused_until, kill, mode, cash_check, flatten_requested, flatten_result,
    entry_requested, entry_result, core_instance (core/operator.py),
    journal_id (8 hex chars, written once by migration 0007, part of every client order id)."""

    __tablename__ = "control_state"

    key: Mapped[str] = mapped_column(String(32), primary_key=True)
    value: Mapped[Any] = mapped_column(JSON)
