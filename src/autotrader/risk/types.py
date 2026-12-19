"""Risk Engine inputs and outputs (SPEC §4.5, spec 2026-10-11). Frozen; exact Decimals."""

from dataclasses import dataclass
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from autotrader.broker.base import AssetRules, BrokerOrder, Dec, FeeSchedule, Fill
from autotrader.risk.resolve import IncidentReason


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class EntryIntent(_Frozen):
    """What the Decision Maker wants. No qty and no price: the engine sizes and prices."""

    cycle_id: int
    symbol: str
    stop: Dec = Field(gt=0)
    take_profit: Dec = Field(gt=0)
    confidence: Dec = Field(ge=0, le=1)
    size_fraction: Dec = Field(gt=0, le=1)
    # Operator requests only (WP 1.6d-2 spec 5.2): `check()` refuses the entry once either
    # deadline has passed, at entry and again just before the send. `not_after` is on the
    # engine's wall clock, `not_after_mono` on its monotonic clock. A scanner intent has neither.
    not_after: AwareDatetime | None = None
    not_after_mono: float | None = None


ExitReason = Literal["stop", "take_profit", "time", "trailing", "kill", "flatten", "stale"]


class ExitRequest(_Frozen):
    """Reduce-only, full exit (G1). `external`: a sell of a broker holding with no journal
    position (flatten / kill-flatten only)."""

    symbol: str
    reason: ExitReason
    cycle_id: int | None = None
    external: bool = False


class HeldPosition(_Frozen):
    symbol: str
    qty: Dec  # held: exposure and dust use it
    # Free to sell: held minus the remainders of open sells. Exits size from it; a holding
    # whose open sells reserve it all is not dust, the exit is refused instead.
    qty_available: Dec
    # qty x the feed's last trade (newest traded 1m bar's close); None when the feed has
    # none or the symbol is stale, and always None for exits, which read the broker only.
    # Entries fail closed on a non-dust holding without one (check 8).
    market_value: Dec | None
    # End of the bar `market_value` came from, set with it (None when unpriced). Check 8
    # judges its age at the entry decision (D25, spec 2026-12-07 5.10); nothing else does.
    price_ts: AwareDatetime | None = None
    avg_entry_price: Dec  # cost basis: informational exposure estimate only, never a limit
    # below it the position is dust: unsellable; check 8 ignores it when unpriced and
    # counts it when priced
    min_qty: Dec

    @property
    def is_dust(self) -> bool:
        return self.qty < self.min_qty


@dataclass(frozen=True)
class Sellable:
    """`RiskEngine.sellable_positions()`: the non-dust broker holdings that parsed, and how
    many positions rows could not be parsed (spec 5.1). A non-zero `unparsed` is never flat:
    a skipped row may be a holding."""

    held: tuple[HeldPosition, ...]
    unparsed: int


class OpenEntry(_Frozen):
    symbol: str
    notional: Dec


class PortfolioState(_Frozen):
    equity: Dec
    cash: Dec
    # What a new buy can spend (D25); None = unavailable, check 7 then rejects.
    buying_power: Dec | None
    day_start_equity: Dec | None  # None: no trusted baseline; check_entry then rejects
    hwm: Dec
    positions: tuple[HeldPosition, ...] = ()
    open_entries: tuple[OpenEntry, ...] = ()
    unsettled_sells: frozenset[str] = frozenset()  # symbols with a sell not yet settled
    entries_last_hour: int = 0
    entries_today: int = 0
    strategy_trades_n: int = 0
    strategy_win_rate: Dec | None = None


class MarketSnapshot(_Frozen):
    """The entry symbol's prices, each with the timestamp of the object it came from
    (D25): `quote_ts` is the quote's `ts`, `last_trade_ts` the end of the newest traded 1m
    bar whose close is `last_trade`. None = missing; check 2 rejects."""

    last_trade: Dec | None
    last_trade_ts: AwareDatetime | None
    bid: Dec | None
    ask: Dec | None
    quote_ts: AwareDatetime | None
    atr: Dec | None
    stale: bool
    rules: AssetRules
    fees: FeeSchedule


Pause = Literal["until_next_day", "manual"]


class RiskDecision(_Frozen):
    approved: bool
    reasons: tuple[str, ...]
    adjusted: dict[str, str] = Field(default_factory=dict)
    qty: Dec | None = None
    order: BrokerOrder | None = None
    pause: Pause | None = None  # side effect the engine must apply on rejection


# Order statuses after which nothing more fills (broker finals plus the local
# "not_submitted"). A final row settles once its fills are all booked (spec 4.3); until
# then it blocks its symbol but reserves no notional (spec 4.7).
FINAL = frozenset({"filled", "canceled", "rejected", "not_submitted"})


class OrderUpdate(_Frozen):
    """One order's broker view for the ledger (WP 1.5b, spec section 4.2). `status` and
    `fills` are two separate broker reads, so the fills may be ahead of `filled_qty`."""

    order_row_id: int
    status: str  # a broker OrderState, or the local finals "not_submitted" / "rejected"
    filled_qty: Dec  # the broker's cumulative filled qty (0 for local finals)
    fills: tuple[Fill, ...] = ()
    min_qty: Dec | None = None  # None only for local finals: no broker call, no fills
    # The broker's fee schedule; its `coin_fee_quantum` bounds the ledger's fee-rounding
    # allowance (WP 1.6b spec 4). None only for local finals, like `min_qty`.
    fees: FeeSchedule | None = None
    # The status read's average fill price; the ledger prices the synthetic fill of a row
    # flagged `fills_override` from it (WP 1.6b spec 6.2). None when the broker gave none.
    avg_fill_price: Dec | None = None


class OrderResolution(_Frozen):
    """One order resolver decision for the ledger (spec 2026-11-10, 3.5-3.7). Each is
    applied by a conditional write: one whose condition no longer holds writes nothing."""

    order_row_id: int
    action: Literal["link", "incident", "start_clock", "clear_clock"]
    at: AwareDatetime
    # link: the id to link; a `fills_missing` incident: the row's id the decision read
    broker_order_id: str | None = None
    reason: IncidentReason | None = None  # incident only
    # clear_clock and type (b) incidents: the resolve_since the decision observed
    clock: AwareDatetime | None = None
    # start_clock and type (b) incidents: the `ReadSequence` value at the start of the read
    # the decision came from; the ledger drops the decision when a newer full read of the row
    # superseded it (WP 1.6d-2 spec 6.2). None for every other resolution.
    read_seq: int | None = None


class SyncResult(_Frozen):
    """One sync pass. `failed` lists order rows whose broker state could not be read;
    `resolutions` are the order resolver's decisions, applied before the updates."""

    updates: tuple[OrderUpdate, ...] = ()
    failed: tuple[int, ...] = ()
    resolutions: tuple[OrderResolution, ...] = ()

    @property
    def complete(self) -> bool:
        return not self.failed


class CancelResult(_Frozen):
    """One `cancel_open_entries` pass. `requested`: rows whose cancel the broker accepted;
    `failed`: rows whose cancel raised; `unresolved`: non-final buys with no broker id."""

    requested: tuple[int, ...] = ()
    failed: tuple[int, ...] = ()
    unresolved: tuple[int, ...] = ()


class SyncIncomplete(RuntimeError):
    """An unsettled order's broker state could not be read: entries fail closed (PLAN 3.2
    item 4) until it is resolved."""
