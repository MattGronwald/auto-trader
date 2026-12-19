"""Broker interface and domain types (SPEC §4.6).

Only the Risk Engine holds a `Broker` (SPEC §0.1). All money and quantities are
`Decimal`. Orders are `market` or `limit`: Alpaca crypto has no bracket/OCO orders
(decisions.md G2, confirmed 2026-10-11, docs/alpaca-notes.md), so stops are enforced
client-side by the Position Manager.
"""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime
from decimal import ROUND_CEILING, Decimal
from functools import partial
from typing import Annotated, Literal, Protocol, Self

import structlog
from pydantic import AwareDatetime, BaseModel, BeforeValidator, ConfigDict, Field, model_validator

Side = Literal["buy", "sell"]
OrderType = Literal["market", "limit"]
TimeInForce = Literal["gtc", "ioc"]
# "partially_filled": some qty filled, the rest still open (not final). A partly filled
# order can end canceled or rejected with filled_qty > 0 (PLAN 3.2 item 3).
OrderState = Literal["new", "partially_filled", "filled", "canceled", "rejected"]
Mode = Literal["paper", "live"]
FeeAsset = Literal["base", "quote"]

log = structlog.get_logger(__name__)

# The bound on a broker close: the runtime's `broker` teardown floor and both failure-path
# closes (`_check_broker`, `AlpacaBroker.connect`) (spec 2026-12-09 5.4).
BROKER_CLOSE_S = 1.0

# Close tasks `close_quietly` gave up on, kept until they finish (asyncio holds only a weak
# reference to a task); each one's result is consumed by `_reap`.
_abandoned_closes: set["asyncio.Future[None]"] = set()

# Alpaca posts a coin fee to 9 decimals (probe 2026-12); the base-fee rounding step.
COIN_FEE_QUANTUM = Decimal("1e-9")
_USD_FEE_QUANTUM = Decimal("0.01")


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


def _exact(value: object) -> object:
    """Money/qty boundary: a float has already lost precision (0.1 + 0.2), so refuse it.

    Decimal, int and numeric strings (JSON) are exact and accepted.
    """
    if isinstance(value, float | bool):
        raise ValueError(f"expected an exact Decimal, int or numeric string, got {value!r}")
    return value


Dec = Annotated[Decimal, BeforeValidator(_exact)]


class BrokerOrder(_Frozen):
    symbol: str
    side: Side
    qty: Dec = Field(gt=0)
    type: OrderType
    limit_price: Dec | None = Field(default=None, gt=0)
    time_in_force: TimeInForce = "gtc"
    client_order_id: str | None = None

    @model_validator(mode="after")
    def _limit_price_matches_type(self) -> Self:
        if (self.type == "limit") != (self.limit_price is not None):
            raise ValueError("limit_price is required for limit orders and only for them")
        return self


class OrderAck(_Frozen):
    order_id: str
    client_order_id: str | None
    symbol: str
    status: OrderState
    submitted_at: AwareDatetime


class OrderStatus(_Frozen):
    order_id: str
    status: OrderState
    filled_qty: Dec
    avg_fill_price: Dec | None
    reason: str | None = None  # set for rejections


class Fill(_Frozen):
    """One broker execution. `fill_id` is unique and stable per execution, so the ledger
    books each fill once (WP 1.5b, `fills.broker_fill_id`). `qty` is the gross qty traded
    at `price`; `fee` is denominated in `fee_asset`: a buy with
    `FeeSchedule.buy_fee_asset == "base"` pays it in the coin (net coins received =
    qty - fee), every sell and every "quote" buy pays it in USD (G10, D10,
    docs/alpaca-notes.md)."""

    fill_id: str
    order_id: str
    symbol: str
    side: Side
    qty: Dec
    price: Dec
    fee: Dec
    fee_asset: FeeAsset
    ts: AwareDatetime
    # True when the fee is our estimate (`estimate_fee`), not a posted broker figure.
    fee_estimated: bool = False


class Position(_Frozen):
    symbol: str
    qty: Dec
    # Held qty minus the remainder of open sells: what a new sell may still use.
    qty_available: Dec
    avg_entry_price: Dec


class BrokerOrderView(_Frozen):
    """A broker order as found by its client order id (the order resolver's lookup).

    Only what ownership and booking decisions need: identity, side/qty, type, limit price
    and time in force (the resolver's match check compares them), status and how much has
    filled. `created_at` is the broker's creation time."""

    order_id: str
    client_order_id: str
    symbol: str
    side: Side
    qty: Dec
    type: OrderType
    limit_price: Dec | None
    time_in_force: TimeInForce
    status: OrderState
    filled_qty: Dec
    created_at: AwareDatetime


class Account(_Frozen):
    equity: Dec  # cash + positions marked to last price
    cash: Dec
    # What a new buy can spend (D25): Alpaca's `non_marginable_buying_power`, the sim's cash
    # minus open buys. Required, no default, so no construction forgets it; None = the broker
    # did not give a usable value.
    buying_power: Dec | None = Field(ge=0)


class FeeSchedule(_Frozen):
    maker_bps: Dec = Field(ge=0, lt=10_000)
    taker_bps: Dec = Field(ge=0, lt=10_000)  # < 100 %: D16 net stop loss stays positive
    # Which asset a buy's fee is taken from (G10, D10). "base": Alpaca deducts it from the
    # coin received, so the position is smaller than the fill. "quote": charged in USD on
    # top of the fill value. SimBroker models both (WP 1.R2). Sells always pay in the quote
    # currency. Sizing and expectancy (D16) use the matching cash-flow equation.
    buy_fee_asset: FeeAsset
    # Step the broker posts a coin fee in (Alpaca: 1e-9); None when the venue has none (sim).
    coin_fee_quantum: Dec | None = Field(default=None, gt=0)


def estimate_fee(
    side: Side, qty: Decimal, price: Decimal, fees: FeeSchedule
) -> tuple[Decimal, FeeAsset]:
    """Our estimate of one fill's fee: always the taker rate, rounded up (ROUND_CEILING).

    A buy with `buy_fee_asset == "base"` pays `qty * taker_bps / 10_000` in the coin,
    rounded up to `COIN_FEE_QUANTUM`; every other case pays
    `qty * price * taker_bps / 10_000` in USD, rounded up to a cent. Rounding per fill
    bounds the per-order fee: per_order <= sum(per_fill) < per_order + n_fills * quantum
    (spec 3.2). A base fee rounds to the constant `COIN_FEE_QUANTUM`, not
    `fees.coin_fee_quantum`: only Alpaca's schedule and the synthetic sell call this, and
    Alpaca's quantum is that constant.
    """
    if side == "buy" and fees.buy_fee_asset == "base":
        fee = qty * fees.taker_bps / 10_000
        return fee.quantize(COIN_FEE_QUANTUM, rounding=ROUND_CEILING), "base"
    fee = qty * price * fees.taker_bps / 10_000
    return fee.quantize(_USD_FEE_QUANTUM, rounding=ROUND_CEILING), "quote"


class AssetRules(_Frozen):
    """Per-symbol order constraints used by sizing and entry pricing (G4, D14)."""

    min_qty: Dec = Field(gt=0)
    qty_increment: Dec = Field(gt=0)
    # Buy-side minimum, measured at qty x limit price (market: last price); exits are exempt.
    min_notional: Dec = Field(ge=0)
    price_increment: Dec = Field(gt=0)
    # Buy-side maximum per order, same measure; None = the venue states none.
    max_notional: Dec | None = Field(default=None, gt=0)


class BrokerError(Exception):
    pass


class OrderMethodsUnavailable(BrokerError):
    """The adapter refuses order writes (Alpaca with `orders_enabled` off: `broker.orders: "off"`).

    Nothing was sent, so callers record `not_submitted` (D18 decision 10)."""


class RequestNotSent(BrokerError):
    """The request failed before any byte of it was written (connect, DNS, TLS, pool
    wait); no order can exist. Submit records `not_submitted` (D22.5)."""


class UnknownOrderStatus(BrokerError):
    """The broker reported an order status outside the mapped table (spec 3.4). The order
    exists but its state is unknown. From a direct read (`get_order`) the resolver treats the
    row as type (b); from the client-id lookup of a row without a broker id (type (a), e.g.
    the submit ack carried the status) it stays type (a). Either way it can end, at the bound,
    as the incident `unknown_status`."""

    def __init__(self, status: str, request_id: str | None = None) -> None:
        super().__init__(f"unmapped alpaca order status {status!r} (request {request_id})")
        self.status = status


class OrderRejected(BrokerError):
    pass


class DustRemainder(OrderRejected):
    """A full close was refused: what is left is below the minimum order qty (dust).

    Typed so kill/flatten can report dust explicitly (PLAN 3.2 item 5, WP 1.5b) instead of
    matching message text. It is an `OrderRejected`, so existing handlers stay correct."""

    def __init__(self, symbol: str, qty: Decimal, min_qty: Decimal) -> None:
        super().__init__(f"dust below minimum: {qty} < min_qty {min_qty}")
        self.symbol = symbol
        self.qty = qty
        self.min_qty = min_qty


class OrderNotFound(BrokerError):
    pass


class MalformedResponse(BrokerError):
    """The broker answered about this order and the answer cannot be used.

    Raised only by `get_order`, `get_order_by_client_id` and `order_fills`: a 2xx answer that
    fails validation, or a 404 whose body is not a JSON object. Timeouts, 5xx, 429, 401 and
    other 4xx stay a plain `BrokerError`."""


class PartialPositions(BrokerError):
    """A positions read where some rows could not be parsed (spec 5.1): only a crypto row whose
    symbol cannot be mapped to `BASE/QUOTE` is skipped. `positions` holds the rows that did
    parse, `skipped` counts the rest. A skipped row may be any symbol, so this is never proof
    that a symbol outside `positions` is not held. Raised only by `AlpacaBroker.get_positions`;
    SimBroker never raises it."""

    def __init__(self, positions: tuple[Position, ...], skipped: int, detail: str = "") -> None:
        super().__init__(f"{skipped} positions row(s) unparsed{detail}")
        self.positions = positions
        self.skipped = skipped


class Broker(Protocol):
    async def get_account(self) -> Account: ...
    async def get_positions(self) -> list[Position]: ...
    async def submit_order(self, order: BrokerOrder) -> OrderAck: ...
    async def cancel_order(self, order_id: str) -> None: ...
    async def get_order(self, order_id: str) -> OrderStatus: ...
    async def get_order_by_client_id(self, client_order_id: str) -> BrokerOrderView | None: ...
    async def order_fills(
        self, order_id: str, *, since: datetime, filled_qty: Decimal
    ) -> list[Fill]: ...
    def can_place_orders(self) -> bool: ...
    def mode(self) -> Mode: ...
    def fee_schedule(self) -> FeeSchedule: ...
    async def asset_rules(self, symbol: str) -> AssetRules: ...
    async def aclose(self) -> None: ...


async def close_quietly(
    close: Callable[[], Awaitable[None]], *, timeout_s: float, event: str
) -> None:
    """Run `close()` for at most `timeout_s` on a failure path; never raises (except a
    cancellation of the caller), so the caller's original error propagates at once.

    `close()` runs as its own task and is waited on with `asyncio.wait`, which, unlike
    `wait_for`, does not wait for a cancelled task to finish: a close whose cancellation
    cleanup itself hangs (`AlpacaHttp.aclose` starts the write client's close from a
    `finally`) cannot hold the caller past the bound. At the bound (or when the caller is
    cancelled) the task is cancelled, not awaited, and kept in `_abandoned_closes` until it
    is done; its late result is consumed then (a late raise is logged as `event` with
    `late=True`, never re-raised). A raise or a timeout is logged as `event` (warning) with
    the error's type name."""
    try:
        task = asyncio.ensure_future(close())
    except Exception as e:
        log.warning(event, error=type(e).__name__)
        return
    try:
        done, _ = await asyncio.wait({task}, timeout=timeout_s)
    except asyncio.CancelledError:
        _abandon(task, event)
        raise
    if not done:
        _abandon(task, event)
        log.warning(event, error="TimeoutError", timeout_s=timeout_s)
    elif task.cancelled():
        log.warning(event, error="CancelledError")
    elif (error := task.exception()) is not None:
        log.warning(event, error=type(error).__name__)


def _abandon(task: "asyncio.Future[None]", event: str) -> None:
    task.cancel()
    _abandoned_closes.add(task)
    task.add_done_callback(partial(_reap, event))


def _reap(event: str, task: "asyncio.Future[None]") -> None:
    _abandoned_closes.discard(task)
    if not task.cancelled() and (error := task.exception()) is not None:
        log.warning(event, error=type(error).__name__, late=True)
