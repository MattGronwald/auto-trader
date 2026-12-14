"""Journal repair operations behind `autotrader repair` (WP 1.5d-2, spec 2026-11-10 5).

Each operation is two steps. `prepare_*` reads the order row, checks the command's
preconditions and returns a `RepairPlan` (the columns it will change, their current values
and the new ones); any failed precondition raises `RepairRefused` with the reason the CLI
prints. `commit` writes the plan's row change and one `OperatorRepair` audit event (with the
broker read that proved the repair, `broker_view`: for `link` the broker order that proved the
match, for `fills_missing` the order status) in one
`EventBus.publish_tx` unit, and only while every planned column still holds the value the
plan read (conditional `UPDATE`; `not_submitted` also re-checks that the row still has no
broker id); otherwise nothing is written and it raises `RepairRefused`.

- `link` (5.2): records the broker id of an unsettled row that has none (`pending`/`unknown`)
  or that is a type (b) incident; an `unknown_status` incident (either kind of row) only once
  the broker order is final (filled, canceled or rejected), after the broker's order found by
  the row's own journal-namespaced client id proved ownership and matched symbol, side, qty,
  type, limit price, time in force and the `created_at` bound. No override: a wrong link
  books a foreign order.
- `not_submitted` (5.3): marks an unsettled `pending`/`unknown` row without a broker id
  `not_submitted`; the next sync pass settles it with zero fill. Refused for an
  `unknown_status` or `client_id_mismatch` incident: each is positive evidence the order
  exists at the broker (a type (a) row gets one when its client-id lookup meets an unmapped
  status, or finds an order under our client id that differs from the row).
- `oversell` (5.4): flags a sell row whose latest `LedgerAnomaly` is `oversell` as
  `excess_external`; the ledger books the excess as an external holding on the next pass
  that reads the row (for a self-clearing incident row the sync loop re-reads only every 30 s,
  so at most 30 s later).
- `fills_missing` (spec 6.2): sell rows only. Flags a row with a self-clearing incident
  (`fills_missing`, or `unreadable_order` whose executions stay unreadable, WP 1.6d-1 spec 4.1)
  `fills_override` after reading the broker's order status (final, filled qty > 0, average
  price known); the ledger books the synthetic fill later, the repair writes no fill. A buy is
  refused with a runbook pointer (`BUY_FILLS_MISSING`). `link` and `not_submitted` refuse an
  `unreadable_order` row (it is linked, and its order exists).

Pure journal code (SPEC 0.1): the broker read for `link` arrives as a `Lookup` callable
(`risk.engine.read_order_by_client_id` bound to the CLI's broker), the one for `fills_missing`
as a `StatusRead` (`risk.engine.read_order_status`). A repair never touches
positions, fills, balances or the manual pause.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, cast

from sqlalchemy import ColumnElement, CursorResult, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autotrader.broker.base import BrokerOrderView, OrderStatus
from autotrader.core.bus import DomainEvent, EventBus
from autotrader.core.ledger import LedgerEvent, verify_unit
from autotrader.journal import repo
from autotrader.journal.models import Order
from autotrader.risk.resolve import SELF_CLEARING_INCIDENTS, mismatches, owns

Action = Literal["link", "not_submitted", "oversell", "fills_missing"]
Value = str | bool | None
Lookup = Callable[[str], Awaitable[BrokerOrderView | None]]
StatusRead = Callable[[str], Awaitable[OrderStatus]]
BUY_FILLS_MISSING = (
    "a buy row with missing fills is not repairable: follow docs/runbook.md, "
    "'A buy order whose fills are missing'"
)

# Type (b) incidents (a row with a broker id) that `repair link` may re-link (spec 5.2, D20.11).
LINKABLE_INCIDENTS = frozenset(
    {"not_found", "lookup_failed", "lookup_inconsistent", "client_id_mismatch", "unknown_status"}
)
_FINAL = ("filled", "canceled", "rejected")
_UNRESOLVED = ("pending", "unknown")
_DATETIME_COLUMNS = frozenset({"incident_at", "resolve_since"})


class RepairRefused(Exception):
    """A precondition failed; the message is the reason the CLI prints."""


@dataclass(frozen=True)
class RepairPlan:
    action: Action
    order_row_id: int
    before: dict[str, Value]  # column -> value read by prepare (datetimes as ISO strings)
    after: dict[str, Value]  # column -> new value; also the event's `after`
    # `link`: the broker order (JSON form) the lookup returned and the checks matched;
    # `fills_missing`: the order's status read (order_id, status, filled_qty, avg_fill_price).
    broker_view: dict[str, Any] | None = None


class OperatorRepair(LedgerEvent):
    """An operator changed an order row by hand (`autotrader repair`, spec 5.1)."""

    action: Action
    order_row_id: int
    before: dict[str, Any]
    after: dict[str, Any]
    evidence: str
    operator: str
    broker_view: dict[str, Any] | None = None  # the broker read that proved the repair


def _value(order: Order, column: str) -> Value:
    raw = getattr(order, column)
    return raw.isoformat() if isinstance(raw, datetime) else cast(Value, raw)


def _plan(
    order: Order,
    action: Action,
    after: dict[str, Value],
    broker_view: dict[str, Any] | None = None,
) -> RepairPlan:
    before = {column: _value(order, column) for column in after}
    return RepairPlan(
        action=action, order_row_id=order.id, before=before, after=after, broker_view=broker_view
    )


async def _row(sessions: async_sessionmaker[AsyncSession], row_id: int) -> Order:
    async with sessions() as session:
        order = await session.get(Order, row_id, populate_existing=True)
    if order is None:
        raise RepairRefused(f"no order row {row_id}")
    if order.settled_at is not None:
        raise RepairRefused(f"order row {row_id} is already settled")
    return order


async def prepare_link(
    sessions: async_sessionmaker[AsyncSession], row_id: int, broker_order_id: str, lookup: Lookup
) -> RepairPlan:
    order = await _row(sessions, row_id)
    unlinked = order.broker_order_id is None and order.status in _UNRESOLVED
    type_b = order.broker_order_id is not None and order.incident in LINKABLE_INCIDENTS
    if not (unlinked or type_b):
        raise RepairRefused(
            f"order row {row_id} is not linkable: it needs no broker id and status pending/"
            f"unknown, or a broker id and an incident in {sorted(LINKABLE_INCIDENTS)} "
            f"(status {order.status}, broker id {order.broker_order_id}, "
            f"incident {order.incident})"
        )
    async with sessions() as session:
        jid = await repo.journal_id(session)
    cid = order.client_order_id
    if cid is None or jid is None or not owns(cid, jid):
        raise RepairRefused("no ownership proof: use the runbook's manual procedure")
    try:
        view = await lookup(cid)
    except Exception as e:  # a failed broker read refuses; CancelledError propagates
        raise RepairRefused(f"broker lookup failed: {type(e).__name__}: {e}") from e
    if view is None:
        raise RepairRefused(f"the broker has no order with client id {cid}")
    if order.incident == "unknown_status" and view.status not in _FINAL:
        raise RepairRefused(f"broker order is not final: {view.status}")
    differences = list(
        mismatches(
            view,
            symbol=order.symbol or "",
            side=order.side,
            qty=order.qty,
            order_type=order.type,
            limit_price=order.limit_price,
            submitted_at=order.submitted_at,
            broker_order_id=None,
        )
    )
    if view.client_order_id != cid:
        differences.insert(0, f"client_order_id {view.client_order_id} != {cid}")
    if view.order_id != broker_order_id:
        differences.append(f"order_id {view.order_id} != {broker_order_id}")
    if differences:
        raise RepairRefused("broker order does not match: " + "; ".join(differences))
    return _plan(
        order,
        "link",
        {
            "broker_order_id": broker_order_id,
            "incident": None,
            "incident_at": None,
            "resolve_since": None,
        },
        broker_view=view.model_dump(mode="json"),
    )


async def prepare_not_submitted(
    sessions: async_sessionmaker[AsyncSession], row_id: int
) -> RepairPlan:
    order = await _row(sessions, row_id)
    if order.broker_order_id is not None or order.status not in _UNRESOLVED:
        raise RepairRefused(
            f"order row {row_id} needs no broker id and status pending/unknown "
            f"(status {order.status}, broker id {order.broker_order_id})"
        )
    if order.incident == "unknown_status":
        raise RepairRefused(
            f"order row {row_id} is an unknown_status incident: the order exists at the broker "
            "(a lookup met an unmapped status); find it by its client order id and use "
            "`repair link` once it is final (runbook)"
        )
    if order.incident == "client_id_mismatch":  # Fable review I2
        raise RepairRefused(
            f"order row {row_id} is a client_id_mismatch incident: the order exists at the "
            "broker (a lookup found an order under our client id that differs from the row); "
            "follow the runbook's client_id_mismatch procedure"
        )
    return _plan(
        order, "not_submitted", {"status": "not_submitted", "incident": None, "incident_at": None}
    )


async def prepare_oversell(sessions: async_sessionmaker[AsyncSession], row_id: int) -> RepairPlan:
    order = await _row(sessions, row_id)
    if order.side != "sell":
        raise RepairRefused(f"order row {row_id} is a {order.side}, not a sell")
    if order.excess_external:
        raise RepairRefused(f"order row {row_id} is already marked excess_external")
    async with sessions() as session:
        latest = (await repo.last_anomalies(session, [row_id])).get(row_id)
    if latest is None or latest.get("kind") != "oversell":
        kind = None if latest is None else latest.get("kind")
        raise RepairRefused(f"order row {row_id}: latest ledger anomaly is {kind}, not oversell")
    return _plan(order, "oversell", {"excess_external": True})


async def precheck_fills_missing(
    sessions: async_sessionmaker[AsyncSession], row_id: int
) -> tuple[Order, str]:
    """The row-level preconditions of `fills_missing`, before any broker read: the order row
    and its broker id. The CLI runs this before it connects, so a refusal never waits on (or
    fails with) the broker."""
    order = await _row(sessions, row_id)
    if order.side != "sell":
        raise RepairRefused(BUY_FILLS_MISSING)
    if order.incident not in SELF_CLEARING_INCIDENTS or order.broker_order_id is None:
        raise RepairRefused(
            f"order row {row_id} needs a broker id and a fills_missing or unreadable_order "
            "incident "
            f"(broker id {order.broker_order_id}, incident {order.incident})"
        )
    if order.fills_override:
        raise RepairRefused(f"order row {row_id} is already flagged fills_override")
    return order, order.broker_order_id


async def prepare_fills_missing(
    sessions: async_sessionmaker[AsyncSession], row_id: int, read_status: StatusRead
) -> RepairPlan:
    order, broker_order_id = await precheck_fills_missing(sessions, row_id)
    try:
        status = await read_status(broker_order_id)
    except Exception as e:  # a failed broker read refuses; CancelledError propagates
        raise RepairRefused(f"broker read failed: {type(e).__name__}: {e}") from e
    if status.status not in _FINAL:
        raise RepairRefused(f"broker order is not final: {status.status}")
    if status.filled_qty <= 0:
        raise RepairRefused("broker order has no filled quantity: nothing to book")
    if status.avg_fill_price is None:
        raise RepairRefused("broker order has no average fill price: cannot book a fill")
    return _plan(
        order,
        "fills_missing",
        {"fills_override": True},
        broker_view={
            "order_id": status.order_id,
            "status": status.status,
            "filled_qty": str(status.filled_qty),
            "avg_fill_price": str(status.avg_fill_price),
        },
    )


def _guard(column: str, value: Value) -> ColumnElement[bool]:
    attr = getattr(Order, column)
    if value is None:
        return cast(ColumnElement[bool], attr.is_(None))
    if column in _DATETIME_COLUMNS:
        return cast(ColumnElement[bool], attr == datetime.fromisoformat(cast(str, value)))
    return cast(ColumnElement[bool], attr == value)


async def commit(
    bus: EventBus, plan: RepairPlan, *, evidence: str, operator: str, now: datetime
) -> None:
    """Write `plan` and its `OperatorRepair` event in one unit, or nothing: raises
    `RepairRefused` when the row changed since `prepare_*` read it (or settled)."""
    if not evidence.strip():
        raise RepairRefused("evidence is required")
    refused: list[str] = []
    # `not_submitted` also needs the row still without a broker id: one acked or linked since
    # `prepare_not_submitted` read it was submitted. Not a planned column (no `after` value).
    extra: list[ColumnElement[bool]] = []
    if plan.action == "not_submitted":
        extra.append(Order.broker_order_id.is_(None))
    if plan.action == "fills_missing":  # the sync loop may have cleared the incident meanwhile
        extra.append(Order.incident.in_(SELF_CLEARING_INCIDENTS))

    async def build(session: AsyncSession) -> DomainEvent | None:
        # A refusal is recorded, not raised: an exception here would be logged as a failed
        # unit (`bus.unit_failed`, error level) for what is a benign outcome.
        result = cast(
            CursorResult[Any],
            await session.execute(
                update(Order)
                .where(
                    Order.id == plan.order_row_id,
                    Order.settled_at.is_(None),
                    *(_guard(column, value) for column, value in plan.before.items()),
                    *extra,
                )
                .values(**plan.after, updated_at=now)
            ),
        )
        if result.rowcount != 1:
            refused.append("row changed since it was read")
            return None
        order = await session.get(Order, plan.order_row_id, populate_existing=True)
        return OperatorRepair(
            ts=now,
            cycle_id=None if order is None else order.cycle_id,
            action=plan.action,
            order_row_id=plan.order_row_id,
            before=plan.before,
            after=plan.after,
            evidence=evidence,
            operator=operator,
            broker_view=plan.broker_view,
        )

    await bus.publish_tx(build, verify_unit)
    if refused:
        raise RepairRefused(refused[0])
