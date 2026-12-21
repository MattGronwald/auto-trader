"""Risk Engine (SPEC §0.1, §4.5; spec 2026-10-11 §6). The only holder of the `Broker`.

`check()` gathers state under the entry lock, runs the pure `check_entry`, persists the
decision, applies a pause side effect on rejection, writes the order row, asks the
control gate and re-checks engine health and the sized snapshot's price age right before
submitting, then submits. `exit()` is reduce-only and ignores kill/pause; it sells the free
qty through `submit_order` like an entry does. Every order carries a journal-namespaced client
id (`risk/resolve.py`); an entry fails closed without the journal id, an exit goes out without
a client id (logged). Any failure while gathering rejects (fail closed).

Two locks: entries serialise on one, exits on another, and an exit never waits for an
entry (a stalled journal call inside `check()` cannot block a stop-out). That is safe
because an entry that runs beside an exit still sees the position being exited and
rejects or over-counts it (conservative), and a late IOC fill after a kill-flatten can
happen with or without a shared lock (fills are broker-side); the ledger books it (WP 1.5b)
and the Position Manager manages it (WP 1.5c).

`check()` first reads every unsettled order but the incident rows (the read step of the sync)
and books it through the ledger (`core/ledger.py`, WP 1.5b); an unreadable order, or a symbol
whose booking raised in the ledger, rejects every entry (`state unavailable: SyncIncomplete`).
Exits never sync.
After that sync, a symbol with any unsettled sell row (own or external) rejects its entries.

Order resolver (WP 1.5d-2, spec 2026-11-10 3): only `sync_orders()` (the ledger's sync loop)
resolves, after the same read step and under the same budget; `check()` only reads. Candidates
are (a) rows without a broker id that are not locally final (`rejected` / `not_submitted`) and
not in flight, which in practice means `pending`/`unknown` (no other status is written without a
broker id; the ledger's type (a) writes require it), and (b) rows whose `get_order` raised
`OrderNotFound` or `UnknownOrderStatus`, or whose direct read (`get_order` or `order_fills`)
raised `MalformedResponse` (clock `resolve_since`, persisted at the first miss and kept until a
successful read). A row is looked up by its own journal-namespaced client id: a match
links a type (a) row; a row without ownership proof (except the type (b) case under "Unknown
status" below) or with a mismatching hit becomes an incident at once; otherwise the row
becomes an incident once `order_resolution_timeout_s` has passed since `submitted_at` (a) or
`resolve_since` (b). A lookup the budget did not reach is
"not looked up", never a zero match. Incident rows are never read by the read step and never
resolved; they hold their symbol until an operator repairs them, except an open self-clearing
row (`SELF_CLEARING_INCIDENTS`: `fills_missing` and `unreadable_order`, below), which the sync
loop alone re-reads and which clears itself;
`risk.order_incident_open` reminds every 60 s. The resolver never marks a row `not_submitted`
(D20.2): a zero match is no proof that an order cannot exist.

Missing fills (WP 1.6b spec 6.1): after a successful read of a row whose status is final and
above the row's `filled_qty`, the read step totals what it sees from one journal snapshot: the
qty of the row's booked fills plus that of the distinct fills read whose ids are not booked
(never the row's `filled_qty`, read before the broker call: the ledger may book a fill in
between). A final `filled_qty` above that total is a shortfall: `risk.fills_pending` (at most
every 60 s per row) names it. Only the sync loop's resolver pass turns a shortfall into the
incident `fills_missing`, once `submitted_at + order_resolution_timeout_s` has passed
(anchored on the journal, so a restart neither delays nor resets it). A read that fails is
`failed`, never a shortfall; a non-final status never is. A held past-bound shortfall (its read
was stamped, it is not final in the journal, and an earlier row on its symbol that this pass
already leaves held, an open incident, a failed read, a candidate without a broker id or a held
row, holds its update back, so the ledger never writes the incident) is read at most every
`FILLS_MISSING_REREAD_S` after its last successful read, by both paths; a skipped read leaves it
without an update, so it holds its symbol and stays an open row. A shortfall with no such row
ahead of it is read every pass (a booking that raises keeps failing `check()`), so a row stops
being held on the pass after the earlier row settles or gets an update.
`check()` sees such a row only as an unsettled row: before the bound it reads it like any other,
and it never reads an open self-clearing row (plan call 14), which blocks only its own
symbol. The sync loop re-reads an
open one at most every `FILLS_MISSING_REREAD_S` (30 s, per process: after a restart the first
pass reads it), after every other row and after the resolver, with what is left of its budget;
a row the spent budget did not reach stays due, and one without a broker id goes to `failed`
with no broker call. Its failures (`OrderNotFound`, `UnknownOrderStatus` and
`MalformedResponse` included) go to `failed` only (never a type (b) candidate, never
`_status_unknown`), its update to the ledger, which books its fills and, when
they settle the row, clears the incident; an update of an open row is never a shortfall. A row
flagged by `repair fills-missing` (`fills_override`, spec 6.2) is read the same way, except that
a failing executions read (error or timeout) does not fail it: `risk.override_fills_unread`,
and the status alone goes to the ledger, which settles the row with one synthetic fill priced
from the status's `avg_fill_price`. Its failing status read still fails it.

Unknown status (spec 3.4): a status read or lookup that meets an unmapped broker status
(`UnknownOrderStatus`) means the order exists in a state we cannot book. A row whose direct read
or client-id lookup raised it is remembered in memory (`_status_unknown`), unless that pass is
superseded (below), until a direct read of
it succeeds, a lookup links it (type (a)), or it leaves resolution (neither a candidate nor a
failed read); while remembered, every inconclusive outcome at the bound (`lookup_failed`,
`not_found`, `lookup_inconsistent`, not looked up) becomes the incident `unknown_status`, which
`repair link` accepts only once the broker order is final. Only `no_ownership_proof` and
`client_id_mismatch` (both returned before this check) still win. A sync pass whose own direct
read met the unmapped status also keeps that fact per pass (`_Read.unknown`), so a concurrent
`check()` whose read decodes the status and drops the row from `_status_unknown` before
`_decide` runs cannot turn the pass's decision into `no_ownership_proof` (Codex r2 on PR #59);
when that read was full, the pass's decision is dropped anyway (superseded, below). A type (b)
row without a provable client id whose direct read this pass met an unmapped
status or was malformed, or that is in `_status_unknown`, skips the lookup and waits for the
bound (`unknown_status` / `unreadable_order`) unless this pass's read was `OrderNotFound`, which
is `no_ownership_proof` at once (WP 1.6d-1 spec 4.2); a type (a) row without one is
`no_ownership_proof` at once. A restart inside the window forgets the evidence.
A type (a) row (no broker id, e.g. the submit ack carried the unmapped status) is remembered
from its first lookup that meets the status, so a later failed lookup cannot downgrade it to
`lookup_failed` (Fable review I1, 2026-11-23). `repair not-submitted` refuses an `unknown_status`
row. A direct read whose status decodes clears the marker at once, even if its executions read
then fails, and a full read clears it again when it is stamped (superseded, below); a malformed
status read does not (no status decoded).

Unreadable order (WP 1.6d-1 spec 4.1): a `MalformedResponse` from a linked row's `get_order` or
`order_fills` (the broker answered about this order and the answer cannot be used) makes it a
type (b) candidate. The evidence belongs to the sync pass whose read raised it (`_Read.malformed`,
like `not_found`), never to shared state: a concurrent `check()` read cannot remove it (Codex
r1 on PR #59; a full read drops the decision, below), and a pass whose read was `OrderNotFound`
or `UnknownOrderStatus` has no malformed evidence. At the bound,
after `unknown_status`, a row whose direct read this pass was malformed becomes the incident
`unreadable_order` (type (b) clock guard in the ledger; the row may still be `new`).
A malformed client-id lookup is `lookup_failed`, never `unreadable_order`, and an asset rules
failure never makes a row a candidate. The incident books, is re-read and clears itself like
`fills_missing` (above): a readable re-read of a still-open order books its fills and keeps the
incident until the row settles, and a final status whose fills fall short stays
`unreadable_order` (no second reason is written). `repair fills-missing` accepts a final sell
row with it; `repair link` and `repair not-submitted` refuse it. Nothing about it is kept in
memory across passes, so a restart inside the window loses nothing (the persisted clock keeps the
bound).

Superseded decisions (WP 1.6d-2 spec 6.2): a sync pass's type (b) decision (its clock start or
incident) is dropped when another read of the row produced a full `OrderUpdate` after the pass's
own read of the row started. The order is a counter shared with the ledger (`risk/reads.py`), not
clock time: `_read` takes `ReadSequence.start()` right before each linked row's direct read
(`_Read.read_start`), and `_read_order` stamps the row (`full_read`) when it returns, so reads
from `check()`, from the sync loop and from the incident re-read all count. A full read is the
status and the fills read: the read that today also emits `clear_clock`, except that a
`fills_override` row whose executions read failed passes its status without fills, which is no
full read here (the conservative reading of spec 6.2) although it still emits `clear_clock`. A
read that decoded the status and then failed on its fills proves nothing and supersedes nothing,
the pass's own included. `_resolve` asks after `_decide`; the ledger asks again under the bus
lock, inside the incident's build and the clock start's write (`read_seq` on the resolution). A
dropped decision logs `risk.decision_superseded` (`order_row`, `decision`), only when something
was decided: the row stays in `failed` and the next pass decides it again. A superseded pass
also remembers nothing for later passes: neither an unmapped status its direct read or lookup
met (`_status_unknown`) nor its lookup outcome (`_last_outcome`). What it met after the newer
read was stamped is not stored (checked when the read raises and after the lookup); what it
stored before, also while the newer read awaited its rules or fills after decoding the status,
the stamp clears, as it clears any earlier pass's lookup outcome. So evidence the newer full
read cleared stays cleared; only `risk.order_status_unknown` still logs what the broker
answered. A read that completes
after that build started supersedes nothing: the incident or clock start stands (fail closed).
Type (a) rows are never read, so never superseded. Not covered: a concurrent read that decodes
the status and then fails on its fills clears `_status_unknown` (by design, above) without
superseding anything, so a pass whose `unknown_status` came only from that shared evidence of an
earlier pass can decide the lookup outcome or `unreadable_order` instead.

Every read failure in the read step and the re-read logs `risk.order_sync_failed`
(`_log_sync_failure`): with its traceback the first time a row fails with an exception type,
then at most once per 60 s per row without one.

Daily-loss baseline (D19, spec 2026-11-09 3): the equity of the latest snapshot observed in
the `2 x snapshot_interval_s` before the trading-day start; without one, entries are rejected
(`daily-loss baseline unavailable`) for the whole day. No fallback to an older or later
snapshot or to current equity; `repo.day_start_equity` feeds only the informational
`daily_pnl` column. Every snapshot row is stamped with the engine clock read after
`get_account()` returned (receipt time), so a read that crosses 00:00 never counts as a
pre-boundary baseline. `last_snapshot_at` follows the snapshot loop (`snapshot_equity()`)
only, never the peak snapshot `check()` writes.

Health faults (spec 2026-11-09 4, 5.2, 6): `health_faults()` is read at the start of
`_gather_entry` and reaches `check_entry(faults=...)`, which rejects with the first one right
after check 1 and sets no pause. In order: `equity snapshot overdue` (no loop snapshot yet in
this process, or one older than `2 x snapshot_interval_s`) and `cash reconciliation failed`
(`cash_fault`, initially `not yet reconciled`; cleared by `cash_reconciled()`; a sticky fault,
`CommitUncertain`, holds until restart and is never downgraded). After the pre-submit gate
re-check, `check()` reads `health_faults()` again, plus `trading day changed` when the engine
clock's trading day differs from the gather's (spec 2026-11-09 6.1), plus the price-age faults
(`market_age_faults`) of the gather's snapshot aged by the monotonic time since its build
(D25: no re-read of the feed, so a wall-clock step back or a fresher quote cannot rescue it):
any of them leaves the order row `not_submitted` (`risk.entry_not_submitted`) and nothing
is sent. Exits ignore all.

Each locked section has ONE budget of `io_timeout_s`, measured from taking its lock and
shared by its network/gate awaits only (gate.status, get_account, get_positions, each
asset_rules, get_order and order_fills, submit_order); each is wrapped in `_within`. Journal
reads and writes (every `self._sessions()` block, `_write_snapshot`) run outside any `wait_for`, so
a timeout never cancels a DB session mid-statement or mid-commit; SQLite errors on a
locked DB after `busy_timeout` (5 s) instead of hanging. A step whose budget is already
spent is not called: its timeout outcome applies, and a submit that was never attempted
is `not_submitted`, as is a request the transport proved unsent (`RequestNotSent`).
`asyncio.CancelledError` is never caught.

`cancel_open_entries()` cancels resting entry (buy) orders under the exit lock with its own
budget, `sellable_positions()` reads the non-dust broker holdings lock-free with its own (with
the count of unparsed positions rows, spec 5.1), and
`broker_holdings()` reads the total qty per symbol (dust included) lock-free with its own, for
the admission holdings check (`core/admission.py`, WP 1.5d-3).
"""

import asyncio
import math
import time
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from typing import Final, Literal, Protocol, TypeVar

import structlog
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autotrader.broker.base import (
    Account,
    Broker,
    BrokerError,
    BrokerOrder,
    BrokerOrderView,
    DustRemainder,
    Fill,
    MalformedResponse,
    Mode,
    OrderAck,
    OrderMethodsUnavailable,
    OrderNotFound,
    OrderRejected,
    OrderStatus,
    PartialPositions,
    Position,
    RequestNotSent,
    UnknownOrderStatus,
)
from autotrader.core.config import StrategyProfile
from autotrader.core.indicators import compute_features
from autotrader.core.kill import PAUSED_KEY, PAUSED_UNTIL_KEY, ControlStatus
from autotrader.core.tradingday import day_start, next_day_start
from autotrader.core.types import Bar, Quote
from autotrader.journal import repo
from autotrader.journal.models import Order
from autotrader.risk.checks import check_entry, check_exit, market_age_faults
from autotrader.risk.reads import ReadSequence
from autotrader.risk.resolve import (
    SELF_CLEARING_INCIDENTS,
    IncidentReason,
    exit_client_id,
    mismatches,
    owns,
)
from autotrader.risk.types import (
    FINAL,
    CancelResult,
    EntryIntent,
    ExitRequest,
    HeldPosition,
    MarketSnapshot,
    OpenEntry,
    OrderResolution,
    OrderUpdate,
    Pause,
    PortfolioState,
    RiskDecision,
    Sellable,
    SyncIncomplete,
    SyncResult,
)

log = structlog.get_logger(__name__)
HOUR = timedelta(hours=1)
T = TypeVar("T")

# Final rows that never reached the broker: nothing to read, the ledger settles them.
_LOCAL_FINAL = ("not_submitted", "rejected")
# How often `risk.order_incident_open` repeats while any incident row is unsettled.
_INCIDENT_REMINDER_S = 60.0
# How often `risk.fills_pending` repeats per row (the incident reminder's period).
_FILLS_PENDING_S = 60.0
# How often the sync loop re-reads an open self-clearing incident row (`fills_missing`,
# `unreadable_order`; WP 1.6b spec 6.1, WP 1.6d-1 spec 4.1) and a held past-bound shortfall.
FILLS_MISSING_REREAD_S = 30.0
# How often `risk.order_sync_failed` repeats per row for an exception type it already logged
# (WP 1.6d-1 spec 4.1); a new type is logged at once, with its traceback.
_SYNC_FAILED_LOG_S = 60.0

IO_TIMEOUT_S: Final = 10.0  # the budget of one locked section (the `io_timeout_s` default)


@dataclass
class _Read:
    """The read step of one sync pass: the ledger's `SyncResult` parts plus the resolver's
    candidates, in row order (`b` = `get_order` raised `OrderNotFound` or
    `UnknownOrderStatus`, or the direct read raised `MalformedResponse`)."""

    updates: list[OrderUpdate] = field(default_factory=list)
    failed: list[int] = field(default_factory=list)
    resolutions: list[OrderResolution] = field(default_factory=list)
    candidates: list[tuple[Order, Literal["a", "b"]]] = field(default_factory=list)
    incidents: dict[int, str] = field(default_factory=dict)  # unsettled rows already marked
    # Rows whose direct read raised `OrderNotFound` in this pass (spec 4.2): such a row without
    # a provable client id is `no_ownership_proof` at once, whatever `_status_unknown` holds.
    not_found: set[int] = field(default_factory=set)
    # Rows whose direct read (`get_order` or `order_fills`) raised `MalformedResponse` in this
    # pass (spec 4.1): at the bound `unreadable_order`. Per pass, so a concurrent `check()` read
    # cannot remove this evidence (Codex r1 on PR #59); a full one supersedes the decision.
    malformed: set[int] = field(default_factory=set)
    # Rows whose direct read raised `UnknownOrderStatus` in this pass (spec 3.4, 4.2): the
    # pass's own evidence, also when a concurrent `check()` that reads the row cleanly drops it
    # from the shared `_status_unknown` before `_decide` runs (Codex r2 on PR #59).
    unknown: set[int] = field(default_factory=set)
    # Final rows whose fills read short of the status (spec 6.1); `_resolve` decides them.
    shortfalls: list[Order] = field(default_factory=list)
    # Open self-clearing incident rows (`SELF_CLEARING_INCIDENTS`) due for a re-read: only
    # `sync_orders` reads them, last (plan call 14); `check()` ignores them.
    due_incidents: list[Order] = field(default_factory=list)
    # The `ReadSequence` value taken right before each linked row's direct read (spec 6.2 of
    # WP 1.6d-2): a type (b) decision whose row a full read stamped later is dropped.
    read_start: dict[int, int] = field(default_factory=dict)

    def result(self) -> SyncResult:
        return SyncResult(
            updates=tuple(self.updates),
            failed=tuple(self.failed),
            resolutions=tuple(self.resolutions),
        )


class Accounting(Protocol):
    """The ledger (`core/ledger.py`, WP 1.5b): books a sync pass. Journal code only."""

    async def apply_all(self, result: SyncResult) -> frozenset[str]: ...


class RiskMarketView(Protocol):
    def history(self, symbol: str, timeframe: str) -> list[Bar]: ...
    def quote(self, symbol: str) -> Quote | None: ...
    def last_trade(self, symbol: str) -> tuple[float, datetime] | None: ...
    def is_stale(self, symbol: str) -> bool: ...


class Gate(Protocol):
    async def status(self, now: datetime | None = None) -> ControlStatus: ...


@dataclass(frozen=True)
class _Gathered:
    """What `_gather_entry` read. `snap_wall` / `snap_mono`: the wall and monotonic clocks
    read right after the market snapshot was built (spec 2026-12-07 5.3); the snapshot's
    ages are measured at `snap_wall`, not at the gather's start."""

    control: ControlStatus
    portfolio: PortfolioState
    market: MarketSnapshot
    faults: tuple[str, ...]
    jid: str
    snap_wall: datetime
    snap_mono: float


@dataclass(frozen=True)
class OrderResult:
    decision: RiskDecision
    order_row_id: int | None = None
    status: str | None = None
    broker_order_id: str | None = None
    dust: bool = False
    min_qty: Decimal | None = None  # the asset's min_qty when the holding is dust
    no_position: bool = False  # the broker holds nothing in the symbol


def _dec(value: float | None) -> Decimal | None:
    return None if value is None or not math.isfinite(value) else Decimal(str(value))


async def read_order_by_client_id(
    broker: Broker, client_order_id: str, *, timeout_s: float
) -> BrokerOrderView | None:
    """The `repair link` broker read (spec 5.2): the CLI hands its broker here, so only this
    module holds a `Broker` (SPEC 0.1) and `core/repair.py` gets a lookup callable. Raises
    `TimeoutError` past `timeout_s`; broker errors propagate."""
    return await asyncio.wait_for(broker.get_order_by_client_id(client_order_id), timeout_s)


async def read_order_status(broker: Broker, order_id: str, *, timeout_s: float) -> OrderStatus:
    """The `repair fills-missing` broker read (spec 6.2), here for the same reason as
    `read_order_by_client_id`. Raises `TimeoutError` past `timeout_s`; broker errors propagate."""
    return await asyncio.wait_for(broker.get_order(order_id), timeout_s)


class RiskEngine:
    def __init__(
        self,
        broker: Broker,
        *,
        profile: StrategyProfile,
        strategy_id: int,
        mode: Mode,
        gate: Gate,
        market: RiskMarketView,
        sessions: async_sessionmaker[AsyncSession],
        ledger: Accounting,
        trading_day_tz: str = "UTC",
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        io_timeout_s: float = IO_TIMEOUT_S,
        monotonic: Callable[[], float] = time.monotonic,
        snapshot_interval_s: float = 60.0,
        order_visibility_allowance_s: float = 60.0,
        order_resolution_timeout_s: float = 80.0,
        reads: ReadSequence | None = None,
    ) -> None:
        self._broker = broker
        self._profile = profile
        self._strategy_id = strategy_id
        self._mode = mode
        self._gate = gate
        self._market = market
        self._sessions = sessions
        self._ledger = ledger
        self._tz = trading_day_tz
        self._clock = clock
        self._io_timeout = io_timeout_s
        self._monotonic = monotonic  # the budget clock (injectable for tests)
        # The snapshot loop's period; the trusted baseline window is twice it (D19).
        self._snapshot_interval_s = snapshot_interval_s
        # Monotonic time of the last equity snapshot the snapshot LOOP committed (None = none
        # yet); the peak snapshot `check()` writes never sets it (spec 2026-11-09 4). Drives
        # run core's `risk.snapshot_overdue`, separately from the snapshot loop's liveness.
        self.last_snapshot_at: float | None = None
        # Cash-reconciliation fault (spec 2026-11-09 5.2): in memory, per process. Set until
        # the cash step has reconciled once; sticky (CommitUncertain) holds until restart.
        self.cash_fault: str | None = "not yet reconciled"
        self.cash_fault_sticky = False
        self._entry_lock = asyncio.Lock()  # check(): two entries never pass check 5 together
        self._exit_lock = asyncio.Lock()  # exit(): never waits for an entry
        self._cached_journal_id: str | None = None
        # Row ids of orders `check()`/`exit()` is handling right now: added once the row is
        # inserted, dropped when the call returns. The order resolver (spec 2026-11-10) skips
        # these rows; it never links a row whose submit is still in progress.
        self._in_flight: set[int] = set()
        # Order resolver bounds (spec 2026-11-10 3.5): a miss before submit + io timeout +
        # allowance is expected (debug); an unlinked row becomes an incident at the timeout.
        self._visibility_allowance = timedelta(seconds=order_visibility_allowance_s)
        self._resolution_timeout = timedelta(seconds=order_resolution_timeout_s)
        # Last lookup outcome per candidate row, for the incident reason when a later pass
        # cannot look it up (spent budget); a superseded pass stores none and a full read of
        # the row drops it. Per process: after a restart the reason defaults.
        self._last_outcome: dict[int, IncidentReason] = {}
        # Rows whose direct read or client-id lookup raised `UnknownOrderStatus`, unless a newer
        # full read superseded that read (spec 6.2 of WP 1.6d-2): kept until a direct read
        # decodes the status (again when its full read is stamped), a lookup links the row, or
        # it leaves resolution. Per process, like _last_outcome.
        self._status_unknown: set[int] = set()
        # `risk.order_sync_failed` rate limit (spec 4.1, plan call 8): the exception types
        # already logged per row and the monotonic time of each row's last line; pruned to
        # unsettled rows.
        self._sync_failed_types: dict[int, set[type[BaseException]]] = {}
        self._sync_failed_logged_at: dict[int, float] = {}
        self._incident_logged_at: float | None = None  # monotonic time of the last reminder
        # Monotonic time of the last `risk.fills_pending` per row; pruned to unsettled rows.
        self._fills_pending_logged: dict[int, float] = {}
        # Monotonic time of the last read attempt of each open self-clearing incident row and
        # each past-bound shortfall (the 30 s cadence, spec 6.1); pruned to unsettled rows
        # that are open self-clearing incidents or carry no incident. Per process: after a
        # restart the first pass reads the row.
        self._fills_missing_read_at: dict[int, float] = {}
        # Order of type (b) read starts and full reads (WP 1.6d-2 spec 6.2), shared with the
        # ledger so it can drop a superseded decision under the bus lock.
        self._reads = reads or ReadSequence()

    @property
    def reads(self) -> ReadSequence:
        return self._reads

    async def _journal_id(self) -> str | None:
        """The journal's id (client ids embed it), read once and cached when found."""
        if self._cached_journal_id is None:
            async with self._sessions() as session:
                self._cached_journal_id = await repo.journal_id(session)
        return self._cached_journal_id

    # --- health: entry faults (spec 2026-11-09 4, 5.2, 6) ------------------------------

    def set_cash_fault(self, reason: str, *, sticky: bool = False) -> None:
        """Fail entries closed until `cash_reconciled()`. Stickiness only ever goes from
        false to true: a later plain fault replaces the reason of a non-sticky one but never
        downgrades a sticky one. Logged on transitions only (clear -> set, or becoming sticky)."""
        was_set, was_sticky = self.cash_fault is not None, self.cash_fault_sticky
        if not was_sticky:
            self.cash_fault = reason
        self.cash_fault_sticky = was_sticky or sticky
        if not was_set or (self.cash_fault_sticky and not was_sticky):
            log.warning("risk.cash_fault_set", reason=self.cash_fault, sticky=sticky)

    def cash_reconciled(self) -> None:
        """Clear the cash fault; a no-op while it is sticky."""
        if self.cash_fault_sticky or self.cash_fault is None:
            return
        self.cash_fault = None
        log.info("risk.cash_fault_cleared")

    def health_faults(self) -> tuple[str, ...]:
        """Reasons that reject every entry, read with the engine clock right now: no loop
        snapshot yet or one older than `2 x snapshot_interval_s`, then the cash fault."""
        faults: list[str] = []
        last = self.last_snapshot_at
        if last is None or self._monotonic() - last > 2 * self._snapshot_interval_s:
            faults.append("equity snapshot overdue")
        if self.cash_fault is not None:
            faults.append("cash reconciliation failed")
        return tuple(faults)

    # --- entries ---------------------------------------------------------------------

    def can_place_orders(self) -> bool:
        return self._broker.can_place_orders()

    def _request_stale(self, intent: EntryIntent) -> bool:
        """An operator request's deadline has passed on either clock (spec 5.2 item 3).
        The monotonic deadline is what makes a wall-clock step back harmless: stepping the
        wall clock back cannot extend a request. Synchronous reads only."""
        return (intent.not_after is not None and self._clock() > intent.not_after) or (
            intent.not_after_mono is not None and self._monotonic() > intent.not_after_mono
        )

    async def check(self, intent: EntryIntent) -> OrderResult:
        async with self._entry_lock:
            if self._request_stale(intent):
                decision = RiskDecision(approved=False, reasons=("request stale",))
                await self._persist(intent.cycle_id, "entry", decision, self._clock())
                log.info("risk.entry_rejected", symbol=intent.symbol, reason="request stale")
                return OrderResult(decision)
            deadline = self._monotonic() + self._io_timeout
            now = self._clock()
            try:
                gathered = await self._gather_entry(intent.symbol, now, deadline)
            except Exception as e:  # fail closed: unknown state must not allow an entry
                log.exception("risk.state_unavailable", symbol=intent.symbol)
                decision = RiskDecision(
                    approved=False, reasons=(f"state unavailable: {type(e).__name__}",)
                )
                await self._persist(intent.cycle_id, "entry", decision, now)
                return OrderResult(decision)
            decision = check_entry(
                intent,
                gathered.portfolio,
                gathered.market,
                profile=self._profile,
                control=gathered.control,
                mode_matches=self._mode == self._broker.mode(),
                faults=gathered.faults,
                journal_id=gathered.jid,
                now=gathered.snap_wall,  # the decision row keeps the gather's `now`
            )
            await self._persist(intent.cycle_id, "entry", decision, now)
            if not decision.approved or decision.order is None:
                await self._apply_pause(decision.pause, now)
                log.info("risk.entry_rejected", symbol=intent.symbol, reason=decision.reasons[0])
                return OrderResult(decision)
            order = decision.order
            claimed: list[int] = []  # the row id this call put into `_in_flight`
            try:
                async with self._sessions() as session:
                    row = await repo.insert_order(
                        session,
                        cycle_id=intent.cycle_id,
                        client_order_id=order.client_order_id,
                        symbol=intent.symbol,
                        mode=self._mode,
                        type_=order.type,
                        side=order.side,
                        qty=order.qty,
                        limit_price=order.limit_price,
                        stop_price=intent.stop,
                        tp_price=intent.take_profit,
                        status="pending",
                        now=now,
                    )
                    # Inside the block, before the session closes (an await): see `_in_flight`.
                    # The `finally` below covers that close too: a cancel there must not leak it.
                    self._in_flight.add(row.id)
                    claimed.append(row.id)
                try:
                    final = await self._within(deadline, lambda: self._gate.status(self._clock()))
                    allowed, reasons = final.entries_allowed, list(final.reasons)
                except Exception as e:  # an unanswered gate is not an allowed gate
                    allowed, reasons = False, [f"gate unavailable: {type(e).__name__}"]
                if not allowed:
                    await self._set_status(row.id, "not_submitted")
                    log.warning("risk.entry_not_submitted", reasons=reasons)
                    return OrderResult(decision, row.id, "not_submitted")
                # Health may have turned bad since the gather (spec 2026-11-09 6.1):
                # synchronous state and clock reads only, so no await separates this from
                # the submit.
                late = (
                    *(("request stale",) if self._request_stale(intent) else ()),
                    *self.health_faults(),
                    *(
                        ("trading day changed",)
                        if day_start(self._clock(), self._tz) != day_start(now, self._tz)
                        else ()
                    ),
                    # The snapshot's age at its own gather reading plus the monotonic time
                    # since (a wall-clock step back or a fresher live quote cannot rescue it).
                    *market_age_faults(
                        gathered.market,
                        gathered.snap_wall
                        + timedelta(seconds=self._monotonic() - gathered.snap_mono),
                        self._profile.risk,
                    ),
                )
                if late:
                    await self._set_status(row.id, "not_submitted")
                    log.warning("risk.entry_not_submitted", reasons=list(late))
                    return OrderResult(decision, row.id, "not_submitted")
                return await self._submit(
                    row.id, decision, deadline, lambda: self._broker.submit_order(order)
                )
            finally:
                self._in_flight.difference_update(claimed)

    async def _gather_entry(self, symbol: str, now: datetime, deadline: float) -> _Gathered:
        """Only the network/gate awaits are budgeted; a timeout raises out of here and
        `check()` turns it into the persisted `state unavailable` rejection. The health
        faults are read first, before the order sync; the gather runs fully either way."""
        faults = self.health_faults()
        jid = await self._journal_id()
        if jid is None:  # entries fail closed without the id their client ids embed
            raise RuntimeError("journal has no journal_id")
        # Book our own orders BEFORE reading positions: a fill the sync observed is then in
        # the journal and in the positions read below (never neither position nor entry).
        synced = await self._sync(deadline)
        failed = await self._ledger.apply_all(synced)
        if not synced.complete or failed:  # PLAN 3.2 item 4 / spec 4.1: fail entries closed
            raise SyncIncomplete(
                f"order rows not synced: {list(synced.failed)}; "
                f"symbols the ledger could not book: {sorted(failed)}"
            )
        # After the booking: a pause this pass set (ledger anomaly) already rejects here.
        control = await self._within(deadline, lambda: self._gate.status(now))
        async with self._sessions() as session:
            open_rows = await repo.open_entry_orders(session)
            # A sell (own or external) whose effects are not booked yet blocks its symbol.
            unsettled_sells = frozenset(await repo.unsettled_sell_symbols(session))
            # One open journal trade per symbol (PR #25 review): a trade stays open (e.g.
            # an exit whose status lags) even when the broker holds only dust, which
            # check 5 ignores.
            journal_open = await repo.open_position_symbols(session)
        broker_filled = {u.order_row_id: u.filled_qty for u in synced.updates}
        # The sync's status is at least as new as the row's: a deferred update (spec 4.3)
        # leaves the row behind the broker, and a final order never fills its remainder.
        status = {u.order_row_id: u.status for u in synced.updates}
        account = await self._within(deadline, self._broker.get_account)
        observed = self._clock()  # receipt time: the row's stamp (spec 2026-11-09 3.1)
        # Persist a new peak (or the first-ever snapshot) right after the account read,
        # before anything else here can fail: otherwise a spike seen by a check that then
        # rejects or fails would be forgotten and never bound drawdown. Exposure is
        # unknown at this point (NULL). Stamped at receipt, not at the gather's `now`, so
        # a read that crosses 00:00 never passes as a pre-boundary baseline. It does not
        # refresh `last_snapshot_at` (only the snapshot loop does).
        async with self._sessions() as session:
            stored_hwm = await repo.max_hwm(session)
        if stored_hwm is None or account.equity > stored_hwm:
            await self._write_snapshot(observed, account.equity, account.cash, None)
        held = await self._held_positions(deadline)
        rules = await self._within(deadline, lambda: self._broker.asset_rules(symbol))
        fees = self._broker.fee_schedule()
        async with self._sessions() as session:
            entries_hour = await repo.count_entry_orders(session, now - HOUR, inclusive=False)
            entries_day = await repo.count_entry_orders(
                session, day_start(now, self._tz), inclusive=True
            )
            # Only a snapshot observed in the 2 x interval before the day start is a baseline
            # (D19); None rejects in check 3. Never `repo.day_start_equity` (informational).
            baseline = await repo.trusted_day_start_equity(
                session,
                day_start(now, self._tz),
                timedelta(seconds=2 * self._snapshot_interval_s),
            )
            # Re-read: the snapshot loop may have committed a higher peak while this check
            # awaited positions/rules; the decision uses the max of both durable reads.
            late_hwm = await repo.max_hwm(session)
            trades_n, wins = await repo.strategy_trade_stats(session, self._strategy_id)
        hwm = max(h for h in (stored_hwm, late_hwm, account.equity) if h is not None)
        portfolio = PortfolioState(
            equity=account.equity,
            cash=account.cash,
            buying_power=account.buying_power,
            day_start_equity=baseline,
            hwm=hwm,
            positions=held,
            open_entries=tuple(
                # symbol is always set by insert_order; "" only guards legacy NULL rows and
                # still counts toward max_positions (conservative). The notional is the
                # unfilled remainder: the filled part is already a priced position. A final
                # unsettled row reserves 0 but still blocks its symbol (spec 4.7).
                OpenEntry(
                    symbol=o.symbol or "",
                    notional=Decimal(0)
                    if status.get(o.id, o.status) in FINAL
                    else max(
                        o.qty - max(broker_filled.get(o.id, o.filled_qty), o.filled_qty),
                        Decimal(0),
                    )
                    * (o.limit_price or Decimal(0)),
                )
                for o in open_rows
            )
            + tuple(OpenEntry(symbol=s, notional=Decimal(0)) for s in sorted(journal_open)),
            entries_last_hour=entries_hour,
            entries_today=entries_day,
            strategy_trades_n=trades_n,
            strategy_win_rate=Decimal(wins) / Decimal(trades_n) if trades_n else None,
            unsettled_sells=unsettled_sells,
        )
        quote = self._market.quote(symbol)
        features = compute_features(
            self._market.history(symbol, self._profile.timeframes.signal),
            trading_day_tz=self._tz,
        )
        atr = features["atr14"][-1] if features["atr14"] else None
        trade = self._market.last_trade(symbol)
        price, trade_ts = trade if trade is not None else (None, None)
        market = MarketSnapshot(
            last_trade=_dec(price),
            last_trade_ts=trade_ts,
            bid=_dec(quote.bid if quote else None),
            ask=_dec(quote.ask if quote else None),
            quote_ts=quote.ts if quote else None,
            atr=_dec(atr),
            stale=self._market.is_stale(symbol),
            rules=rules,
            fees=fees,
        )
        # Same synchronous step as the snapshot, no await between (spec 2026-12-07 5.3).
        snap_wall, snap_mono = self._clock(), self._monotonic()
        return _Gathered(control, portfolio, market, faults, jid, snap_wall, snap_mono)

    async def sync_orders(self) -> SyncResult:
        """Broker view of every unsettled order for the ledger (spec 4.2), then the order
        resolver's decisions (spec 2026-11-10 3), under ONE `io_timeout_s` budget. Takes no
        lock (never delays an exit)."""
        deadline = self._monotonic() + self._io_timeout
        read = await self._read(deadline)
        result = await self._resolve(read, deadline)
        return await self._reread_incidents(read.due_incidents, result, deadline)

    async def _sync(self, deadline: float) -> SyncResult:
        """The read step alone (`check()`): it never spends an entry's budget on lookups,
        and never reads an open incident row (plan call 14)."""
        return (await self._read(deadline)).result()

    async def _read(self, deadline: float) -> _Read:
        """Per-order failures (incl. `OrderNotFound` and a spent budget) are collected,
        never raised: the caller decides, and `check()` then fails closed. No incident row is
        read here: each lands in `read.incidents` (its symbol stays held), and an open
        self-clearing incident row (`SELF_CLEARING_INCIDENTS`) whose last read attempt is 30 s
        old (or unrecorded) is also due (`read.due_incidents`), which only `sync_orders` reads,
        last. A held past-bound
        shortfall (stamped, not final in the journal, behind an earlier row on its symbol that
        this pass already leaves held) is read, in both paths, only once its stamp is 30 s
        old, and stamped again only by a successful read (a failed one stays due); a skipped
        read is no update, so the ledger holds its symbol. Any other stamped row is read every
        pass: one final in the journal gets its incident on the next one (plan call 13), one
        whose booking raised keeps failing `check()`. A successful read of a row with a type
        (b) clock clears exactly the clock it observed. A `MalformedResponse` from `get_order`
        or `order_fills` is a type (b) candidate in `read.malformed` (spec 4.1)."""
        now = self._clock()
        async with self._sessions() as session:
            rows = await repo.unsettled_orders(session)
        unsettled = {row.id for row in rows}
        self._fills_pending_logged = {
            k: v for k, v in self._fills_pending_logged.items() if k in unsettled
        }
        self._sync_failed_types = {
            k: v for k, v in self._sync_failed_types.items() if k in unsettled
        }
        self._sync_failed_logged_at = {
            k: v for k, v in self._sync_failed_logged_at.items() if k in unsettled
        }
        self._reads.forget(unsettled)
        self_clearing = {row.id for row in rows if row.incident in SELF_CLEARING_INCIDENTS}
        # Only open self-clearing incident rows and past-bound shortfalls (no incident) are
        # stamped.
        kept = self_clearing | {row.id for row in rows if row.incident is None}
        self._fills_missing_read_at = {
            k: v for k, v in self._fills_missing_read_at.items() if k in kept
        }
        read = _Read()
        min_qty: dict[str, Decimal] = {}
        # Symbols this pass already leaves held in the ledger (`apply_all`, id order): an
        # earlier row on it is an open incident, got no update (a failed read, a type (a)
        # candidate, a held row skipped here). A row that gets an update holds nothing here;
        # one the ledger then defers, rejects or fails to book can't be known yet, so the rows
        # behind it are read every pass (the safe side).
        ahead: set[str] = set()
        for row in rows:
            sym = row.symbol or ""
            behind = sym in ahead
            if row.incident is not None:
                ahead.add(sym)
                read.incidents[row.id] = row.incident
                last = self._fills_missing_read_at.get(row.id)
                if row.id in self_clearing and (
                    last is None or self._monotonic() - last >= FILLS_MISSING_REREAD_S
                ):
                    read.due_incidents.append(row)
                continue
            last = self._fills_missing_read_at.get(row.id)
            # A held past-bound shortfall: stamped, not final in the journal, behind an earlier
            # row this pass leaves held (`ahead`). Inside 30 s of its last successful read it is
            # not read: no update, so the ledger holds its symbol and the row stays open.
            held = last is not None and behind and row.status not in FINAL
            if held and self._monotonic() - (last or 0.0) < FILLS_MISSING_REREAD_S:
                ahead.add(sym)
                continue
            broker_id = row.broker_order_id
            if broker_id is None:
                if row.status in _LOCAL_FINAL:
                    read.updates.append(
                        OrderUpdate(order_row_id=row.id, status=row.status, filled_qty=Decimal(0))
                    )
                else:  # not locally final, no id (in practice pending / unknown): type (a)
                    ahead.add(sym)
                    read.candidates.append((row, "a"))
                continue
            read.read_start[row.id] = self._reads.start()
            try:
                update = await self._read_order(row, broker_id, min_qty, deadline, track=True)
            except OrderNotFound as e:  # the broker no longer knows the id: type (b)
                self._log_sync_failure(row.id, e)
                ahead.add(sym)
                read.failed.append(row.id)
                read.not_found.add(row.id)
                read.candidates.append((row, "b"))
            except UnknownOrderStatus as e:  # known but unmapped: bounded path, type (b)
                log.warning("risk.order_status_unknown", order_row=row.id, status=e.status)
                # a full read that completed meanwhile cleared the evidence: not restored
                if not self._reads.superseded(row.id, read.read_start[row.id]):
                    self._status_unknown.add(row.id)
                read.unknown.add(row.id)
                ahead.add(sym)
                read.failed.append(row.id)
                read.candidates.append((row, "b"))
            except MalformedResponse as e:  # answered, unusable: bounded path, type (b)
                self._log_sync_failure(row.id, e)
                read.malformed.add(row.id)
                ahead.add(sym)
                read.failed.append(row.id)
                read.candidates.append((row, "b"))
            except Exception as e:  # the order is known, the read failed: not resolution
                self._log_sync_failure(row.id, e)
                ahead.add(sym)
                read.failed.append(row.id)
            else:
                read.updates.append(update)
                if held:  # recorded on success only: a failed read stays due
                    self._fills_missing_read_at[row.id] = self._monotonic()
                if update.status in FINAL and update.filled_qty > row.filled_qty:
                    await self._check_shortfall(row, update, read)
                if row.resolve_since is not None:
                    read.resolutions.append(
                        OrderResolution(
                            order_row_id=row.id,
                            action="clear_clock",
                            at=now,
                            clock=row.resolve_since,
                        )
                    )
        return read

    async def _check_shortfall(self, row: Order, update: OrderUpdate, read: _Read) -> None:
        """A final status above what the read sees (module docstring, plan call 5). The booked
        fills are read after the broker read, outside any `wait_for`, as every journal read."""
        async with self._sessions() as session:
            booked = await repo.booked_fills(session, row.id)
        unbooked = {f.fill_id: f.qty for f in update.fills if f.fill_id not in booked}
        seen = sum(booked.values(), Decimal(0)) + sum(unbooked.values(), Decimal(0))
        if seen >= update.filled_qty:
            return
        read.shortfalls.append(row)
        last = self._fills_pending_logged.get(row.id)
        if last is not None and self._monotonic() - last < _FILLS_PENDING_S:
            return
        self._fills_pending_logged[row.id] = self._monotonic()
        log.warning(
            "risk.fills_pending",
            order_row=row.id,
            broker_order_id=row.broker_order_id,
            filled_qty=str(update.filled_qty),
            seen_qty=str(seen),
        )

    async def _resolve(self, read: _Read, deadline: float) -> SyncResult:
        """Decide each candidate (module docstring). Writes nothing: the decisions travel in
        `SyncResult.resolutions` and the ledger applies each conditionally."""
        now = self._clock()  # once: a type (b) incident must carry the clock it started
        jid = await self._journal_id()
        live = {row.id for row, _ in read.candidates}  # forget rows that left resolution
        self._last_outcome = {k: v for k, v in self._last_outcome.items() if k in live}
        # a generic read failure is not a candidate but still inside its window (Codex r3)
        self._status_unknown &= live | set(read.failed)
        resolutions = read.resolutions
        incidents = dict(read.incidents)
        failed = read.failed
        if jid is None and read.candidates:  # a journal fault, not the rows': resolve nothing
            log.error("risk.journal_id_missing")
            read.candidates.clear()
        for row, kind in read.candidates:
            if kind == "a" and row.id in self._in_flight:  # its submit is still running
                continue
            start_clock = kind == "b" and row.resolve_since is None
            since = now if row.resolve_since is None or kind == "a" else row.resolve_since
            clock = since if kind == "b" else None
            seq = read.read_start[row.id] if kind == "b" else None
            reason = await self._decide(
                row,
                kind,
                jid or "",
                since,
                deadline,
                now,
                resolutions,
                read.not_found,
                read.malformed,
                read.unknown,
                seq,
            )
            if seq is not None and self._reads.superseded(row.id, seq):
                # a newer full read of the row (WP 1.6d-2 spec 6.2): it stays in `failed`
                if start_clock or reason is not None:
                    log.info(
                        "risk.decision_superseded",
                        order_row=row.id,
                        decision=reason or "start_clock",
                    )
                continue
            if start_clock:
                resolutions.append(
                    OrderResolution(
                        order_row_id=row.id, action="start_clock", at=since, read_seq=seq
                    )
                )
            if reason is None:
                continue
            resolutions.append(
                OrderResolution(
                    order_row_id=row.id,
                    action="incident",
                    at=now,
                    reason=reason,
                    clock=clock,
                    read_seq=seq,
                )
            )
            incidents[row.id] = reason
            # D20.5: the incident itself blocks only its own symbol (after a restart the
            # skipped cash check still blocks every symbol, decisions.md D20 (5))
            if kind == "b":
                failed.remove(row.id)
        # Shortfalls past their bound (spec 6.1). The ledger's guard wants the journal status
        # final and books the pass's updates after its resolutions, so when the first read
        # that sees the order final is already past the bound (a restart, a slow final), the
        # incident is written one pass later (plan call 13). The reminder below names it only
        # when the journal row is final, i.e. when the ledger writes it on this pass. A row
        # whose own update never books (an earlier row holds its symbol) never turns final in
        # the journal and gets no incident: the earlier row's failure or incident is what the
        # operator sees. This pass read the row, so its 30 s re-read cadence is recorded here
        # either way; `_read` uses it only while the row is held (see its docstring).
        for row in read.shortfalls:
            if now >= row.submitted_at + self._resolution_timeout:
                self._fills_missing_read_at[row.id] = self._monotonic()
                resolutions.append(
                    OrderResolution(
                        order_row_id=row.id,
                        action="incident",
                        at=now,
                        reason="fills_missing",
                        broker_order_id=row.broker_order_id,
                    )
                )
                if row.status in FINAL:  # the ledger's guard: it writes this one
                    incidents[row.id] = "fills_missing"
        self._remind(incidents)
        return SyncResult(
            updates=tuple(read.updates), failed=tuple(failed), resolutions=tuple(resolutions)
        )

    async def _reread_incidents(
        self, due: list[Order], result: SyncResult, deadline: float
    ) -> SyncResult:
        """Read the due open self-clearing incident rows (`fills_missing`, `unreadable_order`)
        with what is left of the sync loop's budget,
        after every other row and the resolver's lookups (plan call 14), in row order. A row
        the spent budget did not reach goes to `failed` unrecorded, so it stays due; a read
        that started is recorded first, so one that hangs waits 30 s. A failure (any
        exception, `OrderNotFound`, `UnknownOrderStatus` and `MalformedResponse` included) goes
        to `failed` only: never a type (b) candidate, never `_status_unknown` (the read is
        untracked); so does a row without a broker
        id, unread and unrecorded. An update is never a shortfall: the open incident already
        reports the row."""
        updates = list(result.updates)
        failed = list(result.failed)
        min_qty: dict[str, Decimal] = {}
        for row in due:
            if self._monotonic() >= deadline:
                self._log_sync_failure(row.id, TimeoutError("budget spent"))
                failed.append(row.id)
                continue
            broker_id = row.broker_order_id
            if broker_id is None:  # fail closed: both kinds are raised on linked rows only
                self._log_sync_failure(row.id, LookupError("no broker order id"))
                failed.append(row.id)
                continue
            self._fills_missing_read_at[row.id] = self._monotonic()
            try:
                update = await self._read_order(row, broker_id, min_qty, deadline)
            except Exception as e:
                self._log_sync_failure(row.id, e)
                failed.append(row.id)
            else:
                updates.append(update)
        return result.model_copy(update={"updates": tuple(updates), "failed": tuple(failed)})

    def _log_sync_failure(self, row_id: int, error: BaseException) -> None:
        """`risk.order_sync_failed` (spec 4.1, plan call 8): with its traceback the first time
        the row fails with this exception type, then a line without one at most every
        `_SYNC_FAILED_LOG_S` per row."""
        now = self._monotonic()
        seen = self._sync_failed_types.setdefault(row_id, set())
        first = type(error) not in seen
        if not first and now - self._sync_failed_logged_at[row_id] < _SYNC_FAILED_LOG_S:
            return
        seen.add(type(error))
        self._sync_failed_logged_at[row_id] = now
        fields: dict[str, object] = {
            "order_row": row_id,
            "error": str(error) or type(error).__name__,
            "error_type": type(error).__name__,
        }
        if first:
            fields["exc_info"] = error
        log.error("risk.order_sync_failed", **fields)

    async def _decide(
        self,
        row: Order,
        kind: Literal["a", "b"],
        jid: str,
        since: datetime,
        deadline: float,
        now: datetime,
        resolutions: list[OrderResolution],
        not_found: set[int],
        malformed: set[int],
        unknown: set[int],
        seq: int | None,
    ) -> IncidentReason | None:
        """One candidate: appends a link, or returns the incident reason (None = wait).
        A direct read or a lookup (either kind of row, type (a) included) that met an
        unmapped status is remembered in `_status_unknown`; read at the bound, after this
        pass's lookup, it makes any inconclusive outcome `unknown_status`, and so does this
        pass's own direct read (`unknown`), whatever a concurrent read did to the shared set
        meanwhile. Otherwise a row whose
        direct read this pass was malformed (`malformed`, this pass's own evidence, never
        re-read from shared state after the lookup's await) becomes `unreadable_order`; a
        malformed lookup is only `lookup_failed` (spec 4.1). A row without a provable client id is
        `no_ownership_proof` at once, except a type (b) row in `unknown`, `_status_unknown` or
        `malformed` whose direct read this pass was not `OrderNotFound` (`not_found`): it skips
        the lookup and waits for the bound, then is `unknown_status` / `unreadable_order`
        (spec 4.2). A type (b) pass superseded by the time its lookup returns (`seq`, spec 6.2
        of WP 1.6d-2) adds nothing to `_status_unknown` or `_last_outcome`."""
        cid = row.client_order_id
        provable = cid is not None and owns(cid, jid)
        if not provable and not (
            kind == "b"
            and row.id not in not_found
            and (row.id in unknown or row.id in self._status_unknown or row.id in malformed)
        ):
            return "no_ownership_proof"
        outcome: IncidentReason | None = None  # None: not looked up this pass
        if cid is not None and provable and deadline - self._monotonic() > 0:
            try:
                view = await self._within(
                    deadline, partial(self._broker.get_order_by_client_id, cid)
                )
            except UnknownOrderStatus as e:  # found, but in a state we do not map
                log.warning("risk.order_status_unknown", order_row=row.id, status=e.status)
                outcome = "unknown_status"  # remembered like a direct read, below
            except Exception:  # "don't know", never a zero match
                log.warning("risk.order_lookup_failed", order_row=row.id, exc_info=True)
                outcome = "lookup_failed"
            else:
                if view is None:
                    outcome = "not_found"
                elif view.client_order_id != cid or mismatches(
                    view,
                    symbol=row.symbol or "",
                    side=row.side,
                    qty=row.qty,
                    order_type=row.type,
                    limit_price=row.limit_price,
                    submitted_at=row.submitted_at,
                    broker_order_id=row.broker_order_id if kind == "b" else None,
                ):
                    log.error(
                        "risk.order_lookup_mismatch", order_row=row.id, order_id=view.order_id
                    )
                    return "client_id_mismatch"
                elif kind == "a":
                    self._status_unknown.discard(row.id)  # read in a mapped state: gone
                    resolutions.append(
                        OrderResolution(
                            order_row_id=row.id,
                            action="link",
                            at=now,
                            broker_order_id=view.order_id,
                        )
                    )
                    return None
                else:  # type (b): the broker knows the order but cannot read it (3.7)
                    outcome = "lookup_inconsistent"
            # a superseded pass (spec 6.2 of WP 1.6d-2) remembers nothing: its decision is
            # dropped, and a newer full read may already have cleared the evidence
            if seq is None or not self._reads.superseded(row.id, seq):
                if outcome == "unknown_status":
                    self._status_unknown.add(row.id)
                self._last_outcome[row.id] = outcome
        start = row.submitted_at if kind == "a" else since
        if now >= start + self._resolution_timeout:
            # only no_ownership_proof and client_id_mismatch (both returned before this check) win
            # (a row waiting without a client id is in one of the two sets, spec 4.2)
            # this pass's direct read, or remembered (read after this pass's lookup, Fable I1)
            if row.id in unknown or row.id in self._status_unknown:
                return "unknown_status"
            if row.id in malformed:  # this pass's direct read was malformed (4.1)
                return "unreadable_order"
            return outcome or self._last_outcome.get(row.id, "lookup_failed")
        expected = (
            row.submitted_at + timedelta(seconds=self._io_timeout) + self._visibility_allowance
        )
        (log.debug if now < expected else log.info)(
            "risk.order_resolve_pending", order_row=row.id, kind=kind, outcome=outcome
        )
        return None

    def _remind(self, incidents: dict[int, str]) -> None:
        """`risk.order_incident_open` every 60 s while any unsettled row is an incident."""
        if not incidents:
            return
        last = self._incident_logged_at
        if last is not None and self._monotonic() - last < _INCIDENT_REMINDER_S:
            return
        self._incident_logged_at = self._monotonic()
        log.error(
            "risk.order_incident_open",
            order_rows=[{"order_row": i, "reason": r} for i, r in sorted(incidents.items())],
        )

    async def _read_order(
        self,
        row: Order,
        broker_id: str,
        min_qty: dict[str, Decimal],
        deadline: float,
        *,
        track: bool = False,
    ) -> OrderUpdate:
        """Status, the asset rules (once per symbol and pass), then (only if more filled
        than booked) executions: two reads, so the executions may be ahead of the status
        (the ledger handles that). A failing `get_order` fails the read. For a row flagged by
        `repair fills-missing` (`fills_override`, spec 6.2) a failing executions read, error
        or timeout, does not: the operator authorised booking from the status, so it logs
        `risk.override_fills_unread` and passes the status with no fills (the ledger books
        the synthetic fill from `avg_fill_price`). The rules are read first so such a row
        never lacks them. With `track` (only `_read`), a decoded status clears the row's
        unmapped-status evidence at once, even if the executions read then fails (spec 4.1:
        evidence follows the read stage). An asset rules failure is never `MalformedResponse`
        here: it says nothing about this order, so it never makes the row a candidate. A read
        that returns stamps the row as a full read (`ReadSequence.full_read`, WP 1.6d-2 spec
        6.2), except a `fills_override` status passed on without its fills; with `track` the
        stamp also clears the unmapped-status evidence again and the row's last lookup outcome
        (`_last_outcome`), in the same step."""
        status = await self._within(deadline, partial(self._broker.get_order, broker_id))
        if track:
            self._status_unknown.discard(row.id)
        symbol = row.symbol or ""
        if symbol not in min_qty:
            try:
                rules = await self._within(deadline, partial(self._broker.asset_rules, symbol))
            except MalformedResponse as e:
                raise BrokerError(str(e)) from e
            min_qty[symbol] = rules.min_qty
        fills: list[Fill] = []
        full = True  # status and fills read (WP 1.6d-2 spec 6.2)
        if status.filled_qty > row.filled_qty:
            read = partial(
                self._broker.order_fills,
                broker_id,
                since=row.submitted_at,
                filled_qty=status.filled_qty,
            )
            try:
                fills = await self._within(deadline, read)
            except Exception as e:  # CancelledError is no Exception: it propagates
                if not row.fills_override:
                    raise
                log.warning("risk.override_fills_unread", order_row=row.id, error=type(e).__name__)
                full = False  # a status without fills is no full read
        if full:
            # One synchronous step with the stamp: an older read or lookup that met an unmapped
            # status while this read awaited its rules or fills saw no stamp yet and remembered
            # it; the row was readable, so neither that nor an older lookup outcome stands.
            if track:
                self._status_unknown.discard(row.id)
                self._last_outcome.pop(row.id, None)
            self._reads.full_read(row.id)
        return OrderUpdate(
            order_row_id=row.id,
            status=status.status,
            filled_qty=status.filled_qty,
            avg_fill_price=status.avg_fill_price,
            fills=tuple(fills),
            min_qty=min_qty[symbol],
            fees=self._broker.fee_schedule(),
        )

    async def _broker_positions(
        self, deadline: float, symbol: str | None = None
    ) -> tuple[HeldPosition, ...]:
        """Held positions from the broker alone, unpriced (`market_value` None). This is
        all an exit reads: no feed access, so a broken feed can't block a protective
        exit. `symbol` narrows the (per-symbol REST) rules lookups to one asset, so an
        exit depends on nothing unrelated either.

        `PartialPositions` (spec 5.1: some rows could not be parsed) is re-raised unless
        `symbol` is set and among the parsed rows: then the exit goes on with those rows. A
        symbol absent from them may be the skipped row, so that read proves nothing."""
        try:
            positions = await self._within(deadline, self._broker.get_positions)
        except PartialPositions as e:
            if symbol is None or symbol not in {p.symbol for p in e.positions}:
                raise
            positions = list(e.positions)
        return await self._unpriced(deadline, positions, symbol)

    async def _unpriced(
        self, deadline: float, positions: Collection[Position], symbol: str | None = None
    ) -> tuple[HeldPosition, ...]:
        """`HeldPosition`s from broker rows (`symbol`, when set, keeps only that one), each
        with its asset's `min_qty` read in the section's budget."""
        held = []
        for p in positions:
            if symbol is not None and p.symbol != symbol:
                continue
            rules = await self._within(deadline, partial(self._broker.asset_rules, p.symbol))
            held.append(
                HeldPosition(
                    symbol=p.symbol,
                    qty=p.qty,
                    qty_available=p.qty_available,
                    market_value=None,
                    avg_entry_price=p.avg_entry_price,
                    min_qty=rules.min_qty,
                )
            )
        return tuple(held)

    async def _held_positions(self, deadline: float) -> tuple[HeldPosition, ...]:
        """Broker positions priced from the feed's last trade, for entries and snapshots.
        `market_value` and `price_ts` (the traded bar's end) are set together; both stay
        None without a feed price or while the symbol is stale (never the cost basis).
        No age rule here: check 8 judges the mark's age at the entry decision (spec
        2026-12-07 5.10); the snapshot path applies none."""
        priced = []
        for p in await self._broker_positions(deadline):
            trade = self._market.last_trade(p.symbol)
            price, ts = (_dec(trade[0]), trade[1]) if trade is not None else (None, None)
            if price is not None and not self._market.is_stale(p.symbol):
                p = p.model_copy(update={"market_value": p.qty * price, "price_ts": ts})
            priced.append(p)
        return tuple(priced)

    async def _within(self, deadline: float, call: Callable[[], Awaitable[T]]) -> T:
        """Run `call` in what is left of the section's budget; a spent budget raises
        TimeoutError without calling it."""
        left = deadline - self._monotonic()
        if left <= 0:
            raise TimeoutError
        return await asyncio.wait_for(call(), left)

    async def _submit(
        self,
        row_id: int,
        decision: RiskDecision,
        deadline: float,
        call: Callable[[], Awaitable[OrderAck]],
    ) -> OrderResult:
        if deadline - self._monotonic() <= 0:  # never attempted: nothing reached the broker
            log.warning("risk.order_not_submitted", order_row=row_id, reason="budget spent")
            await self._set_status(row_id, "not_submitted")
            return OrderResult(decision, row_id, "not_submitted")
        try:
            ack = await self._within(deadline, call)
        except DustRemainder as e:  # a full free sell below min_qty: report dust as a type (1.5c)
            log.warning("risk.exit_dust", order_row=row_id, qty=str(e.qty), min_qty=str(e.min_qty))
            await self._set_status(row_id, "rejected")
            return OrderResult(decision, row_id, "rejected", dust=True, min_qty=e.min_qty)
        except OrderRejected as e:
            log.warning("risk.order_rejected", order_row=row_id, reason=str(e))
            await self._set_status(row_id, "rejected")
            return OrderResult(decision, row_id, "rejected")
        except OrderMethodsUnavailable:  # nothing left the process
            log.warning(
                "risk.order_not_submitted", order_row=row_id, reason="broker cannot place orders"
            )
            await self._set_status(row_id, "not_submitted")
            return OrderResult(decision, row_id, "not_submitted")
        except RequestNotSent as e:  # the transport proved no byte was written (D22.5)
            log.warning(
                "risk.order_not_submitted",
                order_row=row_id,
                reason=f"request not sent: {e}",
            )
            await self._set_status(row_id, "not_submitted")
            return OrderResult(decision, row_id, "not_submitted")
        except Exception:  # timeout / network: may or may not exist at the broker
            log.exception("risk.order_unknown", order_row=row_id)
            await self._set_status(row_id, "unknown")
            return OrderResult(decision, row_id, "unknown")
        async with self._sessions() as session:
            await repo.update_order(
                session, row_id, status=ack.status, now=self._clock(), broker_order_id=ack.order_id
            )
        log.info("risk.order_submitted", order_row=row_id, broker_order_id=ack.order_id)
        return OrderResult(decision, row_id, ack.status, ack.order_id)

    async def _set_status(self, row_id: int, status: str) -> None:
        async with self._sessions() as session:
            await repo.update_order(session, row_id, status=status, now=self._clock())

    async def _persist(
        self, cycle_id: int | None, kind: str, decision: RiskDecision, now: datetime
    ) -> None:
        async with self._sessions() as session:
            await repo.record_risk_decision(
                session,
                cycle_id=cycle_id,
                kind=kind,
                approved=decision.approved,
                reasons=list(decision.reasons),
                adjusted=dict(decision.adjusted),
                computed_size=decision.qty,
                ts=now,
            )

    async def _apply_pause(self, pause: Pause | None, now: datetime) -> None:
        if pause is None:
            return
        async with self._sessions() as session:
            if pause == "until_next_day":
                until = next_day_start(now, self._tz)
                await repo.set_control(session, PAUSED_UNTIL_KEY, until.isoformat())
                log.warning("risk.paused_until", until=until.isoformat())
            else:
                await repo.set_control(session, PAUSED_KEY, True)
                log.warning("risk.paused_manual_resume")

    # --- exits -----------------------------------------------------------------------

    async def exit(self, request: ExitRequest) -> OrderResult:
        """Reduce-only full exit (G1). No gate check: kill and pause never block it. Sells the
        free qty with `submit_order` as a market order whose client id (`at-{jid}-o{row}`)
        is stamped on the row when it is inserted; without a journal id it goes out with
        none (logged), because an exit must stay possible.

        A positions read with unparsed rows (`PartialPositions`, spec 5.1) sizes the exit
        when the symbol is among the parsed rows; otherwise the exit rejects as
        `state unavailable: PartialPositions` without `no_position` (the skipped row may be
        this symbol)."""
        async with self._exit_lock:
            deadline = self._monotonic() + self._io_timeout
            now = self._clock()
            try:
                held = await self._broker_positions(deadline, request.symbol)
            except Exception as e:  # fail closed: unknown positions must not size an exit
                log.exception("risk.exit_state_unavailable", symbol=request.symbol)
                decision = RiskDecision(
                    approved=False, reasons=(f"state unavailable: {type(e).__name__}",)
                )
                await self._persist(request.cycle_id, "exit", decision, now)
                return OrderResult(decision)
            mode_matches = self._mode == self._broker.mode()
            decision = check_exit(request, held, mode_matches=mode_matches)
            await self._persist(request.cycle_id, "exit", decision, now)
            if decision.qty is None:
                log.warning("risk.exit_rejected", symbol=request.symbol, reason=decision.reasons[0])
                # A mode mismatch is a failure, not dust: say nothing about the holding then.
                position = next((p for p in held if p.symbol == request.symbol), None)
                if not mode_matches:
                    return OrderResult(decision)
                if position is None:
                    return OrderResult(decision, no_position=True)
                if not position.is_dust:  # open sells reserve the whole holding: a failure
                    return OrderResult(decision)
                return OrderResult(decision, dust=True, min_qty=position.min_qty)
            jid = await self._journal_id()
            if jid is None:  # reduce-only exits stay possible; the row just has no client id
                log.error("risk.journal_id_missing", symbol=request.symbol)
            claimed: list[int] = []  # the row id this call put into `_in_flight`
            try:
                async with self._sessions() as session:
                    row = await repo.insert_order(
                        session,
                        cycle_id=request.cycle_id,
                        client_order_id=None,
                        symbol=request.symbol,
                        mode=self._mode,
                        type_="market",
                        side="sell",
                        qty=decision.qty,
                        limit_price=None,
                        stop_price=None,
                        tp_price=None,
                        status="pending",
                        now=now,
                        exit_reason=request.reason,
                        external=request.external,
                        client_order_id_for=None if jid is None else partial(exit_client_id, jid),
                    )
                    self._in_flight.add(row.id)  # inside the block: see `_in_flight`
                    claimed.append(row.id)
                sell = BrokerOrder(
                    symbol=request.symbol,
                    side="sell",
                    qty=decision.qty,
                    type="market",
                    time_in_force="gtc",
                    client_order_id=row.client_order_id,
                )
                return await self._submit(
                    row.id, decision, deadline, lambda: self._broker.submit_order(sell)
                )
            finally:
                self._in_flight.difference_update(claimed)

    async def cancel_open_entries(self, exclude: Collection[int] = ()) -> CancelResult:
        """Cancel unsettled, non-final entry (buy) orders at the broker, under the exit lock
        with its own budget. `exclude` skips rows whose cancel was already accepted. Rows
        without a broker id are `unresolved`. Never touches sells or order rows."""
        async with self._exit_lock:
            deadline = self._monotonic() + self._io_timeout
            async with self._sessions() as session:
                rows = await repo.open_entry_orders(session)
            requested: list[int] = []
            failed: list[int] = []
            unresolved: list[int] = []
            for row in rows:
                if row.id in exclude or row.status in FINAL:
                    continue
                if row.broker_order_id is None:
                    unresolved.append(row.id)
                    continue
                try:
                    await self._within(
                        deadline, partial(self._broker.cancel_order, row.broker_order_id)
                    )
                except Exception:
                    log.exception("risk.cancel_failed", order_row=row.id, symbol=row.symbol)
                    failed.append(row.id)
                else:
                    log.info("risk.entry_cancel_requested", order_row=row.id, symbol=row.symbol)
                    requested.append(row.id)
            return CancelResult(
                requested=tuple(requested), failed=tuple(failed), unresolved=tuple(unresolved)
            )

    async def sellable_positions(self) -> Sellable:
        """Non-dust broker holdings (unpriced) with their own budget; lock-free. On
        `PartialPositions` (spec 5.1) it returns the parsed rows and the skipped count
        (`unparsed`), so a flatten sells what it can and is never flat while a row is
        unparsed; any other failure raises."""
        deadline = self._monotonic() + self._io_timeout
        try:
            held, unparsed = await self._broker_positions(deadline), 0
        except PartialPositions as e:
            held, unparsed = await self._unpriced(deadline, e.positions), e.skipped
        return Sellable(held=tuple(p for p in held if not p.is_dust), unparsed=unparsed)

    async def broker_holdings(self) -> dict[str, Decimal]:
        """The total broker qty per symbol, dust included, with its own budget; lock-free;
        raises on failure. The holdings check reads the total qty (not `qty_available`);
        SPEC 0.1 keeps the broker here. One `get_positions` read, no `asset_rules` calls."""
        deadline = self._monotonic() + self._io_timeout
        totals: dict[str, Decimal] = {}
        for p in await self._within(deadline, self._broker.get_positions):
            totals[p.symbol] = totals.get(p.symbol, Decimal(0)) + p.qty
        return totals

    # --- equity snapshots ------------------------------------------------------------

    async def snapshot_equity(self) -> Account:
        """Called every `snapshot_interval_s` by `run core`'s supervised `risk.snapshot` loop. Its
        broker calls have their own `io_timeout_s` budget; journal writes are never cancelled.
        Lock-free on purpose: it must never delay an exit. Returns the account it read, so
        `run core` can feed it to the ledger's cash check without a second broker call."""
        deadline = self._monotonic() + self._io_timeout  # its own budget; no lock shared
        account = await self._within(deadline, self._broker.get_account)
        now = self._clock()  # receipt time stamps the row (spec 2026-11-09 3.1)
        try:
            held = await self._held_positions(deadline)
        except Exception:  # the equity (and a peak) is still recorded, exposure unknown
            await self._write_snapshot(now, account.equity, account.cash, None)
            self.last_snapshot_at = self._monotonic()
            raise
        await self._write_snapshot(now, account.equity, account.cash, held)
        self.last_snapshot_at = self._monotonic()
        return account

    async def _write_snapshot(
        self, now: datetime, equity: Decimal, cash: Decimal, held: tuple[HeldPosition, ...] | None
    ) -> None:
        """Append one row stamped `now` (the caller's receipt time of the account read);
        `held=None` (positions not read) stores exposure NULL. `daily_pnl` is informational
        (`repo.day_start_equity`, with its fallback); no limit reads it."""
        async with self._sessions() as session:
            stored_hwm = await repo.max_hwm(session)
            baseline = await repo.day_start_equity(session, day_start(now, self._tz))
            hwm = equity if stored_hwm is None else max(stored_hwm, equity)
            await repo.insert_equity_snapshot(
                session,
                ts=now,
                equity=equity,
                cash=cash,
                # Informational only, never used for a limit: an unpriced holding is
                # estimated at cost basis here (check 8 rejects on it instead).
                exposure=None
                if held is None
                else sum(
                    (
                        p.market_value if p.market_value is not None else p.qty * p.avg_entry_price
                        for p in held
                    ),
                    Decimal(0),
                ),
                hwm=hwm,
                daily_pnl=equity - (baseline if baseline is not None else equity),
            )
