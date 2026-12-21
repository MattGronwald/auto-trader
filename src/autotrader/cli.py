"""`autotrader` command line (SPEC §11).

Commands that are stubs until their work package lands exit with code 2, so an operator
never mistakes an unimplemented command for a successful one.
"""

import asyncio
import json
import math
import time
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import Annotated, Any, NoReturn

import structlog
import typer
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autotrader.broker.alpaca import AlpacaBroker
from autotrader.broker.alpaca_data import AlpacaBarSource
from autotrader.cli_repair import repair_app
from autotrader.core import flatten as flatten_ops
from autotrader.core import lock as journal_lock
from autotrader.core import operator as operator_ops
from autotrader.core import runtime as core_runtime
from autotrader.core import shutdown
from autotrader.core.bus import EventBus
from autotrader.core.config import (
    AppConfig,
    ConfigError,
    Settings,
    StrategyProfile,
    load_config,
    load_profile,
)
from autotrader.core.cycle import BEFORE_CHECK, CycleState
from autotrader.core.kill import ClearResult, clear_kill, record_kill, write_kill_file
from autotrader.core.logging import configure_logging
from autotrader.core.shutdown import (
    EXIT_FAILED,
    EXIT_HARD,
    ShutdownControl,
    SignalHandler,
    Watchdog,
    install_signal_handlers,
    make_signal_handler,
)
from autotrader.journal import db, repo
from autotrader.journal.models import Cycle
from autotrader.risk.engine import IO_TIMEOUT_S

log = structlog.get_logger(__name__)

app = typer.Typer(help="Automated, agent-based crypto trading PoC.", no_args_is_help=True)
run_app = typer.Typer(help="Run a long-lived process.", no_args_is_help=True)
app.add_typer(run_app, name="run")
db_app = typer.Typer(help="Database migrations.", no_args_is_help=True)
app.add_typer(db_app, name="db")
app.add_typer(repair_app, name="repair")
accept_app = typer.Typer(help="Operator requests to the running core.", no_args_is_help=True)
app.add_typer(accept_app, name="accept")

ConfigOption = Annotated[Path, typer.Option("--config", "-c", help="Path to config.yaml.")]


class LogLevel(StrEnum):
    debug = "debug"
    info = "info"
    warning = "warning"
    error = "error"


@app.callback()
def main(
    log_level: Annotated[LogLevel, typer.Option(help="Minimum level of JSON log lines.")] = (
        LogLevel.info
    ),
) -> None:
    configure_logging(log_level.value)


def _not_implemented(command: str, wp: str) -> NoReturn:
    typer.echo(f"`{command}` is not implemented yet (PLAN.md WP {wp}).", err=True)
    raise typer.Exit(code=2)


@run_app.command("core")
def run_core(config: ConfigOption = Path("config.yaml")) -> None:
    """Start the trading core: market feed, scanner, risk engine (equity snapshots)."""
    cfg = _load_config(config)
    settings = Settings()
    try:
        profile = load_profile(cfg.strategy)
    except ConfigError as e:
        typer.echo(f"invalid config: {e}", err=True)
        raise typer.Exit(code=1) from None
    raise typer.Exit(code=_run_core_process(cfg, settings, profile))


def _run_core_process(
    cfg: AppConfig,
    settings: Settings,
    profile: StrategyProfile,
    *,
    watchdog: Watchdog | None = None,
    install: Callable[[SignalHandler], None] = install_signal_handlers,
    upgrade: Callable[[str], None] = db.upgrade,
    make_source: Callable[[Settings, list[str]], Any] = AlpacaBarSource.from_settings,
    run: Callable[[Coroutine[Any, Any, int]], int] = asyncio.run,
    acquire: Callable[..., journal_lock.JournalLock] = journal_lock.acquire,
) -> int:
    """WP 1.5a ownership and shutdown boundary (spec 2026-10-14 sections 2 and 4).

    The journal lock comes first, before the migration; the signal handlers right after it.
    The lock is never released here: process exit releases it. The watchdog, once armed, is
    never cancelled: a daemon thread doesn't delay a normal exit, and it still ends the
    process if the interpreter's exit hangs on a left-behind non-daemon thread."""
    timeout_s = cfg.shutdown.timeout_s
    try:
        lock = acquire(cfg.database.url, wait_s=timeout_s + shutdown.WATCHDOG_GRACE_S)
    except journal_lock.JournalLockError as e:
        typer.echo(f"cannot start: {e}", err=True)
        return EXIT_FAILED
    except KeyboardInterrupt:  # Ctrl-C while waiting: nothing is owned yet, exit quietly
        typer.echo("interrupted while waiting for the journal lock", err=True)
        return EXIT_HARD
    dog = watchdog if watchdog is not None else Watchdog()
    dog.start()  # before the handler: arming it from the handler must not start a thread
    control = ShutdownControl(timeout_s, arm_watchdog=dog.arm)
    install(make_signal_handler(control))
    try:
        upgrade(lock.url)
        source = make_source(settings, list(profile.universe))
        code = run(
            core_runtime.run_core(
                cfg,
                settings,
                profile,
                cfg.strategy.read_text(),
                source=source,
                # order writes follow broker.orders (spec 2026-12-19 4); load_config and the
                # broker both refuse them outside paper
                connect_broker=partial(
                    AlpacaBroker.connect, orders_enabled=cfg.broker.orders != "off"
                ),
                lock=lock,
                control=control,
            )
        )
    except Exception as e:
        # A failure run_core did not log (migration, source, preconditions, engine) is logged
        # here, with the traceback, even after an earlier stop request (a signal during the
        # migration); one that run_core logged before its teardown and re-raised set
        # `failure_logged`, so it isn't logged twice.
        control.begin("startup_failure")  # no-op if another cause came first
        if not control.failure_logged:
            log.error("core.failed", cause=control.cause, exc_info=e)
            control.failure_logged = True
        typer.echo(f"run core failed: {type(e).__name__}: {e}", err=True)
        code = EXIT_FAILED
    return code


@run_app.command("api")
def run_api() -> None:
    """Start the dashboard API."""
    _not_implemented("run api", "3.2")


@app.command("review-now")
def review_now() -> None:
    """Run the Journal Reviewer immediately instead of at its scheduled time."""
    _not_implemented("review-now", "4.3")


@app.command("backtest-signals")
def backtest_signals() -> None:
    """Report signal rule hits and forward returns on persisted bars."""
    _not_implemented("backtest-signals", "1.7")


@app.command("flatten")
def flatten_command(
    config: ConfigOption = Path("config.yaml"),
    reason: Annotated[str | None, typer.Option(help="Recorded with the request.")] = None,
    cancel: Annotated[
        bool, typer.Option("--cancel", help="Cancel a pending request; entries stay paused.")
    ] = False,
    wait_s: Annotated[float, typer.Option(hidden=True)] = 60.0,
) -> None:
    """Pause entries and close all open positions via reduce-only exits."""
    cfg = _load_config(config)
    if not (math.isfinite(wait_s) and wait_s >= 0):  # nan/inf would never end the wait
        _refuse(f"--wait-s must be a finite number >= 0 s, got {wait_s:g}")
    url = cfg.database.url

    async def run() -> tuple[str, str | None, dict[str, Any] | None]:
        engine = db.make_engine(url)
        sessions = db.make_sessionmaker(engine)
        try:
            now = datetime.now(UTC)
            if cancel:
                cancelled = await flatten_ops.cancel_flatten(sessions, now=now)
                if cancelled is None:
                    return "none", None, None
                return "cancelled", cancelled.ts, None
            request, created = await flatten_ops.request_flatten(
                sessions, source="cli", reason=reason, now=now
            )
            note = "created" if created else "pending"
            if not journal_lock.core_running(url):
                return note + ",queued", request.ts, None
            result = await flatten_ops.wait_for_result(sessions, request.ts, wait_s=wait_s)
            return note, request.ts, result
        finally:
            await engine.dispose()

    try:
        state, ts, result = asyncio.run(run())
    except Exception as e:
        typer.echo(f"flatten failed ({type(e).__name__}: {e})", err=True)
        raise typer.Exit(code=1) from None

    if state == "none":
        typer.echo("no flatten request pending")
        return
    if state == "cancelled":
        typer.echo(f"flatten request cancelled ({ts}); entries stay paused")
        return
    if state.startswith("created"):
        typer.echo(f"flatten requested ({ts}); entries paused")
    else:
        typer.echo(f"a flatten request is already pending ({ts})")
    if state.endswith("queued"):
        typer.echo("no core is running: the request is queued until the next run core")
        return
    if result is not None and result.get("flat"):
        typer.echo(f"flat (dust: {json.dumps(result.get('dust'))})")
        return
    if result is not None and result.get("cancelled"):
        typer.echo("flatten cancelled")
        raise typer.Exit(code=1)
    remaining = json.dumps(result.get("remaining")) if result is not None else "no result yet"
    typer.echo(f"still pending after {wait_s:g} s: {remaining}")
    raise typer.Exit(code=1)


# `accept entry` (spec 2026-12-19 5.1). The wait must outlast the request's expiry plus the
# engine I/O budget, so nothing reaches Alpaca after the CLI gave up.
ENTRY_MIN_WAIT_S = operator_ops.ENTRY_REQUEST_MAX_AGE_S + IO_TIMEOUT_S
ENTRY_WAIT_POLL_S = 0.5
_ENTRY_PENDING_STATES = BEFORE_CHECK | {CycleState.RISK_CHECK}
_ENTRY_LIVE_STATES = {CycleState.SUBMITTED, CycleState.FILLED}
_ENTRY_FAILED_ORDERS = {"rejected", "not_submitted"}


def _refuse(message: str) -> NoReturn:
    typer.echo(message, err=True)
    raise typer.Exit(code=2)


def _entry_number(name: str, text: str) -> Decimal:
    try:
        value = Decimal(text)
    except InvalidOperation:
        _refuse(f"{name}: not a number: {text!r}")
    if not value.is_finite():
        _refuse(f"{name}: not a finite number: {text!r}")
    return value


@dataclass(frozen=True)
class _EntryOutcome:
    answer: dict[str, Any] | None  # the own final `dropped` / `expired` answer
    cycle_id: int | None
    cycle_state: str | None
    cycle_reason: str | None
    order_id: int | None
    order_status: str | None
    settled: bool  # the answer is final, or the cycle has left NEW...RISK_CHECK


async def _wait_for_entry(
    sessions: async_sessionmaker[AsyncSession], request_id: str, *, wait_s: float
) -> _EntryOutcome:
    """Poll for the request's answer, then for its cycle to leave NEW...RISK_CHECK, under one
    deadline. Without an own `admitted` answer, the cycle is looked up by request id."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait_s
    cycle_id: int | None = None
    while True:
        async with sessions() as session:
            result = await operator_ops.read_entry_result(session)
            own = result if result is not None and result.get("request_id") == request_id else None
            outcome = own.get("outcome") if own is not None else None
            if outcome in ("dropped", "expired"):
                return _EntryOutcome(own, None, None, None, None, None, settled=True)
            if cycle_id is None:
                answered = own.get("cycle_id") if own is not None else None
                if outcome == "admitted" and isinstance(answered, int):
                    cycle_id = answered
                else:
                    cycle_id = await repo.cycle_for_request(session, request_id)
            cycle = await session.get(Cycle, cycle_id) if cycle_id is not None else None
            if cycle is not None:
                order = await repo.entry_order_for_cycle(session, cycle.id)
                settled = cycle.state not in _ENTRY_PENDING_STATES
                if settled or deadline - loop.time() <= 0:
                    return _EntryOutcome(
                        None,
                        cycle.id,
                        cycle.state,
                        cycle.reject_reason,
                        order.id if order is not None else None,
                        order.status if order is not None else None,
                        settled=settled,
                    )
        remaining = deadline - loop.time()
        if remaining <= 0:
            return _EntryOutcome(None, None, None, None, None, None, settled=False)
        await asyncio.sleep(min(ENTRY_WAIT_POLL_S, remaining))


@accept_app.command("entry")
def accept_entry(
    symbol: Annotated[str, typer.Argument(help="A symbol of the profile's universe.")],
    stop_pct: Annotated[
        str, typer.Option("--stop-pct", help="Stop distance below the entry, 0 < P < 100.")
    ],
    tp_pct: Annotated[str, typer.Option("--tp-pct", help="Target above the entry, Q > 0.")],
    size_fraction: Annotated[
        str, typer.Option("--size-fraction", help="Fraction of the risk size, 0 < F <= 1.")
    ] = "1",
    reason: Annotated[str | None, typer.Option(help="Recorded with the request.")] = None,
    config: ConfigOption = Path("config.yaml"),
    wait_s: Annotated[float, typer.Option(hidden=True)] = 60.0,
) -> None:
    """Ask the running core for one entry (paper only; broker.orders operator or on)."""
    cfg = _load_config(config)
    try:
        profile = load_profile(cfg.strategy)
    except ConfigError as e:
        typer.echo(f"invalid config: {e}", err=True)
        raise typer.Exit(code=1) from None
    if cfg.mode != "paper":
        _refuse(f"refused: mode is {cfg.mode}; operator entries are paper only")
    if cfg.broker.orders == "off":
        _refuse("refused: broker.orders is off")
    if symbol not in profile.universe:
        _refuse(f"{symbol} is not in the profile's universe ({', '.join(profile.universe)})")
    stop = _entry_number("--stop-pct", stop_pct)
    tp = _entry_number("--tp-pct", tp_pct)
    fraction = _entry_number("--size-fraction", size_fraction)
    if not 0 < stop < 100:
        _refuse(f"--stop-pct must be > 0 and < 100, got {stop}")
    if not tp > 0:
        _refuse(f"--tp-pct must be > 0, got {tp}")
    if not 0 < fraction <= 1:
        _refuse(f"--size-fraction must be > 0 and <= 1, got {fraction}")
    if not (math.isfinite(wait_s) and wait_s >= ENTRY_MIN_WAIT_S):  # nan passes a `<` test
        _refuse(f"--wait-s must be a finite number >= {ENTRY_MIN_WAIT_S:g} s, got {wait_s:g}")
    url = cfg.database.url

    async def run() -> tuple[_EntryOutcome, bool | None]:
        engine = db.make_engine(url)
        sessions = db.make_sessionmaker(engine)
        try:
            now, mono = datetime.now(UTC), time.monotonic()
            request = await operator_ops.request_entry(
                sessions,
                symbol=symbol,
                stop_pct=stop,
                tp_pct=tp,
                size_fraction=fraction,
                reason=reason,
                now=now,
                mono=mono,
            )
            outcome = await _wait_for_entry(sessions, request.request_id, wait_s=wait_s)
            cleared = None
            if outcome.answer is None and outcome.cycle_id is None:
                cleared = await operator_ops.clear_own_request(sessions, request.request_id)
            return outcome, cleared
        finally:
            await engine.dispose()

    try:
        outcome, cleared = asyncio.run(run())
    except operator_ops.EntryRequestRefused as e:
        typer.echo(str(e), err=True)
        raise typer.Exit(code=1) from None
    except Exception as e:
        typer.echo(f"accept entry failed ({type(e).__name__}: {e})", err=True)
        raise typer.Exit(code=1) from None

    if outcome.answer is not None:
        typer.echo(f"{outcome.answer.get('outcome')}: {outcome.answer.get('reason')}")
        raise typer.Exit(code=1)
    if outcome.cycle_id is None:
        if cleared:
            typer.echo(f"no answer after {wait_s:g} s: request cleared")
        else:
            typer.echo(f"no answer after {wait_s:g} s: request taken, no result")
        raise typer.Exit(code=1)
    note = f" ({outcome.cycle_reason})" if outcome.cycle_reason else ""
    typer.echo(f"cycle {outcome.cycle_id}: {outcome.cycle_state}{note}")
    if outcome.order_id is None:
        typer.echo("no order row")
    else:
        typer.echo(f"order row {outcome.order_id}: {outcome.order_status}")
    if not outcome.settled:
        typer.echo(f"still in progress after {wait_s:g} s: an order may be live")
    if (
        outcome.settled
        and outcome.cycle_state in _ENTRY_LIVE_STATES
        and outcome.order_status is not None
        and outcome.order_status not in _ENTRY_FAILED_ORDERS
    ):
        return
    raise typer.Exit(code=1)


_KILL_FALLBACK = (
    "To stop trading without a valid config, create the kill file directly: "
    "touch data/control/KILL (or the path set in control.kill_file)."
)


@app.command("kill")
def kill(
    config: ConfigOption = Path("config.yaml"),
    reason: Annotated[str | None, typer.Option(help="Recorded with the kill.")] = None,
    clear: Annotated[bool, typer.Option("--clear", help="Lift an active kill.")] = False,
) -> None:
    """Trigger the kill-switch: stop all new entries (exits stay possible)."""
    try:
        cfg = load_config(config, Settings())
    except ConfigError as e:
        typer.echo(f"invalid config: {e}\n{_KILL_FALLBACK}", err=True)
        raise typer.Exit(code=1) from None
    if clear:
        _clear_kill(cfg)
    else:
        _trigger_kill(cfg, reason)


def _trigger_kill(cfg: AppConfig, reason: str | None) -> None:
    kill_file = cfg.control.kill_file
    now = datetime.now(UTC)
    # Latch first, before any DB setup: engine creation alone can fail (bad path,
    # missing driver), and that must never prevent the kill.
    try:
        record = write_kill_file(kill_file, source="cli", reason=reason, now=now)
    except OSError as e:
        typer.echo(f"KILL NOT ACTIVE: cannot write {kill_file}: {e}\n{_KILL_FALLBACK}", err=True)
        raise typer.Exit(code=1) from None
    typer.echo(f"KILL active: {kill_file}")

    async def record_in_db() -> None:
        engine = db.make_engine(cfg.database.url)
        sessions = db.make_sessionmaker(engine)
        bus = EventBus(sessions)
        try:
            await record_kill(sessions, bus, record, now)
        finally:
            await bus.close()
            await engine.dispose()

    try:
        asyncio.run(record_in_db())
    except Exception as e:
        typer.echo(
            f"warning: database not updated ({type(e).__name__}: {e}); "
            "the kill file alone stops trading.",
            err=True,
        )


def _clear_kill(cfg: AppConfig) -> None:
    kill_file = cfg.control.kill_file

    async def clear() -> ClearResult:
        engine = db.make_engine(cfg.database.url)
        sessions = db.make_sessionmaker(engine)
        bus = EventBus(sessions)
        try:
            return await clear_kill(kill_file, sessions, bus, source="cli")
        finally:
            await bus.close()
            await engine.dispose()

    try:
        result = asyncio.run(clear())
    except Exception as e:
        typer.echo(
            f"clear failed ({type(e).__name__}: {e}); kill is still active: {kill_file}",
            err=True,
        )
        raise typer.Exit(code=1) from None
    if not result.file_removed:
        typer.echo(f"a newer kill was triggered during the clear; still active: {kill_file}")
        raise typer.Exit(code=1)
    typer.echo(f"kill cleared: removed {kill_file} and control_state.kill")


def _load_config(path: Path) -> AppConfig:
    try:
        return load_config(path, Settings())
    except ConfigError as e:
        typer.echo(f"invalid config: {e}", err=True)
        raise typer.Exit(code=1) from None


@app.command("check-config")
def check_config(config: ConfigOption = Path("config.yaml")) -> None:
    """Validate config.yaml, env and the strategy profile; print the profile hash."""
    cfg = _load_config(config)
    try:
        profile = load_profile(cfg.strategy)
    except ConfigError as e:
        typer.echo(f"invalid config: {e}", err=True)
        raise typer.Exit(code=1) from None
    typer.echo(f"mode: {cfg.mode}")
    typer.echo(f"orders: {cfg.broker.orders}")
    typer.echo(f"profile: {profile.name} ({len(profile.signal_rules)} signal rules)")
    typer.echo(f"hash: {profile.hash}")


@db_app.command("upgrade")
def db_upgrade(config: ConfigOption = Path("config.yaml")) -> None:
    """Apply all pending migrations to the configured database."""
    url = _load_config(config).database.url
    db.upgrade(url)
    typer.echo(f"database at head ({db.current_revision(url)})")
