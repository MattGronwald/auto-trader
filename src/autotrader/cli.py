"""`autotrader` command line (SPEC §11).

Commands that are stubs until their work package lands exit with code 2, so an operator
never mistakes an unimplemented command for a successful one.
"""

import asyncio
import json
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Any, NoReturn

import structlog
import typer

from autotrader.broker.alpaca import AlpacaBroker
from autotrader.broker.alpaca_data import AlpacaBarSource
from autotrader.cli_repair import repair_app
from autotrader.core import flatten as flatten_ops
from autotrader.core import lock as journal_lock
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
from autotrader.journal import db

log = structlog.get_logger(__name__)

app = typer.Typer(help="Automated, agent-based crypto trading PoC.", no_args_is_help=True)
run_app = typer.Typer(help="Run a long-lived process.", no_args_is_help=True)
app.add_typer(run_app, name="run")
db_app = typer.Typer(help="Database migrations.", no_args_is_help=True)
app.add_typer(db_app, name="db")
app.add_typer(repair_app, name="repair")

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
                connect_broker=AlpacaBroker.connect,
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
