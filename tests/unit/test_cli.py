import asyncio
import io
import json
import subprocess
import sys
import threading
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import structlog
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from typer.testing import CliRunner

import autotrader.cli as cli_module
from autotrader.broker.alpaca import AlpacaBroker
from autotrader.cli import _run_core_process, app
from autotrader.core import flatten as flatten_ops
from autotrader.core import lock as journal_lock
from autotrader.core import runtime as core_runtime
from autotrader.core.config import Settings, load_config, load_profile
from autotrader.core.logging import configure_logging
from autotrader.core.shutdown import ShutdownControl, Watchdog
from autotrader.journal import db, repo
from autotrader.journal.models import ControlState, Strategy

runner = CliRunner()
REPO = Path(__file__).resolve().parents[2]


def test_help_lists_all_spec_commands() -> None:
    result = runner.invoke(app, ["--help"])

    assert result.exit_code == 0
    for command in ("run", "review-now", "backtest-signals", "flatten", "kill"):
        assert command in result.output


def test_run_help_lists_core_and_api() -> None:
    result = runner.invoke(app, ["run", "--help"])

    assert result.exit_code == 0
    assert "core" in result.output
    assert "api" in result.output


@pytest.mark.parametrize(
    "args",
    [
        ["run", "api"],
        ["review-now"],
        ["backtest-signals"],
    ],
)
def test_stub_commands_fail_loudly(args: list[str]) -> None:
    # A stub must never look like success: an operator running a command
    # before it is implemented has to see that nothing happened.
    result = runner.invoke(app, args)

    assert result.exit_code == 2
    assert "not implemented" in result.output


def test_check_config_reports_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(REPO)
    monkeypatch.delenv("ALPACA_PAPER", raising=False)

    result = runner.invoke(app, ["check-config"])

    assert result.exit_code == 0, result.output
    assert "mode: paper" in result.output
    assert "orders: off" in result.output
    assert "profile: fast_momentum_v1" in result.output
    assert "hash: " in result.output


def test_check_config_fails_on_invalid_file(tmp_path: Path) -> None:
    bad = tmp_path / "config.yaml"
    bad.write_text("mode: sideways\n")

    result = runner.invoke(app, ["check-config", "--config", str(bad)])

    assert result.exit_code == 1
    assert "config.yaml" in result.output


def test_check_config_reports_bad_database_url(tmp_path: Path) -> None:
    config = tmp_path / "config.yaml"
    config.write_text(
        (REPO / "config.yaml")
        .read_text()
        .replace("url: sqlite+aiosqlite:///data/autotrader.db", "url: not-a-db-url")
    )

    result = runner.invoke(app, ["check-config", "--config", str(config)])

    assert result.exit_code == 1
    assert "invalid config" in result.output
    assert "database.url" in result.output


def test_db_upgrade_creates_schema(tmp_path: Path) -> None:
    config = tmp_path / "config.yaml"
    text = (
        (REPO / "config.yaml")
        .read_text()
        .replace("strategy: strategies/", f"strategy: {REPO}/strategies/")
    )
    config.write_text(text)

    result = runner.invoke(app, ["db", "upgrade", "--config", str(config)])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "data" / "autotrader.db").is_file()  # resolved against config dir
    assert "at head" in result.output


def test_log_level_option_configures_json_logging(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr("autotrader.cli.configure_logging", lambda level: calls.append(level))

    result = runner.invoke(app, ["--log-level", "debug", "review-now"])

    assert result.exit_code == 2  # still a stub
    assert calls == ["debug"]


def test_invalid_log_level_rejected() -> None:
    result = runner.invoke(app, ["--log-level", "loud", "flatten"])

    assert result.exit_code == 2
    assert "loud" in result.output


def _tmp_config(tmp_path: Path) -> Path:
    config = tmp_path / "config.yaml"
    config.write_text(
        (REPO / "config.yaml")
        .read_text()
        .replace("strategy: strategies/", f"strategy: {REPO}/strategies/")
    )
    return config


def test_kill_and_clear(tmp_path: Path) -> None:
    config = _tmp_config(tmp_path)
    assert runner.invoke(app, ["db", "upgrade", "-c", str(config)]).exit_code == 0
    kill_file = tmp_path / "data" / "control" / "KILL"

    killed = runner.invoke(app, ["kill", "-c", str(config), "--reason", "manual test"])

    assert killed.exit_code == 0, killed.output
    assert kill_file.exists()
    assert "KILL" in killed.output

    cleared = runner.invoke(app, ["kill", "--clear", "-c", str(config)])

    assert cleared.exit_code == 0, cleared.output
    assert not kill_file.exists()


def test_kill_works_without_database(tmp_path: Path) -> None:
    # No `db upgrade`: the DB write fails, but the kill file still stops trading.
    config = _tmp_config(tmp_path)

    result = runner.invoke(app, ["kill", "-c", str(config)])

    assert result.exit_code == 0
    assert (tmp_path / "data" / "control" / "KILL").exists()
    assert "database" in result.output.lower()


def test_kill_with_invalid_config_points_to_touch_fallback(tmp_path: Path) -> None:
    bad = tmp_path / "config.yaml"
    bad.write_text("mode: sideways\n")

    result = runner.invoke(app, ["kill", "-c", str(bad)])

    assert result.exit_code == 1
    assert "touch" in result.output


def test_kill_survives_engine_init_failure(tmp_path: Path) -> None:
    # P1: engine creation ran before the file write, so a broken DB path stopped the kill.
    config = _tmp_config(tmp_path)
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "blocker").write_text("a file where a directory should be")
    text = config.read_text().replace(
        "url: sqlite+aiosqlite:///data/autotrader.db",
        "url: sqlite+aiosqlite:///data/blocker/autotrader.db",
    )
    config.write_text(text)

    result = runner.invoke(app, ["kill", "-c", str(config)])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "data" / "control" / "KILL").exists()
    assert "database" in result.output.lower()


def test_kill_survives_missing_db_driver(tmp_path: Path) -> None:
    config = _tmp_config(tmp_path)
    text = config.read_text().replace(
        "url: sqlite+aiosqlite:///data/autotrader.db",
        "url: postgresql+nosuchdriver://u@localhost/x",
    )
    config.write_text(text)

    result = runner.invoke(app, ["kill", "-c", str(config)])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "data" / "control" / "KILL").exists()


def test_failed_clear_exits_nonzero_and_keeps_kill(tmp_path: Path) -> None:
    config = _tmp_config(tmp_path)
    kill_file = tmp_path / "data" / "control" / "KILL"
    kill_file.parent.mkdir(parents=True)
    kill_file.touch()  # file-only kill; DB never migrated -> clear's DB write fails

    result = runner.invoke(app, ["kill", "--clear", "-c", str(config)])

    assert result.exit_code == 1
    assert kill_file.exists()
    assert "still active" in result.output


def test_kill_fails_loudly_if_the_file_cannot_be_written(tmp_path: Path) -> None:
    config = _tmp_config(tmp_path)
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "control").write_text("not a directory")

    result = runner.invoke(app, ["kill", "-c", str(config)])

    assert result.exit_code == 1
    assert "NOT" in result.output


def test_run_core_with_invalid_config_exits_1(tmp_path: Path) -> None:
    bad = tmp_path / "config.yaml"
    bad.write_text("mode: sideways\n")

    result = runner.invoke(app, ["run", "core", "-c", str(bad)])

    assert result.exit_code == 1
    assert "invalid config" in result.output


HOLD = """
import sys
from autotrader.core.lock import acquire
lock = acquire(sys.argv[1], wait_s=0)
print("held", flush=True)
sys.stdin.readline()
"""


class Spy:
    def __init__(self, result: Any = None) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.result = result

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        self.calls.append(args)
        return self.result


class FakeThread:
    def __init__(self, target: Callable[[], None]) -> None:
        self.target = target
        self.daemon = False
        self.started = False

    def start(self) -> None:
        self.started = True


class Threads:
    def __init__(self) -> None:
        self.made: list[FakeThread] = []

    def __call__(self, target: Callable[[], None]) -> FakeThread:
        thread = FakeThread(target)
        self.made.append(thread)
        return thread


class Locks:
    """Real acquire, released when the test ends (production never releases early)."""

    def __init__(self) -> None:
        self.held: list[journal_lock.JournalLock] = []

    def __call__(self, url: str, **kwargs: Any) -> journal_lock.JournalLock:
        self.held.append(journal_lock.acquire(url, **kwargs))
        return self.held[-1]

    def release(self) -> None:
        for held in self.held:
            held.release()


def _fast_config(tmp_path: Path) -> Path:
    path = _tmp_config(tmp_path)
    path.write_text(path.read_text().replace("timeout_s: 30", "timeout_s: 0.1"))
    return path


def test_losing_core_never_migrates_or_opens_the_journal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("autotrader.core.shutdown.WATCHDOG_GRACE_S", 0.0)
    cfg = load_config(_fast_config(tmp_path), Settings(_env_file=None))
    proc = subprocess.Popen(  # noqa: S603  (fixed argv: this interpreter + a constant script)
        [sys.executable, "-c", HOLD, cfg.database.url],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None and proc.stdin is not None
    assert proc.stdout.readline().strip() == "held"
    upgrade, make_source, run = Spy(), Spy(), Spy(0)
    try:
        code = _run_core_process(
            cfg,
            Settings(_env_file=None),
            load_profile(cfg.strategy),
            install=Spy(),
            upgrade=upgrade,
            make_source=make_source,
            run=run,
        )
    finally:
        proc.stdin.close()
        proc.wait(timeout=10)
        proc.stdout.close()
    assert code == 1
    assert upgrade.calls == [] and make_source.calls == [] and run.calls == []


def test_signal_during_migration_arms_the_watchdog_and_skips_startup(tmp_path: Path) -> None:
    configure_logging(stream=io.StringIO())  # an earlier CliRunner test left a closed stdout
    cfg = load_config(_tmp_config(tmp_path), Settings(_env_file=None))
    locks = Locks()
    threads = Threads()
    handlers: list[Any] = []
    now = [100.0]
    dog = Watchdog(thread_factory=threads, clock=lambda: now[0], exit=Spy(), stderr=io.StringIO())

    def upgrade(url: str) -> None:
        from autotrader.journal import db

        db.upgrade(url)
        handlers[0](2, None)  # SIGINT arrives during the migration

    class Source:
        stopped = False

        async def stop(self) -> None:
            Source.stopped = True

    code = _run_core_process(
        cfg,
        Settings(_env_file=None),
        load_profile(cfg.strategy),
        watchdog=dog,
        install=handlers.append,
        upgrade=upgrade,
        make_source=lambda settings, symbols: Source(),
        acquire=locks,
    )
    locks.release()

    assert code == 0
    assert len(threads.made) == 1 and threads.made[0].started
    now[0] = 134.4
    assert dog.poll() is False
    now[0] = 134.5  # exit by T + 5 = 35, less the log wait
    assert dog.poll() is True
    assert Source.stopped


def test_failure_inside_run_exits_1_and_leaves_the_watchdog_armed(tmp_path: Path) -> None:
    cfg = load_config(_tmp_config(tmp_path), Settings(_env_file=None))
    locks = Locks()
    threads = Threads()
    order: list[str] = []

    def run(coro: Coroutine[Any, Any, int]) -> int:
        coro.close()
        order.append("run")
        raise RuntimeError("stream died")

    code = _run_core_process(
        cfg,
        Settings(_env_file=None),
        load_profile(cfg.strategy),
        watchdog=Watchdog(thread_factory=threads, exit=Spy()),
        install=Spy(),
        upgrade=Spy(),
        make_source=Spy(),
        run=run,
        acquire=locks,
    )
    locks.release()

    assert code == 1
    assert order == ["run"]
    assert len(threads.made) == 1 and threads.made[0].started  # pre-started; never cancelled


def test_cli_starts_the_watchdog_before_installing_the_signal_handler(tmp_path: Path) -> None:
    cfg = load_config(_tmp_config(tmp_path), Settings(_env_file=None))
    locks = Locks()
    dog = Watchdog(thread_factory=Threads(), exit=Spy())
    seen: list[bool] = []

    def install(handler: Any) -> None:
        seen.append(dog.started)

    _run_core_process(
        cfg,
        Settings(_env_file=None),
        load_profile(cfg.strategy),
        watchdog=dog,
        install=install,
        upgrade=Spy(),
        make_source=Spy(),
        run=lambda coro: (coro.close(), 0)[1],
        acquire=locks,
    )
    locks.release()

    assert seen == [True]


@pytest.mark.parametrize(("orders", "enabled"), [("off", False), ("operator", True), ("on", True)])
def test_run_core_process_passes_orders_enabled_to_connect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, orders: str, enabled: bool
) -> None:
    """Spec 2026-12-19 4: `run core` connects with `orders_enabled = broker.orders != "off"`."""
    cfg = load_config(_tmp_config(tmp_path), Settings(_env_file=None))
    cfg = cfg.model_copy(update={"broker": cfg.broker.model_copy(update={"orders": orders})})
    settings = Settings(_env_file=None)
    connects: list[tuple[Any, dict[str, Any]]] = []

    async def connect(*args: Any, **kwargs: Any) -> str:
        connects.append((args, kwargs))
        return "broker"

    async def run_core(*args: Any, connect_broker: Any, **kwargs: Any) -> int:
        assert await connect_broker(settings) == "broker"
        return 0

    monkeypatch.setattr(AlpacaBroker, "connect", connect)
    monkeypatch.setattr(core_runtime, "run_core", run_core)
    locks = Locks()
    code = _run_core_process(
        cfg,
        settings,
        load_profile(cfg.strategy),
        watchdog=Watchdog(thread_factory=Threads(), exit=Spy()),
        install=Spy(),
        upgrade=Spy(),
        make_source=Spy(),
        acquire=locks,
    )
    locks.release()

    assert code == 0
    assert connects == [((settings,), {"orders_enabled": enabled})]


def test_ctrl_c_while_waiting_for_the_lock_exits_130(tmp_path: Path) -> None:
    cfg = load_config(_tmp_config(tmp_path), Settings(_env_file=None))
    upgrade = Spy()

    def interrupted(url: str, **kwargs: Any) -> Any:
        raise KeyboardInterrupt

    code = _run_core_process(
        cfg,
        Settings(_env_file=None),
        load_profile(cfg.strategy),
        install=Spy(),
        upgrade=upgrade,
        acquire=interrupted,
    )

    assert code == 130 and upgrade.calls == []


def _core_failed(buf: io.StringIO) -> list[dict[str, Any]]:
    lines = [json.loads(ln) for ln in buf.getvalue().splitlines() if ln.startswith("{")]
    return [ln for ln in lines if ln["event"] == "core.failed"]


def test_startup_failure_before_run_core_is_logged_as_core_failed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    buf = io.StringIO()
    configure_logging(stream=buf)
    cfg = load_config(_tmp_config(tmp_path), Settings(_env_file=None))
    locks = Locks()

    def upgrade(url: str) -> None:
        raise RuntimeError("migration broke")

    code = _run_core_process(
        cfg,
        Settings(_env_file=None),
        load_profile(cfg.strategy),
        watchdog=Watchdog(thread_factory=Threads(), exit=Spy()),
        install=Spy(),
        upgrade=upgrade,
        make_source=Spy(),
        run=Spy(0),
        acquire=locks,
    )
    locks.release()

    assert code == 1
    (failed,) = _core_failed(buf)
    assert failed["cause"] == "startup_failure"
    assert "migration broke" in failed["exception"] and "Traceback" in failed["exception"]
    assert capsys.readouterr().err == "run core failed: RuntimeError: migration broke\n"


def test_failure_run_core_already_logged_is_not_logged_twice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    buf = io.StringIO()
    configure_logging(stream=buf)
    cfg = load_config(_tmp_config(tmp_path), Settings(_env_file=None))
    locks = Locks()

    async def run_core(*args: Any, control: ShutdownControl, **kwargs: Any) -> int:
        control.begin("stream_death")
        error = ConnectionError("stream died")
        # As the real run_core does: it logs core.failed itself, marks it, then re-raises.
        structlog.get_logger("autotrader.core.runtime").error(
            "core.failed", cause=control.cause, exc_info=error
        )
        control.failure_logged = True
        raise error

    monkeypatch.setattr("autotrader.core.runtime.run_core", run_core)
    code = _run_core_process(
        cfg,
        Settings(_env_file=None),
        load_profile(cfg.strategy),
        watchdog=Watchdog(thread_factory=Threads(), exit=Spy()),
        install=Spy(),
        upgrade=Spy(),
        make_source=Spy(),
        acquire=locks,
    )
    locks.release()

    assert code == 1
    (failed,) = _core_failed(buf)  # run_core's line only: the CLI adds no second one
    assert failed["cause"] == "stream_death"


def test_failure_after_an_earlier_stop_request_is_logged_once(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    buf = io.StringIO()
    configure_logging(stream=buf)
    cfg = load_config(_tmp_config(tmp_path), Settings(_env_file=None))
    locks = Locks()
    handlers: list[Any] = []
    run = Spy(0)

    def upgrade(url: str) -> None:
        handlers[0](2, None)  # SIGINT arrives during the migration ...
        raise RuntimeError("migration broke")  # ... which then fails

    code = _run_core_process(
        cfg,
        Settings(_env_file=None),
        load_profile(cfg.strategy),
        watchdog=Watchdog(thread_factory=Threads(), exit=Spy(), stderr=io.StringIO()),
        install=handlers.append,
        upgrade=upgrade,
        make_source=Spy(),
        run=run,
        acquire=locks,
    )
    locks.release()

    assert code == 1 and run.calls == []
    (failed,) = _core_failed(buf)
    assert failed["cause"] == "signal"  # the first cause stands; the failure is still logged
    assert "migration broke" in failed["exception"] and "Traceback" in failed["exception"]
    assert capsys.readouterr().err == "run core failed: RuntimeError: migration broke\n"


def test_engine_failure_inside_run_core_exits_1_with_a_one_line_summary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    buf = io.StringIO()
    configure_logging(stream=buf)
    cfg = load_config(_tmp_config(tmp_path), Settings(_env_file=None))
    locks = Locks()

    def make_engine(url: str) -> Any:
        raise RuntimeError("no engine")

    monkeypatch.setattr("autotrader.core.runtime.make_engine", make_engine)
    code = _run_core_process(
        cfg,
        Settings(_env_file=None),
        load_profile(cfg.strategy),
        watchdog=Watchdog(thread_factory=Threads(), exit=Spy()),
        install=Spy(),
        upgrade=Spy(),
        make_source=Spy(),
        acquire=locks,
    )
    locks.release()

    assert code == 1
    assert capsys.readouterr().err == "run core failed: RuntimeError: no engine\n"
    (failed,) = _core_failed(buf)
    assert failed["cause"] == "startup_failure" and "no engine" in failed["exception"]


def _read_flatten_state(config: Path) -> tuple[dict[str, Any] | None, Any, dict[str, Any] | None]:
    cfg = load_config(config, Settings(_env_file=None))

    async def read() -> tuple[dict[str, Any] | None, Any, dict[str, Any] | None]:
        engine = db.make_engine(cfg.database.url)
        sessions = db.make_sessionmaker(engine)
        try:
            async with sessions() as session:
                request = await repo.get_control(session, "flatten_requested")
                paused = await repo.get_control(session, "paused")
                result = await repo.get_control(session, "flatten_result")
            return request, paused, result
        finally:
            await engine.dispose()

    return asyncio.run(read())


def test_flatten_without_a_core_queues_the_request_and_pauses(tmp_path: Path) -> None:
    config = _tmp_config(tmp_path)
    assert runner.invoke(app, ["db", "upgrade", "-c", str(config)]).exit_code == 0

    result = runner.invoke(app, ["flatten", "-c", str(config), "--reason", "test"])

    assert result.exit_code == 0, result.output
    assert "queued" in result.output
    request, paused, _ = _read_flatten_state(config)
    assert request is not None and request["reason"] == "test" and paused is True


def test_flatten_with_a_running_core_waits_and_reports_pending(tmp_path: Path) -> None:
    config = _tmp_config(tmp_path)
    runner.invoke(app, ["db", "upgrade", "-c", str(config)])
    cfg = load_config(config, Settings(_env_file=None))
    held = journal_lock.acquire(cfg.database.url, wait_s=0)  # stands in for a core
    try:
        result = runner.invoke(app, ["flatten", "-c", str(config), "--wait-s", "0"])
    finally:
        held.release()
    assert result.exit_code == 1
    assert "pending" in result.output


@pytest.mark.parametrize("wait", ["nan", "inf", "-1"])
def test_flatten_bad_wait_refused_before_writing_exits_2(tmp_path: Path, wait: str) -> None:
    config = _tmp_config(tmp_path)
    runner.invoke(app, ["db", "upgrade", "-c", str(config)])

    result = runner.invoke(app, ["flatten", "-c", str(config), "--wait-s", wait])

    assert result.exit_code == 2
    assert "--wait-s must be a finite number >= 0 s" in result.output
    assert _read_flatten_state(config) == (None, None, None)


def test_flatten_cancel_clears_the_request_and_keeps_the_pause(tmp_path: Path) -> None:
    config = _tmp_config(tmp_path)
    runner.invoke(app, ["db", "upgrade", "-c", str(config)])
    assert runner.invoke(app, ["flatten", "-c", str(config)]).exit_code == 0

    cancelled = runner.invoke(app, ["flatten", "-c", str(config), "--cancel"])
    again = runner.invoke(app, ["flatten", "-c", str(config), "--cancel"])

    assert cancelled.exit_code == 0 and "cancelled" in cancelled.output
    assert again.exit_code == 0 and "no flatten request" in again.output
    request, paused, result = _read_flatten_state(config)
    assert request is None and paused is True
    assert result is not None and result["cancelled"] is True


def test_flatten_twice_keeps_the_first_request(tmp_path: Path) -> None:
    config = _tmp_config(tmp_path)
    runner.invoke(app, ["db", "upgrade", "-c", str(config)])
    runner.invoke(app, ["flatten", "-c", str(config), "--reason", "first"])
    first, _, _ = _read_flatten_state(config)

    second = runner.invoke(app, ["flatten", "-c", str(config), "--reason", "second"])

    assert second.exit_code == 0 and "already pending" in second.output
    kept, _, _ = _read_flatten_state(config)
    assert kept == first


def _flatten_with_a_core_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: dict[str, Any]
) -> Any:
    """Run `flatten` against a core that looks running; the core's result is `outcome`
    plus the request's own ts."""
    config = _tmp_config(tmp_path)
    runner.invoke(app, ["db", "upgrade", "-c", str(config)])

    async def result(_sessions: Any, request_ts: str, *, wait_s: float) -> dict[str, Any]:
        return {"request_ts": request_ts, **outcome}

    monkeypatch.setattr(journal_lock, "core_running", lambda _url: True)
    monkeypatch.setattr(flatten_ops, "wait_for_result", result)
    return runner.invoke(app, ["flatten", "-c", str(config)])


def test_flatten_reports_flat_with_the_dust_and_exits_0(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = _flatten_with_a_core_result(
        tmp_path, monkeypatch, {"flat": True, "dust": {"BTC/USD": "0.00005"}}
    )

    assert result.exit_code == 0, result.output
    assert 'flat (dust: {"BTC/USD": "0.00005"})' in result.output


def test_flatten_cancelled_while_waiting_exits_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = _flatten_with_a_core_result(tmp_path, monkeypatch, {"flat": False, "cancelled": True})

    assert result.exit_code == 1
    assert "flatten cancelled" in result.output
    assert "still pending" not in result.output


# --- accept entry (spec 2026-12-19 5.1) ------------------------------------------------

ENTRY = ["accept", "entry", "BTC/USD", "--stop-pct", "2", "--tp-pct", "4"]


def _entry_config(tmp_path: Path, *, orders: str = "operator", instance: bool = True) -> Path:
    """A migrated journal with a registered strategy and (by default) a core instance id."""
    config = _tmp_config(tmp_path)
    config.write_text(config.read_text().replace('orders: "off"', f'orders: "{orders}"'))
    assert runner.invoke(app, ["db", "upgrade", "-c", str(config)]).exit_code == 0
    cfg = load_config(config, Settings(_env_file=None))
    profile = load_profile(cfg.strategy)

    async def seed() -> None:
        engine = db.make_engine(cfg.database.url)
        try:
            async with db.make_sessionmaker(engine)() as session:
                await repo.register_strategy(session, profile, "y")
                if instance:
                    await repo.set_control(session, "core_instance", "core-1")
        finally:
            await engine.dispose()

    asyncio.run(seed())
    return config


def _entry_state(config: Path) -> tuple[Any, Any]:
    cfg = load_config(config, Settings(_env_file=None))

    async def read() -> tuple[Any, Any]:
        engine = db.make_engine(cfg.database.url)
        try:
            async with db.make_sessionmaker(engine)() as session:
                return (
                    await repo.get_control(session, "entry_requested"),
                    await repo.get_control(session, "entry_result"),
                )
        finally:
            await engine.dispose()

    return asyncio.run(read())


Act = Callable[["FakeEntryCore", AsyncSession, str], Coroutine[Any, Any, None]]


class FakeEntryCore:
    """Stands in for `run core`: takes the CLI's request from a background thread (set it to
    null, write `taken`), then runs `act` with the request id, as `OperatorEntries` would."""

    def __init__(self, config: Path, act: Act) -> None:
        self.url = load_config(config, Settings(_env_file=None)).database.url
        self.act = act
        self.release = threading.Event()  # an act holding a transition waits for it
        self.error: BaseException | None = None
        self.thread = threading.Thread(target=self._main, daemon=True)

    def __enter__(self) -> "FakeEntryCore":
        self.thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release.set()
        self.thread.join(timeout=10)
        if self.error is not None:
            raise self.error

    def _main(self) -> None:
        try:
            asyncio.run(self._run())
        except BaseException as e:
            self.error = e

    async def _run(self) -> None:
        engine = db.make_engine(self.url)
        sessions = db.make_sessionmaker(engine)
        try:
            for _ in range(500):
                async with sessions() as session:
                    request = await repo.get_control(session, "entry_requested")
                    if request is not None:
                        taken = {"request_id": request["request_id"], "outcome": "taken"}
                        await session.merge(ControlState(key="entry_requested", value=None))
                        await session.merge(ControlState(key="entry_result", value=taken))
                        await session.commit()
                        await self.act(self, session, request["request_id"])
                        return
                await asyncio.sleep(0.02)
            raise TimeoutError("no entry request")
        finally:
            await engine.dispose()

    async def wait_release(self) -> None:
        await asyncio.to_thread(self.release.wait, 10)


async def _answer(session: AsyncSession, request_id: str, outcome: str, **extra: Any) -> None:
    value = {"request_id": request_id, "outcome": outcome, **extra}
    await repo.set_control(session, "entry_result", value)


async def _operator_cycle(
    session: AsyncSession, request_id: str, state: str, *, order: str | None, reason: str = ""
) -> int:
    strategy_id = await session.scalar(select(Strategy.id))
    assert strategy_id is not None
    row = await repo.insert_cycle(
        session,
        strategy_id=strategy_id,
        symbol="BTC/USD",
        rule_id="operator",
        signal_features={"_request_id": request_id},
        state=state,
        now=datetime.now(UTC),
    )
    row.reject_reason = reason or None
    await session.commit()
    if order is not None:
        await repo.insert_order(
            session,
            cycle_id=row.id,
            client_order_id=None,
            symbol="BTC/USD",
            mode="paper",
            type_="limit",
            side="buy",
            qty=Decimal("0.001"),
            limit_price=Decimal(100),
            stop_price=Decimal(98),
            tp_price=Decimal(104),
            status=order,
            now=datetime.now(UTC),
        )
    return row.id


def _fast_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_module, "ENTRY_MIN_WAIT_S", 0.0)
    monkeypatch.setattr(cli_module, "ENTRY_WAIT_POLL_S", 0.05)


@pytest.mark.parametrize(
    "args",
    [
        ["DOGE/USD", "--stop-pct", "2", "--tp-pct", "4"],
        ["BTC/USD", "--stop-pct", "0", "--tp-pct", "4"],
        ["BTC/USD", "--stop-pct", "100", "--tp-pct", "4"],
        ["BTC/USD", "--stop-pct", "abc", "--tp-pct", "4"],
        ["BTC/USD", "--stop-pct", "2", "--tp-pct", "0"],
        ["BTC/USD", "--stop-pct", "2", "--tp-pct", "NaN"],
        ["BTC/USD", "--stop-pct", "2", "--tp-pct", "4", "--size-fraction", "1.5"],
        ["BTC/USD", "--stop-pct", "2", "--tp-pct", "4", "--size-fraction", "0"],
    ],
)
def test_accept_bad_input_exits_2_and_writes_nothing(tmp_path: Path, args: list[str]) -> None:
    config = _entry_config(tmp_path)

    result = runner.invoke(app, ["accept", "entry", *args, "-c", str(config)])

    assert result.exit_code == 2, result.output
    assert _entry_state(config) == (None, None)


def test_accept_refused_with_orders_off_exits_2(tmp_path: Path) -> None:
    config = _entry_config(tmp_path, orders="off")

    result = runner.invoke(app, [*ENTRY, "-c", str(config)])

    assert result.exit_code == 2
    assert "broker.orders is off" in result.output
    assert _entry_state(config) == (None, None)


def test_accept_refused_outside_paper_mode_exits_2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`mode: live` with orders off is a config load_config accepts; the mode check comes first."""
    config = _entry_config(tmp_path, orders="off")
    config.write_text(config.read_text().replace("mode: paper", "mode: live", 1))
    monkeypatch.chdir(tmp_path)  # no .env
    monkeypatch.setenv("ALLOW_LIVE", "1")
    monkeypatch.setenv("ALPACA_PAPER", "false")

    result = runner.invoke(app, [*ENTRY, "-c", str(config)])

    assert result.exit_code == 2
    assert "mode is live" in result.output
    assert "broker.orders is off" not in result.output


def test_accept_wait_below_minimum_refused_exits_2(tmp_path: Path) -> None:
    config = _entry_config(tmp_path)

    result = runner.invoke(app, [*ENTRY, "-c", str(config), "--wait-s", "39"])

    assert result.exit_code == 2
    assert "40 s" in result.output
    assert _entry_state(config) == (None, None)


@pytest.mark.parametrize("wait", ["nan", "inf"])
def test_accept_non_finite_wait_refused_exits_2(tmp_path: Path, wait: str) -> None:
    config = _entry_config(tmp_path)

    result = runner.invoke(app, [*ENTRY, "-c", str(config), "--wait-s", wait])

    assert result.exit_code == 2
    assert f"--wait-s must be a finite number >= 40 s, got {wait}" in result.output
    assert _entry_state(config) == (None, None)


def test_accept_no_core_instance_exits_1(tmp_path: Path) -> None:
    config = _entry_config(tmp_path, instance=False)

    result = runner.invoke(app, [*ENTRY, "-c", str(config)])

    assert result.exit_code == 1
    assert "no core has run against this journal" in result.output
    assert _entry_state(config) == (None, None)


def test_accept_pending_request_exits_1(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = _entry_config(tmp_path)
    _fast_wait(monkeypatch)
    first = runner.invoke(app, [*ENTRY, "-c", str(config), "--wait-s", "0"])
    pending, _ = _entry_state(config)
    assert first.exit_code == 1 and pending is None  # timed out, cleared its own request

    async def stay_pending(core: FakeEntryCore, session: AsyncSession, request_id: str) -> None:
        return None

    cfg = load_config(config, Settings(_env_file=None))

    async def put() -> None:
        engine = db.make_engine(cfg.database.url)
        try:
            async with db.make_sessionmaker(engine)() as session:
                await repo.set_control(
                    session, "entry_requested", {"request_id": "x", "ts": "2026-12-19T10:00:00"}
                )
        finally:
            await engine.dispose()

    asyncio.run(put())
    result = runner.invoke(app, [*ENTRY, "-c", str(config)])

    assert result.exit_code == 1
    assert "an entry request is pending (ts 2026-12-19T10:00:00)" in result.output
    assert _entry_state(config)[0] == {"request_id": "x", "ts": "2026-12-19T10:00:00"}


def test_accept_dropped_answer_prints_reason_exits_1(tmp_path: Path) -> None:
    config = _entry_config(tmp_path)

    async def drop(core: FakeEntryCore, session: AsyncSession, request_id: str) -> None:
        await _answer(session, request_id, "dropped", reason="gate: paused")

    with FakeEntryCore(config, drop):
        result = runner.invoke(app, [*ENTRY, "-c", str(config)])

    assert result.exit_code == 1
    assert "dropped: gate: paused" in result.output


def test_accept_admitted_filled_with_order_row_exits_0(tmp_path: Path) -> None:
    config = _entry_config(tmp_path)
    seen: dict[str, int] = {}

    async def fill(core: FakeEntryCore, session: AsyncSession, request_id: str) -> None:
        seen["cycle"] = await _operator_cycle(session, request_id, "FILLED", order="filled")
        await _answer(session, request_id, "admitted", cycle_id=seen["cycle"])

    with FakeEntryCore(config, fill):
        result = runner.invoke(app, [*ENTRY, "-c", str(config)])

    assert result.exit_code == 0, result.output
    assert f"cycle {seen['cycle']}: FILLED" in result.output
    assert "order row 1: filled" in result.output


def test_accept_submitted_cycle_with_not_submitted_row_exits_1(tmp_path: Path) -> None:
    """The runner commits SUBMITTED before REJECTED: the CLI sees SUBMITTED while the core
    holds the second transition, and judges from the order row."""
    config = _entry_config(tmp_path)

    async def not_submitted(core: FakeEntryCore, session: AsyncSession, request_id: str) -> None:
        cycle_id = await _operator_cycle(session, request_id, "SUBMITTED", order="not_submitted")
        await _answer(session, request_id, "admitted", cycle_id=cycle_id)
        await core.wait_release()
        await repo.transition_cycle(
            session, cycle_id, from_state="SUBMITTED", to_state="REJECTED", now=datetime.now(UTC)
        )
        await session.commit()

    with FakeEntryCore(config, not_submitted):
        result = runner.invoke(app, [*ENTRY, "-c", str(config)])

    assert result.exit_code == 1, result.output
    assert "SUBMITTED" in result.output
    assert "order row 1: not_submitted" in result.output


def test_accept_admitted_without_order_row_exits_1(tmp_path: Path) -> None:
    config = _entry_config(tmp_path)

    async def reject(core: FakeEntryCore, session: AsyncSession, request_id: str) -> None:
        cycle_id = await _operator_cycle(
            session, request_id, "REJECTED", order=None, reason="spread too wide"
        )
        await _answer(session, request_id, "admitted", cycle_id=cycle_id)

    with FakeEntryCore(config, reject):
        result = runner.invoke(app, [*ENTRY, "-c", str(config)])

    assert result.exit_code == 1
    assert "REJECTED (spread too wide)" in result.output
    assert "no order row" in result.output


def test_accept_timeout_before_take_clears_own_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _entry_config(tmp_path)
    _fast_wait(monkeypatch)

    result = runner.invoke(app, [*ENTRY, "-c", str(config), "--wait-s", "0.2"])

    assert result.exit_code == 1
    assert "request cleared" in result.output
    assert _entry_state(config) == (None, None)


def test_accept_timeout_after_take_reports_taken(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _entry_config(tmp_path)
    _fast_wait(monkeypatch)

    async def silent(core: FakeEntryCore, session: AsyncSession, request_id: str) -> None:
        return None

    with FakeEntryCore(config, silent):
        result = runner.invoke(app, [*ENTRY, "-c", str(config), "--wait-s", "0.5"])

    assert result.exit_code == 1
    assert "request taken, no result" in result.output


def test_accept_result_for_other_request_falls_back_to_cycle_lookup(tmp_path: Path) -> None:
    config = _entry_config(tmp_path)
    seen: dict[str, int] = {}

    async def other(core: FakeEntryCore, session: AsyncSession, request_id: str) -> None:
        seen["cycle"] = await _operator_cycle(session, request_id, "FILLED", order="filled")
        await _answer(session, "someone-else", "dropped", reason="not ours")

    with FakeEntryCore(config, other):
        result = runner.invoke(app, [*ENTRY, "-c", str(config)])

    assert result.exit_code == 0, result.output
    assert f"cycle {seen['cycle']}: FILLED" in result.output
    assert "not ours" not in result.output


def test_accept_timeout_after_admitted_prints_cycle_and_order_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _entry_config(tmp_path)
    _fast_wait(monkeypatch)
    seen: dict[str, int] = {}

    async def in_check(core: FakeEntryCore, session: AsyncSession, request_id: str) -> None:
        seen["cycle"] = await _operator_cycle(session, request_id, "RISK_CHECK", order="pending")
        await _answer(session, request_id, "admitted", cycle_id=seen["cycle"])

    with FakeEntryCore(config, in_check):
        result = runner.invoke(app, [*ENTRY, "-c", str(config), "--wait-s", "0.5"])

    assert result.exit_code == 1
    assert f"cycle {seen['cycle']}: RISK_CHECK" in result.output
    assert "order row 1: pending" in result.output
    assert "cleared" not in result.output and "taken" not in result.output
