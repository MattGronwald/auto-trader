import copy
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import yaml

from autotrader.core.config import (
    OPERATOR_RULE_ID,
    RUNNER_CLOSE_BUDGET_S,
    ConfigError,
    Settings,
    load_config,
    load_profile,
    parse_profile,
)

REPO = Path(__file__).resolve().parents[3]
CONFIG = REPO / "config.yaml"
PROFILE = REPO / "strategies" / "fast_momentum_v1.yaml"


def paper_settings(**overrides: Any) -> Settings:
    return Settings(_env_file=None, **overrides)


@pytest.fixture
def profile_data() -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load(PROFILE.read_text())
    return copy.deepcopy(data)


# --- the shipped files load ----------------------------------------------------------


def test_repo_profile_loads() -> None:
    profile = load_profile(PROFILE)

    assert profile.name == "fast_momentum_v1"
    assert profile.universe == ("BTC/USD", "ETH/USD", "SOL/USD")
    assert [r.id for r in profile.signal_rules] == [
        "breakout_donchian20_volspike",
        "pullback_ema21_uptrend",
    ]
    assert profile.risk.risk_per_trade_pct == Decimal("1.0")
    assert profile.risk.default_win_rate_prior == Decimal("0.40")
    assert profile.agents.technical.model == "claude-haiku-5-5"


def test_repo_config_loads_with_resolved_paths() -> None:
    config = load_config(CONFIG, paper_settings())

    assert config.mode == "paper"
    assert config.strategy == REPO / "strategies" / "fast_momentum_v1.yaml"
    assert config.control.kill_file == REPO / "data" / "control" / "KILL"
    assert config.trading_day_tz == "UTC"
    assert config.database.url == f"sqlite+aiosqlite:///{REPO / 'data' / 'autotrader.db'}"


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+asyncpg://u@db/autotrader",
        "sqlite+aiosqlite:///:memory:",
        "sqlite+aiosqlite:////abs/x.db",
    ],
)
def test_non_relative_database_urls_untouched(tmp_path: Path, url: str) -> None:
    path = _write_config(tmp_path, database={"url": url})

    assert load_config(path, paper_settings()).database.url == url


def test_risk_values_are_exact_decimals(profile_data: dict[str, Any]) -> None:
    profile = parse_profile(profile_data)

    assert isinstance(profile.risk.max_position_pct, Decimal)
    assert profile.budget.llm_usd_per_cycle_max == Decimal("0.10")


def test_compiled_rules_evaluate() -> None:
    rule = load_profile(PROFILE).signal_rules[1]

    env = {"ema21": 100.0, "ema50": 99.0, "low": 99.5, "close": 101.0, "rsi14": 50.0}
    assert rule.expr.evaluate_bool(env) is True
    assert rule.score.evaluate_number(env) == 0.5


# --- profile hash --------------------------------------------------------------------


def test_hash_ignores_yaml_formatting(tmp_path: Path) -> None:
    reformatted = tmp_path / "p.yaml"
    reformatted.write_text(yaml.safe_dump(yaml.safe_load(PROFILE.read_text())))

    assert load_profile(reformatted).hash == load_profile(PROFILE).hash


def test_hash_changes_with_risk(profile_data: dict[str, Any]) -> None:
    base = parse_profile(profile_data).hash
    profile_data["risk"]["max_positions"] = 3

    assert parse_profile(profile_data).hash != base


def test_hash_is_sha256_hex() -> None:
    h = load_profile(PROFILE).hash

    assert len(h) == 64
    int(h, 16)


# --- profile validation fails fast ---------------------------------------------------


def _set(data: dict[str, Any], path: str, value: Any) -> None:
    *parents, leaf = path.split(".")
    node: Any = data
    for key in parents:
        node = node[int(key)] if key.isdigit() else node[key]
    if leaf.isdigit():
        node[int(leaf)] = value
    else:
        node[leaf] = value


@pytest.mark.parametrize(
    ("path", "value", "match"),
    [
        ("risk.risk_per_trade_pc", 1.0, "risk_per_trade_pc"),  # typo → extra key
        ("signal_rules.0.expr", "close > foo", "unknown name 'foo'"),
        ("signal_rules.0.expr", "__import__('os')", "breakout_donchian20_volspike|expr"),
        ("signal_rules.0.score", "vol_z ** 2", "score"),
        ("signal_rules.0.direction", "short", "direction"),
        ("signal_rules.1.id", "breakout_donchian20_volspike", "duplicate rule id"),
        ("agents.technical.model", "claude-haiku-latest", "latest"),
        ("agents.context.enabled", True, "context"),
        ("agents.reviewer.tz", "Mars/Olympus", "tz"),
        ("agents.reviewer.schedule", "every night", "schedule"),
        # regressions from the PR #3 review
        ("agents.reviewer.schedule", "99 99 99 99 99", "schedule"),
        ("agents.reviewer.schedule", "*/0 * * * *", "schedule"),
        ("agents.reviewer.schedule", "0 3 31 2-1 *", "schedule"),  # reversed range
        ("agents.reviewer.schedule", "0 24 * * *", "schedule"),
        ("agents.reviewer.schedule", "60 3 * * *", "schedule"),
        ("agents.reviewer.schedule", "0 3 0 * *", "schedule"),  # day-of-month starts at 1
        ("agents.reviewer.schedule", "0 3 * 13 *", "schedule"),
        ("agents.reviewer.schedule", "0 3 * * 8", "schedule"),
        ("signal_rules.0.expr", "1 + 2", "expected a bool"),
        ("signal_rules.0.score", "close > 1", "expected a number"),
        ("signal_rules.0.score", "1e309", "score"),
        ("learning.promote_if", "p_value * 2", "expected a bool"),
        ("risk.min_stop_atr", 3.0, "min_stop_atr"),
        ("risk.entry_slippage_bps", 100, "entry_slippage_bps"),  # 1 % = max deviation
        ("risk.entry_slippage_bps", -1, "entry_slippage_bps"),
        ("risk.exit_slippage_bps", -1, "exit_slippage_bps"),
        ("risk.exit_slippage_bps", 10_000, "exit_slippage_bps"),
        ("risk.exit_slippage_bps", "NaN", "exit_slippage_bps"),
        ("risk.exit_slippage_bps", "Infinity", "exit_slippage_bps"),
        ("risk.max_quote_age_s", 0, "max_quote_age_s"),
        ("risk.max_quote_age_s", -1, "max_quote_age_s"),
        ("risk.max_quote_age_s", "NaN", "max_quote_age_s"),
        ("risk.max_quote_age_s", float("inf"), "max_quote_age_s"),
        ("risk.max_quote_age_s", True, "max_quote_age_s"),
        ("risk.max_last_trade_age_s", 0, "max_last_trade_age_s"),
        ("risk.max_last_trade_age_s", -1, "max_last_trade_age_s"),
        ("risk.max_last_trade_age_s", "NaN", "max_last_trade_age_s"),
        ("risk.max_last_trade_age_s", float("inf"), "max_last_trade_age_s"),
        ("risk.max_last_trade_age_s", True, "max_last_trade_age_s"),
        ("risk.max_daily_loss_pct", 0, "max_daily_loss_pct"),
        ("risk.max_position_pct", 101, "max_position_pct"),
        ("risk.default_win_rate_prior", 1.0, "default_win_rate_prior"),
        ("budget.llm_usd_per_cycle_max", 5.0, "llm_usd_per_cycle_max"),
        ("universe", ["BTC/USD", "BTC/USD"], "universe"),
        ("universe", ["btcusd"], "universe"),
        ("timeframes.signal", "5x", "signal"),
        # PR #12 review: live 1m bars are announced before they reach history (pending
        # until verified), so the scanner could never see them.
        ("timeframes.signal", "1m", "above 1m"),
        ("learning.promote_if", "win_rat > 0.5", "unknown name 'win_rat'"),
        ("benchmark.type", "index", "type"),
    ],
)
def test_invalid_profile_rejected(
    profile_data: dict[str, Any], path: str, value: Any, match: str
) -> None:
    _set(profile_data, path, value)

    with pytest.raises(ConfigError, match=match):
        parse_profile(profile_data)


def test_entry_slippage_loaded_exactly(profile_data: dict[str, Any]) -> None:
    assert parse_profile(profile_data).risk.entry_slippage_bps == Decimal("10")


def test_exit_slippage_is_required_and_loaded_exactly(profile_data: dict[str, Any]) -> None:
    # D16: a human-only risk input; no schema default may fill it in silently.
    assert parse_profile(profile_data).risk.exit_slippage_bps == Decimal("10")
    zero = {**profile_data, "risk": {**profile_data["risk"], "exit_slippage_bps": 0}}
    assert parse_profile(zero).risk.exit_slippage_bps == 0

    del profile_data["risk"]["exit_slippage_bps"]
    with pytest.raises(ConfigError, match="exit_slippage_bps"):
        parse_profile(profile_data)


def test_freshness_bounds_are_required(profile_data: dict[str, Any]) -> None:
    # D25: the shipped profile's YAML ints load as floats; no schema default exists.
    risk = parse_profile(profile_data).risk
    assert risk.max_quote_age_s == 60.0
    assert risk.max_last_trade_age_s == 120.0
    for key in ("max_quote_age_s", "max_last_trade_age_s"):
        data = copy.deepcopy(profile_data)
        del data["risk"][key]
        with pytest.raises(ConfigError, match=key):
            parse_profile(data)


def test_unquoted_numeric_expression_accepted(profile_data: dict[str, Any]) -> None:
    profile_data["signal_rules"][1]["score"] = 0.5  # YAML `score: 0.5` without quotes

    assert parse_profile(profile_data).signal_rules[1].score.evaluate_number({}) == 0.5


def test_non_string_expression_rejected(profile_data: dict[str, Any]) -> None:
    profile_data["signal_rules"][0]["expr"] = True

    with pytest.raises(ConfigError, match="expected an expression string"):
        parse_profile(profile_data)


@pytest.mark.parametrize(
    "schedule",
    ["0 3 * * *", "*/15 * * * *", "0 0-6/2 1,15 1-12 0-7", "30 23 31 12 7"],
)
def test_valid_cron_schedules_accepted(profile_data: dict[str, Any], schedule: str) -> None:
    profile_data["agents"]["reviewer"]["schedule"] = schedule

    assert parse_profile(profile_data).agents.reviewer.schedule == schedule


def test_overflowing_literal_is_config_error_not_crash(profile_data: dict[str, Any]) -> None:
    profile_data["signal_rules"][0]["score"] = "9" * 400

    with pytest.raises(ConfigError, match="score"):
        parse_profile(profile_data)


def test_profile_is_immutable() -> None:
    profile = load_profile(PROFILE)

    with pytest.raises(ValueError, match="frozen"):
        profile.risk.max_positions = 5  # type: ignore[misc]


def test_duplicate_yaml_keys_rejected(tmp_path: Path) -> None:
    # PyYAML silently keeps the last value; for the risk block that would hide an edit.
    text = PROFILE.read_text().replace(
        "  max_positions: 2\n", "  max_positions: 2\n  max_positions: 5\n"
    )
    path = tmp_path / "dup.yaml"
    path.write_text(text)

    with pytest.raises(ConfigError, match="duplicate key 'max_positions'"):
        load_profile(path)


def test_missing_file_is_config_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match=r"nope\.yaml"):
        load_profile(tmp_path / "nope.yaml")


def test_malformed_yaml_is_config_error(tmp_path: Path) -> None:
    path = tmp_path / "bad.yaml"
    path.write_text("name: [unclosed\n")

    with pytest.raises(ConfigError, match=r"bad\.yaml"):
        load_profile(path)


# --- app config and mode guards ------------------------------------------------------


def _write_config(tmp_path: Path, **changes: Any) -> Path:
    data: dict[str, Any] = yaml.safe_load(CONFIG.read_text())
    data.update(changes)
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data))
    return path


def test_mode_defaults_in_paper() -> None:
    config = load_config(CONFIG, paper_settings())

    assert config.kill_flatten is False
    assert config.feed_stale_exit_enabled is False


def test_mode_defaults_in_live(tmp_path: Path) -> None:
    path = _write_config(tmp_path, mode="live")

    config = load_config(path, paper_settings(allow_live=True, alpaca_paper=False))

    assert config.kill_flatten is True
    assert config.feed_stale_exit_enabled is True


def test_explicit_flags_override_mode_defaults(tmp_path: Path) -> None:
    path = _write_config(
        tmp_path,
        kill={"flatten": True},
        feed={"stale_alert_s": 60, "stale_exit_s": 300, "stale_exit_enabled": True},
    )

    config = load_config(path, paper_settings())

    assert config.kill_flatten is True
    assert config.feed_stale_exit_enabled is True


def test_live_requires_allow_live(tmp_path: Path) -> None:
    path = _write_config(tmp_path, mode="live")

    with pytest.raises(ConfigError, match="ALLOW_LIVE"):
        load_config(path, paper_settings(alpaca_paper=False))


def test_mode_must_match_alpaca_paper_flag(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="ALPACA_PAPER"):
        load_config(CONFIG, paper_settings(alpaca_paper=False))


def test_broker_orders_defaults_to_off_when_section_missing(tmp_path: Path) -> None:
    data: dict[str, Any] = yaml.safe_load(CONFIG.read_text())
    data.pop("broker", None)
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data))

    assert load_config(path, paper_settings()).broker.orders == "off"


@pytest.mark.parametrize("value", ["off", "operator", "on"])
def test_broker_orders_accepts_quoted_values(tmp_path: Path, value: str) -> None:
    path = _write_config(tmp_path, broker={"orders": value})

    assert load_config(path, paper_settings()).broker.orders == value


@pytest.mark.parametrize("raw", ["off", "on", "yes", "true", "false"])
def test_broker_orders_refuses_yaml_booleans(tmp_path: Path, raw: str) -> None:
    data: dict[str, Any] = yaml.safe_load(CONFIG.read_text())
    data.pop("broker")
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data) + f"broker:\n  orders: {raw}\n")

    with pytest.raises(ConfigError, match=r'broker\.orders.*"off".*"operator".*"on"'):
        load_config(path, paper_settings())


@pytest.mark.parametrize("orders", ["operator", "on"])
def test_broker_orders_refused_in_live_even_with_allow_live(tmp_path: Path, orders: str) -> None:
    path = _write_config(tmp_path, mode="live", broker={"orders": orders})

    with pytest.raises(ConfigError, match=r"broker\.orders .* paper only"):
        load_config(path, paper_settings(allow_live=True, alpaca_paper=False))


def test_broker_orders_off_is_fine_in_live(tmp_path: Path) -> None:
    path = _write_config(tmp_path, mode="live", broker={"orders": "off"})

    config = load_config(path, paper_settings(allow_live=True, alpaca_paper=False))

    assert config.broker.orders == "off"


def test_profile_refuses_reserved_operator_rule_id(profile_data: dict[str, Any]) -> None:
    profile_data["signal_rules"][0]["id"] = OPERATOR_RULE_ID

    with pytest.raises(ConfigError, match="rule id 'operator' is reserved"):
        parse_profile(profile_data)


def test_stale_exit_must_follow_alert(tmp_path: Path) -> None:
    path = _write_config(
        tmp_path, feed={"stale_alert_s": 300, "stale_exit_s": 60, "stale_exit_enabled": None}
    )

    with pytest.raises(ConfigError, match="stale_exit_s"):
        load_config(path, paper_settings())


def test_malformed_database_url_is_config_error(tmp_path: Path) -> None:
    # PR #4 review: SQLAlchemy's ArgumentError escaped as an uncaught exception.
    path = _write_config(tmp_path, database={"url": "not-a-db-url"})

    with pytest.raises(ConfigError, match=r"database\.url"):
        load_config(path, paper_settings())


def test_config_errors_never_echo_credentials(tmp_path: Path) -> None:
    # Pydantic's default message echoes the input value of the failing field.
    # Short on purpose: pydantic elides the middle of long inputs, which hid it by luck.
    dsn = "postgresql://u:hunter2@h:x/d"
    path = _write_config(tmp_path, database={"url": dsn})

    with pytest.raises(ConfigError) as exc:
        load_config(path, paper_settings())

    assert "hunter2" not in str(exc.value)
    assert "database.url" in str(exc.value)


def test_invalid_trading_day_tz(tmp_path: Path) -> None:
    path = _write_config(tmp_path, trading_day_tz="Nowhere/Land")

    with pytest.raises(ConfigError, match="trading_day_tz"):
        load_config(path, paper_settings())


# --- secrets ------------------------------------------------------------------------


def test_settings_read_env_and_hide_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ALPACA_API_KEY_ID", "key-id")
    monkeypatch.setenv("ALPACA_API_SECRET_KEY", "super-secret")
    monkeypatch.setenv("ALPACA_PAPER", "true")

    settings = Settings(_env_file=None)

    assert settings.alpaca_api_secret_key is not None
    assert settings.alpaca_api_secret_key.get_secret_value() == "super-secret"
    assert "super-secret" not in repr(settings)
    assert settings.allow_live is False


def test_settings_read_dotenv(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("ANTHROPIC_API_KEY=from-dotenv\n")

    settings = Settings(_env_file=env_file)

    assert settings.anthropic_api_key is not None
    assert settings.anthropic_api_key.get_secret_value() == "from-dotenv"


def test_shutdown_timeout_loads_from_the_repo_config() -> None:
    assert load_config(CONFIG, paper_settings()).shutdown.timeout_s == 30


@pytest.mark.parametrize("value", [0, -1, 301, "NaN", "Infinity", None])
def test_shutdown_timeout_is_required_finite_and_bounded(tmp_path: Path, value: Any) -> None:
    shutdown: dict[str, Any] = {"flatten": False}
    if value is not None:
        shutdown["timeout_s"] = value
    path = _write_config(tmp_path, shutdown=shutdown)

    with pytest.raises(ConfigError, match="timeout_s"):
        load_config(path, paper_settings())


@pytest.mark.parametrize(
    ("flatten", "timeout_s", "ok"),
    [
        (True, 29.9, False),
        (True, 30, True),
        (True, 300, True),
        (False, 0.5, True),
        (False, 29.9, True),
    ],
)
def test_shutdown_timeout_covers_the_runner_budget_when_flattening(
    tmp_path: Path, flatten: bool, timeout_s: float, ok: bool
) -> None:
    path = _write_config(tmp_path, shutdown={"flatten": flatten, "timeout_s": timeout_s})

    if ok:
        assert load_config(path, paper_settings()).shutdown.timeout_s == timeout_s
    else:
        with pytest.raises(ConfigError, match="timeout_s"):
            load_config(path, paper_settings())


def test_runner_close_budget_is_twenty_seconds() -> None:
    assert RUNNER_CLOSE_BUDGET_S == 20.0
