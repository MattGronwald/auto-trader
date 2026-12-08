# Entry Validation (WP 1.6c-2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `RiskEngine.check()` rejects entries priced off old data, entries the broker would refuse on
buying power or notional, and re-checks price age right before the submit (PLAN D25).

**Architecture:** The feed exposes the newest *traded* 1m bar with its end time; `MarketSnapshot`
and `HeldPosition` carry timestamps; one pure helper in `risk/checks.py` judges ages, used by check 2,
check 8 and the engine's synchronous pre-submit re-check. `Account` gains `buying_power`, `AssetRules`
gains `max_notional`; both are applied in check 7. The scanner logs quote and last-trade age on every
candidate so the bounds can be set from data before 1.6d.

**Tech Stack:** Python 3.12, pydantic v2, SQLAlchemy 2 async, structlog, pytest/hypothesis, uv.

**Spec:** `docs/superpowers/specs/2026-12-07-entry-validation-design.md` (section numbers below refer
to it). PLAN D25 is the decision record.

## Global Constraints

- No new broker or data request anywhere (spec 2, anti-goal 1). Buying power comes from the
  `/account` read the gather already makes.
- Missing timestamp = reject. No age rule may approve an entry whose age is unknown.
- Exits never see an age, buying-power or notional rule (G1). `_broker_positions`, `exit()`,
  `check_exit` are untouched.
- `risk/` keeps 100 % branch coverage; mypy strict on `core/`, `risk/`, `broker/`.
- Profile: `risk.max_quote_age_s: 60`, `risk.max_last_trade_age_s: 120`; required, no default, `> 0`.
- `CLOCK_SKEW_TOLERANCE_S = 2.0`, a module constant in `risk/checks.py`, not config. A timestamp
  `<= now + 2 s` counts as age `max(0, now - ts)`; further ahead rejects. Age `> bound` rejects,
  `== bound` passes.
- Alpaca: `min_notional = Decimal(10)` (own paper probe 2026-11-12), `max_notional =
  Decimal(200_000)` (Alpaca broker-API crypto docs, "Trading Limits"; see Verified facts).
- Tests never hit Alpaca; engine tests use injected `Clock` / `Mono`, never wall-clock timing.
- Commit per task; each task's commit leaves `uv run pytest`, `uv run mypy`, `uv run ruff check`
  green.

## Verified facts (plan-time, 2026-12-08)

- **`n: 0` bars have volume 0** (spec 5.1 asked the plan to confirm). Alpaca's historical crypto data
  docs: when no trade happens in a bar, volume is 0 and the prices come from the quote midpoint
  (<https://docs.alpaca.markets/docs/historical-crypto-data-1>, same on the real-time crypto page).
  So `volume > 0` is the right evidence of a trade. Note: `tests/unit/broker/fixtures/alpaca_data/
  bars_page.json` is hand-written, not a recording; do not cite it as evidence.
- **$200k max notional per order** is stated on Alpaca's broker-API crypto trading page
  (<https://docs.alpaca.markets/docs/broker/integration/crypto-trading-broker/>), not on the
  trading-API crypto pages. Keep it as the constant (spec 5.6) and keep the pre-live re-verify
  follow-up (spec 9); the constant's comment says where it comes from.

## Builder calls settled here (spec 10)

1. Feed method: `last_trade(symbol) -> tuple[float, datetime] | None` (close, bar end).
   `last_price` **stays** with its current behaviour: `core/cycle.py` reads it for the cycle's
   informational snapshot. Its docstring loses "used for marking and price sanity". `RiskMarketView`
   drops `last_price` and gains `last_trade`.
2. Age helpers: `market_age_faults(market, now, limits) -> tuple[str, ...]` and
   `last_trade_age_fault(ts, now, limits) -> str | None` (check 8 uses the latter; the former calls it).
3. `_gather_entry` returns a frozen dataclass `_Gathered(control, portfolio, market, faults, jid,
   snap_wall, snap_mono)` instead of the 5-tuple.
4. Scanner: the ages go on the existing `scanner.candidate` log line.
5. Reason strings (ages and bounds `:.1f` / `:g`):
   `"quote timestamp missing"`, `"last trade timestamp missing"`,
   `"quote timestamp 3.1 s ahead of clock"`, `"last trade 130.0 s old > 120 s"`,
   `"buying power unavailable"`, `"notional 200010.00 above broker maximum 200000"`,
   check 8 with an age cause: `"held position ETH/USD has no current price (last trade 130.0 s old > 120 s)"`.

## Review Focus

1. **A clock that is not `NOW` in existing engine tests** (e.g. the `trading_day` late case starts at
   23:59:59): with fixed fake timestamps every such test would reject on age. Expected: `FakeView`
   timestamps follow the engine clock unless a test pins them (Task 4, step 4), and the full engine
   suite still passes unchanged in meaning.
2. **`buying_power` below the order cost but above zero in SimBroker while a buy is open**: two
   sequential entries must not both size off full cash. Expected: the second sizes from
   `cash - reserved` (Task 3 test `test_buying_power_falls_while_a_buy_is_open`, Task 4 engine test
   `test_reduced_buying_power_bounds_the_engine_size`).
3. **A quote that arrives during a slow gather** must not read as "ahead of clock" (spec 5.3).
   Expected: approved (Task 4 `test_quote_arriving_during_a_slow_gather_is_not_ahead`).
4. **Wall clock stepped backwards between gather and submit** must not rescue an aged snapshot.
   Expected: `not_submitted` (Task 5 `test_wall_clock_step_back_does_not_rescue_an_aged_snapshot`).
5. **Account response with a bad `non_marginable_buying_power`** must not break startup or the 60 s
   snapshot loop. Expected: snapshot written, entries reject `buying power unavailable` (Task 3
   `test_bad_buying_power_reads_as_none`, Task 4
   `test_snapshot_survives_unavailable_buying_power`).

---

### Task 1: Freshness bounds in the profile

**Files:**
- Modify: `src/autotrader/core/config.py` (`RiskLimits`)
- Modify: `strategies/fast_momentum_v1.yaml` (`risk:` block)
- Modify: `SPEC.md` profile YAML example (`risk` block)
- Test: `tests/unit/core/test_config.py`

**Interfaces:**
- Produces: `RiskLimits.max_quote_age_s: float`, `RiskLimits.max_last_trade_age_s: float`
  (`Annotated[float, Field(gt=0, allow_inf_nan=False, strict=True)]`). `strict=True` because lax float
  turns YAML `true` into `1.0` (a silent 1 s bound, Codex P2 on PR #53); strict still takes the YAML ints
  60/120 and rejects `true`, `"60"` and `inf` (checked with pydantic 2.14).

- [ ] **Step 1: Write the failing tests.** Extend the parametrised invalid-value case list next to the
  `exit_slippage_bps` rows with `("risk.max_quote_age_s", 0, "max_quote_age_s")`,
  `("risk.max_quote_age_s", -1, ...)`, `("risk.max_quote_age_s", "NaN", ...)`,
  `("risk.max_quote_age_s", float("inf"), ...)` (what YAML `.inf` parses to; an infinite bound would
  switch the check off, and with a strict float the string `"Infinity"` would fail on type alone and
  not exercise `allow_inf_nan=False`),
  `("risk.max_quote_age_s", True, ...)` (YAML `true`) and the same five for `max_last_trade_age_s`. Add `test_freshness_bounds_are_required`: deleting either key raises
  `ConfigError` matching its name; the shipped profile (YAML ints) parses to `60.0` and `120.0`.
- [ ] **Step 2: Run** `uv run pytest tests/unit/core/test_config.py -q` — expected: FAIL.
- [ ] **Step 3: Implement.** Add both fields to `RiskLimits` after `exit_slippage_bps` with a comment
  citing D25. Add to the YAML, exactly as spec 6:
  ```yaml
    max_quote_age_s: 60                         # D25: entry rejects on a quote older than this
    max_last_trade_age_s: 120                   # D25: and on a last 1m bar ending longer ago
  ```
  Mirror both lines in SPEC.md's profile example.
- [ ] **Step 4: Run** `uv run pytest -q` — expected: PASS (the profile hash changes; no test pins it,
  if one does, update the pinned hash).
- [ ] **Step 5: Commit** `feat(config): entry freshness bounds in the risk block (D25)`.

### Task 2: Feed `last_trade` (newest traded 1m bar)

**Files:**
- Modify: `src/autotrader/core/feed.py` (new `last_trade`; `last_price` docstring)
- Test: `tests/unit/core/test_feed.py`

**Interfaces:**
- Produces: `MarketFeed.last_trade(self, symbol: str) -> tuple[float, datetime] | None` — close and
  end (`bar.ts + 1 min`) of the newest 1m bar with `volume > 0` among `self._pending[symbol]` and the
  verified `("symbol", "1m")` history (searched backwards, not only `[-1]`). `None` when no such bar.

- [ ] **Step 1: Write the failing tests** (reuse the file's bar/feed helpers):
  - `test_last_trade_skips_a_newer_empty_bar`: traded bar at T (close 100, volume 1), empty bar at
    T+1m (close 101, volume 0) → `(100.0, T + 1 min)`.
  - `test_last_trade_none_with_only_empty_bars_or_none`: unknown symbol → `None`; only volume-0 bars
    → `None`.
  - `test_last_trade_found_deep_in_verified_history`: verified history `[traded T, empty T+1,
    empty T+2]` → `(close_T, T + 1 min)`.
  - `test_last_trade_found_among_pending_bars`: verified traded bar at T, pending traded bar at T+2,
    pending empty at T+3 → the T+2 bar's close and `T + 3 min`.
  - `test_last_trade_survives_backfill`: after `backfill()` with a traded then an empty bar, same
    result as live (volume is kept).
- [ ] **Step 2: Run** `uv run pytest tests/unit/core/test_feed.py -q -k last_trade` — FAIL.
- [ ] **Step 3: Implement `last_trade`.** Newest-by-`ts` over pending traded bars, and the first
  traded bar walking the verified deque from the right; take the newer of the two. Update the
  `last_price` docstring: "Close of the newest 1m bar of any volume. Informational (cycle snapshot);
  risk uses `last_trade`."
- [ ] **Step 4: Run** `uv run pytest tests/unit/core/test_feed.py -q` — PASS.
- [ ] **Step 5: Commit** `feat(feed): last_trade, the newest traded 1m bar with its end time`.

### Task 3: Broker buying power and notional bounds

**Files:**
- Modify: `src/autotrader/broker/base.py` (`Account`, `AssetRules`)
- Modify: `src/autotrader/broker/alpaca.py` (`get_account`, `asset_rules`, module docstring)
- Modify: `src/autotrader/broker/sim.py` (`get_account`, `_validate` and its description)
- Modify: every `Account(...)` construction in tests (`rg -n "Account\(" tests`: `test_alpaca_engine.py`,
  `test_ledger.py`, `test_runtime.py`)
- Modify: `tests/unit/broker/alpaca_mock.py` (`ACCOUNT` gains `"non_marginable_buying_power": "99980.04"`,
  as in `tests/fixtures/alpaca/fee_check_cfee_20261014.json`)
- Test: `tests/unit/broker/test_alpaca.py`, `tests/unit/broker/test_sim.py`

**Interfaces:**
- Produces: `Account.buying_power: Dec | None = Field(ge=0)` — **required, no default**; `None` =
  unavailable. `AssetRules.max_notional: Dec | None = Field(default=None, gt=0)`.
  `AssetRules.min_notional` docstring: buy-side minimum, measured at qty x limit price.
- Alpaca constants `MIN_NOTIONAL_USD = Decimal(10)`, `MAX_NOTIONAL_USD = Decimal(200_000)` in
  `broker/alpaca.py`, each with a source comment (probe date / docs URL).

- [ ] **Step 1: Write the failing tests.**
  - Alpaca `test_account_parses_buying_power`: mock account → `buying_power == Decimal("99980.04")`.
  - Alpaca `test_bad_buying_power_reads_as_none` parametrised over field missing, `None` (JSON null),
    `99980.04` (a JSON number), `"abc"`, `"1e3"`, `"-1"`: `equity` and `cash` still parse, `buying_power is None`, and a captured log
    `broker.buying_power_unavailable` carries `request_id` and no value.
  - Alpaca `test_asset_rules_carry_notional_bounds`: `min_notional == 10`, `max_notional == 200000`
    (replaces the current `min_notional=Decimal(0)` expectation at `test_alpaca.py:964`).
  - Sim `test_buying_power_falls_while_a_buy_is_open`: resting limit buy → `buying_power ==
    cash - reserved`, never below 0.
  - Sim `test_small_sells_are_not_held_to_min_notional`: with `min_notional=10`, a $6 market sell and
    a full close under $10 are accepted; a $6 buy raises `OrderRejected("notional below minimum ...")`.
  - Sim `test_buy_above_max_notional_is_refused` with `max_notional` set.
- [ ] **Step 2: Run** `uv run pytest tests/unit/broker -q` — FAIL.
- [ ] **Step 3: Implement.**
  - `get_account` (Alpaca): `buying_power=_buying_power(raw, result.request_id)`, a helper that
    returns `_non_negative(raw["non_marginable_buying_power"])` or, on `KeyError`/`TypeError`/`ValueError`
    (`_str` raises `TypeError` for a non-string, `alpaca.py:715`), logs the warning and returns `None`.
    Nothing from this field may reach `_parsing` as an exception: that would fail the whole read. Equity/cash handling unchanged.
  - `asset_rules` (Alpaca): the two constants. Update the module docstring line "`min_notional` stays
    0 until WP 1.6c-2".
  - Sim: `get_account` passes `max(self.cash - self._reserved_cash(), Decimal(0))`; `_validate`
    applies `min_notional` and `max_notional` only when `order.side == "buy"`.
  - Fix every other `Account(...)` with `buying_power=` equal to its `cash` (or `None` where a test
    wants it unavailable).
- [ ] **Step 4: Run** `uv run pytest -q && uv run mypy` — PASS.
- [ ] **Step 5: Commit** `feat(broker): buying power on Account, buy-side notional bounds (D25)`.

### Task 4: Pure age, buying-power and notional checks, wired into the gather

**Files:**
- Modify: `src/autotrader/risk/types.py` (`MarketSnapshot`, `PortfolioState`, `HeldPosition`)
- Modify: `src/autotrader/risk/checks.py` (helpers, check 2, 7, 8, module docstring)
- Modify: `src/autotrader/risk/engine.py` (`RiskMarketView`, `_gather_entry`, `_held_positions`,
  `check()` call site)
- Modify: every `RiskMarketView` fake: `tests/unit/risk/test_engine.py` `FakeView`/`BrokenView`,
  `tests/unit/risk/test_resolver.py` `View`, `tests/pm_harness.py`, `tests/integration/
  test_cycle_runner.py` `View` (keep their `last_price` only if `core/cycle.py`'s protocol needs it)
- Test: `tests/unit/risk/test_checks.py`, `tests/unit/risk/test_engine.py`

**Interfaces:**
- Consumes: `RiskLimits.max_quote_age_s/max_last_trade_age_s` (Task 1), `feed.last_trade` (Task 2),
  `Account.buying_power`, `AssetRules.max_notional` (Task 3).
- Produces:
  - `MarketSnapshot.quote_ts: AwareDatetime | None`, `MarketSnapshot.last_trade_ts: AwareDatetime | None`
    (required fields, no default).
  - `PortfolioState.buying_power: Dec | None` (required, no default).
  - `HeldPosition.price_ts: AwareDatetime | None = None` (`None` when unpriced).
  - `CLOCK_SKEW_TOLERANCE_S: float = 2.0`
  - `last_trade_age_fault(ts: datetime | None, now: datetime, limits: RiskLimits) -> str | None`
  - `market_age_faults(market: MarketSnapshot, now: datetime, limits: RiskLimits) -> tuple[str, ...]`
    (quote fault first, then last trade).
  - `check_entry(..., now: datetime, ...)` — new required keyword.
  - `RiskMarketView.last_trade(symbol: str) -> tuple[float, datetime] | None`.

- [ ] **Step 1: Write the failing pure tests** in `test_checks.py`. Define `NOW = datetime(2026, 10, 9,
  12, 0, tzinfo=UTC)` (the file has none). `MARKET` gains `quote_ts=NOW,
  last_trade_ts=NOW`; `PORTFOLIO` gains `buying_power=D("1000")`; `run()` gains `now: datetime = NOW`.
  - `test_age_faults` parametrised (quote and last trade each): missing → `"... timestamp missing"`;
    `now - 60.1 s` quote → `"quote 60.1 s old > 60 s"`; `now - 60 s` → approved; `now + 2.5 s` →
    `"quote timestamp 2.5 s ahead of clock"`; `now + 2 s` → approved; last trade at `now - 120 s`
    approved, `now - 120.1 s` rejected.
  - `test_age_is_checked_before_the_book`: old quote plus `bid > ask` → the age reason.
  - `test_stale_flag_still_rejects_with_fresh_timestamps` → `"symbol stale"`.
  - `test_buying_power_none_rejects_before_sizing` → `("buying power unavailable",)`.
  - `test_buying_power_below_cash_bounds_the_cash_cap`: `buying_power=D("200")`, cash 1000 →
    `adjusted["bound_by"] == "cash"`, qty `== floor(200 / (100.1 * 1.0025), 0.0001)`.
  - `test_cash_below_buying_power_bounds_it`: `cash=200, buying_power=1000` → same qty.
  - `test_min_notional_boundary`: rules `min_notional=10`, `risk={"entry_slippage_bps": D(0)}` (entry
    100.00): `size_fraction=D("0.03334")` → qty 0.1000, notional 10.0000, approved;
    `D("0.03333")` → qty 0.0999 → `"size 0.0999 below broker minimum"`. (At entry 100.1 no qty on
    the 0.0001 grid gives exactly 10.)
  - `test_max_notional_rejects_not_shrinks`: `max_notional` just below the base-case notional →
    `"notional ... above broker maximum ..."`, `qty is None`.
  - Extend the existing property test `test_sizing_invariants` (PLAN G4: "Property tests encode
    exactly this"): draw `bp_share` like `cash_share` and pass `buying_power = equity * bp_share`;
    draw `max_notional` from `None` or a positive value. On approval assert
    `qty * entry * (1 + taker) <= min(cash, buying_power)` (replacing the cash-only bound) and
    `qty * entry <= max_notional` when set.
  - `test_held_position_age_in_check_8` parametrised over a priced holding (`market_value` set) whose
    `price_ts` is `None`, `now - 121 s`, `now + 3 s`: non-dust → `"held position ETH/USD has no current
    price (<fault>)"` with the `last_trade_age_fault` text; the same holding as dust → approved and not
    counted in exposure. A holding with `market_value=None` keeps today's reason without parentheses.
  - `test_fresh_priced_dust_still_counts` (keep existing `test_unpriced_dust_is_ignored_and_priced_dust_still_counts`
    passing with `price_ts=NOW`).
  - Extend `held()` with `price_ts: datetime | None = NOW`.

  Engine tests in `test_engine.py` (they pin this task's wiring; with `FakeView` following the clock a
  wrong `now` would otherwise stay green):
  - `test_quote_arriving_during_a_slow_gather_is_not_ahead`: `get_account` advances `Clock` by 8 s and
    pins BTC's quote timestamp to the new time → approved, submitted (fails if `check_entry` gets the
    gather's start reading instead of `snap_wall`).
  - `test_held_mark_ages_between_marking_and_check_8`: ETH held and priced, ETH's trade timestamp pinned
    to `NOW - 115 s`, BTC unpinned (follows the clock); a broker whose `asset_rules` advances `Clock` by
    10 s **only for BTC** (the call at `engine.py:500`, after the marks; the ETH call at `engine.py:950`
    precedes the mark) → rejected `"held position ETH/USD has no current price (last trade 125.0 s old >
    120 s)"`. Same setup with ETH pinned to `NOW - 105 s` → approved; ETH as dust with the aged mark →
    approved. An implementation that judges age at marking time (115 s) approves the first case, so
    this pins spec 5.10.
  - `test_reduced_buying_power_bounds_the_engine_size`: a `SimBroker` subclass whose `get_account`
    returns `buying_power=D("200")` (cash 1000) → approved, `adjusted["bound_by"] == "cash"`, qty
    `floor(200 / (100.1 * 1.0025), 0.0001)`.
  - `test_snapshot_survives_unavailable_buying_power`: a `SimBroker` subclass returning
    `buying_power=None` → `snapshot_equity()` writes its row; `check()` rejects `"buying power
    unavailable"`.
  - `test_fresh_empty_bar_does_not_refresh_last_trade_age`: clock `12:00:10`; a `FakeView` whose BTC
    last trade is what Task 2's rule yields for a traded bar 11:57-11:58 followed by an empty bar
    11:59-12:00, i.e. trade timestamp pinned to `11:58:00`, fresh quote, not stale → rejects `"last
    trade 130.0 s old > 120 s"`. (The bar-selection half is pinned by Task 2's feed tests; this one
    pins that the engine judges the traded bar's end, spec 8 feed bullet 2.)
- [ ] **Step 2: Run** `uv run pytest tests/unit/risk/test_checks.py tests/unit/risk/test_engine.py -q` — FAIL.
- [ ] **Step 3: Implement the pure part.**
  - Check 2: after `"no quote or last trade"`, before the `invalid quote` check:
    `if (age := market_age_faults(market, now, limits)): return _reject(age[0])`.
  - Check 7: first line `if portfolio.buying_power is None: return _reject("buying power unavailable")`;
    cash cap `min(portfolio.cash, portfolio.buying_power) / (entry * (1 + taker))`, key stays `"cash"`;
    after the min check, the max-notional reject.
  - Check 8: a holding is unpriced when `market_value is None` or `last_trade_age_fault(price_ts, now,
    limits)` is not None; non-dust unpriced rejects (fault in parentheses when that is the cause);
    exposure sums only priced holdings (the same predicate, so aged dust is not counted).
    `_size_and_finish` gains `now`.
- [ ] **Step 4: Wire the engine (minimum to keep it correct and green).**
  - `RiskMarketView`: replace `last_price` with `last_trade`.
  - `_gather_entry`: `trade = self._market.last_trade(symbol)`; `MarketSnapshot(last_trade=_dec(price),
    last_trade_ts=ts, quote_ts=quote.ts if quote else None, ...)`; `PortfolioState(buying_power=
    account.buying_power, ...)`. Right after building the `MarketSnapshot`, with no await between:
    `snap_wall, snap_mono = self._clock(), self._monotonic()`. Return `_Gathered(...)`.
  - `check()`: `check_entry(..., now=gathered.snap_wall)`. The persisted decision keeps its stamp `now`
    (the gather's start reading), as today.
  - `_held_positions`: price from `last_trade` when not stale; set `market_value` and `price_ts`
    together; no age rule. Update its docstring (age judged in check 8; snapshot path applies none).
  - Update every `RiskMarketView` fake listed above. `FakeView` gets per-symbol pins
    `quote_ts_by: dict[str, datetime]` and `trade_ts_by: dict[str, datetime]` (default empty) and
    `clock: Callable[[], datetime] | None = None`; an unpinned symbol's timestamp is the clock's reading
    at call time (fresh, so tests whose `Clock` is not `NOW` keep passing); `make_engine_` sets
    `view.clock = clock` when the view has none. `quote()` returns `q` with that `ts`; `last_trade()`
    returns `None` when the symbol has no price (`last is None`, or not in `prices`; the existing
    unpriced-ETH test relies on `market_value=None`), else `(price, ts)`. `tests/unit/risk/
    test_resolver.py` `View` overrides `quote()` and `last_price()` with `self.q` (ts fixed at `NOW`)
    while its clock moves 80 s and more: its overrides must stamp from the clock the same way. Other
    fakes return their clock's (or `NOW`'s) timestamp.
- [ ] **Step 5: Run** `uv run pytest -q && uv run mypy && uv run pytest tests/unit/risk --cov=autotrader.risk --cov-branch --cov-report=term-missing -q` — PASS, `risk/` at 100 %.
- [ ] **Step 6: Commit** `feat(risk): entry price age, buying power and max notional checks (D25)`.

### Task 5: Pre-submit age re-check

**Files:**
- Modify: `src/autotrader/risk/engine.py` (`check()` late tuple, module docstring)
- Test: `tests/unit/risk/test_engine.py`

**Interfaces:**
- Consumes: `market_age_faults`, `_Gathered.snap_wall/snap_mono` (Task 4).

- [ ] **Step 1: Write the failing tests** (pin BTC in `FakeView.quote_ts_by` from Task 4;
  `RecheckGate` + `Mono` + `Clock`, as the late-fault cases):
  - `test_snapshot_ages_past_the_bound_before_submit`: BTC quote pinned to `NOW - 55 s`, last trade
    unpinned (fresh); on recheck `mono.t += 6` → row `not_submitted`, no `submit_order` call, log
    `risk.entry_not_submitted` with `reasons == ["quote 61.0 s old > 60 s"]`, persisted decision still
    approved.
  - `test_wall_clock_step_back_does_not_rescue_an_aged_snapshot`: BTC quote pinned to `NOW - 55 s`,
    last trade fresh; on recheck `mono.t += 6` and `clock.now -= 30 s` → `not_submitted`, no
    `submit_order` call, `reasons == ["quote 61.0 s old > 60 s"]` exactly (the only reason).
  - `test_fresher_feed_quote_does_not_rescue_an_old_snapshot`: BTC quote pinned to `NOW - 55 s`, last
    trade fresh; on recheck `mono.t += 6` and BTC's pinned quote timestamp re-set to the clock's
    current reading → `not_submitted`, no `submit_order` call, `reasons == ["quote 61.0 s old >
    60 s"]` exactly (an implementation re-reading the live quote finds nothing to reject).
  - `test_last_trade_ages_past_the_bound_before_submit` (Codex P3 on PR #53: the quote cases alone
    would pass a re-check that ignores the last trade): quote unpinned (fresh), BTC last trade pinned
    to `NOW - 115 s`; on recheck `mono.t += 6` → `not_submitted`, no `submit_order` call,
    `reasons == ["last trade 121.0 s old > 120 s"]`.
  - Keep `test_budget_spent_before_submit_is_not_submitted_and_never_reaches_broker` testing what it
    names: after this task a 100 s advance in `BudgetEatingGate` (`test_engine.py:1426`) trips the new
    age fault first and the entry never reaches `_submit`'s budget-spent branch, while the test still
    passes. Change the advance to `10.0` (spends the 10 s budget, age stays under 60 s) and assert the
    `risk.order_not_submitted` log with `reason="budget spent"`.
- [ ] **Step 2: Run** `uv run pytest tests/unit/risk/test_engine.py -q -k "ages_past or rescue or budget_spent"` — the four re-check tests FAIL;
  the budget-spent test passes before and after this task (it is a guard that keeps it meaningful).
- [ ] **Step 3: Implement.** In `check()`'s `late` tuple, after the health faults and trading-day
  check, add
  `*market_age_faults(gathered.market, gathered.snap_wall + timedelta(seconds=self._monotonic() - gathered.snap_mono), self._profile.risk)`.
  No await between this read and `_submit`. Update the module docstring's late-reason paragraph.
- [ ] **Step 4: Run** `uv run pytest -q && uv run mypy` and the `risk/` coverage command — PASS.
- [ ] **Step 5: Commit** `feat(risk): re-check price age right before the submit (D25)`.

### Task 6: Candidate signals log quote and last-trade age

**Files:**
- Modify: `src/autotrader/core/scanner.py` (`MarketView`, `on_bar_closed`, module docstring)
- Test: `tests/unit/core/test_scanner.py` (`FakeMarket` gains `quote`, `last_trade`)

**Interfaces:**
- Consumes: `feed.quote`, `feed.last_trade` (Task 2).
- Produces: `scanner.candidate` log fields `quote_age_s: float | None`, `last_trade_age_s: float | None`
  (seconds, rounded to 0.1; negative allowed; `None` when missing). Measured against a fresh
  `self._clock()` read in the same synchronous step as the `quote`/`last_trade` reads, after `publish`
  (not the `now` read before `_suppression`/`publish`, which would understate the ages).

- [ ] **Step 1: Write the failing tests:** `test_candidate_log_carries_ages` (quote 12.3 s, last trade
  bar ending 45 s before the clock → `12.3`, `45.0`); `test_candidate_log_ages_null_when_missing`.
- [ ] **Step 2: Run** `uv run pytest tests/unit/core/test_scanner.py -q` — FAIL.
- [ ] **Step 3: Implement.** Add both methods to `MarketView`; read clock, quote and last trade
  together after `publish`, before the log. No event field, no persistence. Check `tests/integration/test_scanner_feed.py` still passes
  with the real feed.
- [ ] **Step 4: Run** `uv run pytest -q && uv run mypy` — PASS.
- [ ] **Step 5: Commit** `feat(scanner): log quote and last-trade age on candidates (D25 calibration)`.

### Task 7: Close/re-entry pinned by tests

**Files:**
- Test: `tests/unit/risk/test_engine.py` (next to `test_unsettled_external_sell_blocks_its_symbol`)

- [ ] **Step 1: Write `test_close_then_reentry_is_blocked_until_both_settle`**, three phases on one
  engine, each `check()` with a fresh cycle id (`new_cycle(sessions)`, as the neighbouring test does): (a) an own unsettled sell row on BTC (`insert_order`, `side="sell"`, `status="pending"`,
  no broker id) plus an open `m.Position` row (`closed_at=None`) → `"unsettled sell on BTC/USD"`;
  (b) set the sell's `settled_at` → `"BTC/USD already has a position or open entry order"` (journal
  open symbol, check 5); (c) set the position's `closed_at` → approved, status `new`.
- [ ] **Step 2: Run** it — expected PASS with no code change (spec 5.7). If it fails, stop and report:
  the spec says no code is needed.
- [ ] **Step 3: Commit** `test(risk): pin close/re-entry coordination (D25.6)`.

### Task 8: Align docs and PLAN

**Files:** `SPEC.md` §4.5 items 1 (age faults join the pre-submit re-check), 2, 7, 8 and the
"Review follow-up" paragraph (a dated note that its 2026-12-08 "WP 1.6c-2 ... in implementation" is done;
SPEC §4.5 was aligned with the code on 2026-12-08 in plan PR #53, so only 1.6c-2's own changes remain); `docs/runbook.md` ("Entries rejected" table near line 166,
"Pre-submit re-check" paragraph near line 179); `docs/alpaca-notes.md` (dated note under the
"No minimum notional is published" bullet, probe text not rewritten); `PLAN.md` line 5 and the 1.6 row
(1.6c-2 done); docstrings not already updated in Tasks 2–6 (`risk/types.py` comments,
`broker/base.py`, `broker/sim.py`).

- [ ] **Step 0: PLAN.md.** G4 row: the "Follow-up (2026-10-12 review): current code omits broker
  maximum notional; enforce it in 1.6" is now done — add a dated note, don't rewrite. 1.6 row: a dated
  "1.6c-2 done (PR #N)" entry next to the 1.6c-1 one. Line 5: 1.6c-2 in the repo state. D25 stays as is
  (owner, 2026-12-08).
- [ ] **Step 1: Search for falsified claims**, not just the feature:
  `rg -n "min_notional|buying.power|non_marginable|price fresh|last_price|max.*notional|G4|stale" SPEC.md docs/runbook.md docs/alpaca-notes.md PLAN.md src/autotrader`
  and fix every hit that the change made untrue (SPEC §4.5 item 7's "WP 1.6 must use ..." and "not
  currently modelled" sentences; alpaca-notes "`AssetRules.min_notional` is therefore `0`").
- [ ] **Step 2: Add the runbook rows**: quote/last-trade age, timestamp missing/ahead, buying power
  unavailable, notional above maximum, held position aged; age faults among the pre-submit late reasons.
- [ ] **Step 3: Run** `uv run pytest -q && uv run ruff check && uv run ruff format --check && uv run mypy`
  — PASS.
- [ ] **Step 4: Commit** `docs: align SPEC, runbook, alpaca-notes and PLAN with WP 1.6c-2`.
