# Paper Enablement (WP 1.6d-2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn Alpaca **paper** order writes on behind `broker.orders: off | operator | on` and add
`autotrader accept entry`, an operator-triggered entry cycle that runs the unchanged admission, gate
and `check()`. Before the switch leaves `off`, fix the late-bar write and the superseded type (b)
decision, count request rates, and slow the sync loop while a flatten is pending. Then the owner
runs the paper acceptance.

**Architecture:** `AppConfig.broker.orders` decides two things. `connect()` gets
`orders_enabled = orders != "off"`, and the Cycle Runner admits scanner candidates only under `on`.
The CLI writes a request into `control_state` (keys `entry_requested`, `entry_result`,
`core_instance`). A new `core/operator.py` loop in the core takes it at most once, enforces the 30 s
expiry and asks the runner to admit an operator cycle. That cycle goes through the same states as a
scanner cycle and carries `not_after` into `check()`. A shared `ReadSequence` (`risk/reads.py`)
orders order reads, so the engine and the ledger can drop a type (b) decision that a newer full read
superseded. The ledger checks this under the bus lock: inside an incident unit, or inside a new
eventless `EventBus.commit_tx` unit for the clock start.

**Tech Stack:** Python 3.12, asyncio, httpx, pydantic v2, SQLAlchemy 2 async, structlog, typer,
pytest/hypothesis, uv.

**Spec:** `docs/superpowers/specs/2026-12-19-paper-enablement-design.md` ("spec N" means its section
N). Decision record: `docs/decisions.md` D29. This plan PR also corrects spec 5.1/5.2: requests are
correlated by a `request_id` (uuid4 hex), and `ts` is used only for expiry. The owner agreed to this
on the PR #60 review.

## Global Constraints

- Writes are allowed only in **paper** mode. `load_config` refuses `broker.orders` `operator` / `on`
  unless `mode: paper`, whatever `ALLOW_LIVE` says. `AlpacaBroker.__init__` already refuses
  `orders_enabled` on a non-paper URL. Keep both checks.
- `broker.orders` values are written as quoted strings. A YAML boolean (unquoted `off`/`on`/`yes`/
  `true`…) is refused with a message that names the quoted forms. A boolean is never mapped to a
  value.
- Every request has two deadlines that cannot be extended (spec 5.2): wall `expires_at = ts + 30 s`
  and monotonic `expires_mono = mono + 30 s`, where `mono` is the CLI's `time.monotonic()` at the
  write. Every expiry check (take, admission, `RISK_CHECK`, `check()` entry, pre-submit
  re-check) fails the request when **either** has passed. This relies on the CLI and the core
  sharing one host's monotonic clock (true today: the SQLite journal lock is a local file lock).
- Constants (copied from the spec): `ENTRY_REQUEST_MAX_AGE_S = 30.0`;
  `ENTRY_REQUEST_FUTURE_S = 2.0` (a `ts` more than this far ahead is expired);
  `ENTRY_POLL_S = 1.0`; CLI default wait 60 s; CLI minimum wait
  `ENTRY_REQUEST_MAX_AGE_S + IO_TIMEOUT_S` = 40 s; `IO_TIMEOUT_S = 10.0` (engine I/O budget, the
  existing `io_timeout_s` default); `SYNC_S = 2.0`; `SYNC_SLOW_S = 3.0`.
- Operator entries get no relaxed, skipped or parameterised check. They run the same `_blocked()`,
  gate, G14 caps and `check()` as a scanner cycle. Only the staleness rule is replaced: the
  request's expiry stands in for the signal-bar staleness check.
- No submission starts after a request's `expires_at`. This is enforced at take, in admission and
  in `check()`. Nothing may be queued or awaited between the pre-submit re-check and the send
  (PLAN §4).
- An exit never waits on the request poll, on the counters or on the sync-cadence flag. None of
  these may raise into an exit path or the sync step.
- `rule_id = "operator"` is reserved: the profile loader refuses it. Operator cycles never count as
  strategy evidence (`repo.strategy_trade_stats`).
- Tests never call Alpaca. Use SimBroker, `httpx.MockTransport` and `tests/unit/broker/alpaca_mock.py`.
  Real-API checks are only the owner-run acceptance (Task 13).
- `risk/` keeps 100 % branch coverage. mypy is strict on `core/`, `risk/` and `broker/`. ruff stays
  clean. Before each commit run `uv run pytest`, `uv run ruff check`, `uv run ruff format --check`
  and `uv run mypy`. Redirect the output to a file and check the real exit status; never pipe it
  into `tail`.
- Every task's commit is green on its own: a signature change lands with all its call sites
  (src and tests). Code is ASCII-only (no `−`, `×`, `→` in `src/` or `tests/`; ruff RUF00x). No
  `assert` in `src/` (S101). Run `ruff format` before `ruff check --fix`. A new pure type gets its
  own test in the task that adds it, so `risk/` coverage never drops.
- Alpaca's rate-limit header names are verified against Alpaca's current docs at implementation
  (spec 7.1). They are never written from memory. Record the source in `docs/alpaca-notes.md`.

## Review Focus

- **A request written for one core run reaching the next one.** The CLI writes while core A runs,
  A crashes after the write and core B starts within 30 s. Expected: B answers `expired` ("not for
  this core") and never admits it. Test in Task 7 (`test_request_for_previous_instance_expires`).
- **Wall clock stepped back while a request is taken.** The core takes at T, admission waits on the
  gate, the wall clock steps back 20 s. Expected: the monotonic deadline still expires the request
  at the CLI's write + 30 s, so nothing is submitted after a 40 s CLI wait gives up. Tests with
  independent wall and monotonic clocks in Tasks 5, 6 and 7, including a step back before the
  take (`test_wall_clock_step_back_does_not_extend_expiry`).
- **Clock stepped back between write and start.** The request `ts` is later than the new core's
  start, but within 2 s of its clock. The instance id must still expire it. Covered by the same Task
  7 test, parametrised on `ts` equal to, earlier than and later than the start.
- **The CLI gives up while the core is mid-admission.** The CLI's compare-and-clear sees the
  request already taken, reports "taken", and the cycle's order still goes out at most once. Task 8
  (`test_timeout_after_take_reports_taken`).
- **`SUBMITTED` read as success while the order row says `not_submitted`.** The runner commits
  `SUBMITTED` before `REJECTED`. The CLI must judge by the order row. Task 8
  (`test_submitted_cycle_with_not_submitted_row_exits_1`, with the second transition held).
- **A malformed `entry_requested` value** (hand-edited, or from an older CLI). The core must take
  it, answer `dropped: malformed request` and keep polling. It must not crash the loop, and it must
  not block later requests. Task 7 (`test_malformed_request_is_taken_and_dropped`).

---

## File Structure

| File | Change | Responsibility |
|---|---|---|
| `src/autotrader/core/config.py` | modify | `Broker` section, `OrdersMode`, live refusal, `OPERATOR_RULE_ID` reserved |
| `src/autotrader/broker/alpaca.py` | modify | `connect(..., orders_enabled=False)` |
| `src/autotrader/cli.py` | modify | pass `orders_enabled` to `connect`; `check-config` prints orders; `accept entry` |
| `src/autotrader/core/feed.py` | modify | `_on_late_bar` logs and continues on a write failure |
| `src/autotrader/core/bus.py` | modify | `EventBus.commit_tx` (eventless unit) |
| `src/autotrader/risk/reads.py` | create | `ReadSequence`: read-start counter, full-read stamps, `superseded()` |
| `src/autotrader/risk/types.py` | modify | `OrderResolution.read_seq`, `EntryIntent.not_after` |
| `src/autotrader/risk/engine.py` | modify | stamps reads, drops superseded decisions in `_resolve`, `not_after` in `check()`, `IO_TIMEOUT_S` |
| `src/autotrader/core/ledger.py` | modify | superseded check inside the incident build and the clock-start `commit_tx` |
| `src/autotrader/journal/repo.py` | modify | `strategy_trade_stats` excludes operator cycles; `cycle_for_request` |
| `src/autotrader/core/cycle.py` | modify | `orders` gate for scanner candidates; `on_operator`; shared `_Entry` run path |
| `src/autotrader/core/operator.py` | create | request protocol (CLI side and core side), `operator_decide`, `OperatorEntries` loop |
| `src/autotrader/core/runtime.py` | modify | wiring: `ReadSequence`, runner `orders`, `OperatorEntries`, dynamic sync interval, `core.orders` log |
| `src/autotrader/core/supervise.py` | modify | `Loop.interval_s` accepts a callable |
| `src/autotrader/core/position_manager.py` | modify | `reads_holdings_every_step` flag |
| `src/autotrader/broker/alpaca_http.py` | modify | `RequestRate` counters in `_AlpacaClient._send` |
| docs | modify | SPEC, runbook, alpaca-notes, PLAN, CLAUDE.md, decisions (Task 12) |

---

### Task 1: The `broker.orders` switch and the reserved rule id

**Files:**
- Modify: `src/autotrader/core/config.py` (new `Broker` class near `Shutdown`; `AppConfig`; `load_config`; `StrategyProfile._unique_rule_ids`)
- Modify: `src/autotrader/broker/alpaca.py:299-348` (`connect`)
- Modify: `src/autotrader/cli.py` (`check_config` only; the production `connect` wiring lands in
  Task 9, after the scanner gate (Task 6) and the Task 2-4 fixes, so no intermediate commit can
  write to Alpaca)
- Modify: `config.yaml` (add the `broker:` section with `orders: "off"` and the spec 4 comment)
- Test: `tests/unit/core/test_config.py`, `tests/unit/broker/test_alpaca.py`, `tests/unit/test_cli.py`

**Interfaces:**
- Produces: `OrdersMode = Literal["off", "operator", "on"]`; `class Broker(_Frozen): orders: OrdersMode = "off"`;
  `AppConfig.broker: Broker = Broker()`; `OPERATOR_RULE_ID: Final = "operator"` (in `core/config.py`);
  `AlpacaBroker.connect(settings, *, orders_enabled: bool = False, transport=None, close_s=BROKER_CLOSE_S)`.

- [ ] **Step 1: Write the failing tests**

```python
# tests/unit/core/test_config.py
def test_broker_orders_defaults_to_off_when_section_missing(tmp_path): ...
    # existing minimal config without `broker:` -> cfg.broker.orders == "off"

@pytest.mark.parametrize("value", ["off", "operator", "on"])
def test_broker_orders_accepts_quoted_values(tmp_path, value): ...  # paper config -> == value

@pytest.mark.parametrize("raw", ["off", "on", "yes", "true", "false"])  # written unquoted
def test_broker_orders_refuses_yaml_booleans(tmp_path, raw):
    with pytest.raises(ConfigError, match=r'broker\.orders.*"off".*"operator".*"on"'): ...

@pytest.mark.parametrize("orders", ["operator", "on"])
def test_broker_orders_refused_in_live_even_with_allow_live(tmp_path, orders):
    # mode: live, ALPACA_PAPER=false, Settings(allow_live=True)
    with pytest.raises(ConfigError, match="broker.orders .* paper only"): ...

def test_profile_refuses_reserved_operator_rule_id():
    with pytest.raises(ConfigError, match="rule id 'operator' is reserved"): ...

# tests/unit/broker/test_alpaca.py
async def test_connect_enables_orders_on_paper_when_asked(router):
    broker = await AlpacaBroker.connect(settings(), orders_enabled=True, transport=router.transport)
    assert broker.can_place_orders()
async def test_connect_keeps_orders_off_by_default(router): ...  # not can_place_orders()

# tests/unit/test_cli.py
def test_check_config_prints_orders(tmp_path):  # output contains "orders: off"
```

- [ ] **Step 2: Run them and watch them fail**

Run: `uv run pytest tests/unit/core/test_config.py tests/unit/broker/test_alpaca.py tests/unit/test_cli.py -k "orders or reserved" -v`
Expected: FAIL (`broker` is an unknown key under `extra="forbid"`; `connect` has no `orders_enabled`).

- [ ] **Step 3: Implement**

- `Broker.orders` uses a `field_validator(mode="before")` that rejects `bool` with:
  `broker.orders must be the quoted string "off", "operator" or "on" (YAML reads unquoted off/on as booleans)`.
- In `load_config`, after the `ALLOW_LIVE` check:
  `if config.broker.orders != "off" and config.mode != "paper": raise ConfigError(f"{path}: broker.orders {config.broker.orders!r} is paper only (mode is {config.mode})")`.
- `_unique_rule_ids` also raises `rule id 'operator' is reserved` when an id equals `OPERATOR_RULE_ID`.
- `connect` passes `orders_enabled` through to `cls(http, fees=..., orders_enabled=orders_enabled)`.
  The module docstring (line 54) and the `connect` docstring are rewritten in Task 9, when `run
  core` starts passing it; here they gain only "(default off)".
- `_run_core_process` is **not** changed here: it keeps `AlpacaBroker.connect` with its default
  (writes off) until Task 9.
- `check_config` prints `orders: {cfg.broker.orders}` after `mode:`. `cli_repair` stays as it is
  (writes off).

- [ ] **Step 4: Run the tests and see them pass**

Same command as Step 2. Expected: PASS. Then run the full suite with the commands from Global
Constraints.

- [ ] **Step 5: Commit**

```bash
git add src/autotrader/core/config.py src/autotrader/broker/alpaca.py src/autotrader/cli.py config.yaml tests/unit/core/test_config.py tests/unit/broker/test_alpaca.py tests/unit/test_cli.py
git commit -m "feat: broker.orders switch (paper only) and reserved operator rule id (D29 (2))"
```

---

### Task 2: Late-bar write failure logs and continues (spec 6.1)

**Files:**
- Modify: `src/autotrader/core/feed.py:619-650` (`_on_late_bar`)
- Test: `tests/unit/core/test_feed.py`

**Interfaces:** none new.

- [ ] **Step 1: Write the failing tests** (use the file's existing failing-session pattern for `_persist`)

```python
async def test_late_bar_older_than_window_write_failure_is_logged_not_raised(...):
    # bar.ts < known_from; upsert raises -> on_bar returns; log feed.bar_write_failed with late=True;
    # no alpaca_stream.bar_handler_failed (call on_bar directly: it must not raise)
async def test_late_traded_missing_minute_not_added_to_late_on_write_failure(...):
    # missing minute, volume > 0, upsert raises -> feed.late_minutes(symbol) unchanged, last_trade unchanged
async def test_late_empty_missing_minute_still_removes_trade_on_write_failure(...):
    # a traded late version first (write ok), then an empty version whose write raises ->
    # the minute is gone from _late (last_trade no longer returns it)
```

- [ ] **Step 2: Run them and watch them fail** — `uv run pytest tests/unit/core/test_feed.py -k late -v`. Expected: the three new tests FAIL with the raised DB error.

- [ ] **Step 3: Implement** — put each of the two `upsert_bars` calls in `_on_late_bar` inside a
  `try` (the same pattern as `_persist`, without `_unpersisted`). On failure log
  `feed.bar_write_failed` (symbol, ts, `late=True`, `error=repr(e)`). For the older-than-window
  path, just return. For the missing-minute path, a traded version is not added to `_late`, but an
  empty version still runs `late.pop(bar.ts, None)` and `_prune_late`. No retry. Update the
  docstring: a failed write is logged and dropped, and the next REST refresh or restart backfill
  fills the minute.

- [ ] **Step 4: Run the tests and see them pass** — same command; then the full suite.

- [ ] **Step 5: Commit** — `git commit -m "fix: late-bar write failure logs and continues like _persist (PLAN §4)"`

---

### Task 3: An eventless bus unit, and the clock start goes through it

**Files:**
- Modify: `src/autotrader/core/bus.py` (new method after `publish_tx`)
- Modify: `src/autotrader/core/ledger.py:537-562` (`_resolve` `start_clock` branch)
- Test: `tests/unit/core/test_bus.py`, `tests/unit/core/test_ledger.py`

**Interfaces:**
- Produces:
  `EventBus.commit_tx(write: Callable[[AsyncSession], Awaitable[bool]], verify: Callable[[AsyncSession], Awaitable[bool]], *, what: str) -> bool`.
  It runs `write` under the bus lock in one session and commits if `write` returns True, else rolls
  back. It returns whether it committed. A commit error is handled like `_unit`: roll back, then
  `verify` in a fresh session. If verify confirms, log `bus.commit_recovered` (`what`) and return
  True. Otherwise log `bus.commit_uncertain` and raise `CommitUncertain`. It is shielded like
  `publish_tx`, enqueues no event, and raises `BusClosedError` when the bus is closed.

- [ ] **Step 1: Write the failing tests**

```python
# test_bus.py
async def test_commit_tx_commits_write_and_publishes_no_event(...):  # events table unchanged, row written
async def test_commit_tx_rolls_back_when_write_returns_false(...):
async def test_commit_tx_waits_for_the_bus_lock(...):  # a held publish_tx build blocks it (Event-gated)
async def test_commit_tx_commit_error_confirmed_by_verify_returns_true(...):
async def test_commit_tx_commit_error_unconfirmed_raises_commit_uncertain(...):
async def test_commit_tx_after_close_raises_bus_closed(...):
# test_ledger.py
async def test_start_clock_persists_with_no_event(...):  # resolve_since == r.at; no new events row
async def test_start_clock_guard_unchanged(...):  # incident / settled / clock already set -> no write
```

- [ ] **Step 2: Run them and watch them fail** — `uv run pytest tests/unit/core/test_bus.py tests/unit/core/test_ledger.py -k "commit_tx or start_clock" -v`.

- [ ] **Step 3: Implement** — `commit_tx` as given in Interfaces. Share the commit / rollback /
  verify path with `_unit` through a private helper, so the uncertain handling lives in one place.
  In the ledger, `start_clock` becomes
  `await self._bus.commit_tx(write, verify, what="start_clock")`. `write` runs today's guarded
  UPDATE and returns `rowcount == 1`. `verify` reads the row and returns
  `order.resolve_since == r.at`. `clear_clock` stays a direct update (out of scope).

- [ ] **Step 4: Run the tests and see them pass**; full suite.

- [ ] **Step 5: Commit** — `git commit -m "feat: EventBus.commit_tx; type (b) clock start commits under the bus lock (spec 6.2)"`

---

### Task 4: A newer full read drops a type (b) decision (spec 6.2)

**Files:**
- Create: `src/autotrader/risk/reads.py`
- Modify: `src/autotrader/risk/types.py:145-157` (`OrderResolution`)
- Modify: `src/autotrader/risk/engine.py` (`__init__`, `_read`, `_read_order`, `_resolve`; module docstring section on `_status_unknown`)
- Modify: `src/autotrader/core/ledger.py` (`__init__`, `_incident` build, `start_clock` write)
- Modify: `src/autotrader/core/runtime.py` (one shared `ReadSequence` for the ledger and the engine, so
  the fix is live in `run core` from this commit on)
- Test: `tests/unit/risk/test_reads.py` (new), `tests/unit/risk/test_resolver.py`, `tests/unit/risk/test_unreadable.py`, `tests/unit/core/test_ledger.py`, `tests/unit/core/test_runtime.py`

**Interfaces:**
- Produces (`risk/reads.py`):
  ```python
  class ReadSequence:
      def start(self) -> int            # bumps and returns the counter: a type (b) read starts
      def full_read(self, row_id: int) -> None   # bumps; stamps row_id with the new value
      def superseded(self, row_id: int, read_start: int) -> bool  # stamp(row_id) > read_start
      def forget(self, keep: Collection[int]) -> None  # drop stamps of rows no longer unsettled
  ```
  This is a plain in-memory counter. There is no clock, no lock and no I/O.
- `OrderResolution.read_seq: int | None = None`. It is set on `start_clock` and on type (b)
  `incident` resolutions, and is None everywhere else.
- `RiskEngine.__init__(..., reads: ReadSequence | None = None)` creates its own if None. The
  property `RiskEngine.reads -> ReadSequence` exposes it.
- `Ledger.__init__(bus, sessions, *, reads: ReadSequence | None = None)`. With None, nothing is
  ever superseded (today's behaviour, so existing ledger tests are unchanged).

- [ ] **Step 1: Write the failing tests**

```python
# test_reads.py
def test_full_read_after_start_supersedes(): s=ReadSequence(); a=s.start(); s.full_read(7); assert s.superseded(7, a)
def test_full_read_before_start_does_not_supersede(): ...
def test_other_row_does_not_supersede(): ...
def test_forget_drops_stamps(): ...

# test_resolver.py / test_unreadable.py — each interleaving runs for three evidence kinds:
# (i) OrderNotFound read with _status_unknown evidence, (ii) malformed get_order,
# (iii) decoded get_order followed by malformed order_fills
@pytest.mark.parametrize("evidence", ["not_found_unknown", "malformed_status", "malformed_fills"])
async def test_full_read_before_decide_drops_the_decision(evidence): ...
    # concurrent check() sync with a full OrderUpdate completes between _read and _decide:
    # no start_clock, no incident in result.resolutions; log risk.decision_superseded
async def test_full_read_between_decide_and_apply_drops_at_ledger(evidence): ...
    # full read after sync_orders() returned, before ledger.apply_all: row has no incident,
    # resolve_since unchanged; risk.decision_superseded logged by the ledger
async def test_full_read_while_build_waits_for_bus_lock_drops(evidence, unit): ...
    # unit in {"incident", "start_clock"}: hold the bus lock with a gated publish_tx, start apply,
    # complete the full read while it waits, release: the build drops the decision
async def test_full_read_after_build_started_does_not_drop(evidence): ...
    # incident commits; the later read's clear_clock behaves as today
async def test_own_decode_before_malformed_fills_never_supersedes_itself(): ...
    # pass's own get_order decoded, order_fills malformed -> unreadable_order at the bound
async def test_concurrent_check_with_failing_fills_does_not_supersede(): ...
async def test_superseded_clock_start_leaves_resolve_since_unset(): ...
async def test_type_a_rows_unaffected(): ...  # type (a) link/incident carry read_seq None
async def test_waiting_row_logs_no_superseded(): ...  # a row inside its window with nothing decided: no log line
# existing tests in test_unreadable.py that expect the decisions this task drops; rewrite them
# (names kept, docstrings updated to the new rule):
# - test_a_check_reading_the_row_during_the_lookup_leaves_the_pass_its_evidence (line ~219):
#   now no incident; no OrderIncident / OrderIncidentCleared events; the row books and settles
# - test_unmapped_status_of_the_pass_survives_a_concurrent_clean_read (~637): now no start_clock;
#   the later clean read books and settles with no clear_clock action
# - test_unmapped_status_at_the_bound_survives_a_read_during_the_lookup (~675): now no incident
# Keep the "read completes after the build started" case as its own test (above). The Rig used by
# the ledger interleaving tests builds Ledger and RiskEngine with one shared ReadSequence.
# test_runtime.py
async def test_ledger_and_engine_share_one_read_sequence(...):    # ledger._reads is risk.reads
```

- [ ] **Step 2: Run them and watch them fail** — `uv run pytest tests/unit/risk/test_reads.py tests/unit/risk/test_resolver.py tests/unit/risk/test_unreadable.py tests/unit/core/test_ledger.py -k "supersed or reads" -v`.

- [ ] **Step 3: Implement**
  - Engine `_read`: right before `_read_order` for a row with a broker id, take
    `start = self._reads.start()` and keep it in a new `_Read.read_start: dict[int, int]`.
  - `_read_order` calls `self._reads.full_read(row.id)` just before it returns. It skips this when
    the fills read was skipped through the `fills_override` failure path: a status without fills
    is not a full read, although today that read still emits `clear_clock`. This is the
    conservative reading of spec 6.2; say so in the engine docstring so the two definitions do
    not drift apart. Because this sits inside `_read_order`, the reads from `check()`'s `_sync`,
    from the sync loop and from `_reread_incidents` all stamp.
  - `_resolve`, for a kind `b` candidate after `_decide`: if
    `self._reads.superseded(row.id, read.read_start[row.id])`, remove this row's `start_clock`
    appended in this pass, skip its incident, keep the row in `failed`, and log
    `risk.decision_superseded` (`order_row`, `decision` = the reason or `"start_clock"`).
    Otherwise attach `read_seq=read.read_start[row.id]` to its `start_clock` and incident
    resolutions. Log only when something was dropped (a `start_clock` appended in this pass or a
    non-None reason); a row that is merely waiting has no decision and gets no log line.
  - `_read` calls `self._reads.forget(unsettled)` next to its other per-row pruning, so stamps
    of rows that left the unsettled set are dropped.
  - Ledger `_incident` build and `start_clock` write: when `r.read_seq is not None` and
    `self._reads is not None` and `self._reads.superseded(r.order_row_id, r.read_seq)`, log
    `risk.decision_superseded` and return None / False before the UPDATE.
  - Rewrite the engine module docstring paragraph on `_status_unknown` evidence (lines ~76-91) and
    the PLAN §4 claim. A decision that a newer full read supersedes is now dropped, so the "still
    open" text is removed and replaced by the rule above.
  - Runtime: `reads = ReadSequence()`, passed to `Ledger(..., reads=reads)` and
    `RiskEngine(..., reads=reads)`.

- [ ] **Step 4: Run the tests and see them pass**; full suite. Confirm `risk/` coverage is still 100 %
  with `uv run pytest --cov=autotrader.risk --cov-branch --cov-fail-under=100 tests/unit/risk`
  (use the coverage command from CI if it differs).

- [ ] **Step 5: Commit** — `git commit -m "fix: drop a type (b) decision a newer full read superseded (spec 6.2)"`

---

### Task 5: `EntryIntent.not_after` in `check()` (spec 5.2 item 3)

**Files:**
- Modify: `src/autotrader/risk/types.py:16-24`, `src/autotrader/risk/engine.py` (`IO_TIMEOUT_S`, `check()`)
- Test: `tests/unit/risk/test_engine.py`

**Interfaces:**
- Produces: `EntryIntent.not_after: AwareDatetime | None = None` and
  `EntryIntent.not_after_mono: float | None = None` (on the engine's `monotonic` clock, which is
  `time.monotonic` in production); `IO_TIMEOUT_S: Final = 10.0` in
  `risk/engine.py`, used as the `io_timeout_s` default.

- [ ] **Step 1: Write the failing tests**

```python
async def test_check_rejects_request_stale_on_entry_without_order_row(...):
    # clock > not_after at entry -> approved False, reasons == ("request stale",),
    # a persisted risk decision, no order row, broker.submit_order not called
async def test_check_not_after_passing_at_entry_late_at_recheck_is_not_submitted(...):
    # clock advances past not_after inside the gate's final status call ->
    # OrderResult.status == "not_submitted", row status not_submitted, log reasons include "request stale"
@pytest.mark.parametrize("which", ["wall", "mono"])
async def test_check_rejects_when_either_deadline_passed(..., which): ...  # the other still in the future
async def test_wall_clock_step_back_does_not_extend_expiry(...):
    # wall clock stepped back 20 s inside the gate call, monotonic past not_after_mono -> not_submitted
async def test_scanner_intent_without_not_after_unchanged(...):
```

- [ ] **Step 2: Run them and watch them fail** — `uv run pytest tests/unit/risk/test_engine.py -k "not_after or request_stale" -v`.

- [ ] **Step 3: Implement** — one helper `_request_stale(intent) -> bool`: true when
  `not_after` is set and `self._clock() > not_after`, or `not_after_mono` is set and
  `self._monotonic() > not_after_mono`. At the top of `check()` inside the entry lock, if it is
  true, persist a rejected
  `RiskDecision(reasons=("request stale",))` the same way the state-unavailable path does, and
  return it. In the `late` tuple, add `("request stale",)` when `_request_stale(intent)`. These are
  synchronous reads, and no await is added before the submit. The monotonic deadline is what makes
  a wall-clock step back harmless; say so in the docstring.

- [ ] **Step 4: Run the tests and see them pass**; full suite + `risk/` coverage.

- [ ] **Step 5: Commit** — `git commit -m "feat: EntryIntent.not_after; check() refuses a stale operator request (spec 5.2)"`

---

### Task 6: The runner's orders gate, the operator cycle, and operator cycles kept out of evidence

**Files:**
- Modify: `src/autotrader/core/cycle.py`
- Create: `src/autotrader/core/operator.py` (this task adds only the request types and `operator_decide`; Task 7 adds the rest)
- Modify: `src/autotrader/journal/repo.py` (`strategy_trade_stats`, new `cycle_for_request`)
- Modify: `src/autotrader/core/runtime.py` (pass `orders=cfg.broker.orders` to `CycleRunner`: the
  parameter is required, so this lands with it)
- Test: `tests/unit/core/test_cycle.py`, `tests/unit/core/test_operator.py` (new), `tests/unit/journal/test_repo.py`, the four `CycleRunner(` call sites (`tests/unit/core/test_cycle.py`, `tests/integration/test_cycle_runner.py`, `test_startup_admission.py`, `test_runner_ledger_race.py`), and `tests/unit/core/test_runtime.py`: its `cfg` fixture loads the repo's `config.yaml` (`orders: "off"` since Task 1), so the `run_core` tests that wait for `cycle.admitted` (around lines 2002, 2164, 2453, 2474) set `broker.orders` to `"on"` (fixture parameter or `model_copy`)

**Interfaces:**
- Produces (`core/operator.py`):
  ```python
  @dataclass(frozen=True)
  class EntryRequest:
      request_id: str          # uuid4 hex; the identity
      symbol: str
      stop_pct: Decimal
      tp_pct: Decimal
      size_fraction: Decimal
      reason: str | None
      source: str              # "cli"
      ts: datetime             # aware; wall-clock expiry
      mono: float              # the CLI's time.monotonic() at the write; monotonic expiry
      core_instance: str
      def as_json(self) -> dict[str, Any]   # decimals and ts as strings
      @property
      def expires_at(self) -> datetime      # ts + ENTRY_REQUEST_MAX_AGE_S
      @property
      def expires_mono(self) -> float       # mono + ENTRY_REQUEST_MAX_AGE_S
      def stale(self, now: datetime, mono: float) -> bool  # now > expires_at or mono > expires_mono
  def operator_decide(ask: Decimal, req: EntryRequest, limits: RiskLimits) -> StubBuy | StubSkip
  ```
  `operator_decide`: `est_entry = ask × (1 + entry_slippage_bps/10,000)`,
  `stop = est_entry × (1 − P/100)`, `take_profit = est_entry × (1 + Q/100)`,
  `confidence = min(1, default_win_rate_prior + stub.CONFIDENCE_MARGIN)`,
  `size_fraction = F`. A stop ≤ 0 gives `StubSkip(f"stop {stop} <= 0")`.
- Produces (`core/cycle.py`):
  - `CycleRunner.__init__(..., orders: OrdersMode, monotonic: Callable[[], float] = time.monotonic)`.
    `orders` is **required** (the predicate is
    positive). Every existing test call site passes `orders="on"`.
  - `async def on_operator(self, request: EntryRequest) -> EntryAnswer` with
    `EntryAnswer = Admitted(cycle_id: int) | Dropped(reason: str)` (frozen dataclasses in
    `core/operator.py`). It raises on unexpected errors; the caller (Task 7) reconciles.
    Its first line is a positive predicate: `if self._orders == "off": return Dropped("broker.orders is off")`
    (the core checks again, whatever the CLI saw: spec 5.1, 5.3). It sets `_admitting_started`,
    as `_admit` does (the `recover()` guard). If `_closing` turns true after the cycle row
    committed, it logs `_not_started` and returns `Admitted(cycle_id)`: the row exists, and
    reconciliation would say the same.
  - Operator cycle row: `rule_id=OPERATOR_RULE_ID`,
    `signal_features={"_source": "operator", "_request_id": id, "_request_ts": ts.isoformat(), "stop_pct": str, "tp_pct": str, "size_fraction": str, "reason": reason}`.
- Produces (`journal/repo.py`): `async def cycle_for_request(session, request_id: str) -> int | None`.
  It filters `rule_id == "operator"` and `signal_features["_request_id"].as_string() == request_id`.
  `strategy_trade_stats` adds `Cycle.rule_id != OPERATOR_RULE_ID`.

- [ ] **Step 1: Write the failing tests**

```python
# test_cycle.py
@pytest.mark.parametrize("orders", ["off", "operator"])
async def test_scanner_candidate_dropped_unless_orders_on(orders):
    # open admission, nothing disabled; candidate -> no cycle; cycle.dropped reason
    # "scanner admission off (broker.orders: <orders>)"
async def test_scanner_candidate_admitted_with_orders_on(): ...
async def test_operator_entry_admitted_and_filled_through_check(...):
    # orders "operator", SimBroker; on_operator -> Admitted(id); join(); cycle SUBMITTED with a
    # `new` order (SimBroker acks new); then process a qualifying bar, run risk.sync_orders() and
    # ledger.apply_all() -> cycle FILLED;
    # cycle rule_id "operator", signal_features["_request_id"] == request.request_id;
    # the intent passed to check() has not_after == request.expires_at, stop/tp from percents
async def test_operator_entry_dropped_under_orders_off(): ...    # SimBroker, open admission -> Dropped("broker.orders is off"), no cycle
async def test_operator_admitted_when_closing_after_commit(): ... # close() races the commit -> Admitted(id), no task started
async def test_operator_entry_blocked_by_closed_admission(): ...  # Dropped("startup reconciliation pending")
async def test_operator_entry_blocked_by_gate(): ...              # Dropped("entries blocked: trading paused ...")
async def test_operator_entry_caps_apply(): ...                   # open cycle on symbol -> Dropped("open cycle on symbol")
async def test_operator_request_expired_after_gate_await(): ...   # clock passes expires_at during gate -> Dropped("request stale")
async def test_operator_request_expired_inside_build(): ...       # expiry during bus-lock wait -> Dropped("request stale")
async def test_operator_monotonic_deadline_survives_wall_step_back(): ... # wall stepped back during gate, mono past -> Dropped("request stale")
async def test_operator_cycle_expires_after_risk_check_advance(): ... # EXPIRED reason "request stale", check() not called
async def test_operator_skip_on_stop_not_positive(): ...          # stop_pct 100 not reachable (CLI); unit test operator_decide
async def test_cycle_admitted_log_carries_source(): ...           # cycle.admitted source="operator" / "scanner"

# test_operator.py
def test_operator_decide_geometry_and_confidence(): ...  # exact Decimals for ask 100, bps 10, P 1, Q 3
def test_operator_decide_skips_non_positive_stop(): ...

# test_repo.py
async def test_strategy_trade_stats_excludes_operator_cycles(): ...
async def test_cycle_for_request_finds_only_operator_cycle_with_that_id(): ...
```

- [ ] **Step 2: Run them and watch them fail** — `uv run pytest tests/unit/core/test_cycle.py tests/unit/core/test_operator.py tests/unit/journal/test_repo.py -v`.

- [ ] **Step 3: Implement**
  - In `_admit`, after `_blocked()`: `if self._orders != "on": self._drop(event, f"scanner admission off (broker.orders: {self._orders})"); return`.
  - Move the admission body (gate, lock, `build` with caps and insert, task start) into a shared
    `_admit_row(symbol, rule_id, features, details, *, recheck: Callable[[datetime], str | None] | None, entry: _Entry) -> int | str`.
    It returns the cycle id or the drop reason. The scanner path passes `recheck=None` and keeps
    its staleness check before the gate. The operator path passes
    `recheck=lambda now: "request stale" if request.stale(now, self._monotonic()) else None`, which
    runs after the gate await and inside `build`.
  - `_run` / `_prepare` take an `_Entry` instead of a `CandidateSignal`:
    `@dataclass(frozen=True) class _Entry: symbol: str; decide: Callable[[CycleSnapshot], Awaitable[Decision]]; stale: Callable[[datetime], str | None]; not_after: datetime | None; not_after_mono: float | None`.
    The scanner `_Entry` wraps `self._decide(candidate, snap)` and `signal_is_stale` ("signal
    stale"). The operator `_Entry` wraps `operator_decide` and `request.stale` ("request stale"). The
    intent gets `not_after=entry.not_after` and `not_after_mono=entry.not_after_mono`.
  - `cycle.admitted` and `cycle.dropped` carry `source="scanner"|"operator"`. Operator drops log
    `request_id`.
  - Update the module docstring: admission now applies to both sources, and the `orders` gate is
    described.

- [ ] **Step 4: Run the tests and see them pass**; full suite (all four runner call sites now pass `orders="on"`, and the runtime admission tests run with `orders: "on"`).

- [ ] **Step 5: Commit** — `git commit -m "feat: runner admits operator entries; scanner admission only under broker.orders on (spec 4, 5.3)"`

---

### Task 7: The request protocol and the core's poll loop (spec 5.2)

**Files:**
- Modify: `src/autotrader/core/operator.py`
- Test: `tests/unit/core/test_operator.py`

**Interfaces:**
- Consumes: `CycleRunner.on_operator`, `EntryRequest`, `Admitted | Dropped`, `repo.cycle_for_request`, `lock_flatten_state` pattern.
- Produces:
  ```python
  ENTRY_REQUESTED_KEY = "entry_requested"; ENTRY_RESULT_KEY = "entry_result"; CORE_INSTANCE_KEY = "core_instance"
  ENTRY_REQUEST_MAX_AGE_S = 30.0; ENTRY_REQUEST_FUTURE_S = 2.0; ENTRY_POLL_S = 1.0  # the loop interval (Task 9)
  class EntryRequestRefused(Exception)            # message is the CLI's text
  def parse_entry_request(value: object) -> EntryRequest | None   # caller tests the raw value for null first; None = malformed
  async def lock_entry_state(session) -> None     # UPDATE entry_requested SET key=key (as flatten)
  async def request_entry(sessions, *, symbol, stop_pct, tp_pct, size_fraction, reason, now, mono) -> EntryRequest  # mono: time.monotonic()
      # raises EntryRequestRefused("no core has run against this journal") / ("an entry request is pending (ts …)")
  async def clear_own_request(sessions, request_id: str) -> bool   # compare-and-clear; True = cleared
  async def read_entry_result(session) -> dict[str, Any] | None
  class OperatorEntries:
      def __init__(self, sessions, runner: OperatorAdmitter, *, clock=lambda: datetime.now(UTC), monotonic=time.monotonic) -> None
      instance: str                               # set by start()
      async def start(self) -> None               # write a fresh core_instance, then reconcile a stranded `taken` ("core restarted")
      async def step(self) -> None                # one poll; never raises (logs operator.step_failed)
  ```
  `entry_result` is `{"request_id", "request_ts", "outcome": "taken"|"admitted"|"dropped"|"expired", "cycle_id"?, "reason"?}`.
  `OperatorAdmitter` is a Protocol with `on_operator`.

- [ ] **Step 1: Write the failing tests** (in-memory SQLite journal as `test_flatten.py` uses; a fake admitter records calls)

```python
async def test_request_entry_requires_a_core_instance(): ...       # refused "no core has run against this journal"
async def test_request_entry_never_replaces_a_pending_request(): ...
async def test_take_is_at_most_once(): ...                         # two steps -> admitter called once; requested null
async def test_take_writes_taken_before_admission(): ...           # admitter sees entry_result outcome "taken"
async def test_admitted_answer_written_by_request_id(): ...
@pytest.mark.parametrize("case", ["wall_old", "wall_future", "mono_old", "mono_future"])
async def test_expired_at_take_is_never_run(case): ...             # outcome "expired"; admitter not called
async def test_wall_step_back_before_take_does_not_extend(): ...   # wall looks 5 s old, mono 31 s old -> expired
@pytest.mark.parametrize("ts_vs_start", ["equal", "earlier", "later_within_2s"])
async def test_request_for_previous_instance_expires(ts_vs_start): ...  # new start() id != request's -> "expired" ("not for this core")
async def test_request_without_instance_expires(): ...
async def test_next_request_waits_until_previous_final(): ...      # second request stays pending while result "taken"
async def test_failed_admitted_write_reconciled_to_admitted_and_order_once(): ...
    # result write raises once; next step reconciles admitted+cycle_id via cycle_for_request; admitter called once
async def test_db_outage_spans_result_write_and_retries(): ...     # fail N steps; no new take meanwhile; then answer written
async def test_admission_exception_reconciled_to_dropped(): ...    # no cycle -> "admission failed: RuntimeError"
async def test_admitter_commits_cycle_then_raises_is_admitted(): ... # cycle_for_request finds it -> admitted + id
async def test_crash_after_take_with_committed_cycle_startup_admitted(): ...
async def test_crash_after_take_without_cycle_startup_dropped_core_restarted(): ...
async def test_fresh_request_runs_after_each_reconciliation(): ... # parametrised over the four cases above
async def test_result_write_is_compare_and_set(): ...              # result for another request_id -> not overwritten
async def test_idle_poll_opens_no_write_transaction(): ...         # spy on lock_entry_state: not called when entry_requested is null
async def test_malformed_request_is_taken_and_dropped(): ...       # dropped "malformed request"; next valid request runs
async def test_clear_own_request_compare_and_clear(): ...          # other id -> False, value unchanged
# a `taken` with nothing in memory is reconciled from the journal (each followed by a fresh request that runs):
async def test_take_commit_raises_after_committing_is_reconciled(): ...  # cycle_for_request None -> dropped "admission failed: unknown"
async def test_expired_answer_write_fails_once_then_written(): ...
async def test_malformed_drop_write_fails_once_then_written(): ...
async def test_malformed_request_logged_once_per_take(): ...
```

- [ ] **Step 2: Run them and watch them fail** — `uv run pytest tests/unit/core/test_operator.py -v`.

- [ ] **Step 3: Implement**
  - `step()` is awaited inline by its own supervised loop task, so no admission is in flight when a
    step starts: any `taken` seen at the start of a step is settled. Reconciliation therefore reads
    the journal, not only memory:
    1. Read `entry_result` without the lock. If its outcome is `taken`, reconcile it under the lock
       (CAS on `request_id` and `taken`). A remembered **final answer** for that `request_id`
       (an `Admitted` / `Dropped` / `expired` / malformed `dropped` whose write failed) is written
       as it is. Anything else, including a remembered admission exception, goes to the journal
       first: `cycle_for_request` -> `admitted` + id; only if no cycle exists, `dropped` with
       `admission failed: <type>` (the remembered exception type) or `admission failed: unknown`
       (nothing remembered, e.g. the take's commit raised but committed). An exception is not
       evidence that no cycle exists. Then
       return; the next request waits. A failed reconciliation write is retried next step.
    2. Read `entry_requested` without the lock. If the raw value is null, return.
    3. Under `lock_entry_state`: re-read it (and `entry_result`; if it reads `taken`, roll back and
       return: step 1 handles it next time). Set `entry_requested` to null and write `taken`, then
       commit. Parse the value once, here (a malformed value is logged once).
    4. Classify the request as expired when `request.stale(now, mono_now)`, when
       `ts > now + 2 s`, when `mono > mono_now + 2 s` (written on another host or before a
       reboot), or when `core_instance != self.instance`. An expired request gets the `expired` answer by CAS.
    5. Otherwise call `runner.on_operator(request)` inside `try/except Exception`. A returned answer
       is kept in memory keyed by `request_id` and CAS-written. A raised exception keeps only its
       type, and the answer comes from the step 1 rule (journal first), in the same step. The memory entry
       is dropped once a final answer is written.
  - Every answer write is a CAS under the lock on `entry_result.request_id == id and outcome == "taken"`.
  - `start()` writes `core_instance = uuid4().hex` under the lock. It then reconciles a stranded
    `taken`: `cycle_for_request` gives `admitted`, otherwise `dropped: core restarted`. A failed
    `start()` raises (the runtime treats it like a failed `recover()`, Task 9).
  - Malformed value (`parse_entry_request` logs `operator.request_malformed`): take it, then write
    `dropped: malformed request` with the value's `request_id` when it is a string, else None.
  - Log lines: `operator.request_taken`, `operator.request_answered` (outcome, reason, cycle_id),
    `operator.answer_write_failed`.

- [ ] **Step 4: Run the tests and see them pass**; full suite.

- [ ] **Step 5: Commit** — `git commit -m "feat: operator entry request protocol, at most once with expiry and reconciliation (spec 5.2)"`

---

### Task 8: `autotrader accept entry` (spec 5.1)

**Files:**
- Modify: `src/autotrader/cli.py` (new `accept_app` Typer group, command `entry`)
- Modify: `src/autotrader/journal/repo.py` (new `entry_order_for_cycle`)
- Test: `tests/unit/test_cli.py`, `tests/unit/journal/test_repo.py`

**Interfaces:**
- Consumes: `request_entry`, `clear_own_request`, `read_entry_result`, `repo.cycle_for_request`, `IO_TIMEOUT_S`, `ENTRY_REQUEST_MAX_AGE_S`.
- Produces: `repo.entry_order_for_cycle(session, cycle_id: int) -> Order | None` (the cycle's
  `side == "buy"` row; there is at most one).
- Produces: `autotrader accept entry SYMBOL --stop-pct P --tp-pct Q [--size-fraction F] [--reason TEXT] [-c CONFIG] [--wait-s S (hidden, default 60)]`.

- [ ] **Step 1: Write the failing tests** (use `runner.invoke`; a fake core is a background thread or task that answers `entry_result`, as the flatten tests use the held journal lock)

```python
@pytest.mark.parametrize("args", [["DOGE/USD", ...], ["BTC/USD", "--stop-pct", "0", ...], ["BTC/USD", "--stop-pct", "100", ...],
                                  ["BTC/USD", "--tp-pct", "0", ...], ["BTC/USD", "--size-fraction", "1.5", ...]])
def test_bad_input_exits_2_and_writes_nothing(tmp_path, args): ...
def test_refused_with_orders_off_exits_2(tmp_path): ...
def test_wait_below_minimum_refused_exits_2(tmp_path): ...           # --wait-s 39 -> exit 2, message names 40 s
def test_no_core_instance_exits_1(tmp_path): ...                     # "no core has run against this journal"
def test_pending_request_exits_1(tmp_path): ...
def test_dropped_answer_prints_reason_exits_1(tmp_path): ...
def test_admitted_filled_with_order_row_exits_0(tmp_path): ...       # prints "cycle <id>: FILLED" + order row id/status
def test_submitted_cycle_with_not_submitted_row_exits_1(tmp_path): ...  # fake core holds the second transition while the CLI polls
def test_admitted_without_order_row_exits_1(tmp_path): ...           # cycle REJECTED by check()
def test_timeout_before_take_clears_own_request(tmp_path): ...       # prints "cleared"; entry_requested null
def test_timeout_after_take_reports_taken(tmp_path): ...             # prints "taken, no result"; exits 1
def test_result_for_other_request_falls_back_to_cycle_lookup(tmp_path): ...
def test_timeout_after_admitted_prints_cycle_and_order_row(tmp_path): ...  # cycle still RISK_CHECK, row pending -> "cycle <id>: RISK_CHECK" + row id/status, exit 1
# test_repo.py
async def test_entry_order_for_cycle_returns_the_buy_row(): ...
```

- [ ] **Step 2: Run them and watch them fail** — `uv run pytest tests/unit/test_cli.py -k accept -v`.

- [ ] **Step 3: Implement**
  - Validate before any DB access: the symbol must be in `load_profile(cfg.strategy).universe`,
    the percents are parsed as `Decimal`, and the wait must be at least
    `ENTRY_REQUEST_MAX_AGE_S + IO_TIMEOUT_S`. Each failure prints the reason and exits 2. The same
    applies to `cfg.mode != "paper"` and `cfg.broker.orders == "off"`.
  - `request_entry(..., now=datetime.now(UTC), mono=time.monotonic())`, both read together.
  - Wait loop (poll 0.5 s, one overall deadline):
    1. Wait for `entry_result.request_id == own`.
    2. On `admitted`, wait until the cycle has left `NEW`…`RISK_CHECK`.
    3. If no answer arrives, or the answer names another id, look up `cycle_for_request`.
  - Judge the outcome from the order row (`repo.entry_order_for_cycle`). Exit 0 only when the row status is not in {`rejected`,
    `not_submitted`} **and** the cycle is `SUBMITTED` or `FILLED`. Everything else exits 1.
  - On timeout with a known cycle (an `admitted` answer, or one found by `cycle_for_request`),
    print `cycle <id>: <state>` plus the order row id and status when one exists, and exit 1: an
    order may be live. Otherwise call `clear_own_request` and print `request cleared` or `request
    taken, no result`, then exit 1.

- [ ] **Step 4: Run the tests and see them pass**; full suite.

- [ ] **Step 5: Commit** — `git commit -m "feat: autotrader accept entry (spec 5.1)"`

---

### Task 9: Runtime wiring

**Files:**
- Modify: `src/autotrader/core/runtime.py` (`start()`, the loop list, module docstring)
- Modify: `src/autotrader/cli.py` (`_run_core_process` passes `orders_enabled`), `src/autotrader/broker/alpaca.py` (docstrings)
- Test: `tests/unit/core/test_runtime.py`, `tests/unit/test_cli.py`

**Interfaces:**
- Consumes: `CycleRunner(orders=)`, `OperatorEntries`. (The shared `ReadSequence` landed in Task 4.)

- [ ] **Step 1: Write the failing tests**

```python
async def test_core_logs_orders_value(...):                       # core.orders orders="operator"
async def test_operator_mode_core_drops_scanner_candidate_after_readiness_opens(...):
    # SimBroker (can place orders), orders "operator": wait for cycle.admission_open, publish a
    # CandidateSignal -> cycle.dropped "scanner admission off (broker.orders: operator)", no cycle row
# test_cli.py
def test_run_core_process_passes_orders_enabled_to_connect(tmp_path, monkeypatch): ...
    # orders "operator" -> run_core's connect_broker calls AlpacaBroker.connect with orders_enabled=True;
    # orders "off" -> orders_enabled=False (monkeypatched connect spy)
async def test_operator_entries_loop_runs_and_admits(...):        # SimBroker, orders "operator", request written -> cycle SUBMITTED, order new;
    # then drive a fill (sim.process_bar with a qualifying bar) and wait for the ledger.sync loop -> FILLED
async def test_core_instance_written_before_first_poll(...):
async def test_operator_start_failure_disables_operator_entries_only(...):
    # start() raises -> log operator.disabled, scanner/exit loops still start, no request taken
async def test_operator_poll_never_blocks_exits(...):             # a hung admitter: positions.manage keeps stepping
```

- [ ] **Step 2: Run them and watch them fail** — `uv run pytest tests/unit/core/test_runtime.py tests/unit/test_cli.py -k "orders or operator" -v`.

- [ ] **Step 3: Implement**
  - `_run_core_process` passes
    `connect_broker=partial(AlpacaBroker.connect, orders_enabled=cfg.broker.orders != "off")`. Rewrite
    `alpaca.py`'s module docstring line 54 ("which `connect()` never sets") and delete the
    `connect` docstring's "Order writes stay off" line: `run core` now sets it from `broker.orders`.
  - (`CycleRunner(..., orders=cfg.broker.orders)` landed in Task 6.) Log
    `core.orders orders=<value>` right after `core.broker_connected`.
  - `operator = OperatorEntries(sessions, runner)`, and `await operator.start()` after
    `runner.recover()` and before the `if control.requested:` line ("no await from here on"). If it fails, log `operator.disabled` (with exc_info) and do not add the
    loop.
  - Add `Loop("operator.entries", operator.step, ENTRY_POLL_S, SYNC_STALL_S)`.
  - The runner's `admission disabled: broker cannot place orders` stays and covers `off`.
  - Rewrite the module docstring's "With `AlpacaBroker`, order writes are off…" claims.

- [ ] **Step 4: Run the tests and see them pass**; full suite.

- [ ] **Step 5: Commit** — `git commit -m "feat: run core enables paper writes from broker.orders and runs operator entries"`

---

### Task 10: Request-rate counters (spec 7.1)

**Files:**
- Modify: `src/autotrader/broker/alpaca_http.py` (`_AlpacaClient`)
- Test: `tests/unit/broker/test_alpaca_http.py`, `tests/unit/broker/test_alpaca_data.py`

**Interfaces:**
- Produces: `class RequestRate` (in `alpaca_http.py`):
  - `begin(template: str, now: datetime) -> int`: called in `_send` **before any I/O**; returns the
    attempt's minute key (UTC minute of `now`), adds 1 to that minute's attempts and outstanding.
  - `end(minute: int, template: str, outcome: Literal["response", "failed", "cancelled", "not_sent"], headers: httpx.Headers | None, now: datetime) -> None`:
    books the outcome into the **start** minute, decrements outstanding, keeps `headers` of a
    `response` as that minute's latest, then logs every minute that is past and has no
    outstanding attempts.
  - `flush() -> None` (called from `aclose`): logs every unlogged minute, with `outstanding` set.
  - The line `alpaca.request_rate`: `api`, `minute`, `requests` (attempts minus `not_sent`),
    `by_template`, `cancelled`, `not_sent`, `outstanding`, `limit`, `remaining`, `reset`. A
    minute without attempts is never logged. A minute's line waits for its open attempts (at most
    the transport deadline) and is then logged by the next `end`/`begin`; `begin` also logs past
    minutes with nothing outstanding.
- `_AlpacaClient.__init__(..., clock: Callable[[], datetime] = lambda: datetime.now(UTC))`, passed
  through by `AlpacaHttp.__init__` and `AlpacaDataHttp.__init__` (so tests can inject it).
- Headers stay with the minute the request started in, so a line carries that minute's last
  response headers (the spec 7.2 comparison). A `cancelled` attempt is counted in `requests` and
  also reported as `cancelled`: a cancel during connect sent nothing, so the total is conservative
  for the 160/min check and `cancelled` tells how far it may exceed what Alpaca counted.

- [ ] **Step 1: Look up the header names.** Read Alpaca's current trading-API and market-data
  rate-limit docs and record the exact header names. Do not write them from memory. Put them in a
  module constant `RATE_LIMIT_HEADERS: Final = (...)` with a comment citing the doc URL.

- [ ] **Step 2: Write the failing tests**

```python
async def test_counts_per_minute_and_template_logged_at_boundary(...):
    # 3 requests minute m (2 templates), 1 in m+1 -> one alpaca.request_rate for m: requests 3, by_template {..}
async def test_request_not_sent_is_not_counted(...):        # ConnectError -> not in requests; not_sent == 1
async def test_failed_after_send_is_counted(...):           # ReadTimeout -> counted
async def test_non_2xx_counted_with_headers(...):           # 429 with headers -> remaining/limit/reset logged
async def test_no_log_for_minute_without_requests(...):
async def test_flush_on_aclose_logs_open_minute(...):
async def test_data_client_logs_api_data(...):              # api="data"
async def test_boundary_line_carries_previous_minutes_headers(...):
async def test_cancelled_counted_and_reported(...):          # cancelled == 1 in the line
async def test_attempt_counted_in_its_start_minute(...):     # sent 12:00:59, times out 12:01:04 -> minute 12:00
async def test_out_of_order_completion_across_boundary(...): # A starts m, B starts m+1, B ends first ->
    # m logged only after A ends; A in m, B in m+1
async def test_flush_reports_outstanding(...):
```

- [ ] **Step 3: Run them and watch them fail** — `uv run pytest tests/unit/broker/test_alpaca_http.py tests/unit/broker/test_alpaca_data.py -k request_rate -v`.

- [ ] **Step 4: Implement** — in `_send`, `minute = self._rate.begin(template, self._clock())` before
  the closed-client check, then exactly one `end(...)` on every path: `not_sent` in both
  `RequestNotSent` branches, `cancelled` in the `CancelledError` branch, `failed` in the generic
  `except Exception`, `response` (with `response.headers`) after a response. `begin`/`end` do no
  I/O except the log line, and never raise: wrap the log in `try/except Exception`.

- [ ] **Step 5: Run the tests and see them pass**; full suite.

- [ ] **Step 6: Commit** — `git commit -m "feat: per-minute Alpaca request counters with rate-limit headers (spec 7.1)"`

---

### Task 11: Order sync every 3 s while holdings are read every step (spec 7.3)

**Files:**
- Modify: `src/autotrader/core/supervise.py` (`Loop`, `_run`), `src/autotrader/core/position_manager.py` (`_control_phase`, new property), `src/autotrader/core/runtime.py` (`SYNC_SLOW_S`, the `ledger.sync` loop)
- Test: `tests/unit/core/test_supervise.py`, `tests/unit/core/test_position_manager_control.py`, `tests/unit/core/test_runtime.py`

**Interfaces:**
- Produces:
  - `Loop.interval_s: float | Callable[[], float]`. The supervisor reads it after each step. The
    callable must not raise (the runtime's reads a bool); a raising one is a bug, handled like a
    raising step: logged `<name>.step_failed` and the loop continues with no pause.
  - `PositionManager.reads_holdings_every_step: bool`, a property backed by a flag that each step
    sets in `_control_phase`. It is True iff a flatten request is pending, or a kill is active with
    `config.kill_flatten`. It starts False, and a step whose control read raised leaves the value
    computed so far.
  - `runtime.SYNC_SLOW_S = 3.0` and `run_core(..., sync_slow_s: float = SYNC_SLOW_S)`.

- [ ] **Step 1: Write the failing tests**

```python
# test_supervise.py
async def test_callable_interval_read_after_each_step(...):   # fake clock; starts at 0, 2, 5, 8 when callable switches 2->3
async def test_callable_interval_raising_logged_and_loop_continues(...):
# test_position_manager_control.py
async def test_flag_set_while_flatten_pending_and_cleared_after(...):
async def test_flag_set_under_kill_with_kill_flatten(...):
async def test_flag_false_under_kill_without_kill_flatten(...):
# test_runtime.py
async def test_sync_step_starts_3s_apart_under_pending_flatten(...):   # recorded step start times
async def test_sync_step_starts_3s_apart_under_kill_flatten(...):
async def test_sync_step_back_to_2s_once_cleared(...):
```

- [ ] **Step 2: Run them and watch them fail** — `uv run pytest tests/unit/core/test_supervise.py tests/unit/core/test_position_manager_control.py tests/unit/core/test_runtime.py -k "interval or flag or sync_step" -v`.

- [ ] **Step 3: Implement** — the supervisor keeps its start-to-start cadence. The sync loop's
  interval is `lambda: sync_slow_s if pm.reads_holdings_every_step else sync_s`. `check()`'s and
  `exit()`'s inline syncs are untouched. Update the supervise module docstring (interval may be
  dynamic) and the runtime docstring.

- [ ] **Step 4: Run the tests and see them pass**; full suite.

- [ ] **Step 5: Commit** — `git commit -m "feat: order sync every 3 s while a flatten or kill-flatten reads holdings each step (spec 7.3)"`

---

### Task 12: Docs in the implementation PR (spec 10)

**Files:** `SPEC.md`, `docs/runbook.md`, `docs/alpaca-notes.md`, `PLAN.md`, `CLAUDE.md`, `docs/decisions.md`, code comments touched above.

- [ ] **Step 1: Find falsified claims.** Run
  `rg -n --hidden "orders_enabled|can_place_orders|never sets|order writes (are|stay) off|until 1\.6d-2|no order row exists|strategy_trade_stats|Unknown-status evidence|Late-bar" SPEC.md PLAN.md CLAUDE.md docs src`
  and also search for absolutes (`ONLY`, `never`, `always`, `cannot`) near the touched concepts.
  Fix every hit, and write down which hits you checked.
- [ ] **Step 2: SPEC.** Update the implementation boundary (paper writes behind `broker.orders`),
  the broker section (`run core` sets `orders_enabled`), the kill-switch section (cancels and
  kill-flatten work under `operator`/`on`), §4.3 (operator cycles, `rule_id` `operator`, the
  request protocol summary, the exclusion from evidence for check 11, 1.7 and learning), §4.5
  check 11 (operator take-profits make check 11 exercised, not a gate) and §4.11 (the `broker`
  config key).
- [ ] **Step 3: Runbook.** Rewrite "Current limits". Add the `broker.orders` stages, `accept entry`
  with each outcome and exit code, the check 11 note, going back to `off` with open positions
  (exits latch without sending), the `cycle.dropped` operator reason in the admission table, the
  new log lines (`operator.*`, `alpaca.request_rate`, `risk.decision_superseded`), and the
  "Paper acceptance (1.6d-2)" checklist from spec 8 (command, what to look for, where to record).
- [ ] **Step 4: alpaca-notes.** Add the rate-limit header names with their source, and placeholders
  for the acceptance observations (filled in by Task 13).
- [ ] **Step 5: PLAN, CLAUDE.md, decisions.** Delete the closed §4 "1.6d-2 before writes" items
  (late-bar, unknown-status evidence; the request-rate, shared-budget and 401/429 items close in
  Task 13 with their outcomes). The "No submit queued after the pre-submit re-check" item closes
  too: no task adds a queue or an await there (Tasks 5 and 10 checked); record that in SPEC's
  broker section. Add the entry-request keys (`entry_requested`, `entry_result`) to the pre-live
  "`SELECT ... FOR UPDATE` flatten guards" follow-up. Add to the 3.5 items: operator-request expiry assumes the CLI
  and the core share one host's monotonic clock (spec 5.2); revisit with Postgres. Update CLAUDE.md's `run core` line and add the `accept entry`
  command line. Set D29's status to `accepted`.
- [ ] **Step 6: Commit** — `git commit -m "docs: 1.6d-2 enablement in SPEC, runbook, PLAN, CLAUDE.md; D29 accepted"`

---

### Task 13: Paper acceptance (owner runs the orders; spec 8)

This task is not code. The owner runs it on the branch before the PR merges. The agent prepares
each command and reads the logs, but places no order on its own initiative.

- [ ] **Step 1:** Run the core across 00:00 UTC with `orders: "operator"` (the midnight baseline,
  runbook).
- [ ] **Step 2:** Required items 1–10 of spec 8, each recorded as a bounded observation (date,
  sample, symbol) in `docs/alpaca-notes.md`. That includes the resolver bounds (item 9), the
  per-window request-rate counts against the 1.6d-1 model (item 10, spec 7.3 windows a/b/c) and
  the shared-budget result (spec 7.2, which closes D24 (4)). A measured component above the model
  stops the WP and goes back to the owner.
- [ ] **Step 3:** Record best-effort items if they occur. Move the ones not observed into PLAN
  follow-ups with their gate.
- [ ] **Step 4:** Set the PLAN 1.6d-2 row to `done, PR #N`. Close the request-rate and shared-budget
  follow-ups, with their outcomes in alpaca-notes or SPEC. The 401/429 item closes only if one
  occurred and the owner decided on it (D29 (5)); otherwise it moves to the follow-ups with its
  gate, like the other best-effort items.
- [ ] **Step 5:** `orders: "on"` only after the owner says so (stage 3); it is a config edit, not
  part of the PR.
- [ ] **Step 6: Commit** — `git commit -m "docs: 1.6d-2 paper acceptance observations"`
