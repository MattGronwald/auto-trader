# Implementation Plan

Delivery plan for `SPEC.md`: work packages and their state, open follow-ups and the critical path; decision records (G, D) are in [docs/decisions.md](docs/decisions.md). This file describes the current state and is rewritten in place (history: git and the PRs).

**Current state (2026-12-09):** Phase 0 done. Phase 1 open: 1.1–1.4, 1.R1, 1.R2, 1.5a–1.5d-3, 1.6a, 1.6b, 1.6c-1 and 1.6c-2 merged (last: 1.6c-2, PR #54). **Next: 1.6d** (Alpaca paper enablement); its preconditions are in §4 Follow-ups. Then 1.7 and 1.8 close Phase 1.

`autotrader run core` runs the market feed and resampler, the Signal Scanner, kill detection, the 60 s equity snapshot with the ledger cash check, the order-sync loop (2 s), the Position Manager (1 s) and the Cycle Runner (stub Decision Maker) behind the `admission.ready` loop. With `AlpacaBroker`, order writes are off and `can_place_orders()` is false until 1.6d: admission stays disabled, Position Manager triggers latch but nothing is sent, and no order row exists in production. With `SimBroker` (tests) the runner places entries and exits are sent. Working CLI commands: `check-config`, `db upgrade`, `kill`, `run core`, `flatten`, `repair`; `run api`, `review-now` and `backtest-signals` are stubs. Operator procedures: `docs/runbook.md`. Alpaca facts: `docs/alpaca-notes.md`. Operating constraint until 3.5: one dedicated paper account per journal.

---

## 1. Decision records

Resolved spec gaps (G) and owner decisions (D) are in [docs/decisions.md](docs/decisions.md).

## 2. Tech baseline

- Python 3.12, uv, `src/` layout, ruff + mypy (strict on `risk/`, `broker/`, `core/`), pytest + hypothesis + pytest-asyncio; CI enforces 100 % branch coverage on `risk/`.
- SQLAlchemy 2 async (`aiosqlite` dev, `asyncpg` prod from 3.5), Alembic with `render_as_batch=True`; JSON columns via SQLAlchemy `JSON`. SQLite runs with `foreign_keys=ON`, WAL and `busy_timeout` 5 s.
- Pydantic v2 domain types shared by core, API and agent schemas; `Decimal` for money/qty in the Risk Engine, broker adapter and journal, floats only in indicator math.
- structlog JSON, `cycle_id` bound via contextvars.
- Own httpx clients for trading and market-data REST (D22, D24); `alpaca-py` for the market-data stream only; `anthropic` SDK directly, no agent framework.
- One asyncio core process; the API is a separate process reading the same DB and writing `control_state` and the kill file.
- CI: GitHub Actions: ruff, mypy, pytest (unit + SimBroker integration), `pip-audit`.
- Tests use SimBroker and recorded fixtures. Real-API checks need Alpaca paper keys and access to the Alpaca hosts; check the current environment instead of assuming earlier network access.

---

## 3. Work packages

Each WP is one spec PR, one plan PR and one implementation PR, in that order (smaller early WPs had one PR). The state column names the implementation PR and its merge date. WP specs and plans under `docs/superpowers/` are frozen once their WP merges; SPEC.md and this file win any conflict. Phase DoDs are in SPEC §12.

### Phase 0 — Skeleton (done)

| WP | Scope | State | Spec / plan |
|---|---|---|---|
| 0.1 | uv project, ruff/mypy/pytest, CI, `.env.example`, package skeleton, typer CLI with stubs | done, PR #2, 2026-10-09 | — |
| 0.2 | Config + profile → pydantic models, profile hash, G7 evaluator validated at load | done, PR #3/#5, 2026-10-09 | — |
| 0.3 | SQLAlchemy models for all SPEC §7 tables, Alembic, repo layer; `Money` (exact Decimal; text on SQLite, NUMERIC(28,12) on Postgres) and `UTCDateTime` (naive rejected) columns; `risk_decisions.kind` (entry/exit) | done, PR #4, 2026-10-09 | — |
| 0.4 | Event bus: persist before delivery (persist failure → `publish` raises, nothing delivered), one queue + worker per subscriber, class-based subscriptions; structlog | done, PR #6, 2026-10-09 | — |
| 0.5 | Kill switch (file + `control_state`) and `ControlGate` (fails closed; exits stay allowed); `autotrader kill` writes the file before any DB setup; `kill --clear` holds a file latch for its duration and removes only its own | done, PR #7, 2026-10-09 | — |
| 0.6 | `Broker` protocol, domain types, `SimBroker` | done, PR #8, 2026-10-09 | — |
| 0.7 | `AlpacaBroker` paper read path and the G2/G10/fee-tier/asset-rule verification spike (`docs/alpaca-notes.md`) | done, PR #9, 2026-10-11 | — |
| 0.8 | Market feed: REST backfill, WS 1m bars, persistence, resampler (G5), verify-before-finalise, split health (D11), `BarClosed`, `run core`. DoD verified live 2026-10-11 (8.5-day backfill, streaming, `KILL` within a second, clean SIGINT) | done, PR #10, 2026-10-11 | — |

### Phase 1 — Deterministic loop (open)

| WP | Scope | State | Spec / plan |
|---|---|---|---|
| 1.1 | Indicators (EMA, RSI, ATR, VWAP, vol z, Bollinger, Donchian), `core/indicators.py`, definitions D12 | done, PR #11, 2026-10-11 | — |
| 1.2 | Signal Scanner (`core/scanner.py`, D13), subscribed in `run core`, persists `CandidateSignal`; the LLM budget gate is 2.1 | done, PR #12, 2026-10-11 | — |
| 1.3 | Risk Engine: `check()` + `exit()` (G1, G3, G4, D14), 100 % branch coverage gate | done, PR #13, 2026-10-11 | [spec](docs/superpowers/specs/2026-10-11-risk-engine-design.md) · [plan](docs/superpowers/plans/2026-10-11-risk-engine.md) |
| 1.4 | Cycle Runner FSM, stub Decision Maker (`agents/stub.py`), `EventBus.publish_tx`, bounded close (D15) | done, PR #14, 2026-10-11 | [spec](docs/superpowers/specs/2026-10-11-cycle-runner-design.md) · [plan](docs/superpowers/plans/2026-10-11-cycle-runner.md) |
| 1.R1 | Local hardening: **1.R1a** feed and check 2 reject non-finite, non-positive or crossed quotes (locked is valid) and invalid bars; REST quote refresh stores the quote, older quotes are ignored; `exit()` reads the broker only. **1.R1b** D16 net-loss sizing and expectancy, `risk.exit_slippage_bps` | done: 1.R1a PR #18/#19, 1.R1b PR #20, 2026-10-12 | — |
| 1.R2 | SimBroker fees and fills (D10): coin buy fee rounded up to 1e-9, exact cash, partial fills via scripted `FillPlan`, `Fill.fill_id`/`fee_asset`, `partially_filled`, dust | done, PR #21, 2026-10-14 | [spec](docs/superpowers/specs/2026-10-12-simbroker-fees-fills-design.md) · [plan](docs/superpowers/plans/2026-10-12-simbroker-fees-fills.md) |
| 1.5a | Runtime safety (§3.2 items 7, 8): single-writer lock, supervised loops, bounded shutdown, second-signal exit, watchdog | done, PR #23, 2026-10-15 | [spec](docs/superpowers/specs/2026-10-14-runtime-safety-design.md) · [plan](docs/superpowers/plans/2026-10-14-runtime-safety.md) |
| 1.5b | Fill/position accounting (§3.2 items 3, 6; D17): `core/ledger.py`, `RiskEngine.sync_orders()`, cash check | done, PR #25, 2026-10-15 | [spec](docs/superpowers/specs/2026-10-15-fill-position-accounting-design.md) · [plan](docs/superpowers/plans/2026-10-15-fill-position-accounting.md) |
| 1.5c | Exit management (§3.2 items 2, 5; D18): Position Manager, `core/exit_rules.py`, `core/flatten.py`, `autotrader flatten`, `shutdown.flatten`, sync and Position Manager loops in `run core` | done, PR #28, 2026-11-09 | [spec](docs/superpowers/specs/2026-10-19-exit-management-design.md) · [plan](docs/superpowers/plans/2026-10-19-exit-management.md) |
| 1.5d-1 | Pre-admission hardening (D19): baseline freshness, snapshot-overdue and unsettled-sell rejections, cash check in `run core`, `events.type` index, pre-submit re-check | done, PR #32, 2026-11-10 | [spec](docs/superpowers/specs/2026-11-09-pre-admission-hardening-design.md) · [plan](docs/superpowers/plans/2026-11-09-pre-admission-hardening.md) |
| 1.5d-2 | Order resolver and journal repair (§3.2 item 4; D20): namespaced client ids, bounded resolver (`risk/resolve.py`), `autotrader repair` (`cli_repair.py`, `core/repair.py`) | done, PR #35, 2026-11-11 | [spec](docs/superpowers/specs/2026-11-10-order-resolver-repair-design.md) · [plan](docs/superpowers/plans/2026-11-10-order-resolver-repair.md) |
| 1.5d-3 | Startup sequence and Cycle Runner admission (§3.2 item 1; D21): runner wired into `run core`, `core/admission.py`, runner/ledger race integration test | done, PR #39, 2026-11-12 | [spec](docs/superpowers/specs/2026-11-11-startup-admission-design.md) · [plan](docs/superpowers/plans/2026-11-11-startup-admission.md) |
| 1.6a | Alpaca order methods (D22): own httpx transport (`broker/alpaca_http.py`), submit/cancel/`get_order`/client-id lookup with writes switched off, strict response validation, `unknown_status` incident, type/limit/TIF in the resolver match | done, PR #43, 2026-11-23 | [spec](docs/superpowers/specs/2026-11-12-alpaca-order-methods-design.md) · [plan](docs/superpowers/plans/2026-11-22-alpaca-order-methods.md) |
| 1.6b | Alpaca fills and ledger hardening (D23): `order_fills` from `FILL` activities, estimated fees, coin-fee rounding allowance (migration 0008), `invalid_fill`, `fills_missing`, `repair fills-missing`, 2-cent cash tolerance | done, PR #47, 2026-12-06 | [spec](docs/superpowers/specs/2026-12-04-alpaca-fills-ledger-design.md) · [plan](docs/superpowers/plans/2026-12-04-alpaca-fills-ledger.md) |
| 1.6c-1 | Market-data transport (D24): `AlpacaDataHttp`, trading DNS on own threads (`broker/alpaca_dns.py`) | done, PR #51, 2026-12-07 | [spec](docs/superpowers/specs/2026-12-06-market-data-transport-design.md) · [plan](docs/superpowers/plans/2026-12-06-market-data-transport.md) |
| 1.6c-2 | Entry validation (D25): quote and last-trade age, `buying_power`, broker min/max notional, held-position marks, close/re-entry pinned by tests, `scanner.candidate` ages | done, PR #54, 2026-12-09 | [spec](docs/superpowers/specs/2026-12-07-entry-validation-design.md) · [plan](docs/superpowers/plans/2026-12-08-entry-validation.md) |
| 1.6d | Enablement and paper acceptance: `can_place_orders()` true for Alpaca paper only (`ALLOW_LIVE` alone enables no live write before Phase 5), admission opens on Alpaca paper, the preconditions and paper acceptance tests in §4 Follow-ups | **next** | — |
| 1.7 | `backtest-signals`: rule hits and forward returns at 1h/4h/8h, no look-ahead, warm-up and incomplete-horizon exclusions; observation provenance (observed/synthetic/unverified) and suppression/rejection counts per symbol, rule, UTC hour and weekday/weekend; strategy evaluation per §3.3 and SPEC §16.1 | open | — |
| 1.8 | Phase 1 acceptance suite for §3.2: entry/partial fill/exit on SimBroker, kill and late fill, submit/ack/DB failures, duplicate/out-of-order fills, restart ownership, unresolved reconciliation; 1.R/1.5/1.6 regressions; paper smoke evidence recorded separately from fixture results | open | — |

### 3.2 Position management and recovery acceptance (1.5–1.6)

All eight are implemented on SimBroker; 1.6d proves them on Alpaca paper, 1.8 collects the acceptance suite.

1. **Safe startup** (D21): lock, paper mode, cycle recovery, broker reconciliation, restored exit state and overdue exits acted on, then admission. Failure keeps entries off; exits stay available when broker position and mode are known. Account binding and Postgres ownership: 3.5.
2. **Exit contract** (D18): durable stop, TP, initial risk, deadline and trailing state; acquired qty protected at once, partial fills included. Phase 1 holds for `risk.max_hold_min`; Phase 2 clamps the agent's hold time.
3. **Order/fill handoff** (D15, D17): reconcile every row with unapplied fill effects, final statuses included, whatever the cycle state; reservations stay until applied; any fill → `FILLED`; when the ledger completes the cycle, a final zero fill → `REJECTED` when the order never got a broker id (e.g. `not_submitted`, also when the ledger beats the runner), else `EXPIRED`; the runner records an acknowledged `rejected` as `REJECTED` itself, so one with a broker id ends `EXPIRED` only if the ledger writes first; terminal cycles are never reopened.
4. **Bounded resolution** (D20, D22): transport deadline ≤ the engine I/O budget (10 s); `order_visibility_allowance_s` 60 s, `order_resolution_timeout_s` 80 s (10 transport + 60 visibility + 10 final lookup), persisted across restarts. These are local operational bounds, not a verified Alpaca guarantee (validate in 1.6d). A zero-match lookup never proves non-submission (a timeout cannot rule out later acceptance): by the deadline the row becomes an operator incident, reservations stay, nothing is retried blindly. `not_submitted` only from proof (`RequestNotSent`, budget spent before the call) or `repair not-submitted` with evidence.
5. **Retry and kill/flatten** (D18, D20): a proven-unsent exit retries after re-reading the free qty; kill/flatten cancels entry orders through the engine (never protective sells), sends audited reduce-only exits, handles late fills and reports dust; "flat" means no sellable holding and no unresolved order.
6. **Accounting** (D17, D23): positions and estimated fee-adjusted realized P&L on close; unexplained discrepancies pause entries; posted-activity reconciliation is 3.1.
7. **Shutdown** (1.5a, D21): close admission, stop feed work, drain or force-cancel the runner, drain the bus; watchdog and second-signal deadline; forced cancellation is not proof that broker work stopped.
8. **Local liveness** (1.5a, D19): kill/control polling independent of the feed, an OS lock per journal (PID diagnostic only), `risk.snapshot_overdue` after 2 × the interval, entries fail closed on unavailable state.

### 3.3 Strategy evaluation and evidence (1.7)

SPEC §16.1 proposes a BTC-only, slower-signal candidate with lower exposure and LLM spend. It is a proposal, not an approved profile or a claim of profitability.

- Compare the baseline and named variants on the **same time-ordered data** with identical fee, slippage and fill assumptions. Split exploratory and held-out windows before choosing parameters; report every variant tried, sample counts and uncertainty. Too few eligible trades is inconclusive.
- Report rule hits → data-quality/spread/volume suppressions → candidates → risk rejections (especially expectancy) → executable trades, per symbol, UTC hour and weekday/weekend, with warm-up, missing horizons and synthetic bars separated. Historical spread and executability cannot be inferred from OHLCV; missing quote history is a stated limitation.
- Use the current fee tier, spread, adverse slippage/gap scenarios and **all** LLM costs (rejected cycles and reviewer spend included), normalised to the ~1,000 EUR account with a recorded USD conversion, next to the actual paper balance. Forward return is a signal diagnostic, not a stop/TP execution backtest.
- Cost floor of check 11 (D16 model, profile's 10 bps exit slippage on TP and stop): at `p = 0.50`, TP = 2R and 25 bps per leg, positive EV needs a stop distance > **1.2037 %** of entry with USD buy fees (`quote`, SimBroker) or > **1.2050 %** with coin buy fees (`base`, Alpaca), i.e. ATR > 0.8025 % / 0.8033 % for the 1.5 ATR stub stop. This is a floor, not a reason to widen stops or weaken the check; stop slippage and LLM spend raise the practical hurdle.
- Record a retain/change/inconclusive decision before Phase 2 spends money. Risk, universe or timeframe changes need human approval and a new profile hash; never relax risk checks to manufacture trades. The Phase 1 end-to-end gate stays distinct from the positive-economics gate for live.

### Phase 2 — Agents

| WP | Scope | State |
|---|---|---|
| 2.1 | Cost meter around every Anthropic request; verified model/price table versioned in config, all billable token classes. Atomic durable daily reservations shared by concurrent cycles and the reviewer (manual calls included); reconcile actual usage, keep unresolved charges after timeout/restart, no unreserved SDK retries. Unknown model/price fails closed. Hard budget → the scanner stops emitting; admitted calls need reservations too. | open |
| 2.2 | Agent runner: template rendering, typed structured output, request/response/usage in `agent_calls`, bounded output tokens/timeouts, explicitly budgeted retries; malformed output fails the cycle. Rich intent in `order_intents`; BUY maps to `EntryIntent`, SKIP to `REJECTED`; hold time/thesis go to the Position Manager; no LLM inside Risk Engine checks. | open |
| 2.3 | Technical Analyst + Decision Maker, `prompts/*/v1.md`, prompt hash/version per call. | open |
| 2.4 | Recorded-fixture replay (calls served from `agent_calls`) for CI and dry runs. | open |
| 2.5 | Reserve worst-case call cost against `llm_usd_per_cycle_max` and the 2.1 daily ledger; reject before calling if either remainder is short. Tests: parallel cycles, usage lost after timeout, failed/malformed paid responses, UTC rollover, restart. | open |

### Phase 3 — Journal & Dashboard

| WP | Scope | State |
|---|---|---|
| 3.1 | Metrics on top of the 1.5/1.6 accounting: R-multiple, MAE/MFE, holding time, LLM attribution (rejected/no-trade cycles and reviewer overhead included), benchmark return per window. Reconcile estimated fees with posted `CFEE` activities (stable activity ids, fee asset/amount, quote valuation) in paper and live, without double counting coin deductions or the sell fee already netted in cash; the `CFEE` date can be later than the trade (paper, 2026-10-14). Residuals stay provisional estimates with provenance and bounds until fill-linked reconciliation. R-multiples use `positions.initial_risk` (fixed at open; trailing never changes it). Equity-snapshot exposure values an unpriced holding at cost basis (informational only): label it as an estimate, not a market valuation. | open |
| 3.2 | FastAPI: bearer auth, REST read endpoints, control actions (pause/resume/flatten/kill), `/ws/events`. | open |
| 3.3 | Dashboard scaffold: Vite + React + TS + Tailwind, dark theme, mobile-first Overview. | open |
| 3.4 | Views: Overview, Cycles (timeline drill-down), Positions & Trades, Control. | open |
| 3.5 | Until 3.5 `run core` refuses any non-file journal (Postgres, `:memory:`): the single-writer lock needs a file. Docker Compose: core, api, postgres, dashboard (nginx), shared control volume (G8). `asyncpg` and a CI job with a Postgres service running migrations + `tests/unit/journal` (today Postgres DDL is checked by compile only). Persistent account/mode binding, baseline/cash-flow discontinuity detection (deposits, withdrawals) and Postgres ownership/recovery before live. Carry the 1.6 transport contracts to production; server/driver statement deadlines; verify previous writer transactions resolved before admission (a fresh pool is not enough). Flatten-state guards need `SELECT ... FOR UPDATE` on Postgres (SQLite takes its write lock, `flatten.lock_flatten_state`). Test account mismatch, deposits/withdrawals, stale baselines, two writers and late commits against real Postgres. | open |
| 3.6 | Fill export (CSV) for tax tooling. | open |

### Phase 4 — Learning Loop

| WP | Scope | State |
|---|---|---|
| 4.1 | Hypothesis registry and lifecycle, `applies_to` predicates via the shared evaluator (own name vocabulary in `core/features.py`; glob matching if wanted). | open |
| 4.2 | Versioned predicate/baseline/window definitions; evidence from journal facts, never LLM-supplied statistics. Discovery separated from forward evaluation, uncertainty and repeated-testing limits reported, auditable bootstrap. Matching vs non-matching is descriptive, not causal. Needs a migration for `applies_to` and evidence provenance. | open |
| 4.3 | Journal Reviewer agent + scheduler (03:00 Europe/Berlin); output consumed by code enforcing SPEC §8.3. Replace `_check_cron` in `core/config.py` with the scheduler's parser so load-time validation matches runtime. | open |
| 4.4 | Active Learnings injection, `learnings_applied` attribution, cap handling. | open |
| 4.5 | Dashboard views Learning + Strategy & Risk (risk edit with confirmation, reason and event). | open |

### Phase 5 — Live gate

Not code-first. SPEC §12 checklist plus: VPS + Compose + Postgres backups, an alerting channel (ntfy is the cheapest), `ALLOW_LIVE` + two-step confirm + `ModeChanged` event, tighter live risk limits, the 3.5 account binding/discontinuity/ownership work and the pre-live items in §4 Follow-ups. Kraken adapter only if Alpaca live crypto is unavailable for German residents.

---

## 4. Follow-ups (open items only)

### Before 1.6d enables writes
- **Unretried `BarClosed` write.** A failed `BarClosed` write is never retried (`MarketFeed.on_bar`, the verification tick `_finalize_due`), so the Scanner never evaluates a lost signal-timeframe aggregate. In the tick it also loses more: the resampler hands over a closed batch (all symbols and timeframes; `close_until`, or one `add`) already advanced, and each aggregate is appended to history just before its event, so a failure drops the batch's not yet handled aggregates from history for good, skewing those symbols' later indicators. `_finalized_until` also stays put after minutes left `_pending`; the next tick re-accepts them as new (duplicate 1m history entries and events) and re-adds them to the resampler, doubling a minute's volume in a still-open aggregate, which can inflate `vol_z` and trigger a false signal. Fix: make finalising idempotent (skip minutes already in the 1m history, or advance per symbol); append the whole closed batch to history before publishing any event and retry the unpublished events, or keep the batch until every event is out. Acceptance: two symbols close the same window and one event write fails; after the retry both histories and both event streams hold that window exactly once. No exit impact (exits do not use `BarClosed`).
- **Request rate.** A pending flatten alone reads `get_positions` twice per 1 s Position Manager step (`_sell_external` and `_flat_check`, 120/min) plus about 90/min for three status polls, above Alpaca's 200/min before any submit. Measure the trading-API rate over a full minute with a pending flatten, three unsettled orders, a failing exit and one open `fills_missing` row; it must stay ≤ 160/min (80 %). Otherwise reduce reads first: one `get_positions` per step shared by both callers, slower status polls during a flatten, and a throttle for the holdings check (it reads broker positions every admission tick until it passes).
- **Shared rate budget (D24 (4)):** establish whether the data API and the trading API share one 200/min budget; if they do, a failing data API can push `POST /orders` into 429 (`unknown`, D22 (2)).
- **Far-future timestamps:** `MarketFeed._accept_quote` drops only quotes older than the stored one and `_observe` keeps the maximum timestamp, so one quote with a far-future timestamp freezes the symbol's quote (every later quote refused as out of order, the symbol never stale) and the Position Manager's bid. Refuse quotes and bars beyond a skew tolerance in the feed.
- **Age-bound calibration (owner decision, D25):** set `risk.max_quote_age_s` / `risk.max_last_trade_age_s` from the `scanner.candidate` ages plus decision latency (those ages are read at publish, before the Decision Maker, and only on signal minutes, so they understate what `check()` sees; or log the ages at `check()` too). Decide whether one global pair can work and whether held marks in check 8 need a different rule than the entry symbol. Bounded observation (recorded paper 1m bars 2026-10-02 22:20 to 2026-10-11 10:59, one sample): most bars carry volume 0 (BTC 6,724 of 11,036, ETH 3,379 of 5,314, SOL 5,551 of 6,907); the 1.6c-2 reviewer's time-weighted estimate (not re-derived) is a last trade older than 120 s about 44 % of the time on BTC, 72 % on ETH and 80 % on SOL, so with today's bounds one non-dust SOL holding would block entries on every symbol about 80 % of the time.
- **Deterministically failing reads of a linked row (I1):** a linked row whose `get_order` fails deterministically (a malformed 2xx: contradictory fill, another id, a bad decimal) or whose `order_fills` fails (a malformed activity, the page cap) lands only in the sync pass's `failed`: no bound, no incident, a traceback every 2 s, entries fail closed on all symbols. Give it a typed error on the bounded type (b) path (incident at the bound) and rate-limit its logging.
- **Linked row without a client id (1.6a M1):** one unmapped-status read makes it a permanent `no_ownership_proof` incident at once; for a row in `_status_unknown`, wait to the bound and return `unknown_status`.
- **Ack with a `filled`/0 contradiction** logs no broker order id; log it as the unknown-status path does.
- **Off-pattern position symbol (N1):** a position symbol outside `[A-Z0-9]+/[A-Z0-9]+` fails the whole `get_positions` read, and every exit reads positions, so one such holding blocks all exits (fail-closed; no known Alpaca crypto symbol is affected). Decide per-position skip-and-alert versus fail-all.
- **Transport and teardown:** a floor for the broker teardown step budget (e.g. `floor_s=1.0`; `runtime.py` has none for the `broker` step); an `alpaca.http` warning line for a call cancelled in flight (an engine-timeout `unknown` needs a transport record); decide the handling of a 404 with an unparsed body, with paper evidence; derive the paper-only write guard from the `AlpacaHttp` base URL, or let one factory own both (today `paper` is an independent constructor argument; M5); verify, and prevent if real, that a request still in its connect phase when the clients close can be sent afterwards (from reading httpcore's pool `aclose`, untested; teardown only; M7). Optional: `_ClosingStream.start_tls` hardening (an `aclose` error must not replace the `CancelledError`), a bounded `aclose` in `_check_broker`'s `except`, and `diag` any response-derived fields added to `risk.order_lookup_mismatch`.
- **Engine I/O budget:** a hanging `order_fills` or `get_order` of an ordinary linked row can still use an entry's budget. `FILLS_LOOKAHEAD` (`broker/alpaca.py`) is pinned by a test to the default `io_timeout_s` (10 s), so a configured non-default budget diverges from the spec's `+ io_timeout_s`: decide whether to derive it.
- **Admission readiness (1.5d-3 review):** (M1) a complete Position Manager report from a step after `T_b` keeps counting for readiness (c) even when later steps raise or hang; decide whether (c) requires the latest step attempt to be complete. (M5) with `shutdown.timeout_s` up to about 21 s a hung `check()` can leave the shutdown flatten under 1 s (`runner.close` gets `min(CLOSE_BUDGET_S, remaining - 1)`); reserve a share for the flatten when `shutdown.flatten` is true, or validate `timeout_s` against `CLOSE_BUDGET_S`. Accepted costs to revisit: an exit left unsettled after `T_b`, or a position reporting `failed`, keeps admission closed until it settles or is repaired; a cash fault set and cleared between two ticks is not seen.
- **Dust-only holdings summed at the broker:** several sub-`min_qty` buys that each end as `DustLeft` can add up to `>= min_qty`; `HeldPosition.is_dust` then treats the sum as a real holding, and on a quiet symbol check 8 rejects every entry until a traded bar arrives. Recovery: flatten sells it as an external sale (runbook, "held position … has no current price"). Decide: accept it, or make `HeldPosition.is_dust` / check 8 aware of summed dust (`risk/types.py`).
- **Submit 401/429:** decide with paper evidence whether a submit answered 401 or 429 proves no order was created (`not_submitted`, retried) or stays `unknown` (resolver); a 429 storm would otherwise create incidents.
- **No submit queued after the pre-submit re-check:** the request-budget work must not add a queue between the re-check and the send (the order's age at Alpaca is the bound plus the remaining I/O budget).
- **Test harness:** engine-level paper-acceptance tests through `AlpacaBroker` need a mock that echoes the request's `client_order_id` (recorded acks carry the probe's id).

### 1.6d paper acceptance (owner runs the orders)
- Validate the resolver bounds (`order_visibility_allowance_s` 60 s, `order_resolution_timeout_s` 80 s) against observed visibility.
- Reserved sell qty, dust, delayed acceptance/visibility, missing orders; the `qty_available` mapping under a resting sell; exact-qty sells beyond one sample per symbol.
- A partly filled, then cancelled IOC order (does the `FILL` `order_id` filter return its fills?) and a multi-fill buy (coin fee rounded per fill or per order?) (D23 (5)).
- Whether the buy-side close-at-0 residue occurs: per-fill coin-fee estimates against one rounding per order can leave up to `(n-1) × 1e-9` at the broker with no allowance carried.
- An order that turns final more than 80 s after `submitted_at` gets about one pass for its activities before `fills_missing` is raised (then 30 s re-reads, self-clearing): observe how often.
- An IOC buy sized exactly at the cash cap (`buying_power / (entry × (1 + taker))`) is accepted (else add a margin on buying power), and whether Alpaca reserves more than qty × limit for it.
- Admitted entries on every universe symbol, not only age rejections. With the 1.5 ATR stub stop, check 11 passes only when ATR > ~0.80 % of price (§3.3), so most stub cycles reject on expectancy; plan how the acceptance run gets entries without relaxing checks.
- A partly booked `fills_missing` buy followed by a Position Manager exit (the sell is held behind the incident row until the buy's fills appear); belongs with the pre-live missing-buy-fills decision.

### Pre-live (Phase 5 gate)
- REST quote fallback for held symbols when the feed has no trusted bid (D18 (12)); today only time and, when enabled, stale exits fire without one.
- A buy recovery path if 1.6d shows buy fills missing from both reads (D23 (4)).
- Broker stop-limit backup (G2): optional; decide after a paper test (trigger source and gap behaviour are unverified).
- Re-verify Alpaca facts on a live account: the $10 buy minimum and $200,000 maximum notional, fee tiers, asset rules, `CFEE` posting time, live availability for German residents (`docs/alpaca-notes.md`).
- The unexplained paper cash drop of -19.84 USD (2026-10-12 → 2026-10-14): re-check, ask Alpaca if it recurs.
- Run the core on the always-on host under a process supervisor whose stop timeout ends in SIGKILL: the second-signal exit and the watchdog are Python code, which a main thread stuck in a GIL-holding native call defeats.
- The 3.5 items: account/mode binding, cash-flow discontinuities, Postgres ownership, statement deadlines, `SELECT ... FOR UPDATE` flatten guards.

### Before the universe or timeframes grow
- The feed tick's REST waits are at most `8 + n × 6` s for `n` symbols, under `FEED_STALL_S` (30 s) only for `n <= 3`; persisting and publishing recovered bars after a long outage runs outside that bound, so a catch-up tick can still log `feed.tick.stalled` (`FEED_STALL_S` only logs). The backfill's page cap (100,000 bars) and 60 s deadline fit the current profile, not about nine symbols or a 1d trend timeframe, and one 429/504 fails the backfill (no retries), keeping admission closed until a restart. Revisit the deadlines or the refresh pass first; `check-config` does not enforce this (SPEC §6).
- `feed.stale_alert_s: 60` flapped in a 2026-10-11 run (6 stale/fresh pairs per 6.5 min across 3 symbols); consider raising it (e.g. 180 s).

### Later WPs
- Code comments in `src/` still carry about 40 review-provenance tags (Codex/Fable/PR …); strip them as their files are next touched (docs model 2026-12-09).
- Calibrate `risk.entry_slippage_bps` and `risk.exit_slippage_bps` (both 10) from observed fills and gap scenarios (1.7 evaluation; before live).
- Exits share one exit lock, and its acquisition and journal I/O have no end-to-end deadline; the engine's broker/gate timeout is not a total exit-latency guarantee. Test hung DB and queued exits with the 3.5 statement deadlines.

---

## 5. Critical path

```text
Done:  0.1–0.8, 1.1–1.4, 1.R1, 1.R2, 1.5a–1.5d-3, 1.6a, 1.6b, 1.6c-1, 1.6c-2
Next:  1.6d (Alpaca paper enablement) → 1.8 (Phase 1 acceptance suite)
       1.7 (signal/data/strategy evaluation) runs alongside; the Phase 1 DoD needs it
Then:  Phase 1 DoD → Phase 2 → Phase 3 → Phase 4 → Phase 5 gate
       3.5 / pre-live: account binding, cash-flow discontinuities, Postgres ownership
```

- The calendar is dominated by **observation windows**, not coding: 3 days (Phase 2 DoD), 2 weeks of nightly reviews (Phase 4), 4 weeks of paper on the final profile (Phase 5). These are minimum windows; thin samples, profile changes or failed gates extend them.
- Phase 2 requires the full Phase 1 DoD.
