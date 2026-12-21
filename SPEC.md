# Auto Trader — Specification

**Status:** Draft v2 · describes the current requirements and the implemented behaviour; delivery state is in `PLAN.md`
**Owner:** Matthias
**Purpose:** PoC for a fully automated, agent-based crypto trading system. Paper trading first, live trading with a ~1,000 EUR account later. This document defines the product requirements. `PLAN.md` records implementation status and work packages; `docs/decisions.md` holds the decision records. Accepted decisions are reflected here, rewritten in place; history is in git and the PRs. WP specs under `docs/superpowers/specs/` are frozen background once their WP merges; this document and `PLAN.md` win any conflict.

**Implementation boundary:** Phase 0 and Phase 1 up to WP 1.6d-1 are implemented, and so is the code of WP 1.6d-2 (Alpaca paper writes), whose owner-run paper acceptance is open (PLAN.md has the state per WP). `run core` runs the feed, the Scanner, kill detection, the 60 s equity snapshot and cash check, the order-sync loop (2 s; 3 s while a flatten request is pending or a kill with `kill.flatten` is active), the Position Manager (1 s), the Cycle Runner behind the `admission.ready` loop and the operator entry poll (1 s) (§4.3, §4.7, `docs/runbook.md`, "Startup and admission"). `AlpacaBroker` reads accounts, positions, single orders, client-id lookups and fills over its own HTTP transport and books fills into the journal. Its order writes (`submit_order`, `cancel_order`) are paper only, behind `broker.orders` (§4.11): `off` (the default) keeps them switched off (`can_place_orders()` false, admission disabled, Position Manager triggers latch but nothing is sent); `operator` sends exits, flatten, cancels and kill-flatten and admits operator entries (`autotrader accept entry`, §4.3) but drops scanner candidates; `on` admits scanner candidates too. With `SimBroker` the runner places entries and exits are sent. Later-phase requirements below are targets, not claims of existing functionality.

---

## 0. Non-negotiables (read first)

These constraints override anything else in this document. If an implementation detail conflicts with one of these, the constraint wins.

1. **No order reaches a broker without passing the deterministic Risk Engine.** The Risk Engine is plain Python, has no LLM in its call path, and cannot be bypassed by any agent, config flag, or dashboard action. It is the only component with a reference to the broker's `submit_order`.
2. **Every LLM call is metered and attributed.** Token count, model, USD cost, cycle id, agent name. Cost is a first-class P&L line item. A cycle that costs more than its expected edge is a bug.
3. **Entry-decision agents are called on signal, not on schedule.** The deterministic Signal Scanner runs continuously and cheaply; Technical, Context, and Decision agents run only for admitted candidate signals. The Journal Reviewer is the explicit scheduled/on-demand exception (§8); it uses the same daily cost budget. Optional exit reviews are position-event driven and disabled by default. There is no "call all agents every 15 minutes" loop.
4. **Learning is hypothesis-driven, gated, and reversible.** The system never silently rewrites its own strategy. Proposed changes are versioned, evaluated against a baseline, and promoted only by explicit rule (or human approval in the first phases).
5. **Live mode requires a passed gate** (see §12). Paper → live is a deliberate, logged transition with a checklist, not a config change.
6. **Kill-switch has an independent file trigger and a control API.** The configured `control.kill_file` (locally `data/control/KILL`) or DB kill state blocks **new entries** within one healthy core tick and is rechecked before submission. Reduce-only exits remain available while killed or paused. Detection cannot recall an in-flight broker request or prevent a late fill: the Position Manager cancels outstanding entries and manages or flattens late fills according to `kill.flatten`. The CLI/file path works without the dashboard; the API arrives in Phase 3. A kill clears only when a successful journal read reports no kill while the kill file is absent: a failed journal read keeps a known kill (and blocks entries anyway), and the journal-free kill-file loop can only raise one. On a kill the Position Manager cancels outstanding entry orders (never a sell). With `kill.flatten` it latches `kill` on every open position, including one opened by a late fill, and sells broker holdings with no journal position as external sales (§4.7). Without it, positions keep their normal stop/TP/time/trailing management. Clearing the kill stops further cancels; exits already latched still complete.

---

## 1. Goals, non-goals, success criteria

### Goals
- Run an end-to-end automated trading loop on crypto (via Alpaca, broker abstracted) with multiple specialized LLM agents.
- Maintain a trading journal that evaluates past decisions and feeds structured learnings back into agent context ("gut feeling" as an explicit, inspectable memory, not a black box).
- Allow the whole system to be configured to a named strategy ("strategy profile") that defines universe, timeframe, risk budget, and the heuristics agents start from.
- Initial strategy: short-horizon momentum/breakout on liquid crypto pairs, holding minutes to hours, tight risk management.
- Monitoring and limited control through a web dashboard.

### Non-goals (for the PoC)
- Beating the market in a statistically significant way. With 1,000 EUR and a few hundred trades, the system will not produce significant alpha evidence. The PoC's purpose is to validate the architecture, the cost model, and the learning loop mechanics.
- High-frequency / sub-second trading. Latency floor is ~1 s (REST + LLM).
- Multi-broker live trading. One broker adapter is live at a time.
- Tax reporting. Out of scope, but the journal must export every fill with timestamp, qty, price, fee (needed for §23 EStG anyway).

### Success criteria for the PoC
- 4 weeks continuous paper trading with zero unhandled crashes and zero Risk Engine bypasses.
- LLM cost per day < 1 % of account equity (i.e. < ~10 USD/day at 1,000 EUR — target is < 3 USD/day).
- Journal produces at least one promoted and one rejected hypothesis with documented evidence.
- Dashboard shows live state, equity curve vs. benchmark, cost, and allows pause/resume/flatten.

---

## 2. Key decisions and rationale

| Decision | Choice | Why | Rejected alternatives |
|---|---|---|---|
| Asset class | Crypto spot | 24/7 spot market, small-account experimentation, volatility suits the proposed short horizon; broker/account/jurisdiction eligibility is checked separately before live | US equities swing (slower), equities intraday (different broker/account restrictions) |
| Broker | Alpaca (paper + live), behind a `Broker` interface | One API for paper and live, Python SDK (`alpaca-py`), crypto + equities for later | IBKR (best EU API but Gateway setup overhead), Kraken (fallback — see risk below) |
| Language | Python 3.12 | Ecosystem: alpaca-py, pandas, pydantic, backtesting libs | TypeScript (thin quant ecosystem) |
| LLM | Anthropic API directly, thin custom agent loop | Full cost control, no framework abstraction in the debugging path | Agent SDK, LangGraph, CrewAI |
| Orchestration | Deterministic Python state machine | An LLM orchestrator is cost and nondeterminism with no upside | "Orchestrator Agent" from prior design |
| Persistence | SQLite (dev) → Postgres (prod), via SQLAlchemy | Local-first, no infra for PoC; same schema in prod | Flat files (no querying), Postgres-only (infra too early) |
| Runtime | Docker Compose; dev on MacBook, **must** move to an always-on host before live | Crypto is 24/7; a sleeping laptop with open positions is an unmanaged risk | Running live from the laptop |
| Dashboard | FastAPI backend + single-page frontend (React + Vite + Tailwind), WebSocket for live updates | Clean separation, easy to make "pretty", reusable | Streamlit (fast but ugly and hard to control), Grafana (monitoring, not control) |

### Open risk: Alpaca crypto availability for German residents
Paper trading works regardless. **Live crypto trading for non-US residents must be verified against Alpaca's current terms before Phase 5.** The `Broker` interface exists so that a Kraken adapter (REST + WS, EU-friendly, crypto only) can replace Alpaca with no changes above the adapter layer. Implement Alpaca first; do not implement Kraken unless the check fails.

### Cost model (why event-driven matters)
A naive design calling 5–7 agents every 15 minutes during a 24 h market ≈ 100 cycles/day × 6 calls ≈ 600 LLM calls/day. At Sonnet-class prices with ~4k input / 500 output tokens that is roughly 10–15 USD/day → 300–450 USD/month → 30–45 % of the account per month just in tokens. **Not viable.**

Target design: scanner finds ~5–20 candidate signals/day; each triggers 2–3 cheap calls (Haiku-class) and at most 1 decision call (Sonnet-class); journal review runs once a day (Sonnet/Opus). Target: < 100 LLM calls/day, < 3 USD/day.

---

## 3. Architecture overview

```
┌──────────────────────────────────────────────────────────────────────┐
│  Dashboard (React SPA)  ◄──WS/REST──►  API (FastAPI)                 │
└──────────────────────────────────────────────────────────────────────┘
                                             │ reads/writes
┌──────────────────────────────────────────────────────────────────────┐
│  Core (single Python process, asyncio)                               │
│                                                                      │
│  ┌──────────────┐   ┌──────────────┐   ┌───────────────────────┐    │
│  │ Market Data  │──►│ Signal       │──►│ Cycle Runner          │    │
│  │ Feed (WS)    │   │ Scanner      │   │ (deterministic FSM)   │    │
│  └──────────────┘   │ (no LLM)     │   └───────────┬───────────┘    │
│                     └──────────────┘               │ on signal       │
│                                          ┌─────────▼───────────┐    │
│                                          │ Agent Pool          │    │
│                                          │  Technical Analyst  │    │
│                                          │  Context Analyst    │    │
│                                          │  Decision Maker     │    │
│                                          │  (each: prompt +    │    │
│                                          │   structured output)│    │
│                                          └─────────┬───────────┘    │
│                                                    │ OrderIntent     │
│                                          ┌─────────▼───────────┐    │
│                                          │ RISK ENGINE         │    │
│                                          │ (deterministic,     │    │
│                                          │  sole broker access)│    │
│                                          └─────────┬───────────┘    │
│                                                    │ approved order  │
│                                          ┌─────────▼───────────┐    │
│                                          │ Broker Adapter      │    │
│                                          │  AlpacaPaper/Live   │    │
│                                          └─────────┬───────────┘    │
│                                                    │ fills           │
│  ┌──────────────────────────────────────────────────▼─────────────┐  │
│  │ Position Manager (stops, trailing, time exits — no LLM)        │  │
│  └──────────────────────────────────────────────────┬─────────────┘  │
│                                                     │                │
│  ┌──────────────────────────────────────────────────▼─────────────┐  │
│  │ Journal + Learning Loop (nightly review, hypothesis registry)  │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                      │
│  Cross-cutting: Event Bus · Cost Meter · Kill-Switch · Config/Strategy│
└──────────────────────────────────────────────────────────────────────┘
                              │
                     ┌────────▼────────┐
                     │ SQLite/Postgres │
                     └─────────────────┘
```

**Differences to the prior designs (screenshots):**
- No LLM orchestrator. The Cycle Runner is a finite state machine.
- No separate "Risk Agent" LLM. Risk is deterministic. Risk *context* (volatility regime, correlation) is computed and injected into prompts as data.
- No Bull/Bear debate. One Decision Maker with explicit "strongest counter-argument" field in its output schema gets most of the benefit at a third of the cost. Debate can be enabled per strategy profile later (`decision.mode = "debate"`), but is off by default.
- Position Manager is new and deterministic: stops and exits are not LLM decisions. The LLM decides entries and may *propose* exits; the Position Manager enforces them.

---

## 4. Components

### 4.1 Market Data Feed
- Alpaca crypto WebSocket for trades/quotes/bars on the configured universe; REST backfill of historical bars on startup.
- Maintains rolling OHLCV frames from 1m bars for **every timeframe in the profile**, including the 4h trend frame. Computes EMA 9/21/50, RSI 14, ATR 14, VWAP, volume z-score, Bollinger and Donchian 20 using decisions.md D12 definitions. Backfill covers the largest indicator lookback/timeframe and a complete trading day for anchored VWAP (decisions.md G5/D12).
- Persists 1m bars to DB for backtesting and journal replay. Backfill refetches the full G5 window, so DB holes left by an earlier run heal on restart; it warms history but publishes no events. While disconnected nothing is finalised.
- Emits `BarClosed(symbol, timeframe)` events.
- Validates bars and quotes before use. A bar with a non-finite OHLCV value, a non-positive price, negative volume or high < low is dropped from every source (stream, REST verification, backfill including stored rows, REST latest bar). It is not persisted, resampled or announced, and it does not refresh price age. A bad REST bar never replaces a valid stream bar. Open/close outside [low, high] is not checked. The REST client rejects only malformed structure (the whole call fails); values are judged by the feed per row, so one bad bar is dropped alone instead of failing a verification window or the backfill.
- Refuses, from every source, a quote with `ts` more than 60 s (`FEED_CLOCK_SKEW_S`) ahead of the clock and a bar whose start is that far ahead, before either touches pending minutes, stored quotes, price age or the DB (`feed.future_ts_dropped`, error, at most once per symbol and source per 60 s; check the host clock first). The bound is much looser than the entry check's 2 s (§4.5 item 2) on purpose: a host clock running behind makes real quotes look early, and refusing them would strip the Position Manager of its trusted bid and so of its price exits. Price age is clamped to now. Each stored quote keeps its receipt time, and exit freshness (§4.7) ages `min(Quote.ts, received_at)`, so a quote stamped ahead stops being a trusted bid `feed.stale_alert_s` after receipt at the latest; a replay of the stored quote (same `ts`, bid and ask) keeps the first receipt time and refreshes neither price age nor staleness. Entry validation keeps the raw `Quote.ts`.
- Event delivery: every event the feed decides on (`BarClosed`, `SymbolFresh`, `SymbolStale`, `FeedConnected`, `FeedDisconnected`) is appended, without an await, to one in-memory FIFO queue in decision order; the feed's own delivery worker task is the only publisher and pops an event only once `publish()` returned. Stream handlers and the tick never wait on an event write, so a held or failing write does not delay quotes, finalising or staleness checks. A failed write is retried after 1 s, the back-off slept outside the bus lock, so a Position Manager latch waits for at most one feed publish (§4.11); `feed.publish_failed` (warning) at most every 60 s while the queue is not empty, `feed.publish_recovered` once it empties, `feed.delivery_stalled` (error) when the queue head has waited more than 30 s. A closed window's whole batch reaches history, the resampler and the finalised watermark before any of its events can be published, so a failed write never leaves them disagreeing; a minute the 1m history already holds is skipped (`feed.finalise_duplicate_skipped`, error). A failed 1m bar write never raises (`feed.bar_write_failed`): the minute stays pending, the next finalise tick retries the write, and its `BarClosed` is queued once it is persisted (so it can follow a later minute's); a minute still unpersisted when its window closes is kept in history and announced (`feed.bar_unpersisted`, error), its DB row missing or stale. Queued events are lost on a restart (the backfill announces nothing); the queue is unbounded.
- A stream bar arriving after its window was finalised is written only for a minute the finalised history does not hold (filling it or replacing an earlier late version; otherwise ignored, `feed.late_bar_ignored`), so the DB and the last trade (§4.5 check 2) agree. Until the startup backfill has succeeded for every symbol, late bars for minutes this run has not finalised are insert-only (`overwrite=False`) and do not count as a last trade; a late bar older than the in-memory window (about 25 h) is likewise insert-only. Late minutes are capped at 60 per symbol. A failed late write never raises: it logs `feed.bar_write_failed` (`late=True`) and is dropped, not retried (a traded version is then not counted as a last trade, an empty one still removes the minute's); the next REST refresh or restart backfill fills the minute. `last_price` (cycle snapshot only, informational) does not see late bars.
- Health separates stream connectivity from per-symbol price age (decisions.md D11). Refresh latest bar/quote via REST before declaring a symbol stale; Scanner suppresses stale symbols. The Position Manager alerts for stale held symbols and applies `feed.stale_exit_s` / `feed.stale_exit_enabled` (default off in paper, on in live); a stale price is not proof that a stop is safe.
- Higher-timeframe windows normally use REST-verified bars; empty buckets are flat-filled. The current feed can close a window unverified after 60 s of REST failures. WP 1.7 must report missing/synthetic/unverified data limitations rather than interpret every bucket as an observed trade. The current Scanner rejects a 1m signal timeframe (decisions.md D13).

### 4.2 Signal Scanner (deterministic, no LLM)
- Subscribes to `BarClosed`. Runs the strategy profile's **signal rules** (see §6) on every closed bar.
- Emits `CandidateSignal(symbol, direction, rule_id, features: dict, score: float)`.
- Candidate rate limit: max N per symbol in a rolling 60 minutes, counted from persisted candidate events. Scanner cycle/position checks are soft pre-filters; the Cycle Runner authoritatively enforces max M open cycles and one open cycle per symbol at admission (decisions.md G14). Daily/per-cycle LLM budgets are enforced separately in Phase 2.
- Pre-filters: no signal if symbol stale, if spread > max_spread_bps, if volume z-score < threshold, if symbol already has an open position or open cycle, if daily loss limit hit, if kill-switch set.
- The hourly limit counts every persisted `CandidateSignal`, including candidates the runner dropped while admission was closed, so a symbol can stay rate-limited for up to an hour after admission opens (accepted as conservative).

### 4.3 Cycle Runner (deterministic FSM)
States: `NEW → ENRICHING → ANALYZING → DECIDING → RISK_CHECK → SUBMITTED → (FILLED | REJECTED | EXPIRED | ERROR)`.

- At most one cycle per delivered, admitted `CandidateSignal` or operator entry request (below); stale, gated, or excess candidates are dropped with a reason. This depends on the current in-process, non-replaying event bus. Durable replay would require a unique candidate identity before it can be enabled. Every state transition and its `CycleTransitioned` event are committed atomically; event-specific data lives in `details` inside the persisted event payload.
- Pre-order enrichment/agent steps have bounded timeouts (default 30 s → `ERROR`). `RISK_CHECK` has no outer per-step timeout or automatic retry: the engine bounds broker/gate I/O, and an interrupted submission may already exist at the broker. Shutdown and reconciliation follow decisions.md D15.
- Phase 2 reserves a conservative maximum call cost **before** each request, atomically against both remaining daily and per-cycle budgets, including concurrent calls. Insufficient budget → cycle `EXPIRED` with reason `budget`. Set a bounded output-token limit, account for all billable token classes/retries, settle actual usage afterward, and retain uncertain charges until resolved. Merely checking spend so far cannot enforce a hard cap.
- A stub/agent skip ends the cycle `REJECTED` (no SKIPPED state). `RISK_CHECK` and `SUBMITTED` have no timeout; only a bounded forced shutdown cancels `check()`, preserving recovery evidence because the order row is written before submit; this does not prove broker execution stopped. After submission only proven outcomes are mapped (`filled` → `FILLED`; `rejected`/`not_submitted` → `REJECTED`); `new`/`unknown`/`canceled` stay `SUBMITTED` until the ledger sets `FILLED` on any fill or, on a final filled qty of 0, `REJECTED` if the order never got a broker id (the runner's edge, whoever writes first) and `EXPIRED` otherwise; so an acknowledged `rejected` with a broker id ends `REJECTED` if the runner writes first and `EXPIRED` if the ledger does. Orders are reconciled by order row, not by cycle state.
- The runner re-applies the Scanner's obsolete-bar rule on entering `RISK_CHECK`; a stale signal ends the cycle `EXPIRED` (`signal stale`) without calling `check()`. An enrichment that yields no usable snapshot ends `ENRICHING → EXPIRED` with its reason.
- The candidate handler never raises; the persisted `CandidateSignal` event remains the record. A refused candidate (stale signal, gate error or block, caps, admission closed) logs `cycle.dropped` with its reason and writes no cycle row. An unexpected error (e.g. a DB error on insert) logs `cycle.admission_failed`. If the insert's commit is uncertain (`CommitUncertain`, `cycle.admission_suspended`), its cycle row can still appear after the handler returned: admission stays suspended until restart, and `recover()` ends that cycle `ERROR`. An uncertain cycle state transition suspends admission the same way.
- `max_concurrent_cycles` bounds agent work in flight (spend), not exposure: an unresolved order row keeps its symbol and position slot reserved (check 5, admission), so a terminal cycle releases only its cycle slot.
- Interrupted cycles are never resumed: their steps are not idempotent (agent calls cost money, `check()` runs at most once), so recovery ends them `ERROR` and only the order row decides what happens at the broker. `recover()` refuses to run once any candidate has reached the runner (admitted or dropped), because it would mark a live cycle in `RISK_CHECK` without an order row yet as `ERROR`.
- **Sources and `broker.orders` (D29 (2)).** Scanner candidates are admitted only under `broker.orders: on`; under `off` and `operator` they are dropped (`scanner admission off (broker.orders: <value>)`, after the closed-admission reasons). Operator requests are dropped under `off` (`broker.orders is off`) and admitted under `operator` and `on`. `cycle.dropped` and `cycle.admitted` carry `source` (`scanner` or `operator`).
- **Operator entries (D29 (3), (4)).** `autotrader accept entry SYMBOL --stop-pct P --tp-pct Q [--size-fraction F]` (paper only) writes one request into `control_state` (`entry_requested`); it never places an order itself (single writer). The core takes it at most once: one transaction sets `entry_requested` to null and writes `entry_result` outcome `taken`; the final answer is `admitted` + `cycle_id`, `dropped` + reason or `expired` + reason, each a compare-and-set on the request's `request_id` while the outcome still reads `taken`. One request at a time: the next is taken only after the previous answer is final, and a second CLI call while one is pending is refused. A `taken` whose final write did not happen is reconciled from the journal (a cycle carrying that `_request_id` means `admitted`, otherwise `dropped`: `admission failed: <type>`, or `core restarted` at startup), never by replaying admission. A request expires at `ts + 30 s` by the core's wall clock or `mono + 30 s` by its monotonic clock (`mono` is the CLI's `time.monotonic()` at the write), whichever comes first; neither can be extended. A `ts` or `mono` more than 2 s ahead of the core's clocks, and a request not bound to the running core's instance id (written to `control_state.core_instance` at each start), are expired, so a request never runs across a restart. Expiry is enforced at the take (`expired`), in admission after the gate await and again inside the insert unit (`dropped: request stale`), after the `RISK_CHECK` advance (`EXPIRED`, `request stale`) and in `check()` (§4.5 item 1), so no submission starts after it. The monotonic deadline relies on the CLI and the core reading one host's clock (true while the journal is a local SQLite file under a local lock); WP 3.5 revisits it.
- **Operator cycles.** Admission is the scanner path with the request's expiry in place of the signal-staleness rule: the closed-admission reasons, the gate (kill, pause, daily limits) and, under the admission lock, the G14 caps. The cycle row has `rule_id` `operator` (reserved: the profile loader refuses a signal rule with that id) and `signal_features` `{_source: operator, _request_id, _request_ts, stop_pct, tp_pct, size_fraction, reason}`. It walks the same states; the stub's decision is replaced by `est_entry = ask × (1 + entry_slippage_bps / 10,000)`, `stop = est_entry × (1 − P/100)`, `take_profit = est_entry × (1 + Q/100)`, `confidence = min(1, default_win_rate_prior + the stub's margin)` (the operator cannot set it) and `size_fraction = F`; a stop ≤ 0 is a skip (`REJECTED`). `check()` is unchanged (check 11: §4.5).
- **Operator cycles are never strategy evidence.** Check 11's win rate (`repo.strategy_trade_stats`) excludes `rule_id` `operator`; WP 1.7 and the Learning Loop must exclude them too.

### 4.4 Agents
All agents share a common runner: build prompt from template + context → call Anthropic API with tool-use/structured output → validate with pydantic → persist request/response/tokens/cost → return typed object. No agent has side effects on the broker or DB beyond its own log.

Every agent receives the **Strategy Profile summary** and the **Active Learnings** block (§8.4) in its system prompt.

| Agent | Model (default) | Input | Output (pydantic) | Cost target |
|---|---|---|---|---|
| **Technical Analyst** | Haiku-class | Signal features, last 50 bars (compact table), indicators, regime stats | `TechnicalAssessment{setup_quality: 0–1, trend_alignment: enum, volatility_regime: enum, key_levels: [..], invalidation_price, notes}` | < 0.005 USD |
| **Context Analyst** | Haiku-class | Headlines last 24 h for the asset (if a news source is configured), funding rate, BTC correlation, time-of-day/weekend flags, upcoming known events | `ContextAssessment{sentiment: -1..1, event_risk: enum, notable_items: [..], confidence}` | < 0.005 USD |
| **Decision Maker** | Sonnet-class | Both assessments + portfolio state + risk context + active learnings | `OrderIntent{action: BUY/SKIP, symbol, size_fraction: (0,1] for BUY, stop_price, take_profit_price, time_limit_min, confidence: 0–1, thesis: str, strongest_counter: str, learnings_applied: [ids]}` | < 0.03 USD |
| **Journal Reviewer** | Sonnet/Opus-class | Closed trades since last review, outcomes vs. thesis, equity vs. benchmark, cost, current hypotheses | `ReviewReport{trade_postmortems: [..], new_hypotheses: [..], hypothesis_evidence_updates: [..], promote: [ids], retire: [ids], summary}` | < 0.50 USD/day |

Notes:
- Phase 1 uses the deterministic stub only; `ANALYZING` is recorded as skipped. Phase 2 runs the Technical Analyst and Decision Maker. The Context Analyst remains disabled without a configured news source; skipping it does not skip the Technical Analyst. Funding/news inputs require a real configured source; do not invent them.
- `size_fraction` is a *request*; the Risk Engine computes the actual size. The LLM never sees or sets absolute quantities.
- The Phase 2 agent schema is mapped to the implemented `EntryIntent(cycle_id, symbol, stop, take_profit, confidence, size_fraction)`; SKIP never calls the Risk Engine. The engine owns quantity and entry price (marketable IOC limit, decisions.md D14). Hold time/thesis/learnings are durable position-management and journal metadata, not broker instructions. Long-only entries and full reduce-only exits are the PoC scope; optional exit proposals use the Position Manager → `exit()` path.
- Decision Maker prompt must require `strongest_counter` to be non-empty and `confidence` to be calibrated against the learnings block ("if learnings say setups like this won 35 % of the time, your confidence must reflect that").
- All prompts live in `prompts/<agent>/<version>.md`, versioned; the version used is stored per call.

### 4.5 Risk Engine (deterministic)
The implemented `RiskEngine` in `risk/engine.py` owns the broker, state reads, persistence and submission. Its `check(EntryIntent)` and `exit(ExitRequest)` return an `OrderResult` containing the decision and any order status/ids. The deterministic functions `check_entry` / `check_exit` in `risk/checks.py` are pure; the engine is not. No LLM appears in either path.

Entry checks run in order and persist the first rejection reason. Percentage settings are percentage points (`1.0` means 1%, divided by 100 in formulas); fees in bps are divided by 10,000. Let `e = ceil_to_price_step(ask × (1 + entry_slippage_bps / 10_000))`, `d = e − stop`, `f = taker_bps / 10_000`. Net cash result per unit bought (D16, WP 1.R1b), exiting at price `x` less `s = exit_slippage_bps / 10_000`: `pnl(x) = (1 − f) × x(1 − s)(1 − f) − e` when the buy fee is taken from the coin (`FeeSchedule.buy_fee_asset = base`, Alpaca), or `pnl(x) = x(1 − s)(1 − f) − e(1 + f)` when it is paid in USD (`quote`; SimBroker models both since 1.R2). Let `L = −pnl(stop)`, the estimated net loss per unit at the stop.

1. Kill not set, entries not paused, mode matches the broker. Then the engine's health faults, first one wins, no pause: `equity snapshot overdue` (no 60 s loop snapshot yet in this process, or one older than 2 × `snapshot_interval_s`) and `cash reconciliation failed` (set from startup until the ledger's cash check first completes, and again whenever a later guard, snapshot or check stage raises, until the next completed check; a sticky fault, `CommitUncertain`, holds until restart). An operator intent whose request has expired (§4.3; `EntryIntent.not_after` / `not_after_mono`) rejects `request stale` before the gather (a persisted decision, no order row). Any failure while the engine gathers state (an order row it cannot sync or book, a spent I/O budget, any other exception) rejects fail-closed with `state unavailable: <ExceptionType>`, no pause and no order row. A booking failure on one symbol holds back only that symbol in the ledger pass, but entries reject on every symbol, because the exposure of the whole journal is then in doubt. Right before submitting, the engine re-checks the gate, then an operator request's expiry (`request stale`), the health faults and `trading day changed`; any of them leaves the order row `not_submitted` and sends nothing (D19). The re-check also includes item 2's age faults (D25) of the snapshot the order was sized from, aged by the monotonic time since the snapshot was built (no new feed read; a fresher quote in the feed does not rescue it). The persisted decision stays the approval; the reasons go to the log (`risk.entry_not_submitted`).
2. Symbol allowed, not stale (the feed's flag), quote/last trade available, both within their age bound (D25), bid/ask/last trade > 0 and bid ≤ ask (crossed rejects; locked is valid), spread computed from that bid/ask ≤ `scanner.max_spread_bps`. "Last trade" is the close of the newest 1m bar with volume > 0 (an empty bar never refreshes it; a stream bar that arrives after its window was finalised counts too, in its latest version and only for a minute the finalised 1m history does not hold, although it no longer reaches the signal aggregates; a finalised minute wins, of any volume, and its DB row is not overwritten), its timestamp that bar's end; the quote's timestamp is `Quote.ts`, Alpaca's last book change. Ages are measured at the engine clock reading taken right after the snapshot is built: the quote at most `risk.max_quote_age_s`, the last trade at most `risk.max_last_trade_age_s` old (at the bound passes; both required in the profile, final values to be set from the `scanner.candidate` age log before Phase 2, D29 (6)). A missing timestamp rejects; one up to 2 s (`CLOCK_SKEW_TOLERANCE_S`) ahead of the clock counts as age 0, further ahead rejects. Reasons show the age rounded up to 0.1 s, so a value just past a strict bound never reads as the bound. The age rule runs before the book check, so an old crossed quote reports its age.
3. `day_start_equity − equity < max_daily_loss_pct / 100 × day_start_equity`; otherwise pause until the next trading day. Day boundary is 00:00 in `trading_day_tz` (default UTC). Baseline (D19): the equity of the latest snapshot observed in the 2 × `snapshot_interval_s` before that boundary. Without one, every entry that trading day rejects (`daily-loss baseline unavailable`, no pause); there is no fallback to an older or later snapshot or to current equity.
4. `hwm − equity < max_drawdown_pct / 100 × hwm`; otherwise manual-resume pause. HWM is the maximum persisted peak, not merely the latest snapshot. Observed new peaks are persisted even when the entry subsequently fails.
5a. A symbol with any unsettled sell row (own or external) rejects its entries (`unsettled sell on X`, no pause). The unsettled sell row takes no `max_positions` slot by itself, but its symbol keeps its slot while the broker still holds it (non-dust) or its journal trade is open (check 5): with `max_positions = 1`, a held BTC position with a pending exit still blocks a new ETH entry.
5. Count non-dust held symbols, **unresolved entry-order symbols and symbols with an open journal trade** (a trade stays open, e.g. while its exit status lags, even when the broker holds only dust) against `max_positions`; no pyramiding. A terminal/error cycle does not release an unresolved order's reservation. Dust means qty below the broker's current minimum; it remains recorded. An entry order reserves until settled (`settled_at` NULL); its notional is `(qty − filled) × limit`, `filled` being the larger of the broker's and the booked qty, so a final but unsettled row reserves its symbol and slot at notional 0.
6. `stop < e` and `min_stop_atr × ATR ≤ d ≤ max_stop_atr × ATR`; missing ATR rejects. ATR is ATR14 on the signal timeframe, computed by the engine from the feed's history at check time, never taken from the intent.
7. `qty = floor_to_qty_step(size_fraction × min((risk_per_trade_pct / 100) × equity / L, (max_position_pct / 100) × equity / e, min(cash, buying_power) / (e × (1 + f))))`. `buying_power` is the broker's `Account.buying_power` (Alpaca: `non_marginable_buying_power`; SimBroker: cash minus the estimated cost of open buys); when the broker gives no usable value it is unavailable and the entry rejects (`buying power unavailable`) before any cap is computed (D25). Reject below broker min qty or below the buy-side min notional (`qty × e`; Alpaca $10), and reject above the broker's max notional (`AssetRules.max_notional`, same measure; Alpaca $200,000), never shrinking to it (D25 (5), G4). The decision also records `initial_risk = qty × d` (R stays the price distance) and `est_net_stop_loss = qty × L`. With `buy_fee_asset = base` the estimated net qty after the coin fee (fee rounded up to the qty increment) must also be >= min qty, so a fully filled entry cannot be unexitable dust. This covers a full fill only: an IOC that fills a small part of the order can still leave a position below min qty, which the ledger closes at once as dust (`DustLeft`) and reports.
8. Held market value + unresolved entry notional + proposed notional ≤ `max_gross_exposure_pct / 100 × equity`. Excess exposure rejects, never shrinks. Unpriced/stale non-dust holdings reject; cost basis is not a substitute for current value. A holding is priced from the feed's last trade (item 2's definition) and counts as unpriced when that last trade fails item 2's last-trade age rule at the same clock reading as item 2 (D25; the reason then names the age: `held position X has no current price (last trade … s old > … s)`). Unpriced dust, an aged mark included, is ignored; priced dust counts. Held marks are judged once, here, not in the pre-submit re-check. A non-dust holding of a symbol outside the profile universe (e.g. bought by hand) never gets a price, so it rejects every entry until it is sold; this is intended.
9. Entry-order rows in the rolling last 60 min / current trading day stay within `max_orders_per_hour` / `max_orders_per_day`. Failed and uncertain attempts count conservatively; proven `not_submitted` rows and exits do not count.
10. `abs(e − last_trade) ≤ max_price_deviation_pct / 100 × last_trade` and `stop < e < take_profit`, with `e` the entry limit after rounding up to the price step. Profile validation requires `entry_slippage_bps / 100 < max_price_deviation_pct` but cannot include the per-asset step, so a limit within one step of the allowance rejects with no market move (ask = last = 100.01, 10 bps, step 0.01: `e` = 100.12, 0.11 % from the last trade, above a 0.105 % limit). With at least one step of margin (the profile: 10 bps against 1.0 %), a rejection means the ask moved away from the last trade. On sparse symbols the last trade can be minutes old (G13); rejections from that are intended and no reason to widen `max_price_deviation_pct`.
11. `p = min(confidence, win_rate_est + 0.10)`, using `risk.default_win_rate_prior` until `learning.min_trades_for_evidence` closed trades exist for the strategy. `win_rate_est` is the share of the strategy's closed positions with realized P&L > 0 after fees, operator cycles excluded (§4.3). Any change to the profile's validated content changes its hash (formatting and comments don't). `run core` then opens a new strategy row, or reactivates the row of an earlier identical profile, and `win_rate_est` counts that row's closed trades. Require `qty × (p × pnl(tp) − (1 − p) × L) > 0` (quote currency), the same cash-flow model as check 7, with taker fees on both legs and the exit slippage allowance applied to both TP and stop. It does not guarantee positive realized P&L or include stop gaps/LLM cost; WP 1.7 must evaluate those separately. For an operator entry the take-profit is the operator's choice and `p` stays capped at prior + 0.10, so a far enough target passes: check 11 is exercised for those entries, not a gate (D29 (3)).

Entries are **IOC marketable limits without brackets**. Alpaca crypto has no bracket/OCO support in the recorded WP 0.7 verification. The Position Manager owns stop/TP/time/trailing enforcement; admission opens only after it has evaluated every held position (§4.7).

`exit(ExitRequest(symbol, reason, cycle_id?))` is a full, reduce-only close of the broker-reported non-dust position. It checks position/mode and persists the decision, but never applies entry gates, loss pauses or order-rate limits. Separate entry and exit locks keep an entry from holding up an exit. The sync loop's order sync (`sync_orders()`) runs under its own I/O budget and takes neither lock (`check()` runs the same read step under the entry lock and the entry's budget); `exit()` never syncs, so a failing or hanging order read cannot delay an exit. Only network/gate awaits draw on the I/O budget (`io_timeout_s`, 10 s); DB sessions never run inside a `wait_for`, because cancelling one mid-commit can break a pooled (Postgres) connection for the next caller, such as an exit's persist. Every order carries the journal's client id (decisions.md D20); if `control_state.journal_id` is missing, entries reject (`state unavailable`) but exits are still sent without a client id (`risk.journal_id_missing`): protection wins over resolvability. Cancels and reconciliation stay behind the Risk Engine; neither dashboard nor Position Manager gets a broker reference.

The engine journals `pending` **before** submit/close, records ambiguous outcomes as `unknown`, and records `not_submitted` only when the request is known not to have been sent. A timeout or lost acknowledgement is not proof of failure. Orders are reconciled independently of cycle state before reservations are released or exits retried (PLAN §3.2, D20).

Exits see none of the entry price, age or sizing rules. `risk.exit_slippage_bps` (D16) is a human-only adverse exit allowance (required, finite, `0 ≤ value < 10_000`, separate from entry slippage); real gaps can exceed it, so check 7 bounds the *estimated* net loss at stop, not the realized one. Re-entry into a symbol with an unresolved close is blocked by check 5a and the journal-open symbols of check 5.

`RiskLimits` is loaded from the strategy profile and **cannot be changed by the Learning Loop**. Only a human edits it (dashboard with confirmation, or config file + restart).

### 4.6 Broker Adapter
Interface:
```python
class Broker(Protocol):
    async def get_account(self) -> Account: ...
    async def get_positions(self) -> list[Position]: ...
    async def submit_order(self, order: BrokerOrder) -> OrderAck: ...
    async def cancel_order(self, order_id: str) -> None: ...
    async def get_order(self, order_id: str) -> OrderStatus: ...
    async def get_order_by_client_id(self, client_order_id: str) -> BrokerOrderView | None: ...
    async def order_fills(
        self, order_id: str, *, since: datetime, filled_qty: Decimal
    ) -> list[Fill]: ...  # pulled per order (D17.3); since/filled_qty: WP 1.6b
    async def aclose(self) -> None: ...  # release the broker's connections
    def mode(self) -> Literal["paper", "live"]: ...
    def fee_schedule(self) -> FeeSchedule: ...
    async def asset_rules(self, symbol: str) -> AssetRules: ...
```
Implementations: `AlpacaBroker` (paper or live from its trading client's base URL), `SimBroker` (in-process, for backtests and tests). SimBroker fills on the next processed bar strictly after the order's submission (market: open ± slippage, taker; limit: trade-through at the better of open/limit; an IOC limit pays the taker fee, a GTC limit the maker fee), checks cash at submit (reserving pending buys) and at fill, never shorts, and ignores replayed or stale bars (no look-ahead). It models Alpaca's coin-denominated buy fee (rounded up to 1e-9, exact cash), exact-qty full closes with a dust rule, scripted partial fills (`FillPlan`) and stable fill ids (`Fill.fill_id`, `fee_asset`), and applies the min/max notional to buys only.

The protocol is `broker/base.py`. It has no `close_position`, `close_all` or `stream_fills`: exits are exact-qty sells through `submit_order` (D20) and flatten goes through audited Risk Engine exits, so there is no alternate control path; fills are pulled per order with `order_fills` (D17.3), not streamed. Besides the order methods listed above it carries the account, position, quote and asset-rule reads and `can_place_orders()` (true for `SimBroker`). `AlpacaBroker` (D22) runs every trading call over its own HTTP transport (fixed timeouts, no retries; `broker/alpaca_http.py`); its order writes need `orders_enabled`, which `run core` sets from `broker.orders` (§4.11: on unless `off`; the `repair` CLI keeps it off), and without it raise `OrderMethodsUnavailable` (a `BrokerError` recorded as `not_submitted`, since nothing left the process). Both clients count their request attempts per UTC minute and per path template, with the minute's last rate-limit headers (`alpaca.request_rate`, `docs/runbook.md`): a synchronous in-process tally with no lock and no I/O on the request path, so nothing is queued or awaited between the pre-submit re-check (§4.5 item 1) and the send. `AlpacaBroker` refuses `orders_enabled` unless its trading client's base URL is the paper URL (`AlpacaHttp.is_paper`; `mode()` follows the same URL), and `connect()` refuses an account whose `crypto_status` is not ACTIVE, an unknown fee tier, and live without `ALLOW_LIVE=1` (`load_config` also refuses `mode: live` without it). A request the transport proves unsent (`RequestNotSent`) is also `not_submitted`. A 404 is "not found" only when its body is a JSON object: then a cancel raises `OrderNotFound`, `get_order` too and `get_order_by_client_id` returns None. A cancel answered by any other 404 or non-2xx (e.g. 422 for an order already filled) is a failed cancel, retried with backoff. A call cancelled in flight logs `alpaca.http` with `error="Cancelled"` and the cancellation propagates; once the clients begin closing, a connection that completes its connect phase is closed and refused (`RequestNotSent`), so nothing is written on it. A submit ack is accepted only if it echoes our client id, symbol, side, type, time in force, qty and limit price exactly and carries an order id; otherwise the adapter logs `alpaca.ack_mismatch` (error, with the broker order id) and raises, so the row stays `unknown` and the resolver decides. An ack whose state contradicts itself (`filled` without its full qty, a negative or over-filled `filled_qty`) logs `alpaca.ack_invalid` (error, with the broker order id) and raises the same way. An unmapped broker order status (`UnknownOrderStatus`; mapping in `docs/alpaca-notes.md`) met by a direct read (type (b)) or a client-id lookup (type (a)) is remembered in memory for the resolution window; at the bound, any inconclusive outcome of that row becomes the incident `unknown_status`. A later successful direct read clears it, a matching type (a) lookup links the order instead, a restart forgets it. A row without an owned client id is `no_ownership_proof` at once (`client_id_mismatch` also wins), except a type (b) row whose direct read met an unmapped status or a malformed answer (below) and was not `OrderNotFound` in this pass: it is not looked up and waits for the bound, then becomes `unknown_status` / `unreadable_order`; a type (b) row whose `get_order` keeps returning 404 while the client-id lookup finds and matches it ends `lookup_inconsistent`, or `unknown_status` if a read in the same resolution window met an unmapped status (`repair link` then needs the broker order final). `repair not-submitted` refuses every `unknown_status` and `client_id_mismatch` row (both are evidence the order exists).

`MalformedResponse` (a `BrokerError`) means the broker answered about this order and the answer cannot be used. Only `get_order`, `get_order_by_client_id` and `order_fills` raise it: for a 2xx that fails validation (unparsed, wrong shape, a self-contradicting state, another order's id, a bad decimal; from `order_fills` also the 1,000-fill cap, two reads that differ and a malformed activity) and for a 404 whose body is not a JSON object. Timeouts, 5xx, 429, 401 and every other 4xx stay a plain `BrokerError`. A linked row whose `get_order` or `order_fills` raises it in a sync pass is a type (b) candidate (clock `resolve_since`), and that pass's own read is the evidence, not shared memory: a concurrent `check()` read cannot remove it (a full one supersedes the decision, below), and a pass whose read is `OrderNotFound` or an unmapped status has no such evidence. A status that decodes clears the unmapped-status evidence even if the fills read then fails. At the bound such a row becomes the incident `unreadable_order` (after `unknown_status`, which wins while its evidence stands). Like `fills_missing` it books whatever its re-reads bring (the sync loop alone, every 30 s), keeps the incident until the row settles and then clears itself; a re-read that fails again leaves it open. `repair fills-missing` accepts a final sell row with it (the executions stay unreadable, the status reads); a buy row waits for its fills (D23 (4)); `repair link` and `repair not-submitted` refuse it. A malformed client-id lookup is only `lookup_failed`, and an `asset_rules` failure inside an order read never makes a row a candidate. Every other read failure of a linked row has no bound: it fails entries closed on every symbol for as long as it lasts. `risk.order_sync_failed` logs a row's traceback once per exception type, then at most one line per 60 s per row.

A sync pass's type (b) decision (a clock start or an incident for a row it read as a type (b) candidate) is dropped when a newer full read of the row (status and fills read, from `check()`, the sync loop or the incident re-read) registered after the pass's own read of the row started. The order is a counter shared by the engine and the ledger (`risk/reads.py`), not clock time. It is checked at `_decide` and again by the ledger under the bus lock, right before the write (in the incident's build; the clock start commits through `EventBus.commit_tx`, an eventless unit); a dropped decision logs `risk.decision_superseded` and the row stays in resolution for the next pass to decide from fresh evidence. A superseded pass keeps none of its evidence either: an unmapped status its direct read or lookup met, or its lookup outcome, is not remembered for later passes (a full read clears both when it registers, also what an older read stored while the full read was still reading its rules or fills), so evidence the newer full read cleared stays cleared. A read that decoded the status and then failed on its fills supersedes nothing, the pass's own included. A full read that completes after the write's build started does not undo it: the incident or clock start stands (fail closed; the runbook's repair path applies). Not covered: a concurrent read that decodes the status and then fails on its fills clears the shared unmapped-status evidence (a decoded status clears it by design) without superseding, so a pass whose `unknown_status` would come only from an earlier pass's evidence can decide the lookup outcome or `unreadable_order` instead.

`get_positions` skips a crypto row whose symbol cannot be mapped to `BASE/QUOTE` and then raises `PartialPositions` (a `BrokerError` carrying the parsed rows and the skipped count; `alpaca.position_unparsed`, error, at most every 60 s, never with the raw symbol); every other fault (not a list, an unknown `asset_class`, two rows for one symbol, a bad value in a mappable row) still fails the whole read. `exit()` proceeds on the parsed rows when its symbol is among them and otherwise rejects with `state unavailable: PartialPositions`, never `no_position` (the skipped row may be that symbol). Entries, the admission holdings check, `broker_holdings()` and the equity snapshot fail on it (the snapshot commits its row without exposure and sets the cash fault); a flatten sells the parsed holdings and is never flat while a row is skipped. The `Broker` protocol is unchanged; SimBroker never raises it. `AlpacaBroker.order_fills` (D23) reads the order's `FILL` activities by order id, paged, with a fee estimated from `fee_schedule()` and rounded up per fill (an activity carries no fee); when they sum to less than the status's `filled_qty` it adds a bounded read by time, so the method takes keyword-only `since` (the row's `submitted_at`) and `filled_qty`; SimBroker ignores them. `FeeSchedule.coin_fee_quantum` is 1e-9 for Alpaca and None for SimBroker; `Fill.fee_estimated` marks an estimated fee.

Fees and slippage: adapter exposes `fee_schedule()` so the Risk Engine's expectancy check uses real numbers. **Verify Alpaca's current crypto maker/taker tiers before implementing; do not hard-code from memory.**

### 4.7 Position Manager (deterministic)
- Tracks open positions with their stop, TP, time limit, and entry thesis.
- Enforces hard stop, **take profit**, time-based exit (`time_limit_min` from the eventual agent intent, capped by `risk.max_hold_min`), and trailing stop once profit reaches `risk.trailing.trigger_r`, using `risk.trailing.trail_atr`. Full closes go through `RiskEngine.exit()`. Client-side stops are the required path; a broker stop-limit backup is optional, undecided and cannot guarantee a fill. Trigger rules (decisions.md D18; `core/position_manager.py`, `core/exit_rules.py`):
  - **Trigger price:** the current **bid** from a fresh quote. A bid is trusted only if a quote exists, the symbol is not stale and the quote is at most `feed.stale_alert_s` old, aged from its effective timestamp `min(Quote.ts, received_at)` (§4.1); a symbol kept fresh by bars alone has no trusted bid. No retroactive bar triggers: a stop that a bar dipped through, with the price since recovered, does not fire. Bar-based evaluation (SimBroker replays, WP 1.7) treats a bar touching both stop and TP as stop first.
  - **Trailing:** activates once the bid reaches `entry + trigger_r × R` (R = entry − original stop, per unit). The high-water mark is the highest bid since activation; trailing stop = high-water − `trail_atr` × ATR14 frozen at entry. It never moves down and never sits below the original stop. Positions without an entry ATR (opened before migration 0005) get no trailing. The exit fires at `bid ≤ max(stop, trail_stop)` (reason `trailing` when the trailing stop is the higher one) or `bid ≥ tp`; with several triggers in one evaluation the recorded reason follows stop/trailing > take_profit > time > stale. The trailing stop is updated only on a step where no rule fires, so one tick cannot both raise it and fire it.
  - **Time exit:** `opened_at` (first fill) + `risk.max_hold_min`, written once to `time_limit_at`, so restarts never move it. The agent's `time_limit_min` waits for Phase 2.
  - **Latch and feed outage:** a fired trigger is latched on the position (`exit_trigger`) and exited even if the price recovers. With no trusted bid (D6) only time and, when enabled, stale exits fire. A held symbol the feed has not priced since start counts as stale for the stale exit only once `feed.stale_exit_s` has passed since the Position Manager started, so a restart does not stale-exit everything at once.
  - **Retries:** a failed exit (`not_submitted`, rejected, no broker position) is retried with backoff 1, 2, 4 … s, capped at 30 s, and never given up; `positions.exit_failing` after 3 consecutive failures. Each failed sell counts once (by its order row id); an accepted order never resets the backoff, a settled fill does. No exit is attempted while the journal position's qty is 0 (it waits for its other orders to settle). An exit that finds only dust at the broker holds back further attempts without counting a failure (`positions.exit_dust`) until a booking grows the position to at least `min_qty`, which re-arms the latched exit; if the journal position is already ≥ `min_qty` that dust outcome is a journal/broker disagreement and counts as a failure (backoff, `positions.exit_failing`). An exit with a broker id that is not final is left to the sync loop; after 60 s it alerts `positions.exit_stuck` every 60 s, and it is never cancelled and resubmitted. An exit left `pending`/`unknown` without a broker id is not retried while its row stays unsettled (`positions.exit_unresolved` every 60 s): the order resolver in the sync pass links such a row by its client order id, after which the ledger books it like any other order, or marks an operator incident once the resolution bound passes (at once for a row without a provable client id, except as §4.6 says); the operator then repairs it with `autotrader repair ...` (`docs/runbook.md`, "Resolving an order incident"). An incident exit, with or without a broker id, repeats `positions.exit_unresolved` and is never reported as `positions.exit_stuck`.
  - **Kill and flatten:** kill as in §0.6. `autotrader flatten` and `shutdown.flatten` (D7) cancel open entries, latch `flatten` on every open position, sell broker holdings with no journal position as external sales (booked without position or P&L, reported in `flatten_result` for manual accounting) and set the manual pause; a further request keeps an already pending one and still sets the pause. On kill (and each later killed step, so a late ack is caught) the engine cancels, under the exit lock, every unsettled buy with a broker id and a non-final status; it writes nothing to the rows, the sync loop books the result, and a cancel the broker already accepted is not repeated. Buys without a broker id cannot be cancelled and wait for the resolver (`positions.entry_unresolved`, once per row). A broker holding (≥ `min_qty`) is sold as external only while its symbol has no open journal position and no unsettled order row of either side; otherwise it is skipped and reported as remaining. The sale consumes the symbol's carried dust and rounding allowance first; only the rest is external. External retries wait for the sync loop to settle the failed row (about every max(backoff, 3 s): the sync loop runs every 3 s while a flatten request is pending or a kill with `kill.flatten` is active, every 2 s otherwise). The control phase and each external sale are isolated, so a raising cancel or external sale never stops the position exits. A step reads the broker positions (`sellable_positions()`) at most once, in the control phase: none on an ordinary step or a kill without `kill.flatten`, one on a kill-flatten step (when the broker can trade) for the external sales, one on a step with a pending flatten request, shared by the external sales and the flat check; a failed read stays unavailable for the step (no external sale, never flat) and each `exit()` still reads its own sizing qty. Flat is checked at the end of each step and reported only when no non-dust broker holding, no unparsed broker positions row (§4.6, reported as `{"unparsed": n}`), no open journal position and no unsettled order of either side remain, judged from that read and the order/fill generation read just before it; `flatten_result.external_sales` is derived from the journal and `dust` from `symbol_dust`. `positions.flatten_pending` and a non-flat `flatten_result` refresh every 10 s. Every read-check-write of the flatten state takes SQLite's write lock first (`flatten.lock_flatten_state`); Postgres needs `SELECT ... FOR UPDATE` (WP 3.5).
- On fill events: updates position state, writes `TradeEvent`s.
- Optional LLM exit review (`exit_review.enabled`, default **off** in PoC): at +1R or −0.5R, asks the Decision Maker whether the thesis still holds. Costs money; measure before enabling.
- Reconcile on startup **before admission** and at least every 60 s thereafter. The 60 s cash check keeps running for the process lifetime; the holdings comparison runs only until admission opens (from the first clear cash observation; a pass is cached and re-run only when the cash-guard generation moves or a cash-fault reset drops it, then never again, D21.3; after a short or failed read it reads the broker again at most every 10 s, D28 (6)). Admission also waits while the latest finished Position Manager step raised (or was cancelled) or a step has run longer than 30 s (D28 (9)). Accepted limits: an exit left unsettled after the first clear cash observation, or a position whose step reports `failed`, keeps admission closed until it settles or is repaired; a cash fault set and cleared between two `admission.ready` ticks is not seen. Recover every potentially submitted order, including those attached to terminal/error cycles, and adopt positive partial fills immediately into position management. Duplicate/out-of-order fill delivery must not double-count qty, fees or P&L.
- Compare broker positions against fills with an explicit, bounded allowance for documented fee deductions and rounding. Unexplained discrepancies → alert + pause new entries; do not hide missing trades by blindly overwriting local qty. Preserve unresolved order reservations. Apply overdue exits and handle late fills after kill/flatten. PLAN §3.2 lists the acceptance cases.
- **Ledger** (`core/ledger.py`, D17, D23): status and fills are separate reads. New fill ids are booked as seen, even ahead of the status; a row's status only moves forward. A sync pass skips rows settled when it starts; an update reaching a row settled meanwhile is checked like any update first (`invalid_fill`; a changed version of a booked fill is `fill_mismatch`), is a no-op if it only repeats booked fills, and is `fill_after_settle` if it brings a previously unseen fill id (the row keeps its `settled_at`), except on a row settled with a synthetic override fill, where it is dropped (`ledger.late_fill_after_override`; the synthetic fill stands); a final status reporting more than the booked qty means fills not yet visible (stay unsettled, retry), never an anomaly. A re-read fill is the same fill if side, fee asset, qty, price and `ts` match; an estimated fee (`fee_estimated`) is not compared, and the first booked fee stands until WP 3.1. If an earlier unsettled row on a symbol has no update in a pass, every later update on that symbol waits for the next pass; a sell exceeding the open qty is resolved (dust, rounding allowance, `oversell`) only once every earlier row on the symbol is settled, otherwise deferred without an anomaly (`ledger.exit_deferred`), so a restart never books an exit before its entry. A position closes once every order linked to it is settled and less than `min_qty` remains; the remainder is written off as dust. Ledger anomalies (`fill_mismatch`, `overfilled` (buys against the order qty; any side when a final status reports less than booked), `fill_after_settle`, `sell_without_position`, `oversell`, `invalid_fill`, `ambiguous_position` (more than one open position on the symbol)) are contradictions against an authoritative bound, never read lag: the update rolls back, an unsettled row stays unsettled and holds its symbol, and the manual pause is set with one `LedgerAnomaly` event. While the pause stays set, repeats of the same row/kind/detail write nothing (`ledger.anomaly_persists`, debug); a repeat after a resume pauses again and writes another `LedgerAnomaly` (`ledger.anomaly_repaused`).

### 4.8 Journal
Tables (see §7): every admitted cycle, every agent call, every order, every fill, every position, every review, every hypothesis. Nothing is deleted.

Derived views: closed trades with R-multiple, MAE/MFE, holding time, fee, LLM cost attributed to the cycle, benchmark return over the same holding window, "thesis vs. outcome" tags from the reviewer.

### 4.9 Learning Loop
See §8.

### 4.10 Dashboard & API
See §9.

### 4.11 Cross-cutting
- **Event bus:** in-process asyncio pub/sub with append-only persistence before delivery. Each subscriber has its own queue and worker; a failing handler is logged (`bus.handler_failed`) and skipped, others are unaffected. It is not a durable replay queue. `publish_tx` commits cycle state and event together; uncertain commits suspend admission until restart/recovery. One FIFO bus lock serialises every event write (`publish` and `publish_tx`), so a Position Manager latch waits for whatever holds the lock or queued for it first; nothing bounds that globally (another publisher, or a unit that appends several events and verifies under the lock, may be ahead). Lock order is the runner's admission lock, then the bus lock, never the reverse; `build`/`verify` touch only the session they are given and never publish or wait on another lock. Database evidence can exist without in-process delivery. The future dashboard tails persisted events by durable id, independently of core subscriptions.
- **Cost meter:** wraps the Anthropic client; per-call tokens and USD (price table in config, versioned); daily and per-cycle aggregates; hard daily budget → scanner stops emitting candidates when exceeded.
- **Kill-switch:** configured `control.kill_file`, resolved relative to `config.yaml` (default `data/control/KILL`), plus DB kill state. Core and API share this path/volume in Compose. Check before **entry** submission; allow cancellations and protective exits while killed. On kill the Position Manager cancels outstanding entry orders and optionally flattens (`kill.flatten`, default true in live, false in paper; §0.6, §4.7); API/dashboard controls arrive in Phase 3. Cancels and kill-flatten exits need a broker that can place orders: with `AlpacaBroker` they are sent under `broker.orders` `operator` or `on`, and latch without sending under `off`.
- **Single writer and bounded shutdown:** `run core` holds an exclusive `flock` on `<realpath of the SQLite file>.lock` for its lifetime, taken before the migration (symlinked paths contend for one lock; hard links are not detected). Any non-file journal (Postgres, `:memory:`) fails startup until WP 3.5 provides cross-host ownership; a second core waits up to `shutdown.timeout_s` + 5 s and fails. Feed ticks, kill polling, a DB-free kill-file check, equity snapshots and the admission readiness tick (`admission.ready`) are independent supervised loops (stalls and `risk.snapshot_overdue` are logged); the supervisor never cancels a running step, because a cancel can cut a journal write mid-commit. Every exit cause, startup included, runs one bounded teardown (`shutdown.timeout_s`, exit 1 if forced or failed) whose first step after an unfinished startup is `runner.close` (no entry starts during the flatten; a cycle it abandons is reported as `cycle:<id>` and makes the exit unclean); teardown stops the bar source and lets the stream finish the bar in hand, cancelling it only at the deadline. A 1m `BarClosed` is queued only once its bar is committed; an aggregate is never persisted (§9) and is appended to the in-memory history before its event is queued; a failed event write is retried in order (§4.1). Graceful teardown gives an in-flight stream handler time to finish, then drains the feed's event queue (`feed.deliver`, after every producer and before `bus.close`); events still queued at the deadline, or behind a write that fails during the drain, are dropped (`feed.events_dropped`, error), as a restart drops them. A delivery worker that ends on its own stops the core like a stream death. Late and REST-corrected bars (§4.1) and backfill are persisted without an event. With `shutdown.flatten` true, config load rejects a `shutdown.timeout_s` below the runner's close budget (20 s) plus 10 s, i.e. 30 s; with it false any value loads, but one not above 20 s plus the bus drain forces every shutdown that lands during a `check()`. The `broker` teardown step, like `engine.dispose`, gets a 1 s floor past the deadline. A second signal exits 130 immediately; a watchdog thread, never cancelled once armed, exits 70 at timeout + 5 s. Both are Python code: a main thread stuck in a GIL-holding native call defeats them, so the always-on host needs a process supervisor whose stop timeout ends in SIGKILL.
- **Config:** `config.yaml` (infra, API keys via env) + `strategies/<name>.yaml` (strategy profile, §6). Secrets only via environment / `.env` (git-ignored). `broker.orders` (D29 (2)) stages order writes: `"off"` (default; no writes), `"operator"` (exits, flatten, cancels, kill-flatten and operator entries; scanner candidates dropped), `"on"` (scanner candidates admitted too). The values are quoted strings: an unquoted `off`/`on` is a YAML boolean and is refused, never mapped. `load_config` refuses anything but `off` unless `mode: paper`, whatever `ALLOW_LIVE` says, and `AlpacaBroker` refuses writes on a non-paper URL. It is read once at startup (a change needs a restart; `check-config` prints it, startup logs `core.orders`). Going back to `off` with open positions is allowed: exits then latch without sending.
- **Logging:** structured JSON (structlog), one line per event, cycle_id in every line.

---

## 5. Cycle walkthrough (happy path)

This is the target Phase 2+ flow. Phase 1 substitutes the deterministic stub and has no LLM cost. With SimBroker the full Phase 1 path runs in tests; on Alpaca paper it runs under `broker.orders: on` (§4.11).

1. `BarClosed(BTC/USD, 5m)` → Scanner evaluates rules → rule `breakout_donchian20_volspike` fires, score 0.72 → checks rate limits, no open position → emits `CandidateSignal`.
2. Cycle Runner creates cycle `c_0142`, state `ENRICHING`: builds `MarketSnapshot` (last 50 bars compact, indicators, ATR, spread, regime), `PortfolioState`, `RiskContext` (remaining daily budget, remaining risk budget, correlation of open positions to BTC).
3. `ANALYZING`: Technical Analyst (Haiku) → `TechnicalAssessment(setup_quality=0.65, invalidation=…)`. Context Analyst skipped (no news source configured).
4. `DECIDING`: Decision Maker (Sonnet) with assessments + active learnings → `OrderIntent(BUY, size_fraction=0.6, stop=…, tp=…, time_limit=240, confidence=0.58, thesis=…, strongest_counter=…, learnings_applied=[H-007])`.
5. `RISK_CHECK`: Risk Engine computes size = 0.6 × min(risk-based, position-cap-based, cash-based), rounded down; expectancy after fees positive → approved IOC limit entry with client-side stop/TP metadata.
6. `SUBMITTED` → Alpaca paper → fills pulled per order (D17.3) → `FILLED`; Position Manager takes over.
7. Position closes 3 h later at TP (+1.8R). Journal records trade with fee, LLM cost (0.021 USD), benchmark (BTC +0.4 % over window), thesis, learnings applied.
8. Nightly review (03:00 Europe/Berlin; schedule is independent of the UTC accounting day): Journal Reviewer reads the day's trades, updates evidence on active H-007 (now 16 wins / 9 losses, avg +0.6R), proposes H-012 ("breakouts during 14:00–16:00 UTC have lower follow-through"), flags nothing for promotion yet (sample too small).

---

## 6. Strategy Profile (`strategies/<name>.yaml`)

A strategy profile is the "clear strategy" the whole system is set to. Switching profiles resets the active learnings context (learnings are scoped to a profile) but keeps the journal. Any change to the profile's validated content changes its hash (formatting and comments don't). `run core` then opens a new strategy row, or reactivates the row of an earlier identical profile, and `win_rate_est` counts that row's closed trades.

The market-data deadlines are sized for at most 3 universe symbols (a tick's REST waits, 8 + n × 6 s, stay under the 30 s stall bound) and the backfill (60 s deadline, page cap 100,000 bars ≈ 8 symbols × 8.5 days of 1m bars) for the current 3-symbol profile; about nine symbols or a 1d trend timeframe can exceed the page cap or the deadline, which fails the backfill and keeps admission closed until a restart. Revisit the deadlines and page cap before growing either; `check-config` does not enforce this (PLAN §4).

```yaml
name: fast_momentum_v1
description: >
  Short-horizon momentum/breakout on liquid crypto. Hold minutes to hours.
  Prefer many small, well-defined trades over conviction bets. Cut losers fast.
universe: [BTC/USD, ETH/USD, SOL/USD]        # start small; liquidity + spread matter
timeframes: { signal: 5m, context: [15m, 1h], trend: 4h }

signal_rules:                                 # deterministic, run by Scanner
  - id: breakout_donchian20_volspike
    expr: "close > donchian_high_20[-1] and vol_z > 1.5 and ema9 > ema21"
    direction: long
    score: "min(1, vol_z / 3)"
  - id: pullback_ema21_uptrend
    expr: "ema21 > ema50 and low <= ema21 and close > ema21 and rsi14 > 45"
    direction: long
    score: "0.5"
  # shorts: only if broker supports crypto shorting (Alpaca spot does not) → long-only in PoC

scanner:
  max_candidates_per_symbol_per_hour: 2
  max_concurrent_cycles: 2
  min_vol_z: 0.5
  max_spread_bps: 15

agents:
  technical: { model: claude-haiku-5-5, prompt_version: v1 }
  context:   { enabled: false }
  decision:  { model: claude-sonnet-5-5, prompt_version: v1, mode: single }   # single | debate
  reviewer:  { model: claude-sonnet-5-5, prompt_version: v1, schedule: "0 3 * * *", tz: Europe/Berlin }
  exit_review: { enabled: false }

risk:                                         # HUMAN-EDITABLE ONLY. Learning loop cannot touch this block.
  risk_per_trade_pct: 1.0                     # of equity, estimated net loss at stop including fees and exit slippage
  max_position_pct: 30
  max_positions: 2
  max_gross_exposure_pct: 60
  max_daily_loss_pct: 3
  max_drawdown_pct: 10                        # pauses trading, manual resume
  min_stop_atr: 0.8
  max_stop_atr: 3.0
  max_hold_min: 480
  max_orders_per_hour: 6
  max_orders_per_day: 30
  max_price_deviation_pct: 1.0
  entry_slippage_bps: 10                      # D14: marketable IOC limit = ask + this
  exit_slippage_bps: 10                       # D16: adverse stop-exit allowance in net-loss sizing
  max_quote_age_s: 60                         # D25: entry rejects on a quote older than this
  max_last_trade_age_s: 120                   # D25: and on a last 1m bar ending longer ago
  default_win_rate_prior: 0.40                # D4: used until n >= learning.min_trades_for_evidence
  trailing: { enabled: true, trigger_r: 1.0, trail_atr: 1.5 }

budget:
  llm_usd_per_day: 3.00
  llm_usd_per_cycle_max: 0.10

learning:
  mode: propose_only            # propose_only | auto_promote (Phase 4+)
  min_trades_for_evidence: 20
  promote_if: "p_value < 0.1 and delta_expectancy_r > 0.15"   # vs. baseline window
  max_active_learnings: 12

benchmark: { symbol: BTC/USD, type: buy_and_hold }
```

The example matches the current profile schema; its pinned model IDs are repository configuration, not a fresh verification of provider availability. Reverify exact IDs, token accounting and prices before Phase 2. `latest` aliases are rejected.

**Current baseline:** 5m signals, ≤ 8 h holds, 2 concurrent positions and a 1% per-trade risk setting (estimated net loss at stop including fees and exit slippage, D16). These are initial parameters, not demonstrated viable economics. PLAN §3.3 evaluates fee friction and SPEC §16.1 proposes alternatives; observed latency and executable prices must be measured rather than assumed.

---

## 7. Data model (core tables)

```
strategies        (id, name, yaml, hash, active_from, active_to)
cycles            (id, strategy_id, symbol, rule_id, signal_features json, state, created_at, finished_at, outcome, reject_reason)
agent_calls       (id, cycle_id, agent, model, prompt_version, prompt_hash, input json, output json, tokens_in, tokens_out, cost_usd, latency_ms, ts)
order_intents     (id, cycle_id, json, confidence, thesis, strongest_counter, learnings_applied json)
risk_decisions    (id, cycle_id, kind, approved, reasons json, adjusted json, computed_size, ts)
orders            (id, cycle_id, broker_order_id, client_order_id, symbol, mode, type, side, qty, limit_price, stop_price, tp_price, status, submitted_at, updated_at, filled_qty, settled_at, position_id, exit_reason)
fills             (id, order_id, broker_fill_id, side, fee_asset, qty, price, fee, ts)
positions         (id, cycle_id, symbol, side, qty, entry_price, stop, tp, time_limit_at, opened_at, closed_at, exit_reason, realized_pnl, fees, mae, mfe, r_multiple, llm_cost_usd, benchmark_return, initial_risk, dust_qty, dust_consumed)
symbol_dust       (symbol, qty, updated_at)   -- dust the broker still holds per symbol (WP 1.5b)
bars              (symbol, timeframe, ts, o, h, l, c, v)   -- 1m persisted; others derived
equity_snapshots  (ts, equity, cash, exposure, hwm, daily_pnl, benchmark_equity)
events            (id, ts, type, cycle_id, payload json)    -- append-only
hypotheses        (id, strategy_id, text, kind, status: proposed|active|retired|rejected, created_by_review_id, evidence json, trades_n, win_rate, avg_r, p_value, promoted_at, retired_at)
reviews           (id, strategy_id, period_start, period_end, report json, cost_usd, ts)
control_state     (key, value)   -- paused, paused_until, kill, mode, cash_check, flatten_requested, flatten_result
```

This is a logical schema summary; `journal/models.py` and the migrations (head `0008`) define the installed schema. `cycle_id` is nullable for reviewer calls and control-driven exits; broker/client order ids are unique when present. `equity_snapshots.exposure = NULL` means unknown, not zero. WP 1.4 stores stub intent fields in transition details; it does not yet populate the `order_intents` table. Columns beyond the summary above: fill identity (`fills.broker_fill_id`, unique: the Alpaca `FILL` activity id; `fee_asset`; `fee_estimated`, true for an Alpaca fill until WP 3.1; `external_qty`); order settlement and repair (`orders.filled_qty`, `settled_at`, `position_id`, `exit_reason`, `external` (a sell of a broker holding without an open journal position, booked without position or P&L), `incident`, `incident_at`, `resolve_since`, `excess_external`, `fills_override`); position exit state (`initial_risk`, `dust_qty`, `dust_consumed`, `atr_at_entry`, `trail_high`, `trail_stop`, `exit_trigger`, `exit_triggered_at`, `fee_rounding_qty`); `symbol_dust.rounding_allowance`; an index on `events.type`. `control_state.flatten_requested` holds the pending flatten request `{source, reason, ts}`; `flatten_result` the outcome for one request (`request_ts`, `flat`, then `dust` and `external_sales`, or `remaining`, or `cancelled`); cleared values are JSON null; `journal_id` namespaces client order ids. WP 3.1 adds fee-activity provenance and reconciliation. Schema presence alone does not mean a component writes it.

Indexes on `cycles(created_at)`, `positions(closed_at)`, `events(ts)`, `agent_calls(cycle_id)`.

---

## 8. Learning Loop ("gut feeling", done explicitly)

### 8.1 Principle
The system does not fine-tune anything and does not rewrite its own prompts. "Learning" means: maintaining a registry of **hypotheses** with **evidence**, and injecting the **active** ones into agent prompts as a compact, ranked block. Agents are instructed to apply them and to cite which ones influenced a decision (`learnings_applied`), which makes each learning's effect measurable.

### 8.2 Hypothesis lifecycle
```
proposed ──(evidence ≥ min_trades, passes promote_if)──► active ──(evidence degrades)──► retired
    └──(evidence contradicts)──► rejected
```
- **Proposed:** created by the Journal Reviewer (or manually in the dashboard). Has `text`, `kind` (`filter` | `sizing_bias` | `timing` | `exit` | `regime`), and a machine-checkable `applies_to` predicate over signal features where possible (e.g. `hour_utc in 14..16 and rule_id == breakout_*`).
- **Evidence accrual (Phase 4):** pin the strategy hash, predicate version and evaluation window before measuring; separate the trades that suggested a hypothesis from later evaluation trades. Store the baseline definition and eligible/missing counts. Descriptive matching-vs-nonmatching differences are not proof of causal improvement. Nightly, for each hypothesis, the Journal computes outcomes of trades matching `applies_to` vs. non-matching (or vs. the same trades in a baseline window). Stores n, win rate, avg R, a simple significance test (bootstrap on R-multiples is fine; no need for rigor beyond "not obviously noise").
- **Promotion:** in `propose_only` mode (the initial Phase 4 rollout) a human promotes via dashboard. In `auto_promote` the rule in the profile decides. Either way, promotion is an event with evidence snapshot attached.
- **Retirement:** active hypotheses are re-evaluated nightly; if evidence drops below threshold for 2 consecutive reviews → retired (not deleted; can be re-proposed).
- **Cap:** `max_active_learnings` to keep prompts short and prevent contradiction pile-up. The reviewer is asked to merge/condense when near the cap.

### 8.3 What the reviewer is and is not allowed to do
- May: write postmortems, propose hypotheses, update free-text evidence notes, propose merging/retiring.
- May not: change risk limits, change signal rules, change models, change prompts, place orders. Its output is data, consumed by code that enforces these boundaries.

### 8.4 Active Learnings block (injected into prompts)

Illustrative formatting only; real active entries require a promotion evidence snapshot meeting the sample-size and promotion rules, not merely the summary numbers shown here.

```
ACTIVE LEARNINGS (strategy fast_momentum_v1, as of 2026-10-09):
H-007 [filter, n=25, win 64%, avg +0.6R] Breakouts with vol_z > 2.5 on BTC follow through better than ETH/SOL; prefer BTC when multiple fire.
H-009 [timing, n=22, win 31%, avg -0.2R] Signals in 00:00–04:00 UTC underperform; reduce size_fraction to ≤ 0.4.
H-011 [exit, n=24] Trades reaching +1R but closed by time limit average +0.3R; thesis-based early exits not yet validated.
Baseline (last 30d): 41 trades, win 46%, avg +0.21R, expectancy after fees +0.12R.
```

### 8.5 Guardrails against overfitting
- Minimum sample sizes; evidence windows of fixed length; no hypothesis may reference a single trade.
- An optional Phase 4 diagnostic may re-score recorded contexts without the learnings block using the metered client. Label it a **decision sensitivity analysis**, not a counterfactual equity curve: changed entries, sizes and exits would create a different portfolio path that re-scoring confidence cannot reconstruct. A true portfolio counterfactual requires a separately specified replay experiment and is outside the required PoC.
- Benchmark comparison is mandatory in every review: strategy vs. buy-and-hold BTC over the same period, net of fees and LLM cost.

---

## 9. Dashboard

### 9.1 Views
1. **Overview:** equity curve vs. benchmark (net of fees and LLM cost as a separate line), today's P&L, drawdown from HWM, open positions with live R, mode badge (PAPER / LIVE, unmistakable colour), system health (feed, broker, last cycle), LLM spend today vs. budget.
2. **Cycles:** live feed of cycles with state; click → full timeline (signal → assessments → intent → risk decision → order → fills), raw agent inputs/outputs, cost, latency.
3. **Positions & Trades:** open positions (with stop/TP/time-left, manual close button), closed trade table with R, MAE/MFE, fees, cost, thesis, outcome tags, filters.
4. **Learning:** hypothesis registry (status, evidence, n, win rate, avg R, p), promote/retire buttons (confirmation), review reports with postmortems, decision sensitivity analysis (if enabled).
5. **Strategy & Risk:** active profile (read-only YAML view), risk limits with edit form (confirmation + reason + logged), signal rule hit stats.
6. **Control:** pause/resume new entries, flatten all, kill-switch (two-step confirm), switch profile, trigger review now, mode switch (paper/live — gated, see §12).

### 9.2 Tech
- FastAPI, REST for queries/actions, WebSocket `/ws/events` tailing the events table. Pydantic schemas shared with core.
- React + TypeScript + Vite + Tailwind; charts with a lightweight library (e.g. Recharts or lightweight-charts for candles). Dark theme default. Mobile-usable overview (you will check this from your phone).
- Auth: single bearer token from env for the PoC (dashboard is bound to localhost / behind Tailscale). Not internet-exposed.

---

## 10. Backtesting & simulation

Not a full backtesting framework. Needed for three things:
1. **Signal rule validation:** run Scanner rules over persisted 1m bars (resampled) and report hit counts, forward returns at 1h/4h/8h, so rules are not pure guesswork before they cost LLM money.
2. **Risk/Position Manager tests:** `SimBroker` replays bars; verifies stops, time exits, sizing, fee accounting.
3. **Cheap end-to-end dry run:** full pipeline with `SimBroker` and agent calls stubbed by recorded responses (`agent_calls` table as fixture). Used in CI.

Replaying *with* live LLM calls over history is possible but costs money and leaks look-ahead via model knowledge; do not treat it as a backtest.

---

## 11. Repository layout

```
auto-trader/
  SPEC.md                      # this file; PLAN.md tracks delivery
  pyproject.toml               # uv / uv_build; python 3.12; ruff, mypy, pytest
  docker-compose.yml           # core, api, db (postgres), dashboard (nginx static)
  .env.example
  config.yaml
  strategies/fast_momentum_v1.yaml
  prompts/{technical,context,decision,reviewer}/v1.md
  src/autotrader/
    core/        bus.py, cycle.py (FSM), scanner.py, indicators.py, feed.py, position_manager.py, kill.py, cost.py, config.py
    agents/      runner.py, schemas.py, technical.py, context.py, decision.py, reviewer.py
    risk/        engine.py, limits.py, sizing.py
    broker/      base.py, alpaca.py, sim.py
    journal/     models.py (SQLAlchemy), repo.py, metrics.py, learning.py
    api/         app.py, routes/, ws.py, auth.py
    cli.py       # run core | run api | review-now | backtest-signals | flatten | kill
  dashboard/     # React app
  tests/         unit/, integration/ (SimBroker end-to-end with recorded agent fixtures)
```

---

## 12. Phases

Each phase has a definition of done. Do not start the next phase before the current one's DoD is met. A merged WP is not evidence of its phase's paper observation gate: record the commit/profile hash, configuration, dates and validation artifacts. Current phase status is in PLAN §3.

### Phase 0 — Skeleton

- Repo, tooling, config loading, DB schema + migrations (alembic), event bus, structured logging, kill-switch, `SimBroker`, Alpaca paper adapter with account/positions read.
- DoD: `cli run core` starts, connects to Alpaca paper, streams bars for the universe, persists 1m bars, responds to `KILL` file. Tests green.

### Phase 1 — Deterministic loop without LLM

- Indicators, Scanner with rule engine, Risk Engine, Position Manager, Cycle Runner with a **stub Decision Maker** (rule-based: BUY with fixed stop/TP if score > threshold).

- DoD: paper entries, partial fills and full exits flow end to end with durable stop/TP/time metadata; every cycle/order is audited; restart, kill/late-fill and duplicate-fill recovery pass; signal backtest CLI reports returns and fee/data-quality diagnostics per rule; Risk Engine retains 100 % branch coverage; unresolved reconciliation discrepancies block new entries. Broker-writing smoke tests require an explicitly selected paper account. WP 1.4 alone does not satisfy this gate.

### Phase 2 — Agents

- Agent runner with structured outputs, cost meter, Technical Analyst + Decision Maker, prompts v1, budget enforcement, recorded-fixture tests.
- DoD: real LLM decisions in paper mode; per-call/per-cycle costs visible, including rejected/no-trade cycles; daily cost stays within budget over 3 consecutive days; no cycle exceeds `llm_usd_per_cycle_max`. Concurrent-call, retry, timeout/unknown-usage and restart tests prove reservations cannot overspend the cap.

### Phase 3 — Journal & Dashboard

- Metrics (R, MAE/MFE, benchmark, cost attribution), equity snapshots, API, dashboard views 1–3 and 6, WebSocket live feed.
- DoD: you can watch a cycle happen live, see cost and P&L, pause/flatten/kill from the UI, from your phone.

### Phase 4 — Learning Loop

- Journal Reviewer, hypothesis registry, evidence computation, active-learnings injection, dashboard views 4–5, `propose_only` mode.
- DoD: 2 weeks of nightly reviews; at least one hypothesis with n ≥ 20; promote/retire works and is reflected in the next day's prompts; `learnings_applied` is populated and attributable.

### Phase 5 — Live gate
Preconditions, all required:
- ≥ 4 weeks paper trading on the final profile with zero Risk Engine bypasses and zero reconciliation mismatches lasting > 5 min. Record profile hash, code/prompt/model versions, active-learning versions, account scale and observation dates. Material changes to strategy parameters, prompts/models, execution or cost policy require a fresh qualifying window; ordinary learning updates under an unchanged approved policy are versioned observations within it. Test economics at the intended ~1,000 EUR scale in the account's quote currency: fixed LLM spend against a $100,000 paper balance does not establish viability for that account.
- Paper expectancy after fees **and LLM cost** > 0 over the window (not required to beat benchmark — but if it loses to buy-and-hold by a wide margin, reconsider the whole thing honestly).
- LLM cost < 1 % of equity per day.
- Alpaca live crypto verified available for German residents and account funded; otherwise Kraken adapter implemented and paper-tested for ≥ 2 weeks.
- WP 3.5 persistent journal account/mode binding, cash-flow discontinuity detection and Postgres ownership/recovery pass their acceptance tests before live.
- Runtime moved to an always-on host (Hetzner VPS or similar) with Docker Compose, Postgres, backups of the DB, alerting (at least: feed down, broker error, daily loss limit, drawdown pause, kill triggered) via a push channel (ntfy/Telegram/Slack).
- Live risk limits set *tighter* than paper for the first 2 weeks (e.g. `risk_per_trade_pct: 0.5`, `max_positions: 1`), with `kill.flatten = true`.
- Mode switch to live requires: env var `ALLOW_LIVE=1`, dashboard two-step confirm, and a logged `ModeChanged` event with operator note.

---

## 13. Observability & alerting

- Metrics (Prometheus endpoint, optional for PoC): cycles by state, LLM cost, latency per agent, feed lag, open positions, equity, drawdown.
- Alerts (required before live): feed stale > 2 min, broker API errors > 3/min, daily loss limit hit, drawdown pause, kill-switch triggered, reconciliation mismatch, LLM budget exceeded, process restart.
- All alerts also appear in the dashboard event feed.

---

## 14. Security

- API keys only via env; `.env` git-ignored; separate paper and live keys; live keys never on the laptop once live runs on the VPS.
- Dashboard not internet-exposed (localhost / Tailscale). Bearer token.
- Prompt injection: the Context Analyst (when enabled) consumes third-party text. Its output schema is narrow (numbers + enums + short strings) and it has no tool access; the Decision Maker treats it as data. No agent output is ever executed or used to construct prompts for other agents without schema validation.
- Dependency pinning, `pip-audit` in CI.
- One core process per journal and one dedicated paper account/journal in Phase 1. WP 1.5a enforces a process-held local single-writer lock; WP 1.5d resolves the previous writer's SQLite work before admitting entries (1.5d-2: the order resolver; 1.5d-3: `recover()` before the stream starts, and admission opens only after the readiness conditions of D21 hold). WP 3.5 / the Phase 5 gate adds persistent account/mode binding, cash-flow discontinuity detection and Postgres ownership/recovery. Postgres locking and query deadlines require real Postgres tests, not only SQLite tests or DDL compilation.

---

## 15. Testing

- Unit: indicators (against known values), rule engine, Risk Engine (every branch, property-based tests for sizing invariants: size never exceeds caps, never negative, stop always on correct side), Position Manager (stop/time/trail), cost meter, hypothesis evidence math.
- Integration: full cycle with `SimBroker` (stub in Phase 1, recorded agent fixtures from Phase 2); crash before/after broker acceptance, partial IOC cancellation, duplicate/out-of-order fills, late fill after kill, uncertain DB commit and restart recovery. Verify broker holdings, durable order/position rows and exposure reservations, not only cycle terminal states.
- Contract: pydantic schemas for every agent output; a malformed LLM response must fail the cycle cleanly, never crash the process.
- Smoke (manual, per phase): Alpaca paper connectivity.

---

## 16. Open questions / to decide later

- News source for the Context Analyst (none in Phase 1; candidates: CryptoPanic API, Alpaca News API). Measure whether it moves expectancy before paying for it.
- Whether `debate` mode (Bull/Bear) ever earns its cost. Add as an experiment behind a flag in Phase 4 if curiosity wins.
- Exit review by LLM (default off). Same: measure.
- Shorts: not possible on Alpaca crypto spot. If the strategy needs them, that is a broker change (Kraken margin) and a Risk Engine extension — not a PoC concern.
- Tax: German private crypto sales are taxable if held < 1 year (§23 EStG, 1,000 EUR exemption limit on total private sale gains per year). The journal's fill export must be sufficient for a tax tool. Not legal advice — verify.

### 16.1 Proposed strategy revision for owner review

Requested by the owner. **These are candidate requirements for evaluation, not changes to the active YAML profile.** Current evidence establishes high fee friction and uneven venue coverage, not which strategy will earn a profit. Keep `fast_momentum_v1` as the comparison baseline; create a separately versioned candidate only after approval.

| Setting | Current baseline | Proposed candidate | Rationale / evaluation needed |
|---|---|---|---|
| Universe | BTC/USD, ETH/USD, SOL/USD | BTC/USD initially | Recorded venue coverage is strongest for BTC. Reintroduce ETH/SOL only with adequate quote/bar coverage and executable net results, assessed separately. Concentrating in BTC is not diversification. |
| Signal timeframe | 5m | Compare 15m against 5m; retain 1h context / 4h trend | Larger price moves may better absorb roughly 50 bps round-trip fees. It is a hypothesis, not a reason to assume 15m ATR or trade frequency is sufficient. |
| Nominal per-trade risk setting | 1.0% | 0.5%, with the fee/slippage sizing decision in decisions.md D16, PLAN 1.R1 | Lower paper/live pilot exposure while execution and recovery mature. Report both nominal and estimated net loss; market gaps cannot be capped by a client-side stop. |
| Position / gross exposure | 2 positions; 30% each; 60% gross | 1 position; 25% each/gross | Simpler initial operating envelope; assess return and fixed-cost burden at the smaller notional. |
| LLM spend | $3/day; $0.10/cycle | Evaluate $0.50/day; $0.05/cycle | At roughly $1,000, $3/day consumes about 9% of equity per 30 days before trading fees; $0.50/day still consumes about 1.5%. Provider-price verification must establish whether the intended calls fit; if not, reduce call scope/frequency and report the trade-off rather than silently exceed limits. |
| Volume filter | Global `min_vol_z: 0.5` plus rule conditions | Compare the existing filter with a rule-specific filter for pullbacks | The current global filter also suppresses the pullback rule even though that rule has no volume clause. Any variant requires a schema/Scanner change in its own WP, and a recorded ablation; do not assume removing the filter improves results. |

Keep spread limits, loss/drawdown protections and the expectancy rejection intact during comparisons. Compare universe/timeframe/filter variants separately before combining them, using PLAN §3.3's held-out data and explicit execution assumptions. Current 1m OHLCV alone cannot verify historical spreads or IOC fills. Stop/TP/hold-time changes require an additional named experiment; do not widen stops merely to pass the fee check. A result with too few eligible trades remains inconclusive. No positive-expectancy or live-readiness claim follows from these proposals.

---

## 17. Glossary

- **R / R-multiple:** P&L expressed in units of initial risk (distance entry→stop × size). +2R = won twice the amount risked.
- **MAE / MFE:** maximum adverse / favourable excursion during a trade.
- **HWM:** high-water mark of equity.
- **Cycle:** one signal → decision → (order) pass through the pipeline.
- **Hypothesis / Learning:** a proposed or validated rule of thumb with attached evidence, scoped to a strategy profile.
- **Strategy Profile:** YAML defining universe, rules, agents, risk limits, budget, learning policy.
