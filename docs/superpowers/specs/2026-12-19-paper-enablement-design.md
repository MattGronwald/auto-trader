# Paper enablement design (WP 1.6d-2)

Date: 2026-12-19. Status: approach and decisions approved by the owner in chat (`docs/decisions.md`
D29). Revised after a builder check and a Fable review (owner go): request expiry enforced in
admission and `check()`, one request at a time with guarded results, the superseding read
defined as a full `OrderUpdate`, the slower sync loop also under kill-flatten, and the
acceptance procedure (resume after flatten, midnight baseline). Revised again after the Codex
review of PR #60 (owner go): pre-start requests expire, stranded `taken` answers are finalised,
the send guarantee is "no submission starts after expiry", the CLI judges by the order row, the
superseded-decision filter runs under the bus lock, separate measurement windows, a dynamic
sync interval; after the Codex re-review: requests bound to a core instance id, the running
core reconciles a settled admission's answer, an eventless bus commit for the clock start; in the
implementation plan (owner, Codex note on PR #60), requests are correlated by a `request_id`, `ts`
only bounds their age. Choices D29 does not fix are
marked **(builder call)** or **(my call)**: the second kind was made while writing this spec and
is open to the owner's review.

## 1. Why

1.6d-1 built every precondition for Alpaca order writes that needed no write (D28 (1)). This WP
switches Alpaca **paper** writes on and proves on real paper orders that the order, fill and
exit machinery works. The owner's acceptance bar (D29 (1)): **each mechanism seen working once
on a real paper order**, orders the owner triggered included. A long run in which the bot trades
on its own signals is not required here.

What stands in the way today:

- The order methods exist but `AlpacaBroker` is built with `orders_enabled=False` (`connect()`
  never sets it), so `can_place_orders()` is false, admission is disabled
  (`broker cannot place orders`) and Position Manager triggers latch without sending.
- The bot rarely trades on its own. Check 7 bounds the stop to 0.8–3.0 × the 5m ATR; check 11
  caps the win probability at prior + 10 pp = 0.50, so the stub's 1.5 ATR / 2R geometry needs a
  5m ATR above about 0.80 % (PLAN §3.3), and the age bounds reject quiet ETH and SOL most of
  the time. Waiting for natural entries could take days or weeks.
- Some "before writes" items need writes to be measured (the request rate under a flatten with
  open orders, 401/429 on submit), so writes must come on before the bot's own entries do.

Drift check against `origin/main` (63bcffa): the PLAN 1.6d-2 row, every PLAN §4 "1.6d-2" item,
SPEC's implementation boundary, its broker and kill-switch sections, `docs/runbook.md` "Current
limits" and `docs/alpaca-notes.md` match the code. Two lines named the age calibration as a
1.6d-2 precondition (SPEC §4.5 check 2, runbook's age rejection row); this spec PR moves it
(D29 (6)) and corrects both. PLAN lacked 1.6d-1's merge date (2026-12-14); added.

## 2. Goals, non-goals, anti-goals

Goals:
- A three-way switch `broker.orders: off | operator | on` that turns Alpaca paper writes on in
  two stages, refused on anything but paper.
- An operator command that starts one entry cycle through the unchanged `check()`.
- The two code follow-ups from PLAN §4 fixed before the switch leaves `off`.
- The trading and data request rates and Alpaca's rate-limit headers visible in the log.
- A paper acceptance checklist the owner runs, with every observation recorded.

Non-goals:
- Live writes. `ALLOW_LIVE=1` enables no live write; `broker.orders` other than `off` with
  `mode: live` is refused. Enabling live is a Phase 5 decision.
- Age-bound calibration (moved to a gate before Phase 2, D29 (6)).
- A bot that trades profitably, or any strategy evidence from operator entries.
- New order types, sizes or exit rules; the stub stays as it is.

Anti-goals (a failure even if the code works):
- Any check relaxed, skipped or parameterised for operator entries. They run the same
  `check()`, gate and admission caps as a scanner cycle.
- An operator request that runs later than the operator expects: after a restart, after the CLI
  gave up, or twice.
- Anything that lets an exit wait on the new command or on measurement code.
- A queue between the pre-submit re-check and the send (PLAN §4).
- Operator cycles counted as strategy evidence (1.7, learning loop).

## 3. Approaches

- **A. Three-way switch plus a request row the core picks up (chosen).** The switch stages
  writes; the command writes a request into `control_state` like `flatten`; the running core's
  Cycle Runner runs it as an operator-sourced cycle. Cost: a new input path into the runner and
  a new config key, each with tests. It reuses the journal lock, the request/result protocol
  and the full cycle path.
- **B. The CLI places the entry itself.** Breaks the single-writer journal lock: two processes
  would write orders, and the ledger, Position Manager and exits would meet rows they did not
  create. Rejected.
- **C. Throwaway probe scripts against Alpaca (as in 1.6a).** No engine change, but proves
  nothing about our check → submit → ledger → exit path, which is what acceptance is for.
  Rejected as the main route; a probe is still fine for the shared rate budget (§7.2).

Entry geometry (D29 (3)): the operator sets stop and take-profit as percentages. Rejected
alternative: the stub's fixed 1.5 ATR / 2R, which keeps check 11 a real gate but works only at
5m ATR > ~0.80 %, i.e. waiting for volatility again.

## 4. Write switch `broker.orders` (D29 (2))

`config.yaml` gains:

```yaml
broker:
  orders: "off"   # "off" | "operator" | "on", quoted (D29). Paper only; anything but "off" is refused with mode: live.
```

- `AppConfig.broker.orders`, a `Literal["off", "operator", "on"]`, default `off` (a missing
  section behaves as today). YAML 1.1 reads unquoted `off` / `on` (and `yes`, `true`, …) as
  booleans, so the values are written quoted (`orders: "off"`) and a boolean is refused with
  a message naming the quoted forms; no boolean is ever mapped to a value (**my call**: fail
  safe, keeps D29's names). `load_config` refuses `operator` / `on` unless `mode: paper`,
  whatever `ALLOW_LIVE` says.
- `run core` passes `orders_enabled = orders != "off"` to `AlpacaBroker.connect`, which already
  refuses it on a non-paper base URL (`AlpacaHttp.is_paper`). `connect()` gains the parameter;
  the `repair` CLI keeps writes off.
- Startup logs `core.orders` with the value. `check-config` prints it next to the profile hash.
- **`off`:** today's behaviour, unchanged (admission disabled with `broker cannot place orders`).
- **`operator`:** `can_place_orders()` true. Exits, flatten, cancels and kill-flatten are sent.
  Scanner candidates are dropped with `cycle.dropped` reason `scanner admission off
  (broker.orders: operator)`; operator entries (§5) are admitted. Readiness, the gate and every
  cap apply as before.
- **`on`:** as `operator`, and scanner candidates are admitted too.
- The predicate is positive: the runner admits scanner candidates only when it is configured
  with `orders == "on"` (SimBroker tests pass `on` explicitly); under `off` and `operator` it
  drops them, whatever the broker can do.
- The switch changes only at a restart (config is read once). Going back to `off` with open
  positions is allowed: exits then latch without sending, as today; the runbook says so.

## 5. Operator entry (D29 (3), (4))

### 5.1 Command

```text
autotrader accept entry <SYMBOL> --stop-pct <P> --tp-pct <Q> [--size-fraction <F>] [--reason TEXT]
```

- `SYMBOL` must be in the profile's universe; `0 < P < 100`, `Q > 0`, `0 < F <= 1` (default 1).
  Bad input exits 2 before anything is written.
- Refused (exit 2) when the config read by the CLI has `broker.orders: off` or `mode` other than
  `paper`. The core checks again (§5.3): the CLI's view of the config is advisory.
- Writes `entry_requested = {request_id, symbol, stop_pct, tp_pct, size_fraction, reason, source:
  "cli", ts, mono, core_instance}` (`request_id` a fresh uuid4 hex, the request's identity; `ts`
  and `mono`, the CLI's `time.monotonic()` at the same moment, serve only its expiry) (the id read from `control_state.core_instance`, §5.2; none written yet
  exits 1 with "no core has run against this journal") into `control_state` under the same state lock as flatten (`lock_flatten_state` or a
  shared helper, **builder call**). A pending request is never replaced: a second CLI call while
  one is pending exits 1 with "an entry request is pending (ts …)".
- Waits up to 60 s in total (hidden `--wait-s`, as `flatten`; must exceed
  `ENTRY_REQUEST_MAX_AGE_S` + the engine I/O budget, 30 + 10 s, and the CLI refuses a smaller
  value) for `entry_result` with the same `request_id`, then, if admitted, for the cycle to leave
  `NEW`…`RISK_CHECK`. If `entry_result` names another request or no `admitted` answer arrives,
  it also looks for a cycle whose `signal_features._request_id` is its `request_id`. Prints the result:
  `dropped: <reason>`, or `cycle <id>: <state> (<reason>)` plus the order row id and status when
  one exists. The outcome is judged from the persisted order row as well as the cycle state:
  the runner commits `SUBMITTED` before `REJECTED` even for a `rejected` / `not_submitted`
  result (`core/cycle.py`), so an order row with status `rejected` or `not_submitted`, or no
  order row, exits 1 whatever the cycle state reads. Exit 0 only when an order row exists with
  any other status and the cycle is `SUBMITTED` or `FILLED`. Test: the second transition held
  while the CLI polls.
- On timeout it clears its own request if it is still pending (compare-and-clear on `request_id`) and
  prints whether it cleared it or the core had already taken it. No submission starts after
  the request's expiry (§5.2), and a started submission is bounded by the engine I/O budget
  (10 s), so nothing reaches Alpaca after the CLI gave up.

### 5.2 Request protocol

- Keys: `entry_requested` (the pending request or JSON null) and `entry_result` (`{request_id,
  request_ts, outcome, cycle_id?, reason?}`, outcome `taken` | `admitted` | `dropped` | `expired`).
- **At most once.** The core takes a request in one transaction under the state lock: read it,
  set `entry_requested` to null, write `entry_result = {request_id, request_ts, outcome: "taken"}`. Only then
  does it try admission. A crash after the take loses the request (the CLI reports "taken, no
  result"); it never runs twice.
- **Expiry.** A request expires at `expires_at = ts + ENTRY_REQUEST_MAX_AGE_S` (30 s, by the
  core's wall clock) or at `expires_mono = mono + ENTRY_REQUEST_MAX_AGE_S` (by the core's
  monotonic clock), whichever comes first. Neither can be extended: a wall-clock step back leaves
  the monotonic deadline in place (owner, Codex review of PR #61). This relies on the CLI and the
  core reading one host's monotonic clock, which holds while the journal is a local SQLite file
  under a local file lock; the move to Postgres (3.5) must revisit it. It is enforced three times,
  so no submission starts after it:
  1. at take: an expired request is taken and answered `expired`, never run; a `ts` more than
     2 s ahead of the core's wall clock, or a `mono` more than 2 s ahead of its monotonic clock
     (written on another host or before a reboot), is `expired` too. A request also carries the core instance it was
     written for: at startup, before the first poll, the core writes a fresh random id to
     `control_state.core_instance` under the state lock; the CLI copies the id it reads into
     the request (`core_instance`), and a request without it or with another id is `expired`
     ("not for this core"), however young. A request written while the core is down carries
     the previous process's id and so expires at the next start. A request never runs across
     a restart or crash, whatever the clock does. Tests: a restart within 30 s of the write,
     with the request `ts` equal to and earlier than the new core's start (a clock stepped
     back), and the delayed restart of acceptance item 4;
  2. in admission, after the gate await and again inside the admission build: `dropped:
     request stale`;
  3. in `check()`: `EntryIntent` gains optional `not_after` (wall) and `not_after_mono` (the
     engine's monotonic clock); `check()` rejects with `request stale` (no order row) when either
     has passed on entry, and the existing
     pre-submit re-check treats it like a failed age bound (late failure → `not_submitted`,
     D25 (2)). Scanner intents carry no `not_after` and are unchanged. `risk/` keeps 100 %
     branch coverage.

  The guarantee is that **no submission starts** after the earlier of the two deadlines. Tests use
  independent wall and monotonic clocks, including a wall-clock step back before the take and
  while admission waits. A submission that started
  just before it can reach Alpaca later, by at most the engine I/O budget (10 s; the trading
  transport's deadlines lie inside it, PLAN §3.2 item 4), since write connections are never
  reused and connection setup comes first. The CLI's minimum wait (30 + 10 s) covers that
  window. The transport is not changed (owner, review of PR #60).
- **One request at a time.** The core takes the next request only after the previous one has
  its final answer (`admitted`, `dropped` or `expired`). Every result write is a
  compare-and-set under the state lock: it writes only if `entry_result.request_id` is its own
  request's `request_id` (or, for the take, after the previous answer is final). A CLI call made while a
  taken request awaits its answer is accepted and waits its turn.
- **No stranded `taken`.** One reconciliation rule finalises a `taken` answer whose final
  write did not happen, in two places:
  - in a running process, after the admission attempt has settled (returned or raised: the
    cycle row, if any, is committed or not by then), and again on every poll while
    `entry_result` still reads `taken` for a settled request;
  - at startup, before the first poll.

  The rule: `admitted` + `cycle_id` if a cycle carries that `signal_features._request_id`,
  else `dropped` (`admission failed: <type>` or `core restarted`). The write is a
  compare-and-set under the state lock on both the request's `request_id` and the outcome still being
  `taken`. Admission is never replayed. A write that fails is retried at the next poll; until
  it succeeds the next request waits (fail closed, no entry). Tests: a failed `admitted` write
  after the cycle was created (reconciled to `admitted`, and the cycle's order goes out once);
  a DB outage spanning the result write and the first retries; an admission exception; a crash
  after the take with and without a committed cycle; each followed by a fresh request that
  runs.
- After admission the core writes `entry_result` with `admitted` + `cycle_id`, or `dropped`
  + the reason (`_blocked()` reason, gate reasons, cap name, `request stale`, or
  `broker.orders is off`).
- The core polls once per second (**builder call** where: a small runtime loop or the
  readiness loop). It reads `entry_requested` without the lock and takes the write lock only
  when a request is present, so an idle core opens no write transaction per second (SQLite
  single writer). The poll holds no lock an exit uses. It runs in its own loop task and awaits the
  operator admission inline (bounded by the gate's step timeout, expiry re-checked after it), so a
  slow admission delays only the next poll, never an exit or another loop.

### 5.3 The operator cycle

- **Admission:** the same path as `_admit`, with the request's expiry (§5.2) in place of the
  signal-staleness rule: `_blocked()`
  (closing, suspended, disabled, readiness not open), the gate (`ControlGate.status()`, so kill,
  pause and daily limits block it), and under the admission lock the G14 caps
  (`max_concurrent_cycles`, open cycle on the symbol, open entry order on the symbol). With
  `broker.orders: off` the core answers `dropped: broker.orders is off` (the runner's
  `broker cannot place orders` disable reason covers it too).
- **Cycle row:** `rule_id = "operator"`; `signal_features = {"_source": "operator",
  "_request_id": request_id, "_request_ts": ts, "stop_pct", "tp_pct", "size_fraction", "reason"}`. `cycle.admitted` logs
  `source="operator"`. `"operator"` is reserved: the profile loader refuses a signal rule with
  that id (**my call**).
- **States:** `NEW → ENRICHING` (the unchanged `_enrich`: stale symbol, missing ask or ATR
  expire it) `→ ANALYZING → DECIDING → RISK_CHECK → …` exactly as a scanner cycle. The stub's
  decision is replaced by the operator decision; there is no bar, so the two signal-staleness
  checks are replaced by the request's expiry: after the `RISK_CHECK` advance a past
  `expires_at` moves the cycle to `EXPIRED` (`request stale`), and the intent carries
  `not_after = expires_at` into `check()` (§5.2).
- **Operator decision:** `est_entry = ask × (1 + entry_slippage_bps / 10,000)` (as the stub),
  `stop = est_entry × (1 − P/100)`, `take_profit = est_entry × (1 + Q/100)`,
  `confidence = min(1, default_win_rate_prior + stub.CONFIDENCE_MARGIN)` (the stub's value; the
  operator cannot set it), `size_fraction = F`. A stop ≤ 0 is a skip (`REJECTED`).
- **`check()` unchanged.** Check 7 still bounds the stop to the profile's ATR range, check 11
  still runs. With p capped at 0.50 and no upper bound on the take-profit, a far target passes
  check 11 by the operator's choice: for these orders check 11 is exercised, not a gate
  (D29 (3)). The runbook and SPEC say so.
- **Exclusion from evidence:** check 11 already reads strategy evidence:
  `repo.strategy_trade_stats` counts every closed position of the strategy's cycles, and from
  `learning.min_trades_for_evidence` (20) trades on its win rate replaces the prior. This WP
  excludes cycles with `rule_id = "operator"` there (repo filter, with tests; SPEC §4.5 check 11
  wording), so operator outcomes never become p for scanner cycles. 1.7 and the learning loop
  exclude them too: this spec PR writes that into PLAN's 1.7 row, the implementation PR into
  SPEC §4.3.

## 6. Code fixes before the switch leaves `off`

### 6.1 Late-bar write failure (PLAN §4)

`MarketFeed._on_late_bar` wraps both DB writes like `_persist`: a failure logs
`feed.bar_write_failed` (with `late=True`) and returns without raising, so the stream handler
no longer logs `alpaca_stream.bar_handler_failed`. On a failed write for a **missing minute**, a traded
version is not added to `_late` (`last_trade` must not run ahead of the DB), but an empty
version still removes the minute from `_late` (a retracted trade must never keep feeding
checks 2, 8 and 10). The write is not retried (**my call**: a late bar has no window to finalise
again; the next REST refresh or restart backfill fills the minute). Tests: a failing session on
each of the two write paths; `on_bar` returns normally; a traded version not added and an empty
version still removing on failure.

### 6.2 A type (b) decision a newer read supersedes (PLAN §4)

Rule: **a sync pass's type (b) decision (any resolution or incident for a row it read as a
type (b) candidate) is dropped when another read of that row produced a full `OrderUpdate`
(status and fills read: the condition that emits `clear_clock` today) after the pass's own read
of the row started.** A read that decoded the status and then failed on its fills (malformed
or otherwise) proves nothing and supersedes nothing, whoever made it; so a pass's own
`get_order` decode before a malformed `order_fills` never cancels its own `unreadable_order`.
The row stays in resolution; the next pass decides it again from fresh evidence. Logged
`risk.decision_superseded` (row, decision).

- Order is by a per-engine counter (as `core/admission.py` uses an event counter), not by
  clock time, so an injected clock that does not advance cannot tie: the engine bumps the
  counter when a type (b) read starts and stamps the row with the counter when a read produces
  a full `OrderUpdate` (from `check()`'s sync and from the sync loop).
- A decision dropped at the ledger step has already been logged by `_remind` and removed from
  `failed` by `_resolve`. That is accepted: the log is a reminder, not a state change; the row
  carries no incident, so every later `check()` must read it and rejects while that read fails
  (fail closed), and the next pass decides it again.
- The check runs where the decision is made (`_decide`) and again where it becomes final,
  under the bus lock: for an incident inside its `build` (it publishes an event, as today); for
  a clock start, which publishes no event (`Ledger._resolve`; a test requires no event, and the
  bus rolls back a unit whose build returns no event), through a new eventless bus operation that runs a write and commits it
  under the bus lock (**builder call** its name and shape; it gets a read-back verify or the
  bus's `CommitUncertain` handling like other units). A full read registered at any time before
  that point drops the decision (the PLAN's "ledger apply before the check's `clear_clock`" case). The resolution carries
  its read-start counter; the build asks the engine. A read that completes after that build
  started does not supersede the decision: the incident or clock start commits and stands,
  fail closed, and the runbook's repair path applies (owner, review of PR #60). Rejected: a
  later full read clearing a committed type (b) incident, which would make incidents that are
  not self-clearing today clear themselves.
- Type (a) rows are unaffected (`check()` never reads a row without a broker id).
- Tests interleave a sync pass with a concurrent `check()` whose read decodes the row: (1)
  before `_decide`, (2) after `_decide` and before the ledger apply, (3) inside the apply,
  with the bus lock held before the incident's (and, separately, the clock start's) build and
  the read completing while it waits: the build drops the decision, (4) after the build
  started (the decision stands; the later read clears the clock as today). Plus: an
  unsuperseded clock start persists with no event, and a superseded one leaves `resolve_since`
  unset. Each for an `OrderNotFound` read
  with `_status_unknown` evidence, for a malformed `get_order`, and for a decoded `get_order`
  followed by a malformed `order_fills` (the pass's own decode must not supersede it, nor a
  concurrent `check()` whose fills read also fails). `risk/` stays at 100 % branch
  coverage.

## 7. Measurement

### 7.1 Request counters

- `AlpacaHttp` (trading) and the data client count every HTTP request attempt (sent or failed
  after the first byte, not `RequestNotSent`) per UTC minute, per path template. Once a minute is
  over (written by the next request, or at shutdown) they log `alpaca.request_rate` (`api="trading"|"data"`, `minute`, `requests`,
  `by_template`), and the last seen rate-limit headers (limit, remaining, reset; Alpaca's
  header names verified against current docs at implementation, never hard-coded from memory).
  No log for a minute with no attempt; a minute whose attempts were all not sent logs `requests=0`.
- The counter is a plain in-process tally: no lock, no I/O on the request path.

### 7.2 Shared rate budget (D24 (4))

Third-party sources and Alpaca forum posts (not Alpaca's own docs) say the trading and data
APIs have separate 200/min budgets. Settle it from paper evidence: in a run with both APIs
active, compare the trading API's `remaining` header with the trading requests counted in the
same window. If data calls lower it, the budget is shared. Record the result, with window and
sample, in `docs/alpaca-notes.md` and close the D24 (4) open item. A shared budget changes the
rate limit to check against (§7.3) and goes to the owner before `on`.

### 7.3 Request rate ≤ 160/min (PLAN §4)

The PLAN's worst case (a pending flatten, three unsettled orders, a failing exit, one open
`fills_missing` row) cannot be built on demand on paper: IOC orders settle within a poll or two.
**My call:** measure what can be built, each in its own window, because the parts never
overlap on demand (a pending flatten sets the pause and blocks entries; `_admission_step`
returns at once once admission is open, so the holdings check runs only before it opens):
(a) a pending flatten with positions open; (b) the startup holdings retries, with a journal
that does not yet match the broker so admission stays closed; (c) an admitted operator entry.
Check each window's per-template counts against the 1.6d-1 spec 6 model. The conservative
estimate is the sum of (a), (b)'s peak minute and (c)'s peak minute, as if all overlapped. If every measured component matches the model, the worst case is the
model's sum (about 162–170/min, i.e. **over** 160). So, before `on`, the order-sync loop
(`SYNC_S`, `core/runtime.py`) runs every 3 s instead of 2 s while the Position Manager reads
holdings every step, i.e. a flatten request is pending or a kill is active with
`kill.flatten` true (**my call**). The Position Manager publishes that fact as an in-memory
flag it sets in each step. `Loop.interval_s` (`core/supervise.py`) becomes a value or a
callable the supervisor reads after each step; the sync loop's callable returns 3 s while the
flag is set, else 2 s. The supervisor keeps its start-to-start cadence (it already sleeps only
the rest of the interval), so a sleep inside the step would change nothing. Reading the flag
cannot raise or block: the slowdown adds no failure mode to the sync step. Tests pin actual step
start times under a pending flatten, under kill-flatten, and back at 2 s once it clears: the three status polls drop from about 90 to 60/min, the model to about
132–140/min. Only the loop's cadence changes: `check()`'s and `exit()`'s inline syncs, the exit
placement and its retries are untouched; booking a flatten's exit fills can lag up to 1 s
more. A measured component above the 1.6d-1 model stops the WP before `on` and goes back to
the owner; no further slowdown is designed here.

### 7.4 Submit 401 / 429 (D29 (5))

Unchanged: a submit answered 401 or 429 stays `unknown` and goes to the resolver (D22 (2)).
The acceptance run records any that occur, with the resolver's outcome. Changing the mapping
needs paper evidence and a new decision; nothing in this WP does.

## 8. Staging and paper acceptance (D29 (1), owner runs the orders)

Before any entry: the core must have run across 00:00 UTC (`trading_day_tz`), so a snapshot in
the 120 s before midnight exists; otherwise check 3 rejects every entry that day with
`daily-loss baseline unavailable` (runbook). Start stage 1 the day before.

Stages, each a config edit and restart:

1. `orders: operator` on the paper account, with an empty or flat journal and broker.
2. Acceptance items below, then the rate (§7.3) and shared-budget (§7.2) measurements.
3. `orders: on` only after stage 2 is recorded and the owner says so.

The checklist lives in `docs/runbook.md` ("Paper acceptance (1.6d-2)"): for each item the
command, what to look for in the log and journal, and where to record the result. Results go
into `docs/alpaca-notes.md` as bounded observations (date, sample, symbol). **Required** items
must be seen once; **best-effort** items are recorded if they occur and otherwise move to PLAN
follow-ups with their gate (**my call** on the split; the owner can move items).

Required:
1. `run core` with `operator`: readiness opens admission; a scanner candidate is dropped with
   the `operator` reason.
2. Operator entry filled on each universe symbol (BTC, ETH, SOL): cycle `FILLED`, order row
   `filled`, fills booked with estimated coin fee, position open, ledger cash check clean.
   Procedure (owner, D29 (7)): one position at a time, closed before the next symbol's entry
   (`flatten` sets the manual pause, so lift it with the runbook's "Resuming after a pause" SQL
   before the next `accept entry`), since check 8 blocks entries while a held position has no fresh last trade; retry the
   command while check 2 rejects on quote or last-trade age (a rejected try places no order).
   ETH and SOL fail check 2 most of the time today (PLAN "Before Phase 2" sample), so expect
   several tries spread over time.
3. An operator entry rejected by `check()` (e.g. a take-profit too close for check 11): cycle
   `REJECTED`, no order row.
4. A request dropped by the gate (pause set) and one expired: stop the core, run `accept entry
   --wait-s 90`, start the core about 35–60 s after the request was written; the core answers
   `expired`.
5. `flatten`: reduce-only exit sent and filled, position closed, `flatten_result.flat`, dust
   handled per D23.
6. A Position Manager exit (time exit after `max_hold_min`, or a stop / take-profit if price
   gets there first): exit row filled, position closed with its `exit_reason`.
7. `kill` with a position open: entries blocked, exits still possible; `kill --clear`.
8. Restart with a position open: holdings check passes, admission reopens, exits resume.
9. Resolver bounds: from the logs, submit-to-ack and ack-to-first-read times per order against
   `order_visibility_allowance_s` (60 s) and `order_resolution_timeout_s` (80 s).
10. Request-rate and shared-budget measurements (§7.2, §7.3).

Best-effort (PLAN §4 "paper acceptance" items not forceable on demand):
- A partly filled, then cancelled IOC order and a multi-fill buy (D23 (5)); try an entry larger
  than the visible ask size. If Alpaca paper never fills partially, this stays open and the
  Phase 1 DoD's "partial fills" clause rests on SimBroker tests (the owner decides that at 1.8).
- The buy-side close-at-0 residue; an IOC buy sized exactly at the cash cap; the `qty_available`
  mapping under a resting sell; delayed visibility; an order final more than 80 s after
  `submitted_at`; a 401/429 on submit; a partly booked `fills_missing` buy followed by an exit.

## 9. Age-bound calibration moves (D29 (6))

D25 (2) said "calibrate before 1.6d". With operator entries the bounds no longer block
acceptance (the owner enters when BTC is liquid), and they matter once the bot trades on its
own signals. The calibration item moves from PLAN §4 "1.6d-2" to a new heading "Before Phase 2"
unchanged in substance. D25's status gets the marker "(2) calibration timing superseded by D29
(6)"; SPEC §4.5 check 2 and the runbook's age row say "before Phase 2".

## 10. Docs in the implementation PR

- SPEC: implementation boundary (writes on for paper behind `broker.orders`), the broker
  section (`orders_enabled` now set by `run core`), kill-switch section (cancels and kill-flatten
  work with `operator` / `on`), §4.3 operator cycles and their exclusion from evidence, §4.11
  config key.
- `docs/runbook.md`: "Current limits" rewritten; `broker.orders` stages; `accept entry` with its
  outcomes and the check 11 note; going back to `off` with open positions; the acceptance
  checklist; the `cycle.dropped` operator reason in the admission table.
- `docs/alpaca-notes.md`: acceptance observations, the shared-budget result, header names.
- PLAN: 1.6d-2 row `done, PR #N`; closed §4 items deleted with outcomes in SPEC / alpaca-notes;
  best-effort items not observed moved to follow-ups with their gate; CLAUDE.md's `run core`
  line updated.
- D29 accepted by the implementation PR.

## 11. Left to the builder

- Where the request poll lives (§5.2), whether the entry and flatten state share one lock helper.
- How the superseded-decision check reaches the ledger's apply step (§6.2).
- How the runner takes an operator decision (a second entry point next to `on_candidate`, or a
  generalised candidate type), as long as the admission rules in §5.3 hold for both and each
  path has its own tests.
- CLI output wording.
