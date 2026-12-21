# Operator runbook

Procedures for running the core by hand. It covers what `run core`, `autotrader flatten` and the
Position Manager (WP 1.5c) do today, their limits, and how to recover when something is stuck.
Requirements live in `SPEC.md`, delivery status in `PLAN.md`.

The examples assume the default `config.yaml` (journal `data/autotrader.db`, SQLite). Run SQL with
`sqlite3 data/autotrader.db`. Never delete journal rows; change only the columns a procedure names.

## Current limits (WP 1.6d-2)

- `run core` connects `AlpacaBroker` with order writes behind `broker.orders` in `config.yaml`
  (paper only; see "Order writes (`broker.orders`)"). Under `"off"`, the default, its order writes
  (submit, cancel) raise `OrderMethodsUnavailable` and `can_place_orders()` is false: the Position
  Manager still evaluates and latches triggers (`positions.exit_triggered`) and logs
  `positions.broker_cannot_trade` once, but sends no exits and no cancels, and a flatten stays
  pending with `reason: "broker cannot place orders"`. Under `"operator"` and `"on"` exits,
  flatten, cancels and kill-flatten are sent. Single-order reads and the client-id lookup work
  since WP 1.6a, and since WP 1.6b `order_fills` reads an order's executions from Alpaca's `FILL`
  activities, so a linked order with fills books and settles like a SimBroker order.
- The paper acceptance of WP 1.6d-2 is open (see "Paper acceptance (1.6d-2)"): until it is
  recorded, run `"operator"`, not `"on"`. The trading-API request rate under a flatten, whether
  the trading and data APIs share one rate budget, and what a submit answered 401 or 429 means
  are measured there (PLAN §4). A submit answered 401 or 429 stays `unknown` and goes to the
  resolver.
- An Alpaca fill carries no fee, so its fee is our estimate from the account's fee tier (read at
  `connect()`), always the taker rate, rounded **up** per fill: a buy's coin fee to 1e-9 BTC, a
  sell's USD fee to a cent (`fills.fee_estimated` true). The estimate is never below Alpaca's
  charge, so the broker may hold slightly more coins than the journal (at most 1e-9 per booked
  buy fill); a sell of that residue is booked as coin-fee rounding (`ledger.fee_rounding`, see
  "Log lines to act on"). Reconciling estimates with the posted `CFEE` activities is WP 3.1. A
  fee-tier change during a run (30-day volume, a fee change) is outside that bound: a lower real
  rate shows as an `oversell` anomaly, a higher one as `holdings short` (both fail closed).
  Restart the core so later fills use the new tier (`crypto_tier` is read only at `connect()`),
  then handle the symptom as its section says.
- Fills that Alpaca does not show for a final order become the self-clearing incident
  `fills_missing` after 80 s (see "Missing fills (`fills_missing`)"). A sell row whose fills
  never appear is settled from the order status with `autotrader repair fills-missing`; a buy
  row has no repair (see "A buy order whose fills are missing").
- A linked row whose order read the broker answers unusably (a malformed `get_order` or
  `order_fills` answer, a 404 without a JSON object body) is bounded: 80 s after its first such
  read it becomes the self-clearing incident `unreadable_order` (see "Unreadable order
  (`unreadable_order`)"). Any other read failure that persists (an HTTP error status, a
  timeout, an off-pattern broker id) has no bound and fails entries on every symbol while it
  lasts (see "A linked order whose read keeps failing"). A hanging `order_fills` or `get_order`
  of an ordinary linked row can still use up an entry's I/O budget (10 s; fail-closed, that
  entry rejects; PLAN §4 "Later WPs").
- With `SimBroker` the Cycle Runner places entries once admission opens. With `AlpacaBroker`
  admission is disabled under `broker.orders: "off"` (`cycle.admission_disabled`, reason `broker
  cannot place orders`); under `"operator"` only operator entries (`autotrader accept entry`, see
  "Operator entries (`accept entry`)") are admitted, under `"on"` scanner candidates too. The
  rejection reasons in "Entries rejected"
  below are enforced by `RiskEngine.check()` for every admitted entry, operator entries included. How admission opens
  is in "Startup and admission".
- An order the engine cannot account for (no broker id, or one the broker no longer knows) is
  looked up by its client id for 80 s, then becomes an incident. The resolver never marks
  `not_submitted` by itself and never retries the order: the operator repairs it with
  `autotrader repair` (see "Resolving an order incident"). On `AlpacaBroker` the lookup and `repair
  link` work since WP 1.6a; order rows exist there once `broker.orders` has left `"off"`.
- Recovering from an `oversell` anomaly is `autotrader repair oversell` (see "Manual coins in a
  traded symbol").
- The order-sync loop runs every 2 s, and every 3 s while a flatten request is pending or a kill
  with `kill.flatten` is active (each Position Manager step then reads the holdings; the slower
  sync keeps the trading-API rate under Alpaca's limit). Booking a flatten's exit fills can lag up
  to 1 s more. An external sale that failed is retried only after the order-sync loop has settled
  the failed row, so external retries run every max(backoff, about 3 s).
- An entry on a symbol with an unsettled sell row (an external sale included) is rejected by
  `check()` (`unsettled sell on <SYM>`, see "Entries rejected"), so a partly filled external
  sale can no longer merge into a new trade's P&L.
- The flatten-state and entry-request guards (`flatten_requested` / `flatten_result`,
  `entry_requested` / `entry_result`) rely on SQLite's write lock. Postgres needs `SELECT ... FOR
  UPDATE` (WP 3.5 ownership work). An entry request's 30 s expiry also counts on the CLI and the
  core reading one host's monotonic clock (true with the local SQLite journal; 3.5 revisits it).

## Order writes (`broker.orders`)

```yaml
broker:
  orders: "off"   # "off" | "operator" | "on", always quoted
```

| Value | Writes | Entries |
|---|---|---|
| `"off"` (default; also when the `broker` section is missing) | none: exits and cancels latch without sending | none: admission disabled (`broker cannot place orders`) |
| `"operator"` | exits, flatten, cancels, kill-flatten | operator entries only (`accept entry`); scanner candidates are dropped (`scanner admission off (broker.orders: operator)`) |
| `"on"` | the same | operator entries and scanner candidates |

- Paper only: `check-config` and `run core` refuse `"operator"` / `"on"` unless `mode: paper`,
  whatever `ALLOW_LIVE` says (`broker.orders '...' is paper only`). Write the value quoted: an
  unquoted `off` or `on` is a YAML boolean, which is refused with a message naming the quoted forms.
- The value is read once at startup: change it in `config.yaml` and restart. `check-config` prints
  `orders: <value>`; `run core` logs `core.orders` (`orders`) right after connecting the broker.
  The `repair` commands never write orders, whatever the value.
- Stages (WP 1.6d-2): `"operator"` for the paper acceptance; `"on"` only after the acceptance is
  recorded and the owner says so.
- **Going back to `"off"` with open positions** is allowed. After the restart the Position Manager
  still manages them, but every exit latches without sending (`positions.broker_cannot_trade`,
  once) and a flatten stays pending with `reason: "broker cannot place orders"`, so stops and time
  exits are not enforced. Flatten before switching off, or close the positions in the Alpaca
  dashboard and account for them (see "Accounting for an external sale").

## Operator entries (`accept entry`)

```
uv run autotrader accept entry SYMBOL --stop-pct P --tp-pct Q [--size-fraction F] [--reason TEXT]
```

Asks the running core for one entry on a universe symbol (e.g. `BTC/USD`), with the stop `P` %
below and the take-profit `Q` % above the estimated entry (`ask × (1 + entry_slippage_bps /
10,000)`), and `F` (default 1) the fraction of the size the Risk Engine computes. The confidence is
the stub's (prior + 0.10); the operator cannot set it. Needs `broker.orders` `"operator"` or `"on"`
and `mode: paper`. The CLI never places an order: it writes `control_state.entry_requested` and
waits up to 60 s (`--wait-s`, hidden, a finite number of at least 40 s) for the core's answer, then for the cycle to
leave `NEW` ... `RISK_CHECK`.

The core polls every second, takes the request at most once, and runs it through the same
admission as a scanner candidate (closed-admission reasons, the gate: kill, pause, daily limits;
the caps: `max_concurrent_cycles`, an open cycle or open entry order on the symbol) and the
unchanged `check()`. A request expires 30 s after the CLI wrote it (on the core's wall clock or its
monotonic clock, whichever passes first; it is never extended); no submission starts after that.
A request written while no core runs, or for an earlier core process, expires at the next start
(`not for this core`): it never runs across a restart.

| Situation | Output | Exit |
|---|---|---|
| Bad input (symbol not in the universe, `P` not in (0, 100), `Q` <= 0, `F` not in (0, 1], `--wait-s` not a finite number >= 40) | the reason on stderr | 2 |
| `broker.orders` is `"off"`, or `mode` is not `paper` | `refused: ...` on stderr | 2 |
| Invalid config | `invalid config: ...` on stderr | 1 |
| No core has ever started against this journal | `no core has run against this journal` | 1 |
| A request is already pending | `an entry request is pending (ts ...)` | 1 |
| Dropped by the core | `dropped: <reason>` | 1 |
| Expired at the take | `expired: <reason>` (`request stale`, `request ahead of the core's clock`, `not for this core`) | 1 |
| No answer in time, request still pending | `no answer after 60 s: request cleared` (the CLI removed it) | 1 |
| No answer in time, the core had taken it | `no answer after 60 s: request taken, no result` | 1 |
| Admitted, order row live: cycle `SUBMITTED` or `FILLED` and an order row whose status is not `rejected` / `not_submitted` (so `unknown` and `canceled` count too) | `cycle <id>: SUBMITTED` or `FILLED`, then `order row <id>: <status>` | 0 |
| Admitted, any other end (`REJECTED`, `EXPIRED`, `ERROR`, or an order row `rejected` / `not_submitted`) | `cycle <id>: <state> (<reason>)`, then `no order row` or `order row <id>: <status>` | 1 |
| Admitted, still in `RISK_CHECK` at the deadline | the cycle and order lines, then `still in progress after 60 s: an order may be live` | 1 |
| Journal or other error | `accept entry failed (...)` on stderr. A request already written stays pending after this error or a Ctrl-C and can still run until 30 s after the write (it expires otherwise) | 1 |

Exit 0 means an order was submitted, not that it filled. Read the printed order-row status: for the acceptance checks `filled` is what counts, and `unknown` goes to the resolver.

`dropped` reasons: `broker.orders is off` (the core runs with `"off"`), the closed-admission
reasons (`startup reconciliation pending`, `admission disabled: ...`, `admission suspended: commit
uncertain`, `shutting down`), `gate unavailable: <type>`, `entries blocked: <reasons>` (kill,
pause, daily-loss pause), the cap reasons, `request stale` (expired during admission),
`malformed request`, `admission failed: <type>` (an unexpected error; the log has
`operator.admission_failed`), `not admitted` (the admission wrote no cycle and recorded no other
reason) and `core restarted` (the core stopped after taking it, before it
answered). A cycle that `check()` rejects ends `REJECTED` with the reason of "Entries rejected"
(for example `expectancy ...`) and no order row; one whose request expired after admission ends
`EXPIRED` (`request stale`). After `still in progress ...` or `request taken, no result`, check
the cycles and their order rows (below) before you run `accept entry` again.

**Check 11.** The win probability is capped at prior + 0.10 (0.50) and the target is the
operator's choice, so a far enough take-profit passes the expectancy check: for operator entries
check 11 is exercised, not a gate. A take-profit too close for it is rejected as for any entry.
Operator cycles (`rule_id` `operator`) never count towards the strategy's win rate.

Read the request state and the cycle:

```sql
SELECT key, value FROM control_state WHERE key IN ('entry_requested', 'entry_result', 'core_instance');
SELECT id, state, reject_reason FROM cycles WHERE rule_id = 'operator' ORDER BY id DESC LIMIT 5;
SELECT id, status, side, broker_order_id FROM orders WHERE cycle_id = <cycle id>;
```

`entry_result.outcome` is `taken` until the core answers `admitted` (with `cycle_id`), `dropped`
or `expired` (with `reason`). A `taken` left by a crash or a failed write is finalised from the
journal at the next poll or start (a cycle for the request means `admitted`); admission is never
replayed. The next request waits until the previous one is final.

Log lines (all `info` unless noted):
- `operator.request_taken` (`request_id`), `operator.request_answered` (`request_id`, `outcome`,
  `reason`, `cycle_id`); `cycle.admitted` / `cycle.dropped` carry `source="operator"` and
  `request_id`.
- `operator.request_malformed` (error, `value`): the pending request could not be parsed; it is
  taken and answered `dropped: malformed request`. A bug or a hand edit: check the row.
- `operator.admission_failed` (error, traceback, `request_id`): admission raised; the request is
  answered `dropped: admission failed: <type>`, or `admitted` if the cycle row committed anyway.
- `operator.answer_write_failed` (error, traceback): the final answer could not be written; it is
  retried every poll and no new request is taken until it succeeds. Check the journal database.
- `operator.step_failed` (error, traceback): a poll failed (usually the journal); the next poll
  retries.
- `operator.disabled` (error, at startup): the core could not write its instance id or settle an
  earlier `taken`. Operator entries are off for this run; everything else runs. A request written
  meanwhile is never taken (the CLI clears it at its timeout) and expires at the next start.
  Fix the journal and restart the core.

## Paper acceptance (1.6d-2)

The owner runs the orders (D29 (1)): each mechanism must be seen working once on a real paper
order. Record every result in `docs/alpaca-notes.md` ("Paper acceptance (WP 1.6d-2)") as a
bounded observation: date, sample, symbol, the log lines or rows that show it.

Before any entry, the core must have run across 00:00 UTC (`trading_day_tz`), so a snapshot in
the 120 s before midnight exists; otherwise every entry that day rejects with `daily-loss
baseline unavailable`. Start stage 1 the day before.

Stages, each a `config.yaml` edit and a restart (see "Order writes (`broker.orders`)"):
1. `orders: "operator"` on the paper account, with an empty or flat journal and broker.
2. The items below, then the request-rate and shared-budget measurements (items 10-11).
3. `orders: "on"` only after stage 2 is recorded and the owner says so.

**Required** (each seen once):

| # | Do | Look for |
|---|---|---|
| 1 | `uv run autotrader run core` with `"operator"` | `core.orders` (`operator`), `cycle.admission_open`; a scanner candidate then logs `cycle.dropped` with `scanner admission off (broker.orders: operator)` |
| 2 | `accept entry BTC/USD --stop-pct P --tp-pct Q`, then the same for ETH/USD and SOL/USD, one position at a time | cycle `FILLED`, order row `filled`, fills booked with `fee_estimated`, a position open, the next 60 s cash check clean (no `CashDiscrepancy`). Close each position (`flatten`) and lift the manual pause ("Resuming after a pause") before the next symbol's entry: check 8 blocks entries while a held position has no fresh last trade. Retry while check 2 rejects on quote or last-trade age (a rejected try places no order); ETH and SOL fail it most of the time, so spread the tries over time |
| 3 | `accept entry` with a take-profit too close for check 11 (e.g. `--tp-pct 0.1`) | `cycle <id>: REJECTED (...)`, `no order row`, exit 1 |
| 4 | (a) set the pause, `accept entry`: `dropped: entries blocked: ...`; (b) stop the core, run `accept entry ... --wait-s 90`, start the core about 35-60 s after the request was written | (a) `dropped`, no cycle; (b) `expired: ...` (`not for this core` or `request stale`), no cycle |
| 5 | `uv run autotrader flatten` with a position open | reduce-only exit sent and filled, position closed, `flatten_result.flat` true, dust handled per D23 |
| 6 | an entry left to the Position Manager (time exit after `max_hold_min`, or a stop / take-profit if the price gets there first) | `positions.exit_triggered`, exit row `filled`, position closed with its `exit_reason` |
| 7 | `uv run autotrader kill` with a position open, then `kill --clear` | entries blocked (`dropped: entries blocked: ...`), exits still possible; `kill --clear` |
| 8 | restart the core with a position open | holdings check passes, `cycle.admission_open`, the position's exits resume |
| 9 | from the logs of items 2-8 | per order: submit-to-ack and ack-to-first-read times (`alpaca.http`) against `order_visibility_allowance_s` (60 s) and `order_resolution_timeout_s` (80 s) |
| 10 | request rate, each window on its own: (a) a pending flatten with positions open; (b) the startup holdings retries, with a journal that does not yet match the broker so admission stays closed; (c) an admitted operator entry | `alpaca.request_rate` (`api="trading"`) per minute and per template, against the 1.6d-1 spec 6 model; the sum of (a), (b)'s and (c)'s peak minutes at most 160. A component above the model stops before `"on"` |
| 11 | shared budget: a window with both APIs active | the trading lines' `remaining` against the trading `requests` counted in the same window (if data calls lower it, the budget is shared); whether trading responses carry all three `X-RateLimit-*` headers |

Also record any submit answered 401 or 429 (`alpaca.http` status) and the resolver's outcome for
its row.

**Best-effort** (record if seen; otherwise they move to PLAN follow-ups with their gate): a
partly filled, then cancelled IOC order and a multi-fill buy (try an entry larger than the visible
ask size); the buy-side close-at-0 residue; an IOC buy sized exactly at the cash cap; the
`qty_available` mapping under a resting sell; delayed visibility; an order final more than 80 s
after `submitted_at`; a partly booked `fills_missing` buy followed by an exit.

## Startup and admission

`run core` builds the Cycle Runner with admission closed, runs `recover()` (it settles cycles the
previous process left open) before the feed stream starts, and subscribes the runner to
`CandidateSignal`. It then writes a fresh core instance id and settles an operator request left
`taken` by the previous process, and starts the `operator.entries` loop (every second; see
"Operator entries (`accept entry`)"). Exits, kill polling and the order sync never depend on
admission or on that loop. A supervised
loop, `admission.ready` (every second), opens admission, once and for good, when all of these hold:

1. Nothing disabled it (see "Admission disabled" below).
2. The ledger cash check completed and no cash fault is set (the same condition as
   `cash reconciliation failed` in "Entries rejected"). The first clear observation starts the
   proof; a fault seen again before admission opens restarts it.
3. A Position Manager step that started after that observation evaluated every open position
   (`evaluated` or `latched`; none open also counts), the latest finished step did not raise, and
   no step has been running longer than 30 s.
4. The holdings check passed: for every symbol with an open journal position or a dust balance,
   journal qty + dust is at most the broker's total qty. A larger broker holding is fine (with
   Alpaca the broker normally holds up to 1e-9 per booked buy fill more, the coin-fee rounding).
   It runs only until admission opens, reading the broker at most every 10 s after a short or
   failed check; the cash check keeps running every 60 s regardless.

Open admission logs `cycle.admission_open` (info). If it is still closed 3 x the snapshot interval
after the start (3 min by default), `cycle.admission_waiting` (warning) logs `unmet` (the open
conditions), `positions` (the open positions that are not `evaluated` or `latched`, with their
outcome) and `short` (symbols failing the holdings check), then repeats every 10 min while
admission stays closed. It is never logged while admission is disabled (`ready()` returns
before any logging); the `cycle.admission_disabled` startup line is the signal then. Until it
opens, a candidate is dropped with `cycle.dropped`
(`admission disabled: ...` or `startup reconciliation pending`). Once it is open, under
`broker.orders: "operator"` every scanner candidate is dropped with `scanner admission off
(broker.orders: operator)` (info, `source="scanner"`): expected, only operator entries are
admitted then. Operator requests are answered the same way (see "Operator entries (`accept
entry`)"). Dropped candidates still count
toward the scanner's per-symbol hourly limit (`max_candidates_per_symbol_per_hour`), so a symbol
that signalled often while admission was closed can stay silent for up to an hour after it opens.

`cycle.admission_suspended` (error): a cycle write's commit was uncertain (the admission insert
or a state transition; `bus.commit_uncertain` names the event). Candidates drop with
`admission suspended: commit uncertain` until a restart, and the write can still land in the
journal. Restart the core: `recover()` ends cycles before `RISK_CHECK` (or in `RISK_CHECK`
without an order row) `ERROR`, and leaves cycles with an order row to the ledger.

### Admission disabled

These disable admission until the next restart; the exits keep running. Each logs
`cycle.admission_disabled` with the reason:

| Reason | Level | What to do |
|---|---|---|
| `broker cannot place orders` | warning | Expected with `AlpacaBroker` under `broker.orders: "off"`. Nothing to fix; see "Order writes (`broker.orders`)" to enable paper writes. |
| `backfill failed` | error | The history backfill raised (`feed.backfill_failed`) and the scanner is not subscribed. Since WP 1.6c-1 the backfill makes no retries: a single 429 or 504, or its 60 s deadline (`alpaca data history exceeded 60 s`), fails it. Restart once the data API answers. |
| `recover failed` | error | `recover()` raised (traceback in the log). Fix the cause (usually the journal or a hung database), then restart. Candidates are logged as dropped meanwhile. |

A broker whose mode differs from `mode` in `config.yaml` stops the startup with
`broker mode '...' does not match config mode '...'`: with a mismatch `exit()` would reject every
exit. Check `mode` against `ALPACA_PAPER` in `.env`; nothing runs until they agree.

### Admission waiting: what to do per cause

- **Cash fault, `cash check not completed: <fault>`** (`risk.cash_fault_set`,
  `ledger.cash_check_failed`): see `cash reconciliation failed` in "Entries rejected". A sticky
  fault (a `CommitUncertain` error) holds until the core is restarted: fix the cause and restart.
- **`unsettled order rows`:** an order row with `settled_at` NULL keeps admission closed. After a
  restart it keeps the cash check skipped, so the line names it next to the cash fault. After the
  cash check (an exit the Position Manager placed, or one that never settles) the holdings check
  is skipped while the row is unsettled at its first guard read, without reading the broker, or
  discarded after the broker read when a row is unsettled at its second guard read or the
  generation moved. The line then names `unsettled order rows` instead of a holdings cause. A
  discard on a moved generation with nothing left unsettled (an order settled during the check)
  carries the same label for one tick. A row that settles clears it on the next tick. A resolver incident stays until `autotrader repair` settles it (see "Resolving an
  order incident"; stop the core, repair, restart), except a self-clearing one: `fills_missing`
  settles and clears itself once Alpaca shows the fills (see "Missing fills (`fills_missing`)"),
  `unreadable_order` once the order reads cleanly and settles (see "Unreadable order
  (`unreadable_order`)").
- **`positions not evaluated`** (`positions` lists each position with `no_bid` or `failed`):
  - `no_bid`: no trusted bid for a held symbol. If the feed is down or stale, wait for it to
    return. A symbol outside the profile's universe is never quoted; `admission.unquoted_holdings`
    (warning, at startup) names such symbols. The clean fix is to add the symbol to the universe
    and restart. Without a bid only the time exit (`max_hold_min`) and, when enabled, the stale
    exit can fire; they latch without a price, and a latched position counts as evaluated, so
    the blocker clears on its own once that exit latches (it still has to be sent and settled,
    which `unsettled order rows` below covers). Closing the position by hand is not enough: the
    ledger books only sells the journal placed, so the position stays open and the next holdings
    check reports `holdings short`; that needs the manual journal correction described there.
  - `failed`: the position's step raised (`positions.step_failed`, with the traceback) or its
    trigger could not be latched. A position whose exit keeps raising stays `failed` and keeps
    admission closed until it is exited or the cause is fixed. An exit that is only REJECTED
    (`exit()` returns `rejected` or `not_submitted`) does not raise: the position stays
    `latched`, the Position Manager backs off and logs `positions.exit_failing`, and admission
    is not blocked by it.
- **`no position manager step since the cash check`** (`unmet`): transient, clears on the next
  `positions.manage` step. If it persists, look for `positions.manage` stalls or
  `positions.step_failed`.
- **`position manager step failed`** (`unmet`): the latest `positions.manage` step raised (or was
  cancelled at shutdown); admission stays closed until a later step completes. Look for
  `positions.step_failed` and the loop's error log.
- **`position manager step hung`** (`unmet`): a step has been running longer than 30 s
  (`MANAGE_STALL_S`); admission is closed while it runs and reopens when a step completes.
  Look for `positions.manage` stall logs (a broker or journal call that does not return).
- **`holdings short`** (`admission.holdings_short`, error: `symbol`, `journal_qty`, `dust`,
  `broker_qty`): the journal claims more than the broker holds. Investigate (a manual sale, a
  missed fill, a withdrawal) and correct the journal by hand; this includes a dust-only symbol
  whose coins were sold by hand (no open position, `broker_qty` 0). Nothing flattens or sells
  automatically. A symbol is logged once per distinct set of figures and again if it stops being
  short and comes back; after a cash-fault reset the same shortfall is not logged again, but the
  waiting log still names it under `short`. While short, the check reads the broker again at
  most every 10 s.
- **`holdings check not completed`:** a read of the holdings check failed: the broker, journal or
  cash-guard read raised (`admission.holdings_read_failed`, warning, once per failure streak) and
  is retried after 10 s. Check the broker connection (and the journal database) if the line
  persists. An order in flight is not reported here but as `unsettled order rows`. Without a
  read-failed line it can also appear for one tick after a passed check was dropped because an
  order changed the journal; it re-runs on the next tick.

Known costs (accepted, SPEC §4.7):

- An exit left unsettled after the cash check (an incident, or a sell that never settles) keeps
  admission closed until it settles or is repaired.
- A latched position whose exit attempts keep raising reports `failed` and keeps admission
  closed. One whose exits are rejected (`rejected` or `not_submitted`, logged
  `positions.exit_failing`) reports `latched` and does not block admission.
- `cycle.admission_waiting` repeats every 10 min and names the current causes, including
  unsettled order rows before and after the cash check; the per-cause lines
  (`admission.holdings_short`, `admission.holdings_read_failed`, `positions.*`,
  `risk.cash_fault_set`) have the details.
- The holdings check reads the broker's positions until it passes: the first check after the
  clear cash observation (and the first after a cash-fault reset) at once, then, after a short
  or failed read, at most every 10 s. A check skipped while an order row is unsettled at its
  first guard read starts no wait. A cash fault set and cleared between two ticks is not seen.

## Entries rejected

`RiskEngine.check()` rejects an entry with one of these reasons. Each reason in the table
below is a gather-time rejection: a persisted risk decision, no pause is set and no order row is
written (the pre-submit case after the table is different). Exits are never affected. With
`AlpacaBroker` `check()` runs only for entries `broker.orders` admits (operator entries under
`"operator"`, scanner candidates too under `"on"`).

| Reason | Meaning | Clears when |
|---|---|---|
| `request stale` | An operator entry's request expired (30 s after `accept entry` wrote it) before `check()` started. | Nothing to clear: run `accept entry` again. |
| `daily-loss baseline unavailable` | No equity snapshot in [trading-day start - 120 s, trading-day start] (2 x the 60 s snapshot interval). | The next trading day that has such a snapshot. Nothing to fix. |
| `equity snapshot overdue` | The snapshot loop has not committed a snapshot yet in this process, or the last one is older than 120 s. | A snapshot loop commit (within 60 s once the loop is healthy). |
| `cash reconciliation failed` | The ledger cash check has not completed since startup, or its guard, snapshot or check stage raised. | A completed cash check with result baseline, ok or discrepancy (not `skipped`). After a `CommitUncertain` error it holds until the core is restarted. A completed check can also be `skipped`: the ledger skips the comparison when any order row has `settled_at` NULL (at either guard read) or the order/fill generation (`max(orders.id)`, fill watermark) moved between the reads. A skipped check neither sets nor clears the fault and logs no `ledger.cash_check_failed`, so after a restart one stuck unsettled row keeps entries rejected, and keeps admission closed (see "Startup and admission"). Find it with `SELECT id, symbol, side, status FROM orders WHERE settled_at IS NULL;` and settle it (see below). |
| `unsettled sell on <SYM>` | An order row with side `sell` and `settled_at` NULL exists on that symbol. | The ledger settles the row. A `pending`/`unknown` sell without a broker id is linked by the resolver, or becomes an incident that stays until `autotrader repair` (see "Resolving an order incident") settles it. |
| `quote <age> s old > <bound> s`, `last trade <age> s old > <bound> s` | The entry symbol's quote (`Quote.ts`, Alpaca's last book change) or last trade (end of the newest 1m bar with volume > 0, a late stream bar included for a minute the finalised history does not hold) is older than `risk.max_quote_age_s` (60) / `risk.max_last_trade_age_s` (120), measured right after the snapshot was built (D25). Expected on quiet symbols: quotes arrive only on book changes and crypto bars are sparse. | A newer quote or traded bar for the symbol. Nothing to fix per entry; if it rejects most entries, compare the `quote_age_s` / `last_trade_age_s` fields of `scanner.candidate` with the bounds (the bounds are set from that log before Phase 2; changing them is a profile edit and restart). |
| `quote timestamp missing`, `last trade timestamp missing` | The snapshot has the price but no timestamp for it. An unknown age never passes. | A quote or traded bar with its timestamp. If it persists, the feed is not storing timestamps: a bug, report it. |
| `quote timestamp <s> s ahead of clock`, `last trade timestamp <s> s ahead of clock` | The timestamp lies more than 2 s (`CLOCK_SKEW_TOLERANCE_S`) after the engine's clock. | Check the host clock (NTP) first. If the clock is right, the feed holds a quote stamped up to 60 s ahead, or a bar starting up to 60 s ahead (its end, the last-trade time, up to 2 min ahead): the feed refuses anything further ahead (`feed.future_ts_dropped`, see "Log lines to act on") and refuses a quote older than the stored one, so such a quote holds the symbol's quote, and this rejection, for at most about 60 s, until the clock catches up with it. If it recurs, report it with the `feed.future_ts_dropped` lines. |
| `buying power unavailable` | The broker's account read had no usable buying power (Alpaca `non_marginable_buying_power` missing, malformed or negative; log `broker.buying_power_unavailable` with the request id). Only entries reject; startup, snapshots, the cash check and exits are unaffected. | The next account read with a valid value. If it persists, check the account at Alpaca and the response shape (`docs/alpaca-notes.md`). |
| `notional <N> above broker maximum <M>` | `qty × entry limit` exceeds the broker's per-order maximum (Alpaca $200,000). The entry rejects; it is never shrunk to fit. | Nothing per entry; at PoC size it should not occur. If it does, check the sizing caps in the profile. |
| `held position <SYM> has no current price (<age fault>)` | A non-dust holding's last trade fails the last-trade age rule at the decision (the cause in brackets). Without brackets: the feed has no last trade for it or the symbol is stale. Its value is unknown, so exposure cannot be checked; cost basis is not used. Unpriced dust is ignored. | A fresh traded bar on the held symbol. A quiet held symbol keeps blocking further entries meanwhile; exits are unaffected. A holding of a symbol outside the profile universe (e.g. bought by hand) is never priced and blocks every entry until it is sold (flatten sells it as an external sale). |

Pre-submit re-check: a fault, an overdue snapshot, `trading day changed`, an operator request's
expiry (`request stale`) or a price-age fault that appears after the gather but before the broker call marks the order row `not_submitted` (log
`risk.entry_not_submitted` with `reasons`); nothing is sent. The age faults are the quote and
last-trade reasons of the table, for the snapshot the order was sized from, aged by the time
since that snapshot was built (WP 1.6c-2, D25); a fresher quote in the feed at submit time does
not clear them. Held positions are not re-checked here. This differs from the table: an order
row exists and is marked. `trading day changed` means the trading day rolled over between the
gather and the submit. It is per attempt, with nothing to clear: the next `check()` runs on the
new day, which itself needs a trusted baseline (`daily-loss baseline unavailable` otherwise).

`daily-loss baseline unavailable` is expected for the whole trading day after downtime across the
trading-day start (00:00 in `trading_day_tz`, UTC by default; the core was down, so no snapshot fell in the window). It is not a
fault; entries resume the next day.

### Cash discrepancy

The snapshot step of `run core` runs the ledger cash check against the Alpaca paper account every
60 s. A discrepancy commits the manual pause and a `CashDiscrepancy` event, and re-baselines in
the same unit, so the next check compares from the new level.

The check tolerates `max(0.02, 0.02 x n_fills)` USD (WP 1.6b, was 1 cent per fill), `n_fills`
being the fills booked since the baseline: one cent per fill for Alpaca rounding each leg's
amount to cents, one for our sell fee estimate, rounded up per fill while Alpaca may charge one
rounded fee per order. A larger difference is a discrepancy. One case is expected: after `repair
fills-missing` the synthetic sell fill's estimated fee can differ from what Alpaca charged on
the real fills by a few cents, so one `CashDiscrepancy` right after the row settles is possible
(see "A sell order whose fills are missing").

1. Read the event: `SELECT ts, payload FROM events WHERE type = 'CashDiscrepancy' ORDER BY id;`
   (`expected`, `actual`, `diff`, `n_fills`, `baseline_ts`).
2. Explain the change (a manual transfer or trade, a fee posted outside the fills, a missed fill)
   and record it. Do not resume while it is unexplained.
3. Resume with the manual-pause SQL in "Resuming after a pause".

### Log lines to act on

- Described in their own sections: `core.orders` (startup, the `broker.orders`
  value) in "Order writes (`broker.orders`)"; `operator.*` in "Operator entries (`accept
  entry`)"; `alpaca.request_rate` in "Alpaca request log"; `risk.decision_superseded` (info, no
  action) in "What the resolver does".
- `ledger.anomaly_unrecorded` (error): the pause/event commit of a ledger anomaly raised; the
  error is re-raised and the anomaly may not be recorded. Check `control_state.paused` and the
  `LedgerAnomaly` events; set the pause by hand if it is missing, then investigate the anomaly.
- `positions.cancel_failed_repeatedly`: an entry cancel failed 3 times; retries back off 1, 2,
  4 ... up to 30 s. Check the order at the broker; the retries continue on their own. The line
  repeats at the 13th failure and every 10th after (23rd, 33rd, ...) while the cancel keeps failing.
- `ledger.cash_check_failed`: a stage of the cash step raised (`stage` field); entries stay
  rejected with `cash reconciliation failed` until a check completes.
- `ledger.fee_rounding` (info: `position_id`, `own`, `carried`, `bound`): a sell fill went beyond
  the position's open qty and its carried dust, and the excess was booked as Alpaca coin-fee
  rounding instead of an `oversell`. `own` is what the position's own allowance absorbed
  (persisted in `positions.fee_rounding_qty`), `carried` what came from the symbol's carried
  allowance (`symbol_dust.rounding_allowance`), `bound` the position's whole own allowance
  (1e-9 x its booked buy fills with a coin fee). Expected whenever Alpaca charged a buy's coin
  fee below our per-fill estimate (e.g. one rounding for a multi-fill order); nothing to do. A sell beyond dust and both allowances is still `oversell` (see "Manual coins in a traded
  symbol").
- `risk.fills_pending` (warning, at most every 60 s per row: `order_row`, `broker_order_id`,
  `filled_qty`, `seen_qty`): a final order reports more filled (`filled_qty`) than the fills
  Alpaca returned plus those already booked (`seen_qty`). A short visibility lag clears on a
  later read by itself. 80 s after the row's `submitted_at` the sync loop turns it into the
  incident `fills_missing` (see "Missing fills (`fills_missing`)").
- `broker.buying_power_unavailable` (warning, `request_id`; the value is not logged): Alpaca's
  account read had no usable `non_marginable_buying_power`. Equity and cash still read, so
  snapshots, the cash check and exits go on; entries reject with `buying power unavailable` until
  a read carries a valid value (see "Entries rejected").
- `positions.exit_dust` (`position_id`, `symbol`, `qty`): an exit found only dust at the broker.
  Further attempts are held back without counting a failure until a booking grows the position
  to at least `min_qty`, which re-arms the latched exit. Nothing to do unless the journal
  position is already >= `min_qty`: then journal and broker disagree, the outcome counts as a
  failure (backoff, `positions.exit_failing`); compare the journal with the broker holding.
- `alpaca.ack_mismatch` (error, with the broker order id): a submit ack did not echo our client
  id, symbol, side, type, time in force, qty or limit price. The row stays `unknown` and the
  resolver decides (typically a `client_id_mismatch` incident); check the named order at Alpaca.
- `alpaca.ack_invalid` (error: `order_id`, `request_id`, `reason`): a submit ack whose order state
  contradicts itself (`filled` without its full qty, a negative or over-filled `filled_qty`). The
  submit raises, the row stays `unknown` and the resolver decides; check the named order at
  Alpaca and keep the request id for support.
- `alpaca.position_unparsed` (error: `skipped`, `request_id`; at most every 60 s, never the raw
  symbol): a positions read had crypto rows whose symbol cannot be mapped. See "Positions read
  refused or partial".
- `risk.order_sync_failed` (error: `order_row`, `error`, `error_type`): a linked row's read
  failed. The first failure of each exception type per row carries the traceback; after that the
  row logs at most once per 60 s. `error_type` `MalformedResponse` is the bounded case ("Unreadable
  order (`unreadable_order`)"); any other type that persists is "A linked order whose read keeps
  failing".
- `feed.publish_failed` (warning: `event_type`, `symbol`, `queue_len`, `error`; at most every
  60 s): the feed could not write an event (`BarClosed`, `SymbolFresh`, ...) to the journal. The
  event stays at the head of the feed's queue and is retried every second, in order; quotes,
  finalising and exits go on meanwhile. `feed.publish_recovered` (info) once the queue is empty.
  If it persists, check the journal database (disk, lock). `feed.delivery_stalled` (error:
  `waited_s`, `queue_len`) says the queue head has waited more than 30 s (a write that hangs, or
  a delivery worker that died; a dead worker also stops the core with `core.failed`).
- `feed.events_dropped` (error: `count`): at shutdown the feed's queue still held that many
  events (the drain hit the deadline or a failing write). They are lost, as on a restart: the
  bars are in history and the journal; only their events were never published. Nothing to do
  unless it is frequent (then the journal is slow at shutdown).
- `feed.bar_write_failed` (warning: `symbol`, `ts`, `error`; `late=True` for a late bar): a 1m
  bar could not be written to the journal. It stays in memory and is retried by the next
  finalise tick; its `BarClosed` is published once the write succeeds. A late bar (one for an
  already finalised window) is not retried: it is dropped, a traded version does not count as
  the last trade, and the next REST refresh or restart backfill fills the minute. `feed.bar_unpersisted` (error: `symbol`, `ts`): the
  minute's window closed with the write still failing. The bar is in history (signals use it)
  and announced, but its DB row is missing or stale; the next restart's backfill rewrites it within the backfill window.
  Check the journal database if either repeats.
- `feed.future_ts_dropped` (error: `symbol`, `source`, `kind`, `ts`, `now`; at most once per
  symbol and source per 60 s): a quote or bar stamped more than 60 s ahead of the host clock was
  refused. **Check the host clock (NTP) first**: a clock running behind makes real data look like
  the future, and the refused quotes leave held symbols without a trusted bid (only time and,
  when enabled, stale exits fire). If the clock is right, the source sent a wrong timestamp:
  report it with `source`.
- `core.watchdog_late_start` (stderr JSON): the shutdown watchdog was armed without having been
  started up front, so it started its thread inside the stop path (signal-safety risk). It still
  guards the stop; report it as a bug.

### Ledger anomaly `invalid_fill`

`ledger.anomaly` with kind `invalid_fill` (WP 1.6b): the broker reported a fill that cannot
belong to its order row or is impossible in itself. The ledger checks every fill of an update
before booking any: its `order_id` must equal the row's `broker_order_id` exactly, its symbol
and side the row's, `qty > 0`, `price > 0`, `fee >= 0`, and a coin fee at most the fill's qty.
The `detail` names the fill id and the rule (e.g. `fill <id>: side buy != sell`); for a row
flagged by `repair fills-missing` it can also name the synthetic fill (`override:<broker id>`,
e.g. a non-positive price from Alpaca's `avg_fill_price`). Nothing of the update is booked, the
manual pause is set and the row stays unsettled; every later pass re-checks it and re-pauses
after a resume while it persists.

1. Read the event: `SELECT ts, payload FROM events WHERE type = 'LedgerAnomaly' ORDER BY id;`.
2. Look the order and its activities up at Alpaca (dashboard, or the `alpaca.http` request id).
   If the row's `broker_order_id` was set by hand (SQL) and names the wrong order, stop the core
   and correct it as in "Resolving an order incident", step 5.
3. Otherwise it is a broker data contradiction: there is no repair command. Keep the pause and
   escalate (owner; Alpaca support with the request id). Do not edit fills or the row by SQL to
   get past it.

## Resuming after a pause

These set the manual pause (`control_state.paused = true`):
- flatten (`autotrader flatten`, `shutdown.flatten`);
- a ledger anomaly (`ledger.anomaly`), re-asserted on the next sync pass after a resume while it
  persists (another `LedgerAnomaly` event, `ledger.anomaly_repaused` warning), so fix the journal
  first;
- an unexplained cash change (`CashDiscrepancy`; `run core` checks cash every 60 s, see "Entries
  rejected");
- the Risk Engine on the max-drawdown check (`risk.paused_manual_resume`).

The daily-loss check sets `control_state.paused_until` instead (`risk.paused_until`): it blocks
entries until the start of the next trading day and then expires on its own, with no operator
action.

There is no resume command until the Phase 3 API. Resume the manual pause only after the cause is
fixed:

```sql
UPDATE control_state SET value = 'false' WHERE key = 'paused';
```

## Flatten

```
uv run autotrader flatten [--reason TEXT]
uv run autotrader flatten --cancel
```

`flatten` writes `control_state.flatten_requested = {source: "cli", reason, ts}` and sets the
manual pause in one transaction. If a request is already pending, it keeps that request, says so,
and waits for that request's result instead. A database is required; there is no file fallback.

Then it probes the core's journal lock:

| Situation | Output | Exit |
|---|---|---|
| No core running | `no core is running: the request is queued until the next run core` | 0 |
| Core reports flat within 60 s | `flat (dust: {...})` | 0 |
| Still pending after 60 s | `still pending after 60 s: {remaining}` | 1 |
| No result for this request within 60 s (the core has not written one yet) | `still pending after 60 s: no result yet` | 1 |
| Cancelled by someone else while waiting | `flatten cancelled` | 1 |
| Invalid config | `invalid config: ...` on stderr | 1 |
| Journal or other error | `flatten failed (...)` on stderr | 1 |

Exit 1 on a timeout does not cancel the request: the core keeps working it. The pause stays set
in every case; resuming is the operator's call.

What the core does while a request is pending (every Position Manager step, 1 s):
1. cancels open entry orders (never a sell);
2. latches `flatten` on every open journal position without a trigger and exits it, retrying with
   backoff (1, 2, 4 ... s, capped at 30 s; `positions.exit_failing` after 3 failures);
3. sells broker holdings that have no journal position as external sales (see below);
4. reports flat only when no non-dust broker holding, no unparsed broker positions row, no open
   journal position and no unsettled order row of either side remain. An unsettled row on any
   symbol, however old, blocks flat.

Steps 3 and 4 share one broker positions read per step, taken after the latching; a failed read
leaves the step without external sales and not flat, and the next step reads again. Each exit
still reads the broker's free qty itself.

While not flat it logs `positions.flatten_pending` and refreshes `flatten_result` every 10 s with
`{request_ts, flat: false, remaining, ts}` (plus `reason: "broker cannot place orders"` when the
broker cannot trade). `remaining` holds:
- `positions`: `[{position_id, symbol, qty}]`, the open journal positions;
- `holdings`: `[{symbol, qty}]`, the non-dust broker holdings, plus `{"unparsed": n}` while the
  broker's positions read has rows it cannot parse (see "Positions read refused or partial"), or
  `"unavailable"` when the broker read failed;
- `orders`: `[{order_row_id, symbol, side, status, age_s, unresolved, incident, anomaly}]`, every unsettled
  order row. `unresolved` is true for a `pending`/`unknown` row without a broker id and for any
  order incident; `incident` is the row's incident reason or null; `anomaly` is the row's latest
  ledger anomaly kind, or null.

Read it with:

```sql
SELECT value FROM control_state WHERE key IN ('flatten_requested', 'flatten_result');
```

On flat, the core writes `flatten_result = {request_ts, flat: true, dust, external_sales, ts}`,
clears the request, publishes `FlattenCompleted` and logs `positions.flat`.

`flatten --cancel` clears a pending request and records `flatten_result = {request_ts, flat:
false, cancelled: true}` (exit 0; `no flatten request pending` if there was none). It does not
lift the pause and does not un-latch triggers already set. Cancel a request that cannot finish
(for example with Alpaca under `broker.orders: "off"`): otherwise it latches `flatten` on every new position
after a resume.

**Dust that adds up to a holding.** Every closed position writes its sub-`min_qty` remainder off
as dust (`symbol_dust`). Several such remainders on one symbol can add up at the broker to a
holding of at least `min_qty` with no journal position. On a quiet symbol that holding has no
current price, so entries reject with `held position <SYM> has no current price` (see "Entries
rejected"). This is accepted (D28 (8)): recover with `autotrader flatten`, which sells it as an
external sale (the sale consumes the symbol's carried dust first, so `external_qty` is usually
0), then resume the pause (see "Resuming after a pause").

`shutdown.flatten: true` in `config.yaml` runs the same request on every graceful stop after a
completed startup (it then needs `shutdown.timeout_s` of at least 30 s, or the config does not
load). It runs after `runner.close` (up to 20 s, so no entry starts during the
flatten) and waits up to half the remaining shutdown budget: with the 30 s default and a close that
used its full 20 s, about 5 s. On timeout it logs
`core.shutdown_flatten_incomplete` and teardown continues; whatever is left is handled at the next
start.

## Kill

`autotrader kill` (or `touch data/control/KILL`) blocks entries. In the core the Position Manager
then cancels outstanding entry orders. With `kill.flatten` (default: true in live, false in paper)
it also latches `kill` on every open position, including one opened by a late fill, and sells
external holdings. Without it, positions keep normal stop/TP/time/trailing management. After
`kill --clear` no further cancels are sent; exits already latched still complete.

## Resolving an order incident

Every order carries a client id, so the engine can find it at the broker even when the submit
response was lost. Entries use `at-{jid}-c{cycle_id}-e`, exits `at-{jid}-o{order_row_id}`; `jid`
is the journal's own 8-hex id (`control_state.journal_id`), so ids of another journal or the
legacy `at-c<cycle>-e` form are never taken as ours. Exits are sent with `submit_order` for the
free qty (`qty_available`) of the broker holding; a holding fully
reserved by pending sells rejects the exit (`reserved by pending sells in <SYM>`) until they
settle. A journal without a `journal_id` row (hand-deleted) fails entries closed
(`state unavailable`); exits still go out without a client id and log `risk.journal_id_missing`.

### What the resolver does

The ledger's sync pass (`RiskEngine.sync_orders`, every 2 s; 3 s during a flatten or kill-flatten) resolves two kinds of unsettled row
(`check()` runs its own order read before an entry, without the resolver):
- (a) `pending`/`unknown` with no broker id and no submit call in flight;
- (b) a row with a broker id whose `get_order` raised `OrderNotFound` or `UnknownOrderStatus` (the
  broker reported a status we do not map), or whose `get_order` or `order_fills` the broker
  answered unusably (`MalformedResponse`, see "Unreadable order (`unreadable_order`)").

A row without a client id of this journal becomes a `no_ownership_proof` incident at once (no
lookup, no bound), except a (b) row whose read met an unmapped status or an unusable answer and
was not `OrderNotFound` in this pass: it is not looked up and waits for the bound, then becomes
`unknown_status` / `unreadable_order`. Otherwise it looks the order up by client id. For (a), a match on symbol, side,
qty, order type, limit price, time in force (the one our own submits use for that type) and
creation time (no earlier than 5 minutes before `submitted_at`) links the row (`risk.order_resolved`, `OrderResolved`
event; the next read books its fills and settles it). For (b), a match links nothing: the row
keeps its clock and becomes `lookup_inconsistent` at the bound. A zero match or a failed lookup
waits: the bound is 80 s from `submitted_at`
for (a), or from the first `OrderNotFound` / `UnknownOrderStatus` / unusable read (persisted as `resolve_since`, restart-safe) for (b).
Past it, or at once on a mismatch, the row becomes an incident: `risk.order_incident` (error),
an `OrderIncident` event, and a reminder `risk.order_incident_open` every 60 s while it is
unsettled. A (b) clock start or incident is dropped, with `risk.decision_superseded` (info,
`order_row`, `decision`), when a full read of the row (status and fills) completed after the
read it was decided from started (checked when the pass decides and again under the bus lock
right before the write); the row stays in resolution and the next pass decides again. Such a
pass also keeps none of its evidence: an unmapped status its read or lookup met, or its lookup
outcome, is not remembered (a full read clears both; the `risk.order_status_unknown` line
still shows the status).
No action is needed. A read that completes after the write does not undo it. While a (b) row is within its bound, entries fail closed on all symbols; afterwards
the incident itself blocks only its own symbol, like an (a) incident. That holds only while the
core keeps running: after a restart (and every repair needs one, the core must be stopped) the
cash check is `skipped` while any row is unsettled, so `cash reconciliation failed` rejects
entries on **every** symbol until all incidents are repaired, their rows settled and one cash
check completes (see "Entries rejected"). Symptoms you may also see:
`positions.exit_unresolved`, `positions.entry_unresolved`, `"unresolved": true` in
`flatten_result.remaining.orders`.

The resolver never sets `not_submitted`: a lookup that finds nothing is no proof that an order
can never be accepted or become visible (PLAN.md section 3.2 item 4).

The same resolver pass also raises two self-clearing kinds of incident. `fills_missing`: a linked
order the broker reports final with more filled than Alpaca shows fills for, 80 s after
`submitted_at`; it needs no lookup (see "Missing fills (`fills_missing`)"). `unreadable_order`: a
(b) row whose direct read at its bound was still unusable (see "Unreadable order
(`unreadable_order`)"). Both book what their re-reads bring and clear themselves when the row
settles.

| Incident reason | Meaning | Repair |
|---|---|---|
| `no_ownership_proof` | The row has no client id of this journal (NULL or legacy form), so no lookup was made. A (b) row (it has a broker id, e.g. an exit sent without a client id) gets this reason on an `OrderNotFound` read, without the 80 s window; one whose read met an unmapped status or an unusable answer waits for the bound instead and ends `unknown_status` / `unreadable_order`, unless a later read is `OrderNotFound`, which makes it `no_ownership_proof` at once (`risk.order_status_unknown` before it then shows that an unmapped status was involved). | Manual procedure below. If an unmapped status was involved, bring the order to a final state at the broker first: the hand-written link only holds once the status is mapped, otherwise the next read raises the incident again. |
| `client_id_mismatch` | The broker has an order under our client id that differs from the row (symbol, side, qty, order type, limit price, time in force, the `created_at` bound, or broker id). The order exists; a broker inconsistency. | Find out which is right; `repair link` only if it matches after all, else escalate ("Repair commands", step 4). Never `repair not-submitted` (it refuses this reason). |
| `not_found` | Zero match until the bound. The order may still exist. | Investigate at the broker, then `repair link` (found) or `repair not-submitted` (authoritative evidence). |
| `lookup_failed` | The lookups raised until the bound (or the budget ran out), so nothing was learned. | Same as `not_found`. |
| `lookup_inconsistent` | (b) only: `get_order` says not found while the client-id lookup finds the order, until the bound. | `repair link` with the broker id the lookup reports. |
| `fills_missing` | A final order whose fills Alpaca does not show (WP 1.6b), 80 s after `submitted_at`. The order exists and is linked. | None needed if the fills appear: the row books and clears itself. Sell: `repair fills-missing` once the order and its activities are checked. Buy: no repair, see "A buy order whose fills are missing". `repair link` and `repair not-submitted` refuse it; `repair oversell` accepts it after an `oversell` anomaly. |
| `unreadable_order` | (b) only: the broker answered the row's `get_order` or `order_fills` unusably (`MalformedResponse`) up to the bound, 80 s after the first such read. The order exists and is linked. | None needed if the order reads cleanly again: the row books and clears itself. A final sell whose executions stay unreadable: `repair fills-missing`. Otherwise escalate; see "Unreadable order (`unreadable_order`)". `repair link` and `repair not-submitted` refuse it. |
| `unknown_status` | (a) or (b): the broker reported an order status we do not map (`held`, `suspended`, `replaced`, ...; the log line `risk.order_status_unknown` names the status): the order exists but we cannot book it. (a): a client-id lookup met the status during the resolution window; this happens e.g. when the submit ack itself carried the status (`alpaca.ack_status_unknown` names the broker order id). (b): a direct read met it. Either way the evidence is kept in memory for the window (a later successful direct read clears it, also one that completed while the read or lookup that met the status was still in flight, a matching (a) lookup links the row instead, a restart forgets it), and any inconclusive outcome at the bound (`not_found`, `lookup_failed`, `lookup_inconsistent`, not looked up) of such a row is recorded as this reason. `no_ownership_proof` and `client_id_mismatch` still win. | Recovery below: bring the order to a final state at the broker, then `repair link`. Never `repair not-submitted` (it refuses this reason). |

The reason is not always the result of a final lookup. A row past its bound whose lookup the
pass budget (10 s, shared by every unsettled row) did not reach becomes an incident in that
pass anyway, with the outcome of its last lookup in this process, or `lookup_failed` if there
was none (e.g. the first pass after a restart). So with many unsettled rows or a slow broker a
`not_found` or `lookup_failed` incident may be stale: always check at the broker before
`repair not-submitted`; `repair link` does its own fresh lookup.

An open incident keeps the row's reservation and blocks flat. The ledger books nothing on the
incident row itself, even fills the broker reported before the incident was written
(`ledger.exit_deferred` names the row), except on a self-clearing (`fills_missing`,
`unreadable_order`) row, which books the fills its re-reads bring and clears itself when they
settle it. Every open incident, the self-clearing ones included, holds back every later booking
on its symbol until repaired (or, for a self-clearing one, until the pass after it cleared), the fills of a later exit included: the broker may have
sold while the journal position stays open and the cash check reports `skipped`. This is
deliberate (booking a later exit before an unresolved earlier order gives anomalies or a wrong
P&L). It books nothing wrong.

### Repair commands

Stop the core first (Ctrl-C). Each command takes the journal lock and refuses with `core is
running` (exit 1) otherwise.

```
uv run autotrader repair link <order_row> <broker_order_id> --evidence "..."
uv run autotrader repair not-submitted <order_row> --evidence "..."
uv run autotrader repair oversell <order_row> --evidence "..."
uv run autotrader repair fills-missing <order_row> --evidence "..."
```

All take `--evidence TEXT` (required: what you checked and when), `--yes` (skip the confirmation)
and `--config/-c`. Each prints the row before and after, asks to confirm, then writes the row
change and an `OperatorRepair` event (`action`, `order_row_id`, `before`, `after`, `evidence`,
`operator`, and `broker_view`: for `link` the broker order that proved the match, for
`fills-missing` the order status it read, `order_id`, `status`, `filled_qty`, `avg_fill_price`)
in one unit.
Exit 0 done, 1 refused (reason printed), 2 usage. A repair never resumes the manual pause and
never migrates: it refuses a journal path that does not exist (`no journal at <path>`, check
`--config`) and a journal whose schema is not at head (run `autotrader db upgrade` first).

1. Read the row and its incident:
   ```sql
   SELECT id, symbol, side, qty, status, submitted_at, client_order_id, broker_order_id,
          incident, incident_at, external
   FROM orders WHERE id = <row>;
   SELECT ts, payload FROM events WHERE type = 'OrderIncident' ORDER BY id;
   ```
2. Look for the order at the broker (its full order history, open and closed): by client id, or
   for a row without one by symbol, side, qty and a time close to `submitted_at`. Absence is not
   proof: most of these rows are `unknown`, which the engine records after a timeout or a network
   error, exactly the case where the order may have reached the broker and is not visible yet.
   Wait at least 15 minutes after `submitted_at` before concluding anything (an investigation
   delay, nothing more). Also check fills and activities for the symbol from `submitted_at` on,
   and the broker position qty against the journal (the open journal position's qty plus any
   `symbol_dust`). If the position changed by the row's qty, the order executed: find its id.
3. **Found at the broker:** `repair link <row> <broker_order_id>`. It reads the order (read-only)
   and requires the broker order's client id to equal the row's, plus symbol, side, qty and the
   5-minute `created_at` check, plus the order type, limit price and time in force our own
   submits use. It accepts id-less `pending`/`unknown` rows and (b) incident rows
   (`not_found`, `lookup_failed`, `lookup_inconsistent`, `client_id_mismatch`, `unknown_status`;
   the broker id is then replaced, `before` keeps the old one). For an `unknown_status` row it also
   requires the broker order to be **final** (`filled`, `canceled` or `rejected`) and refuses with
   `broker order is not final: <status>` otherwise (see "Recovering an `unknown_status` incident"). It refuses lookup misses, mismatches (the
   differences are printed) and rows without ownership proof; there is no `--force`. It writes
   `broker_order_id` and clears the incident fields. On `AlpacaBroker` it works since WP 1.6a
   (reads only; no order is written). The next sync pass reads the order and its fills (WP 1.6b)
   and settles the row. If Alpaca shows fewer fills than the order's `filled_qty`, the row
   becomes `fills_missing` 80 s after `submitted_at` (see "Missing fills (`fills_missing`)").
4. **Not found, with authoritative evidence:** `repair not-submitted <row>`, only for an unsettled
   `pending`/`unknown` row without a broker id. It refuses an `unknown_status` or a
   `client_id_mismatch` incident: each reason is positive evidence the order exists (see
   "Recovering an `unknown_status` incident"). A `client_id_mismatch` row whose broker order
   still differs from the row after step 2 fits neither command: leave it an incident (its
   symbol stays blocked, the fail-closed outcome), record the differences `repair link` prints,
   and escalate (owner; Alpaca support with the request id from the `alpaca.http` line). Do
   not mark it `not_submitted` by SQL either. Use `not-submitted` only with what PLAN.md section 3.2 item 4
   requires: the original worker is quiescent (the core is stopped) **and** authoritative broker
   evidence rules out that the order was or will ever be accepted or become visible, such as a
   broker-confirmed final rejection. A grace window plus a zero-match lookup does not qualify,
   and neither does an HTTP timeout. The command cannot check the evidence; it records it. The
   mark is final: the next sync pass settles the row with zero fill and never reads it again,
   even if a broker id is added later. A wrong mark books permanently wrong (an exit that filled
   leaves the journal position open against a flat broker, so `positions.exit_failing` repeats
   and flat never completes; an entry that filled makes its coins look like an external holding
   that the next flatten sells with no P&L).
5. **No ownership proof (`no_ownership_proof`):** the CLI refuses `link` here (a wrong link books
   a foreign order); the operator's own evidence is the proof. With the core stopped and the
   broker order identified by symbol, side, qty and time, set its id by hand:
   ```sql
   UPDATE orders SET broker_order_id = '<broker id>', incident = NULL, incident_at = NULL
   WHERE id = <row>;
   ```
   This writes no `OperatorRepair` event, so nothing in the journal records why: put the
   evidence (broker order id, what matched, who, when) in your ticket or operator notes.
   (`not_submitted` for such a row is `repair not-submitted`, same evidence rule as step 4.)
6. Start the core again. Confirm the row settles (`settled_at` set) and the incident reminders
   stop. A row left unrepaired keeps reminding every 60 s and holding back its symbol; that is
   expected. Resume the manual pause only after this (see "Resuming after a pause").

Undoing `repair not-submitted` is manual and only safe with the core stopped, when the mark was
wrong and the broker order is identified. First check for a later order row on the same symbol
that settled after the mark (`SELECT id, side, status, settled_at FROM orders WHERE symbol =
'<SYM>' AND id > <row> AND settled_at IS NOT NULL;`); if one exists, do not undo: the journal
booked on top of the mark, so escalate. Otherwise back up `data/autotrader.db` first, then set the broker
id and the status back (`pending` or `unknown`, as the `OperatorRepair` event's `before` shows):

```sql
UPDATE orders SET broker_order_id = '<broker id>', status = '<before status>', settled_at = NULL
WHERE id = <row>;
```

This does not undo bookings made after the mark: check the symbol's position, fills and cash
against the broker by hand and expect to correct them.

### Recovering an `unknown_status` incident

The broker holds the order in a state the adapter does not map, so nothing can be booked and the
row keeps its symbol blocked (the fail-closed outcome). The row may have a broker id (type (b))
or none (type (a), e.g. the submit ack carried the unmapped status). `repair not-submitted`
refuses every `unknown_status` row (the order exists), and a plain `repair link` refuses a
non-final order:

1. Stop the core (Ctrl-C). Note the status in the `risk.order_status_unknown` log line, and the
   Alpaca request id from the matching `alpaca.http` line, for a support ticket if needed. For a
   row without a broker id, `alpaca.ack_status_unknown` (if the ack carried the status) names
   the broker order id.
2. Look the order up at the broker by its broker id, or for a row without one by its client
   order id (`client_order_id` column). **Before linking, check its status there yourself**, for
   both kinds of row. The evidence that this was an unmapped status is weak: for either kind of
   row it is kept in memory only, so after a restart inside the 80 s resolution window an
   inconclusive lookup can end the row as `lookup_failed` (or `not_found`) instead of
   `unknown_status`. If the order's status is unmapped, treat the row as `unknown_status`
   whatever reason it carries, and do not use `repair not-submitted` on it.
3. Bring the order to a final state: cancel it in the Alpaca dashboard, or wait until it finishes
   (`filled`, `canceled`, `rejected`).
4. `repair link <row> <broker id> --evidence "..."` (the row's own broker id, or for an id-less
   row the id the broker shows for its client order id). It refuses while the order is not final
   (`broker order is not final: <status>`). Do not use it to get past that; the check keeps a row
   from being linked while the order can still move.
5. Start the core: the ledger books the row's fills from the final state on the next pass
   (fills Alpaca does not show: "Missing fills (`fills_missing`)").

While Alpaca keeps the order in the unmapped state (`held`, `suspended`, ...), escalate to Alpaca
support; the row stays an incident and keeps reminding every 60 s.

### Missing fills (`fills_missing`)

Since WP 1.6b the sync reads a linked order's fills from Alpaca's `FILL` activities by order id.
Alpaca documents that filter for "completely filled" orders, so an IOC entry that filled partly
and then cancelled may not return its fills (not yet observed, a WP 1.6d-2 paper test). When the
order-id read sums to less than the order's `filled_qty`, the adapter also reads the account's
`FILL` activities by time (from 5 min before `submitted_at` to 5 min 10 s after it, at most 3
pages of 100) and keeps those of this order.

**Trigger.** A final order (`filled`, `canceled`, `rejected`) whose `filled_qty` is above the
qty of its booked fills plus the new fills read is a shortfall: `risk.fills_pending` (see "Log
lines to act on"). Once `submitted_at` is 80 s past, the sync loop's resolver pass (never
`check()`) makes the row the incident `fills_missing`: `risk.order_incident` (error, `reason:
fills_missing`), an `OrderIncident` event and the `risk.order_incident_open` reminder every 60 s.
The bound counts from `submitted_at` in the journal, so a restart neither delays nor resets it;
when the first read that sees the order final is already past it (a restart after downtime), the
incident is written one pass (2 s, or 3 s during a flatten or kill-flatten) later. A read that fails is never a shortfall: that is
`risk.order_sync_failed`.

A shortfall row behind an earlier row on its symbol that holds back its bookings (an open
incident, a row whose read failed, a pending row without a broker id, or another such held row)
never becomes `fills_missing`: the incident needs the row
final in the journal, and its own update is held back. The earlier row's incident or failure is
what alerts; the shortfall row shows only as `risk.fills_pending`, is not named by the
`risk.order_incident_open` reminder and not found by the query below. Its symbol stays blocked
(it is an unsettled row). Past its bound it is read at most every 30 s, by the sync loop and by
entry checks alike (a failed read is retried on the next pass). Once the earlier row settles or
reads again, the next pass reads it and books its final status, and if the fills are still missing it
becomes `fills_missing` on the pass after.

**While it is open:**
- Entries on its own symbol are rejected (as for any incident; a sell row also gives `unsettled
  sell on <SYM>`); entries on other symbols go on while the core runs. After a restart the cash
  check is `skipped` while the row is unsettled, so `cash reconciliation failed` rejects entries
  on every symbol and admission stays closed until it settles ("Entries rejected").
- Every later booking on its symbol is held back on every pass, also on one where its own read
  booked nothing; flatten does not complete (`unresolved: true` in `remaining.orders`), and a
  sell row logs `positions.exit_unresolved`.
- The sync loop alone re-reads it (`get_order`, then `order_fills`), at most every 30 s (on the
  first pass after a restart at once), after every other row and the resolver, with what is
  left of the 10 s pass budget. `check()` never reads it, so its failures never reject entries
  on other symbols. A failing re-read logs `risk.order_sync_failed` and is retried 30 s later;
  a re-read the spent budget did not reach is retried on the next pass.

**It clears itself.** When Alpaca shows the fills, the next re-read books them; the unit that
settles the row also clears `incident` and `incident_at`, publishes `OrderIncidentCleared`
(`order_row_id`, `reason`, `broker_order_id`) and logs `risk.order_incident_cleared` (info). The
symbol's later rows book on the pass after. Nothing to do.

If those late fills sell more than the position's open qty plus carried dust and the coin-fee
rounding allowances, the booking is an `oversell` anomaly (manual pause) and the incident stays.
Recover it with `repair oversell` ("Manual coins in a traded symbol"), which accepts a
`fills_missing` row; the row then settles and the incident clears.

Find open ones with:
```sql
SELECT id, symbol, side, qty, filled_qty, status, submitted_at, broker_order_id, fills_override
FROM orders WHERE incident = 'fills_missing' AND settled_at IS NULL;
```

`repair link` and `repair not-submitted` refuse a `fills_missing` row (the order is linked and
exists). If the fills never appear, the row stays unsettled for good: a partly filled sell is
never retried by the Position Manager, a buy's coins get no stop, take-profit or time exit when
none of its fills were booked, and flatten never completes. Then follow the section for its side
below.

### A sell order whose fills are missing

`repair fills-missing` settles a sell row from the order status instead of its fills (sell rows
only: a sell's fee is USD, which the cash check bounds). It takes a `fills_missing` row and an
`unreadable_order` row whose status reads final while its executions stay unreadable (see
"Unreadable order (`unreadable_order`)"); the steps are the same.

1. Stop the core (Ctrl-C).
2. Look the order up at Alpaca by the row's `broker_order_id`: its status must be final, with a
   `filled_qty` and a `filled_avg_price`. Look for its fills in the account's `FILL` activities
   (by order id, and by time around `submitted_at`). If they are there now, do not repair:
   start the core, and the next re-read books them and clears the incident.
3. Run
   ```
   uv run autotrader repair fills-missing <order_row> --evidence "..."
   ```
   It checks the row first (refusals: `order row <n> needs a broker id and a fills_missing or
   unreadable_order incident (...)`, `order row <n> is already settled`; a buy row is refused with a pointer to
   "A buy order whose fills are missing"), then connects the broker (10 s total; `broker lookup
   failed: ...` otherwise) and reads the order fresh. It refuses `broker read failed: ...`,
   `broker order is not final: <status>`, `broker order has no filled quantity: nothing to
   book` and `broker order has no average fill price: cannot book a fill`. It shows the status
   it read, asks to confirm, then sets `orders.fills_override` and writes the `OperatorRepair`
   event (that status in `broker_view`). It books no fill itself.
4. Start the core. The sync loop re-reads the row on its first pass. The ledger books any real
   fills the read brings, then adds **one synthetic fill** for the rest: id
   `override:<broker order id>`, qty = the order's `filled_qty` minus everything booked, priced
   so all of the row's fills total `filled_qty x filled_avg_price` (to 1e-12), at the row's
   `submitted_at`, with the estimated taker fee. The row settles and the incident clears
   (`risk.order_incident_cleared`). If the real fills appeared meanwhile, no synthetic fill is
   added.
   - `risk.override_fills_unread` (warning: `order_row`, `error`, the exception type): the fills
     read failed or timed out on a flagged row. Expected if Alpaca's activities read is the
     problem; the status alone is booked as above. A failing status read (`get_order`) still
     fails the row (`risk.order_sync_failed`): the status is the evidence.
   - `ledger.override_price_fallback` (warning: `order_row`, `price`, `avg_fill_price`): the
     price that makes the total come out was not positive (Alpaca's rounded average on a small
     remainder), so the fill is booked at `filled_avg_price` itself. The row's P&L is off by
     that rounding; note it for WP 3.1's reconciliation.
   - `ledger.override_without_price` (warning: `order_row`): the status read carried no average
     price, so nothing is booked and the row stays unsettled. Check the order at Alpaca; the row
     books once a status read carries `filled_avg_price`. If Alpaca never reports one, escalate
     (owner; Alpaca support).
   - An `oversell` anomaly: the synthetic fill sold more than the position, carried dust and
     allowances; recover with `repair oversell` as above.
5. Expect at most one `CashDiscrepancy` after the row settles: the synthetic fill's fee is one
   rounded-up estimate, Alpaca charged per real fill. Compare it with Alpaca's account
   activities ("Cash discrepancy"), record it and resume.
6. Late real fills are not booked: a settled row is never read again, so the synthetic fill
   stands and nothing double counts; differences surface only in WP 3.1's activity
   reconciliation. `ledger.late_fill_after_override` (warning: `order_row`, `fill_ids`) means an
   update with real fills reached the row after the synthetic fill settled it (a narrow race);
   it is dropped. Record the fill ids for WP 3.1; nothing else to do.

The repair never resumes the manual pause; resume it (see "Resuming after a pause") only after
the row settled and you recorded the broker-side facts.

### A buy order whose fills are missing

There is **no repair** for a buy row (`repair fills-missing` refuses it). Its coin fee cannot be
known without its fills (Alpaca's coin `CFEE` carries no order id), and a wrong one would leave
the journal above the broker and admission closed for good.

- **Resolution:** only the fills becoming visible. The running core re-reads the row every 30 s;
  once Alpaca's activities return them, the ledger books them and the incident clears itself.
  There is no other way out in WP 1.6b.
- **Stop condition:** without the fills from Alpaca's API, write nothing to the journal: no
  SQL, no repair command.
- **Containment:** the symbol is already blocked for entries and `risk.order_incident_open` keeps
  alerting. If none of the buy's fills were booked, the coins are unmanaged: no stop,
  take-profit or time exit, and flatten does not complete. If some were booked, a journal
  position exists and the Position Manager can exit it, selling the broker's whole
  `qty_available`, unbooked coins included; that sell row is then held behind the incident row
  on every pass and stays unsettled (the symbol blocked, flatten incomplete, admission closed
  after a restart) until the buy's fills appear. Do **not** sell them by hand: once the fills are booked the journal would hold a
  position the broker no longer has, which nothing in WP 1.6b resolves. If the risk forces a
  sale anyway, that is an escalated manual reconciliation, not a procedure here.
- **Escalation:** ask Alpaca support to make the order's fills visible (or to confirm them),
  with the request ids from the `alpaca.http` lines, and record the case for the owner: if this
  happens in paper, a buy recovery path is decided before live (PLAN §4).

### Unreadable order (`unreadable_order`)

**Trigger.** The broker answers a linked row's direct read (`get_order`, or `order_fills` when the
order reports more filled than the row has booked) in a way the adapter cannot use
(`MalformedResponse`; `risk.order_sync_failed` with `error_type` `MalformedResponse`): a 2xx it
refuses (a status contradicted by `filled_qty`, a value out of range or not a plain decimal
string, another order's id, a missing field: `unexpected alpaca get_order response: <type>
(request ...)`; a body that is not JSON: `alpaca get_order returned 200 (request ...)`), a 404
whose body is not a JSON object (`alpaca get_order returned an unusable 404 (request ...)`), or,
from the fills read, a malformed activity of the order, more than 1,000 fills, or two reads of
one activity that differ. In the fills read by time an activity of another order is skipped
unvalidated; only an entry that is not an object, a non-string `order_id`, or an off-pattern id
on the last entry of a full page fails it. The row becomes a (b) candidate: its clock
`resolve_since` starts (persisted), entries reject on every symbol (`state unavailable:
SyncIncomplete`) while it is within its 80 s, and nothing is booked from the answer. A clean
read, `OrderNotFound` or an unmapped status in between replaces the evidence (the row then
follows that path). At the bound, if its latest direct read was still unusable, the row becomes
the incident `unreadable_order` (`risk.order_incident`, error; an `OrderIncident` event; the
`risk.order_incident_open` reminder every 60 s), unless an unmapped status is still remembered
for it (`unknown_status` wins). The evidence is held in memory only: after a restart the next
unusable read records it again, and the persisted clock keeps the bound.

**While it is open** it behaves like `fills_missing` ("Missing fills (`fills_missing`)", "While it
is open"): it blocks its own symbol while the core runs (every symbol after a restart, through
the skipped cash check), only the sync loop re-reads it, every 30 s, and a failing re-read only
logs `risk.order_sync_failed`. A readable re-read books the fills it brings; the incident stays
until the row settles. A final status whose fills fall short stays `unreadable_order` until they
appear (no second incident reason is written).

**It clears itself** when the order reads cleanly and the row settles: `risk.order_incident_cleared`
and `OrderIncidentCleared`, as for `fills_missing`. If its late fills sell more than the position
can absorb, the `oversell` anomaly and `repair oversell` apply as for `fills_missing`.

Find open ones with:
```sql
SELECT id, symbol, side, qty, filled_qty, status, submitted_at, broker_order_id, resolve_since
FROM orders WHERE incident = 'unreadable_order' AND settled_at IS NULL;
```

**Recovery** when it does not clear:
1. Stop the core (Ctrl-C). Note the request id from the `risk.order_sync_failed` text and the
   `alpaca.http` line, and look the order up in the Alpaca dashboard by the row's
   `broker_order_id`.
2. If the order reads cleanly there and Alpaca shows its fills, start the core: the next re-read
   books them and clears the incident.
3. A **sell** row whose order is final, when only its executions stay unreadable: `repair
   fills-missing` as in "A sell order whose fills are missing". It reads the order status
   itself and refuses `broker read failed: ...` while that read is unusable too.
4. A **buy** row, or a row whose status read itself stays unusable: no repair. Stop condition,
   containment and escalation as in "A buy order whose fills are missing" (Alpaca support with
   the request id). Do not mark the row `not_submitted` or clear it by SQL: the order exists.

| Command | On an `unreadable_order` row |
|---|---|
| `repair fills-missing` | Sell row whose broker status reads final, with a filled qty and an average price: accepted. Buy row: refused. A status read that fails: refused (`broker read failed: ...`). |
| `repair link` | Refused (`not linkable`): the row is already linked. |
| `repair not-submitted` | Refused: the row has a broker id, the order exists. |
| `repair oversell` | As for any sell row: after an `oversell` anomaly. |

### Alpaca request log

Every Alpaca REST call (trading or market data) that returns or raises writes one `alpaca.http`
line: `api` (`trading` or `data`), `method`, `path` (the template, e.g.
`/orders/{id}`), `order_id` for a single-order call, `status` or `error` (the exception type
name), `elapsed_ms`, and `request_id` (Alpaca's `X-Request-ID`); a non-2xx adds Alpaca's
`message`. It is `info` for a 2xx and `warning` otherwise. Besides `X-Request-ID` here and the
three rate-limit values in `alpaca.request_rate` (below), no header is logged; keys never are. The
request id is also in the text of every `BrokerError` raised from a response, so the incident or
`risk.*` line carries it too: quote it when asking Alpaca about a call. A call cancelled while in
flight (the engine's I/O budget ran out, a data call's deadline or a shutdown cut it) writes an
`alpaca.http` `warning` with `error="Cancelled"`, its `elapsed_ms` and `request_id=None`: no
response exists, so a submit that ended `unknown` on a timeout has no request id to quote.
Once the clients begin closing (teardown), a connection that finishes its connect phase is
closed unused and the call fails as not sent (`RequestNotSent`), so no request goes out after
the close.

**Request rate.** Each client (`api` `trading` or `data`) logs one `alpaca.request_rate` (info)
per UTC minute that had at least one attempt: `api`, `minute` (ISO UTC start), `requests`
(attempts that left the process: answered, failed or cancelled in flight), `by_template` (the
same per path template, e.g. `{"/orders/{id}": 87}`), `cancelled`, `not_sent` (attempts the
transport proved unsent; not in `requests`), `outstanding` (still in flight when the line was
written), and `limit`, `remaining`, `reset`: the `X-RateLimit-Limit`, `X-RateLimit-Remaining`
and `X-RateLimit-Reset` headers (`docs/alpaca-notes.md`) of the minute's last response that
carried at least one of them with a valid value (a response without any, e.g. a proxy 502,
leaves them as they were), as strings of digits, or null when absent or not digits. An attempt counts in the minute it started. The line
is written by the first request after the minute is over (and none of its attempts is still in
flight), or at shutdown, not at the wall-clock boundary: a quiet client logs a minute late. A
minute whose attempts were all not sent logs `requests=0` with `not_sent=N`. Alpaca allows 200
requests per minute on the trading API; the core's design target is at most 160 (PLAN §4). A
`remaining` near 0 means calls are about to be answered 429 (a submit then stays `unknown` and
goes to the resolver).

**DNS outage on the trading side.** Trading lookups run on their own threads, 2 for reads and 4
for writes (orders), each lookup cut after the 3 s connect timeout. A lookup that hangs in the
OS resolver keeps its thread, and its slot, until the OS gives up (often tens of seconds). Once
all slots of a client are held, every further call of that client that needs a new connection
(every write: no keep-alive) fails after 3 s with `error="ConnectTimeout"` without trying a
lookup; a write ends as not sent (`RequestNotSent`), so it is safe to retry. Recovery lags DNS:
calls succeed again only as the hung threads return, even after DNS is back. No action beyond
fixing DNS. The market-data client does not share these slots (its lookups run on the default
executor).

A market-data call cut by its own deadline writes a second line: each runs under its own total
deadline (`latest` 6 s for
both its requests, the window verification's `history` 8 s, the startup backfill 60 s, all pages
included), and its expiry writes one `alpaca.http` `warning` with `api="data"`, the `path` of the
request that was in flight (or, cut between requests, the last one sent), `error="DeadlineExceeded"`, `deadline_s`, `elapsed_ms` and
`request_id=None`, after the `Cancelled` line of a request it cut in flight; the call raises
`alpaca data <history|latest> exceeded <n> s`. A result whose
processing finishes after the deadline counts the same (its data is discarded), and no further
request (the next page, the quote) is sent once the deadline has passed. After any failed
`history` or `latest` (the deadline included), further calls of the same kind (`history`;
`latest` per symbol) fail fast for 5 s with `alpaca data <call> backing off`, sending nothing; the
first of them in each period logs `alpaca.data_backoff` (`info`, `call`, `symbol` for `latest`,
`remaining_s`). A success ends the back-off; the backfill (`backoff=False`) neither waits for nor starts one. A
steady `alpaca.data_backoff` every few seconds means the data API keeps failing: due windows close
from stream data after `unverified_after` (`feed.unverified_close`) and the REST refresh of a stale
symbol fails (`feed.rest_refresh_failed`) until it answers.

Market-data responses are checked structurally. A response of the wrong shape fails the call and
logs one `alpaca.data_malformed` `warning` with `call` (`bars`, `latest_bars` or `latest_quotes`),
`request_id`, `reason`, `field` and `value`. `value` is the offending value only if it is short
and plain (letters, digits and `/._:-`, at most 64 characters), otherwise `<withheld: N chars>`;
for `missing_key` it is the missing key's name and for `invalid_row` the exception type name.
`reason` is one of `not_object`, `bad_envelope`, `bad_container`, `bad_token`,
`unrequested_symbol`, `null_symbol`, `missing_key`, `bad_number`, `bad_timestamp`, `invalid_row`.
A one-off is a failed call and starts the 5 s back-off; a persistent one means Alpaca changed its
API: compare `reason`/`field` with the current data API docs and quote the `request_id` to Alpaca.
`alpaca.dns_scoped_skipped` (`info`, `count`) says a lookup returned that many scoped (`%`)
link-local addresses and they were skipped; it needs no action.

The `BrokerError` text names the request for request-level failures (`bars`, `latest_bars`,
`latest_quotes`): `alpaca data <request>: malformed response (request <id>)`,
`alpaca data <request> failed: HTTP <n> (request <id>)` and, for `bars`,
`alpaca data bars: a page token remains after 10 pages (request <id>)` (the 10-page cap; a partial
history is never returned). The deadline and the back-off span several requests and name the
call: `alpaca data history exceeded <n> s`, `alpaca data latest backing off`.

Broker order ids must be Alpaca's UUID form (`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`, hex). The
adapter refuses any other id before the request, and an off-pattern id in a response, with
`refusing an unsafe order id: <withheld: N chars>`. `repair link` cannot store such an id: it
links only when the typed id equals the id the broker's lookup returns, which is a UUID (copy it
exactly as Alpaca shows it, lower case). A broker id set by hand with SQL (step 5 above) that is
not a UUID fails every read of the row with that message, as in "A linked order whose read keeps
failing" below; correct the id with the same SQL. Upper-case hex reads, but `repair link`
compares the id exactly.

### A linked order whose read keeps failing

Symptom: `risk.order_sync_failed` for the same `order_row` with an `error_type` other than
`MalformedResponse`, without end (the first failure of each type with its traceback, then at most
one line per 60 s for the row), and no `risk.order_incident` for the row. Entries are rejected on
every symbol (`state unavailable: SyncIncomplete`, `order rows not synced: [<row>]`) and the
unsettled row holds back flatten.

Meaning: the row has a broker id and its read keeps failing in a way that says nothing about the
order: an HTTP error status (5xx, 429, 401, 403, 422 or another 4xx), a timeout, an asset-rules
read that fails, or a broker id that is not a UUID (`refusing an unsafe order id`, refused before
any request). A transient failure stops on its own; a persistent one has no bound: it starts no
resolution clock and never becomes an incident, so `repair link` and `repair not-submitted` both
refuse the row (it has a broker id and no incident). Nothing is booked meanwhile (fail-closed). An
answer the broker gives about the order that cannot be used is the bounded case, "Unreadable
order (`unreadable_order`)". A row flagged by `repair fills-missing` is the exception: its fills
read may fail (see "A sell order whose fills are missing").

Recovery:
1. Keep the manual pause; stop the core (Ctrl-C) if you need entries to stop retrying.
2. Note the request id from the `BrokerError` text and the `alpaca.http` line, and look the order
   up in the Alpaca dashboard by the row's `broker_order_id` (step 1 of "Repair commands").
3. If the id itself is wrong (set by hand, not a UUID or not the order you meant), correct it
   with the step 5 SQL and record your evidence. Otherwise there is no repair command: fix the
   connection or credentials if those are the cause, else escalate (owner; Alpaca support with
   the request id). Do not mark the row `not_submitted` or clear it by SQL to get entries going:
   the order exists at the broker.

### Positions read refused or partial (unknown `asset_class` or symbol)

**A row whose symbol cannot be mapped** (partial read): `alpaca.position_unparsed` (error,
`skipped` rows, `request_id`, at most every 60 s, never the raw symbol). The adapter skips crypto
rows whose (string) symbol it cannot map to `BASE/QUOTE` or whose mapped symbol it refuses as
unsafe, and
the read raises `PartialPositions` (`<n> positions row(s) unparsed: cannot map position symbol to
BASE/QUOTE: <withheld: N chars> (request ...)` or `refusing an unsafe symbol: ...`) carrying the
rows it could parse. Then:
- an exit of a parsed symbol is sent as usual;
- an exit of any other symbol rejects with `state unavailable: PartialPositions`
  (`risk.exit_state_unavailable`; the skipped row may be that symbol, so it is never treated as
  "no position"), backs off and logs `positions.exit_failing` after repeated failures;
- entries reject (`state unavailable: PartialPositions`), the equity snapshot commits without
  exposure and sets the cash fault (`risk.snapshot_failed`, `cash reconciliation failed`; admission
  readiness starts over), and admission's holdings check fails;
- a flatten sells the parsed external holdings but never completes (`remaining.holdings` holds
  `{"unparsed": n}`).

**Any other fault fails the whole read**: `unexpected alpaca positions response: not a list of
positions with a known asset_class (request ...)` (a row whose `asset_class` is missing or not
one of `crypto`, `us_equity`, `us_option`, `crypto_perp`), or the generic `unexpected alpaca
positions response: ValueError (request ...)` for an impossible value (a negative qty,
`qty_available` above `qty`, two rows for one symbol). You see it in `risk.snapshot_failed` (the
snapshot loses its exposure), `positions.flatten_read_failed` (external sales and the flatten
check cannot run, so a flatten never completes), `risk.exit_state_unavailable` for every exit
attempt on any symbol (an exit reads the positions first; `positions.exit_failing` follows after
repeated failures), and admission's holdings check keeps failing. No exit can be sent while it
lasts; the kill switch and the manual pause still work.

Recovery (both cases):
1. Check the positions in the Alpaca dashboard. A holding you did not expect (a new asset class,
   a transferred coin, an option, an odd symbol) is the usual cause.
2. If a position the bot cannot exit must be closed now, close it in the Alpaca dashboard.
3. A new asset class Alpaca introduced needs a code change adding it to `_ASSET_CLASSES` in
   `broker/alpaca.py` (spot `crypto` stays the only one held); an odd symbol or value is a broker
   inconsistency to escalate with the request id. Once the read succeeds again the loops recover
   on their own.

A submit the transport proved unsent is marked `not_submitted` and logged
`risk.order_not_submitted` with `reason="request not sent: <message>"`. Only a connect error, a
connect timeout, a pool-wait timeout or a call on a closed client count (the connection never
existed, or none was handed out); the message is `alpaca <METHOD> <path template> not sent:
<cause type name>` (or `client closed`), with no request id (no response exists) and never the
cause's text. It needs no repair: nothing reached Alpaca. Any other failure, and a submit that
times out inside the engine's I/O budget, may have been written: the row becomes `unknown` and goes
to the resolver as before. A cancelled caller is not mapped to either; the cancellation propagates.

With `AlpacaBroker` under `broker.orders: "off"` no order is sent (`can_place_orders()` is false
and admission is disabled), so none of this arises there.

## Accounting for an external sale

Flatten and kill-flatten sell broker holdings that have no journal position (for example coins
bought by hand). The ledger books the sell's fills, cash effect and settlement on an order with
`orders.external = true`, but writes no position and no P&L: the journal has no cost basis for
those coins. It publishes `ExternalHoldingSold` (`order_row_id`, `symbol`, `qty`,
`dust_consumed`, `external_qty`, `proceeds_usd` gross, `fees_usd`, `allowance_consumed`: the
part the symbol's carried coin-fee rounding allowance covered, so `qty = dust_consumed +
allowance_consumed + external_qty`), logs `positions.external_sold`, and lists the sale in
`flatten_result.external_sales` (with `allowance_consumed`, "0" for sales booked before WP 1.6b).

A zero-fill external order settles silently (no event, nothing to account for).

Account for it by hand: take the qty and proceeds from `flatten_result.external_sales` or from
the event, and the cost basis from your own records of the purchase.

```sql
SELECT ts, payload FROM events WHERE type = 'ExternalHoldingSold' ORDER BY id;
```

## Manual coins in a traded symbol (`oversell`)

**Prevention rule: never hold manual coins in a symbol the bot trades.**

A normal exit sells the whole free (`qty_available`) broker-reported holding, so it also sells
manual coins in that symbol. The ledger then sees a sell beyond the position's open qty, its
carried dust and, with Alpaca, the coin-fee rounding allowances (the position's own and the
symbol's carried one; see `ledger.fee_rounding` in "Log lines to act on"): the `oversell` anomaly rolls
the booking back, sets the manual pause (one `LedgerAnomaly` event, `ledger.anomaly` error log) and
re-checks the row on every sync pass; while the pause stays set, the repeats write nothing. Resuming
alone does not recover: the next pass pauses again and writes another `LedgerAnomaly` event with the
same kind and detail (`ledger.anomaly_repaused` warning), and the row keeps blocking flat.

Recover with `repair oversell` (stop the core first):

```
uv run autotrader repair oversell <order_row> --evidence "..."
```

It needs a sell row that is unsettled and whose latest `LedgerAnomaly` is `oversell` (a
self-clearing incident row, `fills_missing` or `unreadable_order`, is accepted too). It sets
`orders.excess_external` and writes an `OperatorRepair` event; no balance is edited. On the next
core run the ledger books each fill of that row to the position up to what it can still absorb
(open qty plus carried dust plus the coin-fee rounding allowances, own and carried), and the rest
as external (for a self-clearing incident row on the sync loop's next re-read, at most 30 s later): the split is stored per fill
(`fills.external_qty`). The position closes, the external part is published as
`ExternalHoldingSold` (account for it by hand, see above), and no new anomaly is raised. The
manual pause stays set: resume it (see "Resuming after a pause") only after the row settled and
you recorded the broker-side facts (order, fills, how many manual coins).
