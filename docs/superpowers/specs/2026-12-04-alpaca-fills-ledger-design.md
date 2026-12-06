# Alpaca fills and ledger hardening design (WP 1.6b)

Date: 2026-12-04. Status: owner decisions in chat 2026-12-04 (fee source option A; missing
fills option 1a; cash tolerance 2 cents per fill), recorded as PLAN D23; this written spec is
in review. Revised before review after a cold builder check (dust before the rounding
allowance, estimated fees not re-compared, missing fills, cash tolerance), and after a Fable
review of PR #45 (2026-12-04, verdict "approve with changes"; owner go on all fixes and on
options Aa and Ba): the `fills_missing` path specified end to end with a repair command
(6.1, 6.2), allowance carried with dust (4.1), the time read filters before it validates
(6.1), a slower re-read cadence for short rows, and the minor fixes. Marked "Fable".
Revised again after a Fable re-review of 4.1, 6.1 and 6.2 (2026-12-04, "approve with
changes", owner go on all fixes): the synthetic fill is built in the ledger with a padded
fee and a defined `ts`, a settled row is never re-read, `repair oversell` accepts a
`fills_missing` row, the time read is bounded above, the shortfall clock is anchored on the
journal. Marked "Fable R2".
Revised a third time after the owner's Codex review of PR #45 (2026-12-04, four findings,
owner go on all, option (a) for the synthetic coin fee): the synthetic buy fee comes from
evidence, not padding (6.2), an in-flight update after an override settles is dropped, a
flagged row books past a failing activities read, and the carried allowance resets only when
the symbol is flat. Marked "Codex".
Revised a fourth time after the owner's second Codex round (2026-12-04, four findings, owner
go on all, option (b)): the synthetic buy's coin fee always comes from the order's posted
`CFEE` (the broker-holding path could absorb external coins), it is stored as the order's
total and the remainder derived at booking and floored at 0, and the carried allowance is
never reset. Marked "Codex R2".
Revised a fifth time after the owner's third Codex round (2026-12-04, three findings, owner
go on all, option (a)): a `CFEE` cannot be attributed to an order (the buy record carries no
`order_id`), so `repair fills-missing` is narrowed to sell rows and a buy row with missing
fills gets a manual runbook procedure; the two allowance pools are tracked apart; a flagged
row's status-only path survives an activities timeout. Marked "Codex R3".
Revised after the owner's fourth Codex round (2026-12-04, one finding, owner go): the buy
case has no hand-written journal changes; it is stop, contain, escalate, and it resolves
only when the fills become visible to the running core. Marked "Codex R4". Choices made here that D23 does not fix
are marked **(builder call)**.

**Implemented 2026-12-05** (WP 1.6b, plan `docs/superpowers/plans/2026-12-04-alpaca-fills-ledger.md`,
calls 1-14). Where the implementation departs from or settles a point of this spec, a dated note
in that section says so (4, 6, 6.1); the text above each note is kept as reviewed.

## 1. Scope and intent

WP 1.6 makes Alpaca paper trading possible in four sub-WPs (PLAN 1.6 row, owner 2026-11-12).
1.6a (PR #43) gave `AlpacaBroker` its order methods on our own httpx transport, switched off.
This is 1.6b: **book Alpaca fills into the journal as exactly as SimBroker fills are booked
today**, so that 1.6d can switch order writes on without the ledger drifting from the broker.

1.6b delivers:

1. **`AlpacaBroker.order_fills`** from the account activities API (`FILL`, filtered by
   `order_id`, paginated), mapped to `Fill` with a stable `fill_id` and `BTC/USD` symbols.
2. **A fee for every Alpaca fill, computed at booking from the fee schedule** (D23, option A),
   defined so it is never smaller than the fee Alpaca charges (section 3).
3. **A bounded fee-rounding allowance in the ledger's sell path**, so the exit's sell of the
   broker's real holding is not an `oversell` when our coin fee estimate was a few 1e-9 too
   high (section 4).
4. **The 1.5b ledger hardening:** each fill's identity and values are checked against the
   order row before booking; the same `fill_id` with different values inside one update is
   `fill_mismatch` (section 5).
5. **Fills that don't show up:** a fallback read by time and, past 80 s, the self-clearing
   incident `fills_missing` (section 6.1), and `repair fills-missing` for a sell whose fills
   never appear (section 6.2; a buy gets a manual runbook procedure).
6. **The cash check tolerance** goes from 1 to 2 cents per booked fill (section 5).
7. **The 1.6a follow-ups** PLAN lists for 1.6b, and M8 (section 7).

What it does **not** do:

- No order reaches Alpaca. `can_place_orders()` and `orders_enabled` stay false (1.6d).
- No reconciliation against posted `CFEE` activities. Alpaca posts the actual fee later
  (paper: within two days in one sample; the visibility time is unverified,
  `docs/alpaca-notes.md`). Matching estimates to `CFEE` records is WP 3.1. 1.6b only makes
  sure the estimate errs on one side, by a known bound.
- No buying power, quote validation or `min_notional` changes (1.6c).
- SimBroker's fee model does not change: its fees are exact, so it gets no allowance.

## 2. How it works today

- The Risk Engine's order sync (`risk/engine.py` `_read_order`) reads `get_order`, and only
  if the broker's `filled_qty` exceeds the row's booked qty, `order_fills`. Both go into an
  `OrderUpdate`; `Ledger.apply` (`core/ledger.py` `_book`) books new fills idempotently by
  `fills.broker_fill_id` (unique) and settles the row once a final status's `filled_qty`
  equals the applied qty. Fills may be ahead of the status and, after this WP, also behind
  it (section 6); both are already handled: the row stays unsettled and the next 2 s pass
  reads again.
- `Fill` carries `fee` and `fee_asset`. A `base` buy fee comes out of the coins
  (`_net_qty`), a sell fee out of the USD proceeds (`_cash_effect`), as Alpaca does (G10).
- Exits sell the broker's `qty_available` (D20), not the journal qty. A sell beyond the
  journal position consumes carried dust (`symbol_dust`); beyond that it is the anomaly
  `oversell` (rolled back, manual pause).
- Startup admission checks, per symbol, journal open qty + `symbol_dust` <= broker qty
  (D21 (8)); 1.6 was to revisit it with the coin-fee rounding.
- The cash check accepts a difference of 1 cent per booked fill.
- `AlpacaBroker.order_fills` raises `OrderMethodsUnavailable`.

*Note 2026-12-05:* this section records the state before WP 1.6b; the cash tolerance is now 2
cents per booked fill and `order_fills` is implemented (sections 5, 6).

## 3. Alpaca fills and their fee (D23)

### 3.1 What Alpaca provides

From Alpaca's API reference (read 2026-12-04) and the recorded paper payloads
(`tests/fixtures/alpaca/fee_check_cfee_20261014.json`):

- `GET /v2/account/activities/FILL` accepts `order_id` ("the fills that make up a completely
  filled order"), `direction` (`asc`/`desc`), `page_size` (max 100 without `date`) and
  `page_token` (the id of the last activity of the previous page; with `asc` the next page
  starts right after it).
- A crypto `FILL` activity carries `id` (`<17 digits>::<uuid>`), `order_id`, `qty`, `price`,
  `side`, `symbol` (`BTC/USD`, with slash, in both paper samples), `transaction_time`, `type`
  (`fill`/`partial_fill`), `cum_qty`, `leaves_qty`, `order_status`, `swap_rate`.
- **It carries no fee.** The fee is a separate `CFEE` activity (buy: coin `qty`, rounded up
  to 1e-9; sell: USD `net_amount`, 0.0243 rounded **up** to 0.03 in the one sample; one
  record per order in both samples, each order had one fill), posted later.

Not verified yet, checked by the read-only probe (section 8): the `order_id` filter on
paper, `page_token` paging with `asc`, and that a `FILL` symbol never comes without the slash.
Whether Alpaca charges the coin fee per fill or per order is not observable on paper without
a multi-fill order and is **not needed** (3.2). Whether the `order_id` filter returns the fills
of a partly filled, then cancelled IOC order is open as well (section 8, owner option Ba).

### 3.2 The fee rule (D23, option A)

Alternatives considered (owner chose A, 2026-12-04):

- **A, fee from the schedule at booking.** Fast, no dependency on a posting time; an estimate
  with a stated bound, reconciled to `CFEE` in WP 3.1.
- B, hold settlement until the `CFEE` posts. Exact, but positions and exits wait up to days.
  Rejected.
- C, infer the coin fee from the broker position before and after a fill. Exact for a lone
  fill, contaminated by any other fill in between (`docs/alpaca-notes.md`, G10 consequence 3).
  Rejected.

`AlpacaBroker.order_fills` sets the fee of each fill from `fee_schedule().taker_bps` (every
order we send crosses the book: marketable IOC limit entries, market exits, D20/D22):

- **buy:** `fee = ceil(qty * taker_bps / 10_000, 1e-9)`, `fee_asset = "base"`;
- **sell:** `fee = ceil(qty * price * taker_bps / 10_000, 0.01)`, `fee_asset = "quote"`.

Both round **up per fill**. Whatever Alpaca does (one rounding per fill or one per order, up
or to nearest), the sum of per-fill ceilings is never smaller, so:

- **the journal never holds more coins than the broker** (absent a fee rate change, 3.3);
  D21 (8)'s one-sided holdings check stays valid unchanged;
- **the broker holds at most `n * 1e-9` more** of a position than the journal, `n` being the
  number of `base`-fee buy fills booked on it (each ceiling adds less than one quantum);
- the sell fee estimate is at most one cent per fill above Alpaca's; the cash check's
  tolerance becomes 2 cents per fill to hold it (section 5).

The rule is one pure function (`broker/base.py`, **builder call** for its name) taking side,
qty, price and the `FeeSchedule`; `AlpacaBroker.order_fills` and the ledger's synthetic sell
fill (6.2) both call it (Fable R2 I6). There is no synthetic buy fill (6.2, Codex R3).

The quantum is a property of the fee rule, so `FeeSchedule` gains
`coin_fee_quantum: Decimal | None` (None = fees are exact). `AlpacaBroker` sets `1e-9` for
every tier; SimBroker leaves None **(builder call: SimBroker's coin fee is exact, so it keeps
the strict `oversell`)**.

### 3.3 Rate changes and other deviations

The tier is read once at `connect()` (unchanged from 1.6a). If Alpaca's rate changes during a
run (30-day volume crosses a tier, or a fee change), the estimate is wrong by more than the
bound: a lower real rate shows up as an excess beyond the allowance (`oversell`, manual
pause); a higher one as a holdings shortfall (admission stays closed). Both fail closed and
are what the operator should see. At ~1,000 EUR the account stays in tier 1
(`docs/alpaca-notes.md`).

## 4. The fee-rounding allowance (ledger)

In `_sell`, when a fill exceeds the open journal qty (`excess > 0`) and no earlier order on
the symbol is unsettled:

1. **Carried dust first**, as today.
2. **Then rounding:** `rounding = min(rest, allowance_left)`, where `allowance_left` is
   `coin_fee_quantum * n` minus what the position already absorbed (`n` as in 3.2: `base`
   fee buy fills booked on this position). With `coin_fee_quantum` None it is 0.
3. **Then** `excess_external`, as today; anything left is `oversell`.

Dust goes first because the broker holds it for certain: the exit sells the whole
`qty_available`, carried dust included. Taking the allowance first would leave up to
`n * 1e-9` in `symbol_dust` that the broker no longer holds, so admission's holdings check
(`open + dust <= broker`, D21 (8)) would fail on the next start, on every exit of a symbol
with carried dust (builder check, 2026-12-04).

The absorbed qty is persisted on the position in a new column
`positions.fee_rounding_qty` (Money, not null, default 0) and logged
(`ledger.fee_rounding`, info, with position id, qty and bound). The position goes to 0 as for
dust. Cash and realized P&L need nothing new: the fill is booked at its real qty, so its
proceeds are in `_cash_effect` and in the P&L sum.

The allowance is per position, because the extra coins come from that position's buys. It
reaches the ledger through `OrderUpdate.fee_quantum` (set by `_read_order` from
`fee_schedule()`, like `min_qty` from `asset_rules`) **(builder call)**. A `repair oversell`
row and an `external` sell of a position the journal knows book through the same `_sell`, so
they get the same allowance. An `external` sell without a journal position has none.

Admission's holdings check (D21 (8)) is unchanged: it allows a broker holding larger than the
journal, which is the only deviation 3.2 permits.

*Note 2026-12-05 (implementation, plan call 1):* the quantum reaches the ledger as
`OrderUpdate.fees: FeeSchedule | None` (the whole schedule, set by `_read_order` from
`fee_schedule()`), not `OrderUpdate.fee_quantum`: the synthetic sell fill (6.2) needs
`taker_bps` as well. The quantum is `fees.coin_fee_quantum`; `fees` None means no allowance. The
shared fee function of 3.2 is `estimate_fee(side, qty, price, fees)` in `broker/base.py`, with
the constant `COIN_FEE_QUANTUM = 1e-9` (plan call 2). Section 11 call 2 reads accordingly.

### 4.1 Unused allowance carried with dust (Fable 3)

A position that closes with dust leaves its remainder in `symbol_dust`, but the broker may
hold up to the position's unused allowance more (for example a two-fill IOC entry that fills
below `min_qty` while Alpaca rounds the fee once per order). The next position's exit sells
`qty_available`, so its excess is dust plus that quantum, which its own allowance does not
cover: a false `oversell` and a manual pause.

So `symbol_dust` gains `rounding_allowance` (Money, not null, default 0):

- When `_maybe_close` writes a remainder (`position.qty > 0`) to `symbol_dust`, it also adds
  the position's unused allowance (`quantum * n - fee_rounding_qty`). A position that closes
  at 0 carries nothing: its exit sold the broker's whole holding.
  *Note 2026-12-05 (implementation review):* that premise holds for a close on a sell's
  settle (the exit sells `qty_available`, residue included), not strictly for a close on a
  buy's settle: an entry whose every fill nets to 0 after its per-fill coin fee estimate
  (rounded up to 1e-9) while Alpaca rounds the fee once per order can leave the broker
  holding up to `(n-1) * 1e-9`, which no allowance then covers. Unreachable in practice (a
  fill whose fee equals its qty); the rule stays, and 1.6d confirms on paper whether the
  residue occurs. `_maybe_close`'s comment states the premise and the exception.
- `_sell` consumes, in order: carried dust, the position's own allowance, the symbol's
  carried allowance, then `excess_external`, then `oversell`. **The two pools are tracked
  apart** (Codex R3 P2): `positions.fee_rounding_qty` records only what the position's own
  allowance absorbed (so `quantum * n - fee_rounding_qty` never goes negative), and carried
  use is debited from `symbol_dust.rounding_allowance` directly. `ledger.fee_rounding` logs
  both parts.
- `_external_sale` consumes it the same way after the dust (Fable R2 M3), so a holding sold
  as external does not report its last 1e-9 as `external_qty`.
- **It is never reset** (Codex R2 P2). Every reset rule tried (per fill, on a `filled`
  sell, when the journal looks flat) had a case where the broker still held the rounding
  residue the journal cannot see, for example an external sell cancelled after selling
  exactly the recorded dust; a reset there makes a later exit a false `oversell` with a
  manual pause. Without a reset it grows only through dust closes, by at most `n * 1e-9` per
  close, and what it could mask is a discrepancy of that size (Fable R2 M2): every error now
  goes the safe way.
- The holdings check does not count it: it is a bound, not a holding.

## 5. Ledger hardening (1.5b review)

`_book` validates every fill of an update before booking any of them; a failure rolls back
the update as an anomaly (manual pause, as for the existing kinds):

- `fill.order_id` equals the row's broker order id, `fill.symbol` equals `order.symbol`,
  `fill.side` equals `order.side`;
- `qty > 0`, `price > 0`, `fee >= 0`, and for a `base` fee `fee <= qty` (Fable 6: a 1e-9
  fill has a 1e-9 fee).

A failure is the new anomaly kind **`invalid_fill`** **(builder call: it is a broker data
contradiction, not a difference from a booked fill, so `fill_mismatch` would mislead the
operator)**. The runbook gets its entry.

Inside one update, two fills with the same `fill_id` and identical values collapse to one
(as today); with different values they are `fill_mismatch`. Today the first copy wins.

With `qty > 0` enforced, `_reprice` can no longer divide by zero; it keeps no extra guard.

**Cash check tolerance: 2 cents per booked fill** (D23, owner 2026-12-04), up from 1
(`check_cash`: `max(2 * CENT, 2 * CENT * n_fills)`). One cent covers Alpaca rounding a leg's
amount to cents, which the old tolerance already had to absorb; the other covers the sell
fee estimate, rounded up per fill while Alpaca charged one rounded fee per order in both
samples. A single-fill sell can therefore miss by almost 2 cents, and a miss outside the
tolerance is a false `CashDiscrepancy` with a manual pause. 2 cents per fill still catches
any movement like the unexplained -19.84 USD (`docs/alpaca-notes.md`).

**Re-reads of an estimated fee.** An Alpaca fill's fee is our estimate from the tier read at
`connect()`, not broker data. If the tier differs after a restart while an order is partly
booked, the recomputed fee of an already booked fill would differ and `_same` would call it
`fill_mismatch`. So `Fill` gains `fee_estimated: bool` (Alpaca True, SimBroker False), and for
an estimated fee `_same` compares everything but the fee; the booked row keeps its first fee
**(builder call)**. Reconciling it with the posted `CFEE` is WP 3.1, so the flag is persisted
too: `fills.fee_estimated` (bool, not null, default false, same migration; Fable 11).

*Note 2026-12-05 (review follow-up):* `_same` also compares the execution time `ts` (immutable
like side, fee asset, qty and price); a booked fill re-read with another `ts` is `fill_mismatch`.

`AlpacaBroker.order_fills` already refuses malformed data (section 6), so these checks are the
ledger's own line of defence, independent of the broker, and tested with SimBroker fills.

## 6. `AlpacaBroker.order_fills`

- `GET /v2/account/activities/FILL?order_id=<id>&direction=asc&page_size=100`, then with
  `page_token=<last id>` until a page has fewer than 100 entries. At most 10 pages (1,000
  fills); more raises `BrokerError` **(builder call: our orders are at most a few hundred
  dollars; an order with more fills is not ours to guess about)**. All pages run inside the
  caller's deadline (the engine's `_within`, which in `check()` is the entry's own budget);
  the transport and its error contract are 1.6a's.
- `_check_order_id(order_id)` before the request (it goes into a query string).
- Each activity must be a JSON object with `activity_type` `FILL`, `order_id` equal to the
  requested id (case-insensitive hex, as `get_order`), `side` `buy`/`sell` (`sell_short` is an
  error), positive plain-decimal `qty` and `price`, an aware `transaction_time`, an `id` that
  matches `^\d{17}::<uuid>$` and fits `fills.broker_fill_id` (64 chars). Anything else raises
  `BrokerError` with the field shown through `diag`, never mapped to a default (D22).
- `Fill.order_id` is the **requested** id, not the response's spelling (Fable 7: the id
  compare ignores hex case, the ledger's identity check does not).
- `symbol` goes through `_safe_symbol` (accepts `BTC/USD` and `BTCUSD`).
- Duplicate ids across pages: identical copies collapse; different ones raise `BrokerError`.
- `ts` is `transaction_time`; `fee`/`fee_asset` per 3.2, `fee_estimated` True.
- A deterministically failing `order_fills` (a malformed activity of our own, the page cap)
  puts the row in `failed` every pass, which rejects entries on every symbol, like a failing
  `get_order` today. Its typed error and bounded path join 1.6d's I1 precondition (Fable 4).

*Note 2026-12-05 (implementation; Codex review of PR #46):* the page cap is **10 data pages
plus one overflow check**, not "at most 10 pages": a full 10th page reads one more page; an empty
one returns the 1,000 fills, any entry raises `BrokerError` (`alpaca order_fills: more than 1000
fills for one order`). Exactly 1,000 fills is therefore a valid order, not a failure.

*Note 2026-12-05 (review follow-up):* the time read takes the last activity's `id` as the next
`page_token` only when another page will actually be requested. On the final allowed page a
missing or malformed id no longer raises, so the matches already found are returned as the
"at the cap" rule below says. A full page before the cap with a bad id still fails closed.

### 6.1 Fills that don't show up (D23, owner 2026-12-04: option 1a)

Alpaca documents the `order_id` filter as returning the fills of a "completely filled
order". Our entries are IOC limits that can fill partly and then cancel, a case paper has not
shown us. While an order's fills are missing the broker holds coins the journal does not
know: the Position Manager manages journal positions only, and flatten skips a symbol with an
unsettled order. So a shortfall gets a fallback read and, if it persists, a bounded incident.

- **Signature.** `Broker.order_fills(order_id, *, since, filled_qty)`: `since` is the row's
  `submitted_at`, `filled_qty` the status just read. SimBroker ignores both **(builder call:
  the broker cannot know either without another read)**.
- **Fallback read.** If the `order_id` read sums to less than `filled_qty`, `AlpacaBroker`
  reads the account's `FILL` activities by time: `after = since - CREATED_AT_SKEW` (the
  resolver's 5 min, `risk/resolve.py`; `after`'s inclusivity and our clock's skew are
  unknown; Fable 8), `direction=asc`, **bounded above** at `since + CREATED_AT_SKEW +
  io_timeout_s` (the engine's I/O budget, 10 s) (paging stops at the first activity past it; the order's own fills
  happen within seconds of `since`), at most **3 pages** (Fable 9: it runs inside an entry's
  budget). **At the cap it returns what matched instead of raising** (Fable R2 I5): the
  shortfall then persists into an incident, the fail-closed outcome, instead of a read that
  fails every pass and blocks entries on every symbol. **It filters before it validates** (Fable 4): an entry
  must be a JSON object with a string `order_id`; only those whose `order_id` matches are
  validated as in section 6, so an unrelated activity (another symbol, an equity fill,
  `sell_short`) cannot fail the read. The matches merge with the first read by `id`
  (identical copies collapse; different values raise `BrokerError`).
- **Shortfall.** After a row's read, the engine compares a final status's `filled_qty` with
  the total of the fills read (booked ones included). Short: the row is a shortfall
  candidate and a rate-limited `risk.fills_pending` warning names it. **No in-memory clock**
  (Fable R2 M6): the bound is anchored on the journal, `submitted_at +
  order_resolution_timeout_s` as for type (a). A restart therefore neither delays nor resets
  it; the cost is that a slow-but-normal lag can raise one early incident, which clears
  itself. A read that fails is not a shortfall (it is `failed`, as today).
- **Incident.** In the sync loop's resolver pass only (`_resolve`; `check()` reads but never
  decides, `risk/engine.py` docstring; Fable R2 M5), a shortfall candidate past its bound
  becomes an `OrderResolution` (`action="incident"`, `reason="fills_missing"`,
  `broker_order_id` = the row's). `Ledger._incident` gets a **third guard** for this reason: `incident IS NULL`,
  `settled_at IS NULL`, `broker_order_id` = the decision's, `status` final (the type (a) and
  type (b) guards match neither a linked final row nor an in-memory clock). The row blocks
  entries on its own symbol (D20 (5)); entries on other symbols go on, as for any unsettled
  row. `risk.order_incident_open` reminds every 60 s.
- **It is still read.** `_read` skips incident rows before any broker call today; a
  `fills_missing` row is the exception: it is read like a linked row (`get_order`, then
  `order_fills`) but at most every **30 s** while the incident is open **(builder call;
  Fable 5: a short row read every 2 s costs about 90 requests/min against Alpaca's 200/min)**,
  and it stays in `read.incidents` so its symbol stays blocked. Until the bound it is read
  every pass like any unsettled row. 1.6d's request-rate measurement includes one
  `fills_missing` row.
- **Hold-back (Fable R2 M4):** a `fills_missing` row holds back every later booking on its
  symbol on **every** pass, also on a pass where it was read and booked nothing (`noop`), so
  D20 (10)'s rule "an open incident holds its symbol" stays true as written. Only its own
  update is booked.
- **Its reads fail:** the row lands in `failed` as any linked row whose read fails. It is
  **not** a type (b) candidate (Fable R2 M5): an `OrderNotFound` on it costs no client-id
  lookup and cannot overwrite its incident reason. This joins 1.6d's I1 precondition.
- **It clears itself.** Unlike the other reasons, `_book` does not defer a `fills_missing`
  row: when the fills become visible they are booked, and the unit that settles the row also
  clears `incident` and `incident_at` and publishes an `OrderIncidentCleared` event **(builder
  call for the name)**. The ledger module docstring ("only an operator repair clears it") and
  D20 (10) get a dated note: a `fills_missing` row books and clears itself.
- *Note 2026-12-05 (implementation, departs from this section for `check()`; plan call 14,
  owner 2026-12-05 after the Codex review of PR #46, options (a)+(b)):* an open `fills_missing`
  row is re-read **only by the sync loop** (`sync_orders`), never by `check()`, and after every
  other row and after `_resolve`, with what is left of the sync loop's budget. So "Its reads
  fail: the row lands in `failed`" above holds for the sync loop's `failed` only: a failing or
  hanging re-read no longer makes `check()` reject entries on other symbols or use an entry's
  budget; its own symbol stays blocked (`read.incidents`) and `risk.order_incident_open` keeps
  alerting. A hanging `order_fills` of an ordinary linked row can still use an entry's budget,
  as a hanging `get_order` can (a 1.6d item). Since `check()` no longer reads a flagged row,
  the in-flight update case of 6.2 can only arise in the narrow window between `apply_all`'s
  row read and `apply`; the `ledger.late_fill_after_override` branch is kept as defensive.
- *Note 2026-12-05 (implementation, plan call 3):* the time read sends its upper bound as
  Alpaca's `until` parameter; the server ends the paging there instead of the adapter stopping
  "at the first activity past it", so a foreign activity's `transaction_time` is never parsed.
  The combination (`after` + `until` + `direction=asc` + `page_size` + `page_token`) was probed
  read-only on paper on 2026-12-05 (`docs/alpaca-notes.md`); `until`'s inclusivity is not
  settled and nothing depends on it.
- *Note 2026-12-05 (implementation, plan call 13):* the third guard keeps "status final", and
  `apply_all` applies the pass's resolutions before its updates, so when the first read that
  sees the order final is already past the bound (a restart after downtime), the incident is
  written one pass (2 s) later than the bound.
- *Note 2026-12-05 (implementation review, a held shortfall):* a past-bound shortfall whose own
  update never books (an earlier row holds back its symbol, so its journal status never turns
  final and the third guard never writes the incident) is read at most every 30 s after its
  last successful read, by the sync loop and by `check()` alike: a skipped read is no update,
  so the row still holds its symbol and stays unsettled (fail closed). "Held" means an earlier
  row on the symbol that this pass already leaves held (an open incident, a failed read, a
  candidate without a broker id, or a held row); a shortfall with no such row ahead of it is
  read every pass (also one behind a row that books normally), so one whose booking raises
  keeps failing `check()`, and a row stops being held on the pass after the earlier row
  settles or gets an update. The `risk.order_incident_open` reminder names
  `fills_missing` only for a row whose journal row carries it or that the ledger writes on that
  pass (journal status final); it no longer names a row one pass before the ledger writes it
  (the plan call 13 case), since at that pass such a row cannot be told apart from a held one.
- `repair link` and `repair not-submitted` refuse it. **`repair oversell` accepts it**
  (Fable R2 I3): a `fills_missing` sell whose late or synthetic fills then exceed position +
  dust + allowance is an `oversell` anomaly; the unit rolls back, so the incident stays, and
  without this the row would be stuck. `repair oversell`'s own precondition (the latest
  anomaly is `oversell`) is enough; the row then books as `excess_external`, settles and
  clears the incident.

### 6.2 `repair fills-missing`, sell rows only (D23, owner 2026-12-04: options Aa, then (a))

If the fills never appear, the row stays unsettled for good: a partly filled sell classifies
as `settling`, so the Position Manager never retries the remainder; a buy's coins get no stop,
take-profit or time exit (no journal position) and flatten skips the symbol; either way the
cash check stays skipped and after a restart admission never opens (D21 (2)). Selling coins
by hand at Alpaca does not settle the row.

**Why sells only** (Codex R3 P1, owner option (a)). Settling a row whose fills are missing
means booking them from the order status alone. A sell's fee is USD, estimated per 3.2, and
the cash check bounds any error in it. A buy's fee comes out of the coins, and it cannot be
known: no padding bounds it (Alpaca's per-fill rounding can in the worst case approach the
whole qty), the broker holding cannot give it (an empty journal does not prove an empty
broker, D21 (8)), and a posted `CFEE` cannot be tied to the order (the recorded buy `CFEE`
carries symbol, price, qty and timestamps but no `order_id`, and its `date` is not the
trade date; two buys of a symbol are indistinguishable). A wrong coin fee settles the journal
above the broker, which keeps admission closed. So:

- **A buy row** stays a `fills_missing` incident, and **nothing is written to the journal by
  hand** (Codex R4 P1: hand-inserted fill rows would leave `orders.filled_qty`, the position,
  the cycle and the settlement and incident state inconsistent, and the evidence they need
  may not exist). The runbook defines:
  - **Resolution:** only the fills becoming visible. The running core re-reads the row every
    30 s (6.1); once Alpaca's activities return the fills, the ledger books them through its
    normal path and the incident clears itself. There is no other way out in 1.6b.
  - **Stop condition:** without the fills from Alpaca's API, the operator writes nothing to
    the journal (no SQL, no repair command).
  - **Containment:** the symbol is already blocked for entries and `risk.order_incident_open`
    keeps alerting. The coins are unmanaged (no stop, take-profit or time exit; flatten skips
    the symbol). Do **not** sell them by hand: once the fills are booked, the journal would
    hold a position the broker no longer has, which 1.6b does not resolve. If the risk forces
    a sale anyway, that is an escalated manual reconciliation, not a documented procedure.
  - **Escalation:** ask Alpaca support to make the order's fills visible (or confirm them),
    and record the case against the pre-live item below.
  The event needs Alpaca to omit the fills from both the `order_id` read and the time read;
  1.6d's paper tests show whether it occurs. If it does, a buy recovery path is decided
  before live (PLAN 1.6 row).
- **A sell row** gets the command below.

`autotrader repair fills-missing <row> --evidence "..."`, in the shape of the existing repairs
(core stopped, journal lock, evidence required, `OperatorRepair` audit event, conditional
write; spec 2026-11-10 5):

- **Preconditions:** the row is a sell, its incident is `fills_missing`, it is unsettled, and
  a fresh `get_order` of its broker id (bound to the CLI's broker, as `repair link`'s lookup)
  is final with `filled_qty > 0` and an `avg_fill_price`. A buy row is refused with a pointer
  to the runbook procedure.
- **Write:** the command does not book (repairs never touch fills or positions, as today). It
  flags the row: new column `orders.fills_override` (bool, default false), with the
  `filled_qty` and `avg_fill_price` it read stored in the audit event as evidence.
- **Reading a flagged row** (Codex P2, R3 P2). The engine reads it as in 6.1 and passes the
  status's `avg_fill_price` in `OrderUpdate`. `_read_order` resolves the symbol's asset rules
  **before** the activities read, and for a flagged row a failing `order_fills`, **error or
  timeout**, does not fail the row: the operator authorised booking from the order status,
  so the engine passes the status with no fills and `_book` builds the synthetic fill against
  the fills already **booked** (kept as they are). A failing `get_order` still fails the row
  (the status is the evidence).
- **Booking, in the ledger** (Fable R2 I4). `_book` reads `fills_override` in its own
  transaction (as it reads `incident`) and, after booking the real fills it was given, if
  `u.status` is final and `u.filled_qty > applied` (`applied` = booked + new, exact), adds
  **one synthetic fill**:
  - `fill_id` `override:<broker order id>` (fits 64 chars);
  - `qty = u.filled_qty - applied`;
  - `price` such that all of the row's fills reach `u.filled_qty * avg_fill_price`,
    quantized to 1e-12 (the journal's precision, as `_reprice`); if that is not positive
    (Alpaca's rounded average, amplified by `filled_qty / qty`, can make it so for a small
    shortfall), `avg_fill_price` itself, with a `ledger.override_price_fallback` warning;
  - `ts` = the row's `submitted_at` (Fable R2 I6): market exits fill within seconds of it;
    it orders the fill among the symbol's bookings and can set the position's `closed_at`;
  - fee: the shared fee function (3.2), `fee_estimated` True. It can under-estimate Alpaca's
    per-fill fees by a few cents, so one `CashDiscrepancy` pause is possible after the repair
    (runbook).
  The fill goes through `_sell` like any sell fill: if it exceeds position + dust +
  allowances it is an `oversell`, which `repair oversell` accepts (6.1). The row then
  settles and the incident clears (6.1). If the real fills have appeared meanwhile,
  `u.filled_qty == applied` and no synthetic fill is added.
- **A settled row is never read again** (Fable R2 I1): the sync reads only unsettled rows
  (`repo.unsettled_orders`). Real fills that become visible later are not seen; the synthetic
  fill stands and nothing double counts. Differences between the synthetic fill and the real
  ones surface only in WP 3.1's activity reconciliation.
- **An update already in flight** (Codex P1): `sync_orders()` takes no lock and `check()`
  reads the same unsettled rows (`risk/engine.py`), so one pass can settle the row with the
  synthetic fill while another still carries the real fills it read. In `_book`'s
  transaction, a **settled** row that holds an `override:` fill drops such an update
  (`ledger.late_fill_after_override` warning, outcome `noop`) instead of raising
  `fill_after_settle`; every other settled row keeps the anomaly.
- The runbook gets both (sell: check the order and its activities at Alpaca, then run the
  command; the possible single cash-check pause; late real fills are not booked. Buy: the
  stop, contain, escalate entry above).

This is separate from 1.6d's I1 precondition (a linked row whose `get_order` keeps failing
deterministically), which 1.6d still decides.

## 7. 1.6a follow-ups (PLAN 1.6 row)

- `_parsing` keeps a nested `BrokerError` subclass by type, not by matching `"(request "` in
  its message; it checks `type(tier) is int`.
- A clearer error when `get_order` returns a different id.
- `cli_repair`'s `finally` `aclose` suppresses and logs a warning instead of replacing the
  command's own error.
- A non-2xx dict body without `message` logs no `None` message field.
- Coverage: an off-pattern non-status ack field shows `<withheld`, a 403 with a non-dict body,
  the SDK-message test asserts `__cause__` and that the client closed.
- M8: `repair link`'s `connect()` gets one total deadline (each phase is bounded today, the
  read timeout is per chunk).

## 8. Read-only paper probe (before the implementation plan)

No order. Run against the paper account, raw output git-ignored under `data/spike/`,
sanitized fixture under `tests/fixtures/alpaca/`:

1. `FILL` activities with `order_id` for the 1.6a probe orders: the filter returns exactly
   that order's fills.
2. Paging: `page_size=1`, `direction=asc`, follow `page_token`: no repeats, no gaps,
   empty page at the end.
3. Every crypto `FILL` symbol seen, and the `id` format.
4. The time read of 6.1 (`after`, no `order_id`) returns the same activities for those orders,
   and whether an activity exactly at `after` is included.

Results are recorded in `docs/alpaca-notes.md` as a dated, bounded observation. If a result
contradicts section 6, the spec is revised before the plan.

**Not covered by this probe (owner option Ba, 2026-12-04):** a partly filled, then cancelled
IOC order (does the `order_id` filter return its fills?) and a multi-fill order (does Alpaca
round the coin fee per fill or per order?). Both need real orders. They are recorded as open in
`docs/alpaca-notes.md` and become 1.6d paper acceptance tests, where writes are enabled anyway.
1.6b's design does not depend on either answer: the fallback read and the per-fill ceiling are
built for both outcomes.

## 9. Tests

- `order_fills` against recorded payloads (the existing fixtures and the probe's): mapping,
  fee rule per side and tier, paging (multi-page, exact multiples of 100, the 10-page cap),
  every refusal in section 6; `Fill.order_id` is the requested id.
- Fee bound properties (hypothesis): for any split of a buy into fills, the sum of per-fill
  ceilings >= the per-order ceiling and < it + `n * 1e-9`.
- Ledger: an exit selling `journal qty + k * 1e-9` books with `fee_rounding_qty`, closes,
  and the cash/P&L match; `k > n` (beyond the allowance, no dust) is `oversell`; allowance
  dust then allowance then external in that order, and a symbol with carried dust passes the
  holdings check after its exit; SimBroker (quantum None) stays strict.
- Carried allowance (4.1): a dust close carries the unused allowance; the next exit's
  dust + quantum books with no `oversell`, also when its first fill empties the dust; it is
  never reset: a filled sell while another sell reserves the rest, and an external sell
  cancelled after selling exactly the dust, both keep it (regressions, Codex P2 / R2 P2); an
  external sale consumes it; a close at 0 carries nothing; a multi-fill exit that uses the
  own and the carried pool books both without a negative own allowance (Codex R3 P2).
- Fills that don't show up: the time read filters before it validates (a foreign malformed
  activity is ignored, a malformed match fails), caps at 3 pages and merges; a final shortfall
  is a candidate, a caught-up row is not, and `fills_missing` is emitted 80 s after
  `submitted_at`; the third
  incident guard (and that it refuses a non-final or re-linked row); the time read stops at
  its upper bound and returns the matches at the page cap; the bound counts from
  `submitted_at` across a restart; the incident is raised only by the sync loop; the row is
  re-read at most every 30 s while open, holds its symbol on every pass (also on a `noop`)
  and is never a type (b) candidate; it books when its fills appear and the settling unit
  clears the incident; `repair link`/`not-submitted` refuse it, `repair oversell` accepts it
  after an `oversell` anomaly and the row settles; entries on other symbols are not blocked.
- A `fills_missing` buy row: it stays an unsettled incident with nothing booked across passes
  and restarts while the fills stay missing; when they appear the core books them and the
  incident clears (Codex R4).
- `repair fills-missing`: each refused precondition (a buy row refused with the runbook
  pointer, a non-`fills_missing` row, a non-final or zero-fill status); the flag and audit
  event; the synthetic sell fill built in `_book` (qty from the booked total, also when a
  booked fill is missing from the read; price, its 1e-12 quantization and the non-positive
  fallback; `ts`; fee per 3.2); partial or full arrival of real fills after the repair books
  and settles; a synthetic fill beyond position + dust + allowances is `oversell` and
  `repair oversell` then settles it; a flagged row whose `order_fills` starts failing after
  the incident opened, by an immediate `BrokerError` and by a hang until the deadline, still
  books and settles (rules resolved first), a failing `get_order` does not; no synthetic fill
  when the real ones appeared; a settled row is not read again; the interleaving: one pass
  settles with the override while another's update with real fills reaches `_book`
  afterwards and is a `noop`, while an ordinary settled row keeps `fill_after_settle`.
- Cash check: a single-fill sell off by 1.9 cents is `ok`, 2.1 cents is `discrepancy`;
  n fills scale the tolerance.
- Ledger hardening: each `invalid_fill` case, the in-update duplicate `fill_mismatch`, a
  zero-qty fill no longer reaches `_reprice`.
- Migration up/down for `positions.fee_rounding_qty`, `symbol_dust.rounding_allowance`,
  `fills.fee_estimated`, `orders.fills_override`.
- `risk/` stays at 100 % branch coverage.

## 10. Docs aligned in the implementation PR

PLAN (1.6 row, state line, D23 dated notes, a dated note on D20 (10): a `fills_missing` row
books and clears itself; the 1.6d list gains the partial-IOC and multi-fill paper tests, a
deterministically failing `order_fills` under I1, and a `fills_missing` row in the rate
measurement), `docs/alpaca-notes.md` (probe, fee rule, G10 consequence 3 now implemented as
an upper-bound estimate, the two open questions of section 8), `docs/runbook.md`
(`invalid_fill`, `ledger.fee_rounding`, `risk.fills_pending`, the `fills_missing` incident and
`repair fills-missing`, the 2-cent cash tolerance), the ledger and repair module docstrings,
the 1.5b spec's 1.6 note (section 4.4) via a dated note, code comments that say `order_fills`
lands in 1.6b; the comments the incident and hold-back changes contradict
(`position_manager.py` "waits for the operator, not for the sync loop", the incident deferral
in `ledger.py` `_book`, the incident skip in `engine.py` `_read`; Fable R2 M7).

## 11. Calls made in this spec (for the owner's review)

1. Fee rounded **up per fill** (coin to 1e-9, USD to a cent), always taker.
2. `FeeSchedule.coin_fee_quantum` (Alpaca 1e-9, SimBroker None) carries the bound;
   `OrderUpdate.fee_quantum` hands it to the ledger. *(2026-12-05: implemented as
   `OrderUpdate.fees`, see the note in section 4.)*
3. Allowance per position = quantum x booked base-fee buy fills, applied after carried dust
   (revised after the builder check); absorbed qty in `positions.fee_rounding_qty`; the
   unused part carried with dust in `symbol_dust.rounding_allowance` (Fable).
4. `Fill.fee_estimated`, persisted as `fills.fee_estimated`; an estimated fee is not
   compared on re-read.
5. New anomaly kind `invalid_fill`.
6. `order_fills` caps at 10 pages, the time read at 3; the time read starts 5 min
   (`CREATED_AT_SKEW`) before `submitted_at`. *(2026-12-05: 10 data pages plus one overflow
   check, see the note in section 6.)*
7. M8 is done here, not in 1.6d.
8. `order_fills(order_id, *, since, filled_qty)`; the incident-cleared event's name is left
   to the builder.
9. A `fills_missing` row is re-read at most every 30 s while the incident is open.
10. `repair fills-missing` (sell rows only) flags the row (`orders.fills_override`); the
    ledger builds the one synthetic fill (`override:<broker id>`) in `_book` on the next
    pass, so repairs still never touch fills or positions.
11. The synthetic fill's `ts` is the row's `submitted_at`.
12. The `fills_missing` bound is anchored on `submitted_at`, not an in-memory clock.

Owner decisions (D23, 2026-12-04): fee source option A; missing fills option 1a (fallback
read, `fills_missing` at 80 s); cash tolerance 2 cents per fill; after the Fable review: a
repair command for `fills_missing` (Aa), partial-IOC and multi-fill evidence deferred to 1.6d
paper acceptance (Ba); after the Codex review: the synthetic buy coin fee from the broker
holding when exact, else from `--coin-fee` (option (a)); after the second Codex round:
always from `--coin-fee`, the order's posted `CFEE` (option (b)); after the third Codex
round: the repair covers sell rows only, a buy row gets a manual runbook procedure (a).
