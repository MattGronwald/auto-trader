# Alpaca fills and ledger hardening design (WP 1.6b)

Date: 2026-12-04. Status: owner decisions in chat 2026-12-04 (fee source option A; missing
fills option 1a; cash tolerance 2 cents per fill), recorded as PLAN D23; this written spec is
in review. Revised before review after a cold builder check (dust before the rounding
allowance, estimated fees not re-compared, missing fills, cash tolerance). Choices made here that D23 does not fix
are marked **(builder call)**.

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
   incident `fills_missing` (section 6.1).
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
  to 1e-9; sell: USD `net_amount`, rounded to a cent; one record per order in both samples,
  each order had one fill), posted later.

Not verified yet, checked by the read-only probe (section 8): the `order_id` filter on
paper, `page_token` paging with `asc`, and that a `FILL` symbol never comes without the slash.
Whether Alpaca charges the coin fee per fill or per order is not observable on paper without
a multi-fill order and is **not needed** (3.2).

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

## 5. Ledger hardening (1.5b review)

`_book` validates every fill of an update before booking any of them; a failure rolls back
the update as an anomaly (manual pause, as for the existing kinds):

- `fill.order_id` equals the row's broker order id, `fill.symbol` equals `order.symbol`,
  `fill.side` equals `order.side`;
- `qty > 0`, `price > 0`, `fee >= 0`, and for a `base` fee `fee < qty`.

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
**(builder call)**. Reconciling it with the posted `CFEE` is WP 3.1.

`AlpacaBroker.order_fills` already refuses malformed data (section 6), so these checks are the
ledger's own line of defence, independent of the broker, and tested with SimBroker fills.

## 6. `AlpacaBroker.order_fills`

- `GET /v2/account/activities/FILL?order_id=<id>&direction=asc&page_size=100`, then with
  `page_token=<last id>` until a page has fewer than 100 entries. At most 10 pages (1,000
  fills); more raises `BrokerError` **(builder call: our orders are at most a few hundred
  dollars; an order with more fills is not ours to guess about)**. All pages run inside the
  caller's deadline (the engine's `_within`); the transport and its error contract are 1.6a's.
- `_check_order_id(order_id)` before the request (it goes into a query string).
- Each activity must be a JSON object with `activity_type` `FILL`, `order_id` equal to the
  requested id (case-insensitive hex, as `get_order`), `side` `buy`/`sell` (`sell_short` is an
  error), positive plain-decimal `qty` and `price`, an aware `transaction_time`, an `id` that
  matches `^\d{17}::<uuid>$` and fits `fills.broker_fill_id` (64 chars). Anything else raises
  `BrokerError` with the field shown through `diag`, never mapped to a default (D22).
- `symbol` goes through `_safe_symbol` (accepts `BTC/USD` and `BTCUSD`).
- Duplicate ids across pages: identical copies collapse; different ones raise `BrokerError`.
- `ts` is `transaction_time`; `fee`/`fee_asset` per 3.2.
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
  reads the account's `FILL` activities by time (`after = since - 60 s`, since `after`'s
  inclusivity and clock skew are unknown; `direction=asc`, the same paging and 10-page cap),
  keeps those whose `order_id` matches, and merges them with the first read by `id`
  (identical copies collapse; different values raise `BrokerError`). Every activity of the
  time read is validated as in section 6 before filtering, so a malformed foreign fill fails
  the read rather than being skipped.
- **Shortfall clock.** The engine starts a per-row clock when a final status reports more
  `filled_qty` than the fills read return in total (booked ones included), and clears it when
  they catch up. The clock is in memory and restarts with the process **(builder call: a
  restart delays the alert, it never hides the shortfall)**. While it runs, a rate-limited
  `risk.fills_pending` warning names the row.
- **Incident.** At `order_resolution_timeout_s` (80 s) the resolver emits the incident
  `fills_missing` for the row: `risk.order_incident_open` reminders, and the row blocks
  entries on its own symbol (D20 (5)). Entries on other symbols go on: a lagging row blocks
  only its own symbol, as unsettled rows do today.
- **It clears itself.** Unlike the other reasons, `_book` does not defer a `fills_missing`
  row: when the fills become visible they are booked, and the unit that settles the row also
  clears the incident (its own event, **builder call** for the name). `repair link`,
  `repair not-submitted` and `repair oversell` refuse it. No repair command is added; the
  runbook says what to check in the Alpaca activities and to contact Alpaca if the fills
  never appear (as for `unknown_status`, D22 (7)).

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

## 9. Tests

- `order_fills` against recorded payloads (the existing fixtures and the probe's): mapping,
  fee rule per side and tier, paging (multi-page, exact multiples of 100, the 10-page cap),
  every refusal in section 6.
- Fee bound properties (hypothesis): for any split of a buy into fills, the sum of per-fill
  ceilings >= the per-order ceiling and < it + `n * 1e-9`.
- Ledger: an exit selling `journal qty + k * 1e-9` books with `fee_rounding_qty`, closes,
  and the cash/P&L match; `k > n` (beyond the allowance, no dust) is `oversell`; allowance
  dust then allowance then external in that order, and a symbol with carried dust passes the
  holdings check after its exit; SimBroker (quantum None) stays strict.
- Fills that don't show up: the fallback read merges and validates; the clock starts on a
  final shortfall, clears on catch-up, and emits `fills_missing` at 80 s; a `fills_missing`
  row books when its fills appear and the settling unit clears the incident; the repair
  commands refuse it; entries on other symbols are not blocked.
- Cash check: a single-fill sell off by 1.9 cents is `ok`, 2.1 cents is `discrepancy`;
  n fills scale the tolerance.
- Ledger hardening: each `invalid_fill` case, the in-update duplicate `fill_mismatch`, a
  zero-qty fill no longer reaches `_reprice`.
- Migration up/down for `positions.fee_rounding_qty`.
- `risk/` stays at 100 % branch coverage.

## 10. Docs aligned in the implementation PR

PLAN (1.6 row, state line, D23 dated notes), `docs/alpaca-notes.md` (probe, fee rule,
G10 consequence 3 now implemented as an upper-bound estimate), `docs/runbook.md`
(`invalid_fill`, `ledger.fee_rounding`, `risk.fills_pending`, the `fills_missing` incident, the
2-cent cash tolerance), the 1.5b spec's 1.6 note
(section 4.4) via a dated note, code comments that say `order_fills` lands in 1.6b.

## 11. Calls made in this spec (for the owner's review)

1. Fee rounded **up per fill** (coin to 1e-9, USD to a cent), always taker.
2. `FeeSchedule.coin_fee_quantum` (Alpaca 1e-9, SimBroker None) carries the bound;
   `OrderUpdate.fee_quantum` hands it to the ledger.
3. Allowance per position = quantum x booked base-fee buy fills, applied after carried dust
   (revised after the builder check); absorbed qty in `positions.fee_rounding_qty`.
4. `Fill.fee_estimated`; an estimated fee is not compared on re-read.
5. New anomaly kind `invalid_fill`.
6. `order_fills` caps at 10 pages (also for the time read).
7. M8 is done here, not in 1.6d.
8. `order_fills(order_id, *, since, filled_qty)`; the shortfall clock is in memory; the
   incident-cleared event's name is left to the builder.

Owner decisions (D23, 2026-12-04): fee source option A; missing fills option 1a (fallback
read, `fills_missing` at 80 s); cash tolerance 2 cents per fill.
