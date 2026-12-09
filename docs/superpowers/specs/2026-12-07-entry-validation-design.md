# Entry validation design (WP 1.6c-2)

Date: 2026-12-07. Status: decisions approved by the owner in chat (PLAN D25); this written spec is
in review. Choices made here that D25 does not fix are marked **(builder call)**.

Revised 2026-12-07 after the Fable review of PR #52, owner go:
- the quote bound starts at 60 s, not 10 s: Alpaca sends a quote only when the book changes, so
  `Quote.ts` is the last book change, not how current the quote is (owner option A). This WP also
  logs quote and last-trade age on each candidate signal; the final bounds come from that data
  before 1.6d (5.9, 9);
- the pre-submit re-check measures elapsed time on the monotonic clock (5.4);
- held positions are priced under the same last-trade age bound (5.10);
- docs list, fixture claim, `PortfolioState` type, G4 supersession and the late-reason wording
  corrected (5.5, 6, 7).

Revised again 2026-12-07 after the Codex review of PR #52, owner go: "last trade" skips empty
bars (5.1); held-position age is judged in check 8 at the decision, and dust keeps its exception
(5.10); the calibrated bounds are one global pair (9).

## 1. Why

WP 1.6d turns Alpaca paper order writes on. Before that, `RiskEngine.check()` must reject an entry
the broker would refuse, or one priced off data too old to trust. Today it:

- sizes the cash cap from `Account.cash`, while Alpaca checks a crypto buy against
  `non_marginable_buying_power` (SPEC §4.5 item 7 already asks for it);
- applies no minimum notional for Alpaca (`AssetRules.min_notional = 0`), although paper refuses a
  buy worth under $10 at its limit price (403, probe 2026-11-12, `docs/alpaca-notes.md`);
- does not model the broker's maximum notional per order (PLAN G4);
- does not look at how old a price is. `MarketSnapshot` carries no timestamps; the one `stale` flag
  turns false on *either* a fresh quote or a fresh bar, so an old quote passes as long as bars keep
  coming (review 2026-10-11, P1). Held positions are marked the same way;
- does not re-check price age right before the submit, so the gather's own duration (up to
  `io_timeout_s`, 10 s) is unbounded in the price the order was sized from.

SimBroker also applies `min_notional` to sells, including a full close. Alpaca paper accepted market
sells worth about $6, a full close included, so a holding under $10 stays sellable there; the sim
must not refuse what the broker accepts. (Limit sells were not probed, `docs/alpaca-notes.md`; we
send exits as market sells only.)

## 2. Goals, non-goals, anti-goals

Goals:
- An entry is rejected, with a persisted readable reason, when its quote is older than
  `max_quote_age_s` (60 s), its last trade older than `max_last_trade_age_s` (120 s), or either
  timestamp is missing or lies in the future beyond a small skew tolerance.
- The same ages are re-checked synchronously right before the submit. A late failure marks the row
  `not_submitted`, with no broker call, as the 1.5d-1 late faults do. Its reasons go to the log
  (`risk.entry_not_submitted`); the persisted risk decision stays the approval, as today.
- A non-dust held position counts toward exposure only with a last trade within the same bound,
  judged at the entry decision; dust keeps its exception.
- Sizing never spends more than the broker's buying power.
- Alpaca entries below $10 at the limit price are rejected before submission; entries above the
  broker maximum are rejected.
- SimBroker applies the minimum notional to buys only.
- Close/re-entry coordination is pinned by tests.
- Quote and last-trade age are logged on every candidate signal, so the bounds can be set from data
  before 1.6d (admission with `AlpacaBroker` stays closed until then, so no rejection reasons
  accumulate).

Non-goals:
- Enabling order writes, measuring the request rate, the shared data/trading budget (all 1.6d).
- A REST quote fallback for held symbols (D18 decision 12, before live).
- Freshness for exits. Exits stay reduce-only and must never be blocked by data age (G1).
- Re-verifying the $10 minimum on live (pre-live, see 9).
- The feed's far-future quote problem (9): existing behaviour, its own fix.

Anti-goals (a failure even if it works):
- Any new broker or data request. Buying power comes from the `/account` read the gather already
  makes; ages come from data the feed already holds. The 1.6d rate budget must not grow.
- A freshness rule that can approve an entry when the age is unknown (missing timestamp = reject).
- Moving risk policy into the feed (D11: the feed owns health, the engine owns admission).

## 3. Approaches

1. **Timestamps in the snapshot, pure checks decide (chosen).** `MarketSnapshot` carries the quote's
   and the last trade's timestamps; `check_entry` rejects with the age in the reason; the engine's
   pre-submit re-check runs the same pure helper. Fits checks 1-11, testable without I/O, every
   rejection persisted with its cause.
2. **The feed filters.** The feed hands out a quote only while fresh; an old one surfaces as "no
   quote or last trade". Less code, but policy moves into the feed and the reason loses the cause.
3. **An engine health fault** like `equity snapshot overdue`. Faults are global and evaluated before
   the market checks, but the age is per symbol and per intent; wrong slot in the check order.

Owner picked 1 (2026-12-07, in chat), and freshness option B: separate bounds for quote and last
trade, both re-checked before the submit. The first numbers were 10 s / 120 s. After the Fable
review the owner chose option A for the quote: start at 60 s and set the final value from measured
ages before 1.6d. A tight quote bound buys less than it seems: the entry is a marketable IOC limit
that fills at the actual best ask, so an old ask mostly means no fill or a slightly off size, and
check 10 (price sanity) bounds the rest. The rejected alternatives were treating a silent quote
stream as "book unchanged" (more design, relies on Alpaca's send-on-change behaviour holding) and
keeping 10 s (most entries would reject).

## 4. Decisions (PLAN D25)

1. Freshness bounds in the profile's `risk` block: `max_quote_age_s: 60`,
   `max_last_trade_age_s: 120`. Required, no default, `> 0`. Final values set from the candidate
   signal age log before 1.6d (revised 2026-12-07, Fable review, owner option A).
2. A timestamp up to 2 s ahead of the engine clock counts as age 0; further ahead rejects.
3. `Account` gains `buying_power` (Alpaca: `non_marginable_buying_power`; SimBroker: cash minus the
   estimated cost of open buys). The cash cap sizes from `min(cash, buying_power)`. A missing,
   malformed or negative broker value is `None` and rejects entries only.
4. `AssetRules.min_notional` is a buy-side minimum, measured at qty x limit price. Alpaca: $10.
   SimBroker applies it to buys only.
5. `AssetRules.max_notional` (optional); Alpaca $200,000. Above it the entry is rejected, not shrunk
   (supersedes the `broker_max_qty` shrink term in G4).
6. Close/re-entry needs no new code: check 5a (unsettled sell) and the journal's open-trade symbols
   (check 5) already block it. Tests pin both.
7. Held positions are priced only by a last trade within `max_last_trade_age_s` (Fable review),
   judged in check 8 at the decision; dust keeps its exception (Codex review of PR #52).
8. "Last trade" is the newest 1m bar with `volume > 0`; an empty bar never refreshes it (Codex
   review of PR #52, owner go).

## 5. Design

### 5.1 What the snapshot carries

`MarketSnapshot` (`risk/types.py`) gains:

- `quote_ts: AwareDatetime | None` — the `Quote.ts` of the quote whose bid/ask are in the snapshot;
- `last_trade_ts: AwareDatetime | None` — the **end** of the 1m bar whose close is `last_trade`
  (`bar.ts + 1 min`), the same convention as the feed's price age (`_observe`).

Price and timestamp must come from the same object, so they can never disagree. The feed gets one
new query, `last_trade(symbol) -> tuple[float, datetime] | None`: close and end of the newest
**traded** 1m bar, i.e. the newest bar with `volume > 0` among the pending bars and the verified
history (searching the history backwards, not only its last element). `None` when there is no such
bar, which rejects (check 2). `RiskMarketView` gains it; the entry gather and the held-position
pricing (5.10) use it instead of `last_price`. **(builder call:** the method name, and whether
`last_price` is kept, reimplemented on top of it or removed once nothing calls it.)
*(2026-12-09, Codex review of PR #54: the candidates also include the newest traded stream bar that
arrived after its window was finalised. Such a bar is persisted but reaches neither the pending bars
nor the history, so `last_trade` returned an older bar with an age that could still pass. The feed
now keeps, per symbol and minute, the latest late version for `last_trade` only; signals are
unchanged. A finalised minute (in the 1m history, of any volume) wins over a late bar: REST is
authoritative within verification, so it is REST's bar where REST answered, and the stream sends
`bars`, not `updatedBars`, so a same-minute late bar is no newer correction. A late bar counts only
for a minute the history does not hold; an empty late repeat removes that minute's trade and an
earlier late trade is the fallback (Codex re-review). The DB follows the same rule: the late path
fills missing minutes and replaces earlier late versions, never a finalised row; a minute older than
the in-memory window is only inserted if missing. That window is known only after a successful
backfill: after a failed one (the runtime keeps streaming) late bars for minutes this run has not
finalised are insert-only and ignored for `last_trade`, so a restart cannot overwrite finalised
rows. `last_price` keeps the gap.)*

Why traded bars only (Codex review of PR #52, owner go): Alpaca sends bars with no trades (`n: 0`,
`docs/alpaca-notes.md`), and the feed accepts them (`test_zero_volume_bar_is_accepted`). Taking the
newest bar of any kind would let a fresh empty bar refresh the age while the last real trade is much
older; the bound would then measure bar freshness, not trade age. `Bar` keeps `volume` but not `n`,
so `volume > 0` is the evidence of a trade. Bars restored by the backfill keep their volume, so the
rule is the same after a restart. That an `n: 0` bar has volume 0 is assumed, not recorded in a
fixture; the plan confirms it against Alpaca's docs.

Two properties of the data, both visible only as rejection reasons:
- "Last trade" is the newest traded 1m bar's close, not a trade print; the feed subscribes to no
  trades. Crypto bars are sparse, so on a quiet symbol the 120 s bound rejects entries.
- `Quote.ts` is Alpaca's timestamp of the last book change: quotes arrive only on changes (a 65 s
  live probe: BTC 0-4 quotes, ETH 5, SOL 0, `docs/alpaca-notes.md`). An unchanged, still valid book
  therefore ages. The 60 s start value and the measurement in 5.9 are the answer to that.

### 5.2 The age rule (one pure helper)

A pure function in `risk/checks.py`, used by `check_entry`, the pre-submit re-check and the
held-position age in check 8:

```
market_age_faults(market, now, limits) -> tuple[str, ...]
```

For the quote, then the last trade:
- timestamp missing → fault (`"quote timestamp missing"` / `"last trade timestamp missing"`);
- `ts > now + 2 s` → fault (`"quote timestamp 3.1 s ahead of clock"`);
- `now - ts > max_*_age_s` → fault (`"quote 74.2 s old > 60 s"`).

The 2 s tolerance is a module constant (`CLOCK_SKEW_TOLERANCE_S`), not config **(builder call)**.
Check 8 (5.10) needs the last-trade rule alone; how the helper is split for that is a
**(builder call)**.

`check_entry` gains a keyword `now: datetime`. In check 2, right after "no quote or last trade" and
before the crossed/invalid-quote check, it rejects on the first fault. The `stale` flag check stays:
it also covers a disconnected stream.

### 5.3 Which clock reading is `now`

`check()` reads `now` before the gather; the gather can take up to `io_timeout_s`, and it reads the
quote at its end. Measured against the gather's start, a quote that arrived during the gather would
look like it came from the future, and every age would be understated. So the engine reads the
clocks **right after** building the `MarketSnapshot` (same synchronous step, no await in between):
the wall clock (`snap_wall`, passed to `check_entry` as `now`) and the monotonic clock
(`snap_mono`, for 5.4). The gather's `now` keeps its current uses (snapshot stamp, day boundary,
rate counts). **(builder call:** how the readings travel, e.g. returned by `_gather_entry` next to
the snapshot.)

### 5.4 Pre-submit re-check

In `check()`, the `late` tuple (spec 2026-11-09 6.1) gains the age faults of the **snapshot the
order was sized from**, not the feed's current quote: the point is the age of the price in the
order. Elapsed time is measured on the monotonic clock, so a wall-clock step (NTP) between the
gather and the submit cannot understate it:

```
market_age_faults(market, snap_wall + (self._monotonic() - snap_mono), limits)
```

A non-empty result marks the row `not_submitted` and logs `risk.entry_not_submitted` with the
reasons, exactly as the existing late faults do. It stays synchronous: no await between this read
and the submit.

What the bound covers: the age at this re-check. The broker call that follows still opens a fresh
connection (DNS, connect, TLS, `broker/alpaca.py`, D22) within the remaining `io_timeout_s`
budget, so the age when the order reaches Alpaca is at most the bound plus that remainder. Nothing
may queue a submit after the re-check (relevant to the 1.6d request budget work).

### 5.5 Buying power

- `Account.buying_power: Dec | None`, a required field (no default), `>= 0` when set. `None` means
  "unavailable", and only entries care: `get_account()` also feeds `run core`'s startup broker check
  and the 60 s equity snapshot (HWM, daily-loss baseline, cash check). A bad buying-power field
  must not stop startup or snapshots. That would cost exit management and loss tracking, and exits
  must stay possible (SPEC §0). Builder-check finding 1; settled by that rule, not by an owner
  question.
- Alpaca `get_account`: parse `non_marginable_buying_power` with the existing plain-decimal parser.
  Missing, malformed or negative → `None`, with a warning log (`broker.buying_power_unavailable`,
  request id, no values beyond the field). `equity` and `cash` keep their current fail-the-read
  handling. Only one recorded fixture carries the field (`tests/fixtures/alpaca/
  fee_check_cfee_20261014.json`); the mock `ACCOUNT` dict in `tests/unit/broker/alpaca_mock.py`
  does not and gets it, with shape and value taken from that fixture.
- SimBroker: `max(cash - _reserved_cash(), 0)`.
- `PortfolioState.buying_power: Dec | None`. Check 7 rejects `"buying power unavailable"` on `None`
  **before** computing any cap (a `min(cash, None)` would raise out of `check_entry`, which runs
  outside `check()`'s fail-closed `try`). Otherwise the cash cap becomes
  `min(cash, buying_power) / (entry * (1 + taker))`, still reported as `bound_by: "cash"`.
- Cash reconciliation, snapshots and equity keep using `cash` and `equity`.

### 5.6 Minimum and maximum notional

- `AssetRules.min_notional`: docstring says buy-side, measured at qty x limit price (Alpaca's rule).
  Check 7's existing `qty * entry < min_notional` already measures it that way.
- `AssetRules.max_notional: Dec | None = None` (`> 0` when set). Check 7, after the minimum:
  `qty * entry > max_notional` → reject `"notional N above broker maximum M"`. This supersedes G4's
  `broker_max_qty` shrink term (PLAN G4 gets a dated note).
- Alpaca `asset_rules`: `min_notional = Decimal(10)`, `max_notional = Decimal(200_000)`, as named
  constants citing their source. Verify the $200k figure against Alpaca's current docs before
  coding it (CLAUDE.md: don't hard-code broker facts from memory); the $10 is our own paper probe.
- SimBroker `_validate`: apply `min_notional` (and `max_notional` when set) to buys only. Sells,
  including the full close, are checked against `min_qty` only, as today.
- Dust stays defined by `min_qty` alone (`HeldPosition.is_dust`); nothing here changes exits.

### 5.7 Close/re-entry

No code. Tests pin:
- an entry on a symbol whose exit sell is unsettled is rejected by 5a (`"unsettled sell on X"`);
- after the sell settles but while the journal trade is still open, check 5 rejects (journal open
  symbol);
- after both settle, a re-entry on the symbol is approved.

### 5.8 Already covered

"Malformed quote data rejected" (PLAN 1.6c item) is done: the feed's `_accept_quote` and check 2's
bid/ask validation (1.R1a). 1.6c-2 only adds the timestamp rules.

### 5.9 Age measurement on candidate signals

The scanner's `scanner.candidate` log line gains `quote_age_s` and `last_trade_age_s` for the
signal's symbol, measured at publish time from the feed's current quote and last trade (`null`
when missing). The scanner's `MarketView` protocol gains what it needs (`quote`, `last_trade`).
No new requests, no new event fields, no persistence. This runs with `AlpacaBroker` today, while
admission is still closed, so the ages are known before 1.6d. **(builder call:** the exact place;
the log line is the default because candidates are already logged there.)

### 5.10 Pricing held positions

The age is judged at the entry decision, not when the holding is marked (Codex review of PR #52):
`_gather_entry` marks holdings before the awaited `asset_rules` lookup and journal reads, so a mark
119 s old at marking time can be past the bound by check 8.

- `HeldPosition` gains `price_ts: AwareDatetime | None`, the end of the bar its `market_value` came
  from (`None` when unpriced).
- `_held_positions` (`risk/engine.py`) prices a holding with `last_trade` when the feed is not
  stale for the symbol, sets `market_value` and `price_ts` together, and applies no age rule
  itself.
- Check 8 (pure, `now` = `snap_wall` from 5.3, the same reading as the candidate's ages) treats a
  holding as unpriced when `market_value` is `None` **or** its `price_ts` fails the last-trade age
  rule (missing, too old, ahead beyond the skew tolerance). A **non-dust** unpriced holding rejects
  the entry (`"held position X has no current price"`, the age in the reason when that is the
  cause). Dust keeps its exception: unpriced dust, an aged price included, is ignored; priced dust
  still counts (`test_unpriced_dust_is_ignored_and_priced_dust_still_counts`). An unsellable
  remainder on a quiet symbol must not block every entry.
- The pre-submit re-check (5.4) covers the price in the order only; held marks are judged once, at
  check 8. They feed the exposure sum, not the order's price.

Effects: a quiet non-dust held symbol now blocks a further entry. The 60 s equity snapshot also
calls `_held_positions`; it applies no age rule, as today, and its exposure figure stays
informational (falling back to cost basis for an unpriced holding, `_write_snapshot`); nothing reads
it for a limit. Exits never call `_held_positions`.

## 6. Config

`strategies/fast_momentum_v1.yaml` `risk:` gains, with comments:

```yaml
  max_quote_age_s: 60                         # D25: entry rejects on a quote older than this
  max_last_trade_age_s: 120                   # D25: and on a last 1m bar ending longer ago
```

`RiskLimits` gains both fields (positive numbers of seconds). The learning loop still has no write
path to the block. The profile hash changes, so `run core` opens a new strategy row
(`journal/repo.py`, one row per profile hash) and check 11's win-rate evidence restarts from the
prior. Harmless today: there are no Alpaca trades yet.

## 7. Docs to align (same PR as the code)

- SPEC §4.5 item 2 ("price fresh" → the two age bounds, skew tolerance, pre-submit re-check),
  item 7 (buying power now used; max notional now modelled; min notional buy-only) and item 8
  (held positions priced under the last-trade bound); SPEC's profile YAML example (`risk` block
  gains both fields).
- `docs/runbook.md`: the table of entry rejection reasons (new: quote/last-trade age, timestamp
  missing/ahead, buying power unavailable, notional above maximum) and the "Pre-submit re-check"
  paragraph (age faults now among the late reasons).
- `risk/engine.py` module docstring (the late re-check list) and `_held_positions` docstring.
- `risk/checks.py` module docstring (check 2 and 7 contents).
- `risk/types.py`: `MarketSnapshot`, `PortfolioState` and `HeldPosition.market_value` comments
  (and the new `price_ts`); `risk/checks.py` check 8's comment (age judged there, dust exception).
- `core/feed.py`: the `last_price` docstring ("used for marking and price sanity") and the new
  query.
- `core/scanner.py`: the `MarketView` protocol and the candidate log fields.
- `broker/alpaca.py` docstring ("`min_notional` stays 0 until WP 1.6c-2").
- `broker/base.py` `AssetRules` and `Account` docstrings; `broker/sim.py` where it describes
  `_validate`.
- `docs/alpaca-notes.md` ("`AssetRules.min_notional` is still `0` for Alpaca" and "irrelevant at
  PoC size" for the max): a dated note, do not rewrite the probe record.
- PLAN line 5 and the 1.6 row (1.6c-2 done).

This spec PR itself adds D25 to PLAN, the dated G4 note, the far-future quote follow-up on the 1.6
row, and corrects the stale 1.6c-1 lines.

## 8. Tests

Pure (`tests/unit/risk/`, 100 % branch coverage holds):
- each age fault: missing, too old, ahead beyond 2 s, ahead within 2 s (passes), exactly at the
  bound (passes: `>` rejects, `=` does not);
- check order: an old quote with a crossed book reports the age, not the cross;
- buying power `None` rejects before sizing; below cash it bounds the cash cap; above cash, cash
  bounds it;
- min notional at exactly $10 passes, just below rejects; max notional just above rejects.
- check 8 (5.10): a non-dust holding with `price_ts` missing, too old or ahead beyond the
  tolerance rejects; dust is ignored in each of those cases; priced, fresh dust still counts.

Engine (`tests/unit/risk/test_engine.py`, injected clocks, no wall-clock timing):
- a quote that arrives during a slow gather is not reported as "ahead of clock" (5.3);
- the pre-submit re-check: the snapshot's quote ages past the bound while the gate is awaited →
  row `not_submitted`, no `submit_order` call;
- a wall clock stepped back during the gate await does not rescue an aged snapshot (monotonic
  elapsed, 5.4);
- a fresher quote in the feed at submit time does not rescue an old snapshot (5.4);
- held positions (5.10): a non-dust holding whose mark ages past the bound between `_held_positions`
  and check 8 (clock advanced across the awaited `asset_rules`/journal reads) rejects the entry; a
  fresh one is counted; dust with an aged price is ignored and the entry passes.

Feed (`last_trade`, 5.1):
- an empty bar (`volume` 0) newer than a traded bar is skipped: the traded bar's close and end are
  returned;
- a fresh empty bar after a traded bar that is past the bound: the entry rejects on last-trade age;
- only empty bars (or none) → `None`;
- the newest traded bar is found in the verified history when it is not the last element, and
  among pending bars.
- late bars (2026-12-09, Codex review and re-review of PR #54): a late traded bar for a minute the
  history does not hold counts, with its timestamp; a finalised minute (even empty) wins and keeps
  its DB row; an empty late repeat falls back to the earlier late trade; a late bar older than the
  in-memory window only fills a missing DB row; late minutes are pruned and capped.
  A failed startup backfill (history request or DB reload) keeps late bars for minutes this run has not finalised insert-only.

Broker:
- Alpaca `get_account` parses `non_marginable_buying_power`; a missing, malformed or negative value
  yields `buying_power=None` while equity and cash still parse; the entry then rejects
  `"buying power unavailable"`, and the snapshot path is unaffected;
- Alpaca `asset_rules` returns the two notional constants;
- SimBroker: a $6 market sell, and a full close under $10, are accepted; a buy under `min_notional`
  is refused; `buying_power` falls while a buy is open.

Scanner: the candidate log carries both ages, `null` when missing (5.9).

Close/re-entry: the three cases in 5.7.

Config: both fields required; `0` and negative refused.

## 9. Follow-ups (not in this WP)

- **Before 1.6d:** set `max_quote_age_s` and `max_last_trade_age_s` from the `scanner.candidate`
  ages (5.9): one global pair, chosen using the ages measured on every universe symbol (no
  per-symbol limits; that would need a new profile shape). 1.6d paper acceptance must show admitted
  entries on every universe symbol, not only rejections on age.
- 1.6d paper acceptance: check that a qty-based IOC limit buy sized right at the cash cap
  (`buying_power / (entry * (1 + taker))`) is accepted. Nobody has measured whether Alpaca reserves
  more than qty x limit for such a buy. The $10 notional order that used about $9.80 hints at a
  buffer for notional orders. A 403 would end the row as `rejected` (not a safety problem). If it
  happens, add a margin on `buying_power`. This matters most on live, where the cash cap binds.
  Builder-check finding 2.
- **Far-future quote (existing feed behaviour, Fable review):** `_accept_quote` drops only quotes
  older than the stored one, and `_observe` keeps the maximum timestamp. One quote with a
  far-future `t` is stored, then every real quote is refused as "out of order" and the symbol never
  turns stale. After D25 entries on it reject ("ahead of clock"), but the Position Manager's bid
  triggers keep reading the frozen quote. Needs its own fix (e.g. refuse quotes and bars beyond the
  skew tolerance in the feed) before 1.6d.
- Before live (Phase 5): re-verify the $10 minimum and the $200k maximum on a live account; the $10
  is one paper sample per symbol.
- If quiet symbols keep tripping the bounds after 1.6d, revisit them, consider treating a silent
  but connected quote stream as "book unchanged", or subscribe to trades; the journal's rejection
  reasons are the evidence.

## 10. Left to the builder

Everything marked **(builder call)**, the exact reason strings (keep the age and the bound in
them), and test fixture shapes.
