# Entry validation design (WP 1.6c-2)

Date: 2026-12-07. Status: decisions approved by the owner in chat (PLAN D25); this written spec is
in review. Choices made here that D25 does not fix are marked **(builder call)**.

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
  coming (review 2026-10-11, P1);
- does not re-check price age right before the submit, so the gather's own duration (up to
  `io_timeout_s`, 10 s) is unbounded in the price the order was sized from.

SimBroker also applies `min_notional` to sells, including a full close. Alpaca paper accepted market
sells worth about $6, a full close included, so a holding under $10 stays sellable there; the sim
must not refuse what the broker accepts.

## 2. Goals, non-goals, anti-goals

Goals:
- An entry is rejected, with a persisted readable reason, when its quote is older than 10 s, its
  last trade older than 120 s, or either timestamp lies in the future beyond a small skew tolerance.
- The same quote and last-trade ages are re-checked synchronously right before the submit; a late
  failure marks the row `not_submitted`, with no broker call (as the 1.5d-1 late faults do).
- Sizing never spends more than the broker's buying power.
- Alpaca entries below $10 at the limit price are rejected before submission; entries above the
  broker maximum are rejected.
- SimBroker applies the minimum notional to buys only.
- Close/re-entry coordination is pinned by tests.

Non-goals:
- Enabling order writes, measuring the request rate, the shared data/trading budget (all 1.6d).
- A REST quote fallback for held symbols (D18 decision 12, before live).
- Freshness for exits. Exits stay reduce-only and must never be blocked by data age (G1).
- Re-verifying the $10 minimum on live (pre-live, see 9).

Anti-goals (a failure even if it works):
- Any new broker or data request. Buying power comes from the `/account` read the gather already
  makes; ages come from data the feed already holds. The 1.6d rate budget must not grow.
- A freshness rule that can approve an entry when the age is unknown (missing timestamp = reject).
- Moving risk policy into the feed (D11: the feed owns health, the engine owns admission).

## 3. Approaches

1. **Timestamps in the snapshot, pure checks decide (chosen).** `MarketSnapshot` carries the quote's
   and the last trade's timestamps; `check_entry` rejects with the age in the reason; the engine's
   pre-submit re-check runs the same pure helper against the clock. Fits checks 1-11, testable
   without I/O, every rejection persisted with its cause.
2. **The feed filters.** The feed hands out a quote only while fresh; an old one surfaces as "no
   quote or last trade". Less code, but policy moves into the feed and the reason loses the cause.
3. **An engine health fault** like `equity snapshot overdue`. Faults are global and evaluated before
   the market checks, but the age is per symbol and per intent; wrong slot in the check order.

Owner picked 1 (2026-12-07, in chat), and freshness option B: separate bounds, quote tight
(the limit price is built from the ask), last trade looser (it only feeds the price-sanity check
10), both re-checked before the submit.

## 4. Decisions (PLAN D25)

1. Freshness bounds in the profile's `risk` block: `max_quote_age_s: 10`,
   `max_last_trade_age_s: 120`. Required, no default, `> 0`.
2. A timestamp up to 2 s ahead of the engine clock counts as age 0; further ahead rejects.
3. `Account` gains `buying_power` (Alpaca: `non_marginable_buying_power`; SimBroker: cash minus the
   estimated cost of open buys). The cash cap sizes from `min(cash, buying_power)`.
4. `AssetRules.min_notional` is a buy-side minimum, measured at qty x limit price. Alpaca: $10.
   SimBroker applies it to buys only.
5. `AssetRules.max_notional` (optional); Alpaca $200,000. Above it the entry is rejected, not shrunk.
6. Close/re-entry needs no new code: check 5a (unsettled sell) and the journal's open-trade symbols
   (check 5) already block it. Tests pin both.

## 5. Design

### 5.1 What the snapshot carries

`MarketSnapshot` (`risk/types.py`) gains:

- `quote_ts: AwareDatetime | None` — the `Quote.ts` of the quote whose bid/ask are in the snapshot;
- `last_trade_ts: AwareDatetime | None` — the **end** of the 1m bar whose close is `last_trade`
  (`bar.ts + 1 min`), the same convention as the feed's price age (`_observe`).

Price and timestamp must come from the same object, so they can never disagree. The feed gets one
new query, `last_trade(symbol) -> tuple[float, datetime] | None`: close and end of the newest 1m
bar, pending or verified, chosen exactly as `last_price` chooses it today. `RiskMarketView` gains
it; the entry gather uses it instead of `last_price`. `last_price` stays for marking held positions.
**(builder call:** the method name and whether `last_price` is reimplemented on top of it.)

Note on "last trade": it is the newest 1m bar's close, not a trade print; the feed subscribes to no
trades. Crypto bars are sparse, so on a quiet symbol the 120 s bound will reject entries. That is
intended (owner, option B); the rejection reason shows the age, so it is visible in the journal.

### 5.2 The age rule (one pure helper)

A pure function in `risk/checks.py`, used by both `check_entry` and the pre-submit re-check:

```
market_age_faults(market, now, limits) -> tuple[str, ...]
```

For the quote, then the last trade:
- timestamp missing → fault (`"quote timestamp missing"` / `"last trade timestamp missing"`);
- `ts > now + 2 s` → fault (`"quote timestamp 3.1 s ahead of clock"`);
- `now - ts > max_*_age_s` → fault (`"quote 14.2 s old > 10 s"`).

The 2 s tolerance is a module constant (`CLOCK_SKEW_TOLERANCE_S`), not config **(builder call)**.

`check_entry` gains a keyword `now: datetime`. In check 2, right after "no quote or last trade" and
before the crossed/invalid-quote check, it rejects on the first fault. The `stale` flag check stays:
it also covers a disconnected stream.

### 5.3 Which clock reading is `now`

`check()` reads `now` before the gather; the gather can take up to `io_timeout_s`, and it reads the
quote at its end. Measured against the gather's start, a quote that arrived during the gather would
look like it came from the future, and every age would be understated. So the engine reads the
clock **right after** building the `MarketSnapshot` (same synchronous step, no await in between),
and passes that reading to `check_entry` as `now` for the age rule. The gather's `now` keeps its
current uses (snapshot stamp, day boundary, rate counts). **(builder call:** how the second reading
travels, e.g. returned by `_gather_entry` next to the snapshot.)

### 5.4 Pre-submit re-check

In `check()`, the `late` tuple (spec 2026-11-09 6.1) gains `market_age_faults(market, self._clock(),
limits)` on the **snapshot the order was sized from**, not the feed's current quote: the point is
the age of the price in the order. A non-empty result marks the row `not_submitted` and logs
`risk.entry_not_submitted` with the reasons, exactly as the existing late faults do. It stays
synchronous: no await between this read and the submit.

### 5.5 Buying power

- `Account.buying_power: Dec | None`, a required field (no default), `>= 0` when set. `None` means
  "unavailable", and only entries care: `get_account()` also feeds `run core`'s startup broker check
  and the 60 s equity snapshot (HWM, daily-loss baseline, cash check). A bad buying-power field
  must not stop startup or snapshots. That would cost exit management and loss tracking, and exits
  must stay possible (SPEC §0). Builder-check finding 1; settled by that rule, not by an owner
  question.
- Alpaca `get_account`: parse `non_marginable_buying_power` with the existing plain-decimal parser;
  the recorded `/account` fixtures already carry it. Missing, malformed or negative → `None`, with a
  warning log (`broker.buying_power_unavailable`, request id, no values beyond the field). `equity`
  and `cash` keep their current fail-the-read handling.
- Entry gather: `buying_power is None` → reject `"buying power unavailable"` in check 7, before
  sizing (fail closed for entries only).
- SimBroker: `max(cash - _reserved_cash(), 0)`.
- `PortfolioState.buying_power`; check 7's cash cap becomes
  `min(cash, buying_power) / (entry * (1 + taker))`, still reported as `bound_by: "cash"`.
- Cash reconciliation, snapshots and equity keep using `cash` and `equity`.

### 5.6 Minimum and maximum notional

- `AssetRules.min_notional`: docstring says buy-side, measured at qty x limit price (Alpaca's rule).
  Check 7's existing `qty * entry < min_notional` already measures it that way.
- `AssetRules.max_notional: Dec | None = None` (`> 0` when set). Check 7, after the minimum:
  `qty * entry > max_notional` → reject `"notional N above broker maximum M"`.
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

## 6. Config

`strategies/fast_momentum_v1.yaml` `risk:` gains, with comments:

```yaml
  max_quote_age_s: 10                         # D25: entry rejects on a quote older than this
  max_last_trade_age_s: 120                   # D25: and on a last 1m bar ending longer ago
```

`RiskLimits` gains both fields (positive numbers of seconds). The profile hash changes; the learning
loop still has no write path to the block.

## 7. Docs to align (same PR as the code)

- SPEC §4.5 item 2 ("price fresh" → the two age bounds, skew tolerance, pre-submit re-check) and
  item 7 (buying power now used; max notional now modelled; min notional buy-only).
- `risk/checks.py` module docstring (check 2 and 7 contents).
- `broker/alpaca.py` docstring ("`min_notional` stays 0 until WP 1.6c-2").
- `broker/base.py` `AssetRules` and `Account` docstrings; `broker/sim.py` where it describes
  `_validate`.
- `docs/alpaca-notes.md` ("`AssetRules.min_notional` is still `0` for Alpaca" and "irrelevant at
  PoC size" for the max — add a dated note, do not rewrite the probe record).
- PLAN line 5 and the 1.6 row (1.6c-2 done; the stale "spec PR open" and "Next: merge 1.6c-1").

This spec PR itself adds D25 to PLAN and corrects those two stale PLAN lines.

## 8. Tests

Pure (`tests/unit/risk/`, 100 % branch coverage holds):
- each age fault: missing, too old, ahead beyond 2 s, ahead within 2 s (passes), exactly at the
  bound (passes: `>` rejects, `=` does not);
- check order: an old quote with a crossed book reports the age, not the cross;
- buying power below cash bounds the cash cap; above cash, cash bounds it;
- min notional at exactly $10 passes, just below rejects; max notional just above rejects.

Engine (`tests/unit/risk/test_engine.py`):
- a quote that arrives during a slow gather is not reported as "ahead of clock" (5.3);
- the pre-submit re-check: the snapshot's quote ages past 10 s while the gate is awaited → row
  `not_submitted`, no `submit_order` call (injected clock, no wall-clock timing);
- a fresher quote in the feed at submit time does not rescue an old snapshot (5.4).

Broker:
- Alpaca `get_account` parses `non_marginable_buying_power` from the recorded fixture; a missing,
  malformed or negative value yields `buying_power=None` while equity and cash still parse; the
  entry then rejects `"buying power unavailable"`, and the snapshot path is unaffected;
- Alpaca `asset_rules` returns the two notional constants;
- SimBroker: a $6 market sell, and a full close under $10, are accepted; a buy under `min_notional`
  is refused; `buying_power` falls while a buy is open.

Close/re-entry: the three cases in 5.7.

Config: both fields required; `0` and negative refused.

## 9. Follow-ups (not in this WP)

- 1.6d paper acceptance: check that a qty-based IOC limit buy sized right at the cash cap
  (`buying_power / (entry * (1 + taker))`) is accepted. Nobody has measured whether Alpaca reserves
  more than qty x limit for such a buy. The $10 notional order that used about $9.80 hints at a
  buffer for notional orders. A 403 would end the row as `rejected` (not a safety problem). If it
  happens, add a margin on `buying_power`. This matters most on live, where the cash cap binds.
  Builder-check finding 2.

- Before live (Phase 5): re-verify the $10 minimum and the $200k maximum on a live account; the $10
  is one paper sample per symbol.
- If quiet symbols keep tripping `max_last_trade_age_s`, revisit the bound or subscribe to trades;
  the journal's rejection reasons are the evidence.

## 10. Left to the builder

Everything marked **(builder call)**, the exact reason strings (keep the age and the bound in
them), and test fixture shapes.
