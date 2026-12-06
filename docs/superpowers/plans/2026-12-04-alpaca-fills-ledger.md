# Alpaca Fills and Ledger Hardening (WP 1.6b) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Alpaca fills are booked into the journal as exactly as SimBroker fills: `AlpacaBroker.order_fills`
reads `FILL` activities with an estimated, rounded-up fee; the ledger absorbs the bounded coin-fee
rounding, validates every fill, survives fills that never show up (`fills_missing`, `repair
fills-missing` for sells) and checks cash with a 2-cent-per-fill tolerance. No order reaches Alpaca.

**Architecture:** One pure fee rule in `broker/base.py` is shared by the adapter and the ledger's
synthetic sell fill. `FeeSchedule.coin_fee_quantum` carries the rounding bound from the adapter to
the ledger through `OrderUpdate.fees`. The engine's read step detects a final order whose fills
fall short and, in the sync loop only, raises the self-clearing incident `fills_missing`; the
ledger books and clears it when the fills appear, or books one synthetic sell fill after an
operator's `repair fills-missing`. Four new journal columns persist the allowance, the carried
allowance, the estimated-fee flag and the override flag.

**Tech Stack:** Python 3.12, uv, httpx 0.28 (existing transport), pydantic v2, SQLAlchemy 2 async +
Alembic, structlog, typer, pytest (asyncio_mode=auto, `filterwarnings=error`), hypothesis, ruff,
mypy strict.

**Spec:** `docs/superpowers/specs/2026-12-04-alpaca-fills-ledger-design.md`. Read it first; section
numbers below refer to it. Decisions: PLAN.md D23 and its dated notes. Probe results:
`docs/alpaca-notes.md` "Fill activities probe", fixture `tests/fixtures/alpaca/fills_probe_20261204.json`.

**Status:** written 2026-12-04. Owner review, then the dry run (agent in an isolated worktree,
every task verbatim), then a Fable review, then the plan PR on `wp-1.6b-plan`.
**Revised 2026-12-05 after the dry run** (all 14 tasks done in a worktree, 1715 passed, mypy and
ruff clean, `risk/` 100 %; owner "go" on the three design recommendations, marked "dry run"):
- A: `fills_missing` can be raised one pass (2 s) after the bound, when no earlier pass booked
  the final status (plan call 13; Review Focus 3 corrected).
- B: `ledger.late_fill_after_override` covers only a row that settles between `apply_all`'s row
  read and `apply`; it is kept and tested through `Ledger.apply` (Tasks 10, 11).
- C: `ledger.fee_rounding` is logged after the unit commits, never for a rolled-back unit (Task 4).
- The snippet and expectation fixes are folded into Tasks 1, 3, 4, 5, 7-12.
**Revised 2026-12-05 after the owner's Codex review of PR #46** (four findings, owner "go" on
all, option (a)+(b) for P2-3; marked "Codex"): the shortfall total counts booked qty plus new
fills only (call 5, Task 7); exactly 1,000 fills read one more page before deciding (Task 5); an
open `fills_missing` row is re-read only by the sync loop and after every other row (call 14,
Task 8; departs from spec 6.1 for `check()`); the probe note's sell-fee figures corrected
(`docs/alpaca-notes.md`).
**Revised 2026-12-05 after the second Codex round on PR #46** (three findings, owner "go" on
all, marked "Codex round 2"): the shortfall total takes both terms from one journal snapshot
(`repo.booked_fills`, call 5, Task 7); incident rows are re-read after `_resolve`, so the
resolver's lookups keep their budget (call 14, Task 8); the page cap reads "10 data pages plus
one overflow check" and spec 6 gets a dated note (Global Constraints, Task 14).
**Revised 2026-12-05 after the third Codex round on PR #46** (two findings, owner "go" on both,
marked "Codex round 3"): an incident row whose read the spent budget never started stays
unstamped and due (Task 8); the late-fill race test captures its stale update at the ledger
boundary, since `check()` no longer reads a flagged row, and the branch is called defensive
(Tasks 10, 11).
**Revised 2026-12-05 after a Fable review of this plan** (verdict "ready with fixes", no
critical finding; owner "go" on all, marked "Fable"): `read_order_status` gets its own `risk/`
tests in Task 9 (I1); the `after` + `until` + paging combination was probed read-only on paper
and works (I2, call 3, `docs/alpaca-notes.md` 2026-12-05); the `ledger.fee_rounding` bound is
defined (I3); SPEC.md and the runbook's new log lines join Task 14 (M1, M2); call 13's side
effects are stated and pinned (M3); Task 10's oversell test runs through `repair oversell`
(M4); nits N1-N4 and N6 folded in. N5 (trailer naming the implementing model) is not taken: the
owner's rule is the exact trailer below in every dispatch.

## Global Constraints

- Code is ASCII only (ruff RUF001-003). No `assert` in `src/` (S101). No `eval`/`exec`.
- Per task, in this order: `uv run ruff format`, `uv run ruff check --fix`, `uv run mypy`,
  `uv run pytest`. `risk/` keeps 100 % branch coverage:
  `uv run pytest --cov=autotrader.risk --cov-branch --cov-report=term-missing tests/unit/risk`.
- Every commit is green on its own; a signature change that spans files lands in one task.
- Tests never reach the network (`tests/unit/broker/alpaca_mock.py` `Router`), never assert
  wall-clock timing (inject `te.Clock` / `te.Mono`), close what they open.
- mypy strict: import a name from the module that defines it, not one that re-imports it.
- Commit trailer, exactly: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Money and qty are `Decimal`; DB columns `Money` / `UTCDateTime` (`journal/types.py`).
- Values fixed by the spec (verbatim):
  - fee: buy `ceil(qty * taker_bps / 10_000, 1e-9)` in `base`; sell
    `ceil(qty * price * taker_bps / 10_000, 0.01)` in `quote`; always taker; up per fill (3.2).
  - `coin_fee_quantum`: Alpaca `1e-9` every tier, SimBroker `None` (3.2).
  - `order_fills`: `direction=asc`, `page_size=100`, `page_token` = last id, at most **10 data
    pages plus one overflow check** (a full 10th page reads one more page: empty returns the
    1,000 fills, any entry raises `BrokerError`) (6, dated note in Task 14).
    Activity id `^\d{17}::<uuid>$`, at most 64 chars.
  - time read: `after = since - 5 min`, upper bound `since + 5 min + 10 s`, at most **3 pages**,
    at the cap return the matches (6.1).
  - `fills_missing` at `submitted_at + order_resolution_timeout_s` (80 s); re-read at most every
    **30 s** while open (6.1).
  - cash tolerance `max(2 cents, 2 cents * n_fills)` (5).
  - synthetic fill: id `override:<broker order id>`, price quantized to `1e-12`, `ts` = row's
    `submitted_at` (6.2).
- `orders_enabled` and `can_place_orders()` stay false (1.6d).

## Calls made in this plan (for the owner's review)

1. **`OrderUpdate.fees: FeeSchedule | None`** instead of the spec's `OrderUpdate.fee_quantum`
   (spec 4, builder call): the synthetic sell fill (6.2) needs `taker_bps` as well as the quantum,
   so one field carries both. The quantum is `fees.coin_fee_quantum`.
2. **Fee function:** `estimate_fee(side, qty, price, fees) -> tuple[Decimal, FeeAsset]` in
   `broker/base.py`; constant `COIN_FEE_QUANTUM = Decimal("1e-9")`.
3. **Time read upper bound sent as `until`.** Paging then ends on its own, and a foreign
   activity's `transaction_time` is never parsed, which keeps "filter before validate" whole.
   The spec's "paging stops at the first activity past it" is met by the server. *(Fable I2)*
   The exact combination (`after` + `until` + `direction=asc` + `page_size` + `page_token`) was
   probed read-only on paper on 2026-12-05: one page and `page_size=1` paging both returned
   exactly the window's activities (`docs/alpaca-notes.md`, fixture
   `fills_until_probe_20261205.json`). `until`'s inclusivity is not settled (included with
   `after` set, not in the 12-04 `until`-only sample); nothing depends on it.
4. **`FILLS_LOOKBACK = timedelta(minutes=5)`** and `FILLS_LOOKAHEAD = timedelta(seconds=10)` live
   in `broker/alpaca.py` (the broker does not import `risk/`); a test pins
   `FILLS_LOOKBACK == risk.resolve.CREATED_AT_SKEW`.
5. **Shortfall total** *(revised 2026-12-05, Codex review of PR #46 P2-1; was
   `max(sum read, row.filled_qty)`, which undercounts when the journal holds fill A and the read
   returns only new fill B; *revised again, Codex round 2 P2: both terms come from one journal
   snapshot*)*: the summed qty of the row's booked fills plus the qty of the distinct fills read
   whose ids are not in that snapshot (`repo.booked_fills` -> `{broker_fill_id: qty}`, read only
   for a final status above `row.filled_qty`, after the broker read). `row.filled_qty` (read
   before the broker call) is not a term: the ledger may book a fill in between, and the stale
   total plus a now-booked id would undercount. A final status above that total is a shortfall.
6. **`risk.fills_pending`** is rate-limited per row to once per 60 s (the incident reminder's
   period).
7. **Hold-back:** in `apply_all`, any row with an open incident holds its symbol for the rest of
   the pass, also when its own update settled it in that pass (released on the next 2 s pass).
8. Names: anomaly `invalid_fill`; event `OrderIncidentCleared`; log lines
   `ledger.fee_rounding`, `ledger.override_price_fallback`, `ledger.late_fill_after_override`,
   `ledger.override_without_price`, `risk.fills_pending`, `risk.override_fills_unread`,
   `risk.order_incident_cleared`, `repair.broker_close_failed`; migration `0008`.
9. `ExternalHoldingSold` gains `allowance_consumed: Decimal = 0` so an external sale's last
   quantum is reported as allowance, not as `external_qty` (spec 4.1).
10. A flagged row whose update has no `avg_fill_price` books no synthetic fill and logs
    `ledger.override_without_price` (the repair checked the price; the engine always passes it).
11. `_parsing` follow-up (7): a new private `_Answered(BrokerError)` marks errors that already
    name the request id; `_parsing` passes any `BrokerError` subclass through unchanged and
    appends the request id to a plain `BrokerError` only.
12. `repair` CLI: one total deadline `CONNECT_TIMEOUT_S = 10.0` around `connect()` (M8) for
    `link` and `fills-missing`.
13. *(dry run A)* The incident guard keeps the spec's "status final" clause, and `apply_all`
    applies resolutions before the pass's updates. So when the first read that sees the order
    final is already past the 80 s bound (a restart after downtime, a slow final), the incident
    is written one pass (2 s) later. In normal running an earlier pass has booked the final
    status long before the bound, so there is no delay. Dropping the clause would depart from
    spec 6.1's guard.
14. *(Codex review of PR #46 P2-3, owner 2026-12-05: options (a)+(b); departs from spec 6.1
    "Its reads fail: the row lands in `failed`" for `check()`)* An open `fills_missing` row is
    re-read **only by the sync loop** (`sync_orders`), never by `check()`, and the sync loop reads
    due incident rows **after** every other row **and after `_resolve`** *(Codex round 2 P2: the
    resolver's lookups share the budget, so reading incidents before them could starve a
    linkable pending order)*. So a hanging incident read can use only what is left of the sync
    loop's budget once every other row is read and resolved, and never an entry's. Consequence: a failing incident
    re-read lands in the sync loop's `failed`, but no longer makes `check()` reject entries on
    other symbols; its own symbol stays blocked (`read.incidents`) and
    `risk.order_incident_open` keeps alerting. A hanging `order_fills` of an ordinary linked row
    can still use an entry's budget, as a hanging `get_order` can today: a 1.6d item.

## Review Focus

1. **A time-read page with foreign activities of any shape** (an equity fill, `sell_short`,
   missing `qty`) must not fail the read; only a non-object entry or a non-string `order_id` does,
   and *(Fable N1)* an off-pattern `id` on the last entry of a full page, foreign or not, since it
   becomes the next `page_token`.
   Task 6, `test_the_time_read_ignores_malformed_foreign_activities`.
2. **The journal's broker id is upper-case hex** (set by SQL or an old row) while Alpaca answers
   lower case: the filter matches, and `Fill.order_id` is the requested spelling, so the ledger's
   identity check passes. Task 5, `test_fill_order_id_is_the_requested_spelling`.
3. **A restart while a `fills_missing` row is open or due:** the bound counts from
   `submitted_at`, the 30 s cadence memory is empty, so the row is read on the first pass and
   the incident is raised on the first resolver pass past the bound whose journal row already
   shows the final status (at most one pass later, plan call 13). Task 8,
   `test_a_restart_neither_delays_nor_resets_fills_missing`.
4. **A multi-fill exit that empties the dust with its first fill** and then uses the own and the
   carried allowance: no `oversell`, no negative own allowance. Task 4,
   `test_a_multi_fill_exit_uses_dust_then_own_then_carried_allowance`.
5. **The fee tier differs after a restart while an order is partly booked:** the re-read fill
   has another estimated fee and is not `fill_mismatch`; the booked fee stays. Task 3,
   `test_an_estimated_fee_is_not_compared_on_re_read`.

---

### Task 1: Fee rule, `coin_fee_quantum`, `fee_estimated`, `order_fills` signature

**Files:**
- Modify: `src/autotrader/broker/base.py`, `src/autotrader/broker/sim.py`,
  `src/autotrader/broker/alpaca.py` (`FEE_TIERS`, signature only), `src/autotrader/risk/engine.py`
  (`_read_order` call site), `tests/unit/risk/test_engine.py` (the two `order_fills` overrides,
  `HiddenFillsBroker` and the one near line 1815)
- Test: `tests/unit/broker/test_fees.py` (new), `tests/unit/broker/test_alpaca.py`

**Interfaces:**
- Produces:
  - `FeeAsset = Literal["base", "quote"]`, `COIN_FEE_QUANTUM = Decimal("1e-9")` in `broker/base.py`
  - `FeeSchedule.coin_fee_quantum: Dec | None = Field(default=None, gt=0)`
  - `Fill.fee_estimated: bool = False`
  - `estimate_fee(side: Side, qty: Decimal, price: Decimal, fees: FeeSchedule) -> tuple[Decimal, FeeAsset]`
  - `Broker.order_fills(self, order_id: str, *, since: datetime, filled_qty: Decimal) -> list[Fill]`
    (protocol: keywords required). `SimBroker.order_fills(order_id, *, since: datetime | None = None,
    filled_qty: Decimal | None = None)` ignores both.
  - `FEE_TIERS[t].coin_fee_quantum == COIN_FEE_QUANTUM` for every tier.

- [ ] **Step 1: Write the failing tests** in `tests/unit/broker/test_fees.py`:

```python
from decimal import ROUND_CEILING, Decimal as D

from hypothesis import given, strategies as st

from autotrader.broker.base import COIN_FEE_QUANTUM, FeeSchedule, estimate_fee

T1 = FeeSchedule(maker_bps=D(15), taker_bps=D(25), buy_fee_asset="base", coin_fee_quantum=D("1e-9"))


def test_buy_fee_is_coin_rounded_up_to_1e9() -> None:
    # probe: 0.000118113 BTC at 25 bps -> 2.952825e-7 -> 2.96e-7 (matches the posted CFEE)
    assert estimate_fee("buy", D("0.000118113"), D("82994.2"), T1) == (D("2.96E-7"), "base")


def test_sell_fee_is_usd_rounded_up_to_a_cent() -> None:
    # 0.0002 * 48600 * 0.0025 = 0.0243 -> 0.03 (spec 3.1 sample)
    assert estimate_fee("sell", D("0.0002"), D("48600"), T1) == (D("0.03"), "quote")


def test_a_quote_buy_pays_usd_rounded_up() -> None:
    quote = T1.model_copy(update={"buy_fee_asset": "quote"})
    assert estimate_fee("buy", D("1"), D("10.01"), quote) == (D("0.03"), "quote")


def test_a_fee_already_on_the_quantum_is_not_raised() -> None:
    assert estimate_fee("buy", D("0.00004"), D("1"), T1)[0] == D("1E-7")  # exactly 1e-7


@given(st.lists(st.integers(min_value=1, max_value=10**7), min_size=1, max_size=12))
def test_per_fill_ceilings_bound_the_per_order_fee(parts: list[int]) -> None:
    qtys = [D(p) * D("1e-9") for p in parts]
    per_fill = sum(estimate_fee("buy", q, D(1), T1)[0] for q in qtys)
    per_order = (sum(qtys) * D(25) / D(10_000)).quantize(COIN_FEE_QUANTUM, rounding=ROUND_CEILING)
    assert per_order <= per_fill < per_order + len(qtys) * COIN_FEE_QUANTUM
```

In `tests/unit/broker/test_alpaca.py` add
`test_every_fee_tier_carries_the_coin_fee_quantum` (`all(s.coin_fee_quantum == D("1e-9") for s in
FEE_TIERS.values())`) and *(Fable N6)* `test_the_fee_follows_each_tiers_taker_rate`
(parametrized over `FEE_TIERS`: buy `0.01` BTC -> `ceil(0.01 * taker / 10_000, 1e-9)`, sell
`0.01 @ 50000` -> `ceil(500 * taker / 10_000, 0.01)`; tier 8: `1E-5` and `0.50`), and in `tests/unit/broker/test_sim.py` add
`test_sim_order_fills_ignores_since_and_filled_qty` (same list with and without the keywords).

- [ ] **Step 2: Run** `uv run pytest tests/unit/broker/test_fees.py -q` — FAIL (`ImportError: estimate_fee`).

- [ ] **Step 3: Implement.** `estimate_fee` uses `Decimal.quantize(q, rounding=ROUND_CEILING)`:
  buy with `buy_fee_asset == "base"` -> `qty * taker_bps / 10_000` to `COIN_FEE_QUANTUM`, `"base"`;
  every other case -> `qty * price * taker_bps / 10_000` to `Decimal("0.01")`, `"quote"`. Its
  docstring states the bound (spec 3.2) and *(Fable N3)* that a base fee rounds to the constant
  `COIN_FEE_QUANTUM`, not `fees.coin_fee_quantum`: only Alpaca's schedule and the synthetic sell
  call it, and Alpaca's quantum is that constant. Add the two fields, set `coin_fee_quantum` in
  `FEE_TIERS`, change the protocol and both implementations (Alpaca still raises
  `OrderMethodsUnavailable`), and in `_read_order` call
  `partial(self._broker.order_fills, broker_id, since=row.submitted_at, filled_qty=status.filled_qty)`.
  Update the two test overrides in `test_engine.py` to SimBroker's signature. Existing tests
  this changes (dry run): `test_fee_schedule_follows_account_crypto_tier` (test_alpaca.py)
  expects `coin_fee_quantum=D("1e-9")`; `test_order_fills_is_not_implemented_until_wp_1_6b`
  passes the new keywords (Task 5 replaces it).

- [ ] **Step 4: Run** `uv run pytest -q` and `uv run mypy` — PASS.

- [ ] **Step 5: Commit** `feat(broker): shared rounded-up fee rule and order_fills since/filled_qty`.

---

### Task 2: Journal columns (migration 0008)

**Files:**
- Modify: `src/autotrader/journal/models.py`, `src/autotrader/core/ledger.py` (write
  `fee_estimated` on `FillRow`)
- Create: `src/autotrader/journal/migrations/versions/20261204_0008_fills_ledger.py`
  (`revision = "0008"`, `down_revision = "0007"`)
- Test: `tests/unit/journal/test_db.py`, `tests/unit/core/test_ledger.py`

**Interfaces:**
- Produces (all `nullable=False`):
  - `Position.fee_rounding_qty: Mapped[Decimal]` (Money, default/server_default `0`)
  - `SymbolDust.rounding_allowance: Mapped[Decimal]` (Money, default/server_default `0`)
  - `Fill.fee_estimated: Mapped[bool]` (default False, `server_default=false()`)
  - `Order.fills_override: Mapped[bool]` (default False, `server_default=false()`)

- [ ] **Step 1: Write the failing tests.** `test_migration_matches_models` already compares the
  schema; add `test_downgrade_to_0007_drops_the_fills_ledger_columns` in `test_db.py` (upgrade
  head, downgrade `"0007"`, inspect: none of the four columns exists; upgrade head again: all four
  exist with their defaults on a pre-existing row). In `test_ledger.py` add
  `test_a_fills_estimated_flag_is_persisted`: book an update whose one `Fill` has
  `fee_estimated=True`; the fill row's `fee_estimated` is True; a SimBroker fill's is False.
- [ ] **Step 2: Run** them — FAIL.
- [ ] **Step 3: Implement** the model fields (comment: WP 1.6b, spec section), the migration in
  the shape of `20261110_0007_order_resolver.py` (`batch_alter_table`, `Money()`, `sa.false()`),
  and `fee_estimated=fill.fee_estimated` in `_book`'s `FillRow(...)`.
- [ ] **Step 4: Run** `uv run pytest -q` — PASS.
- [ ] **Step 5: Commit** `feat(journal): columns for fee rounding, estimated fees and fill overrides`.

---

### Task 3: Ledger hardening and the 2-cent cash tolerance

**Files:**
- Modify: `src/autotrader/core/ledger.py`
- Create: `tests/unit/core/test_ledger_alpaca.py` (new test module for Tasks 3, 4, 8, 10)
- Modify: `tests/unit/core/test_ledger.py` (cash tolerance test)

**Interfaces:**
- Produces: `AnomalyKind` gains `"invalid_fill"`; `CASH_TOLERANCE_PER_FILL = Decimal("0.02")`.
- Produces (test harness in `test_ledger_alpaca.py`, used by Tasks 4, 8, 10):
  - fixtures `db_url`, `sessions`, `bus`, `ledger` copied from `test_ledger.py` (4 short fixtures);
  - `Q = D("1e-9")`, `ALPACA = FEE_TIERS[1]`, `BTC = "BTC/USD"`, `T0` (aware UTC);
  - `async def row(sessions, side: str, qty: str, *, broker_id: str, symbol: str = BTC,
    status: str = "new", cycle_id: int | None = None, submitted_at: datetime = T0) -> int`
    (inserts via `repo.insert_order` + `repo.update_order(..., broker_order_id=broker_id)`);
  - `def fill(fid: str, broker_id: str, side: str, qty: str, price: str, *, fee: str | None = None,
    ts: datetime = T0, symbol: str = BTC, estimated: bool = True) -> Fill` (fee and fee asset
    from `estimate_fee(..., ALPACA)` unless `fee` is given);
  - `def upd(row_id: int, status: str, filled: str, *fills: Fill, fees: FeeSchedule | None = ALPACA,
    avg: str | None = None) -> OrderUpdate` (`min_qty=D("0.0001")`).

  `upd` passes `fees=` and `avg_fill_price=`, which Tasks 4 and 10 add to `OrderUpdate`; until
  then it omits them (add the parameters in the task that adds the fields).

- [ ] **Step 1: Write the failing tests** (in `test_ledger_alpaca.py`):

```python
@pytest.mark.parametrize(
    ("change", "detail"),
    [
        ({"order_id": "other"}, "order_id"),
        ({"symbol": "ETH/USD"}, "symbol"),
        ({"side": "sell"}, "side"),
        ({"qty": D(0)}, "qty"),
        ({"price": D(0)}, "price"),
        ({"fee": D(-1)}, "fee"),
        ({"fee": D("0.0002"), "qty": D("0.0001")}, "fee"),  # base fee above qty
    ],
)
async def test_an_impossible_fill_is_invalid_fill_and_books_nothing(ledger, sessions, change, detail):
    r = await row(sessions, "buy", "0.0001", broker_id="b1")
    bad = fill("f1", "b1", "buy", "0.0001", "100").model_copy(update=change)
    assert await ledger.apply(upd(r, "filled", "0.0001", bad)) == "anomaly"
    # LedgerAnomaly kind == "invalid_fill", detail contains `detail`; no fill row; paused


async def test_one_bad_fill_rolls_back_the_good_ones_of_the_update(ledger, sessions): ...
    # two fills, the second invalid: zero fill rows, order.filled_qty == 0


async def test_one_id_twice_with_other_values_in_one_update_is_fill_mismatch(ledger, sessions): ...
    # fill("f1", qty "0.0001") and fill("f1", qty "0.0002") -> "anomaly", kind fill_mismatch


async def test_an_estimated_fee_is_not_compared_on_re_read(ledger, sessions):  # Review Focus 5
    r = await row(sessions, "buy", "0.0002", broker_id="b1")
    first = fill("f1", "b1", "buy", "0.0001", "100")
    assert await ledger.apply(upd(r, "partially_filled", "0.0001", first)) == "applied"
    again = first.model_copy(update={"fee": first.fee + Q})  # tier changed after a restart
    second = fill("f2", "b1", "buy", "0.0001", "100", ts=T0 + timedelta(seconds=1))
    assert await ledger.apply(upd(r, "filled", "0.0002", again, second)) == "applied"
    # f1's booked fee is the first one


async def test_an_exact_fee_is_still_compared(ledger, sessions): ...
    # same as above with estimated=False -> "anomaly", kind fill_mismatch
```

In `test_ledger.py` replace `test_the_tolerance_is_a_cent_per_fill` (it pins the old 1-cent
rule) with `test_the_cash_tolerance_is_two_cents_per_fill`, modelled on
`test_cash_explained_by_booked_fills_is_ok`: after one booked sell fill, broker cash off by
`0.019` -> `"ok"`, off by `0.021` -> `"discrepancy"`; with three booked fills `0.059` -> `"ok"`.

Existing tests the identity check breaks (dry run): `_sell_row` in `test_ledger.py` inserts a
sell row without a broker id, so the six tests that book fills on it become `invalid_fill`. Give
`_sell_row` a broker id (`repo.update_order(..., broker_order_id="sell-1")`) and build its fills
with that `order_id`; the tests' assertions stay as they are.

- [ ] **Step 2: Run** `uv run pytest tests/unit/core/test_ledger_alpaca.py -q` — FAIL.
- [ ] **Step 3: Implement** in `_book`, before the `booked` lookup:
  - `_check_fill(order: Order, fill: Fill) -> str | None` (module function; returns the failed
    rule as text, e.g. `"fill f1: side buy != sell"`): `fill.order_id == order.broker_order_id`,
    `fill.symbol == order.symbol`, `fill.side == order.side`, `qty > 0`, `price > 0`, `fee >= 0`,
    and `fee <= qty` when `fee_asset == "base"`. The first failure of any fill of `u.fills` raises
    `_Anomaly("invalid_fill", text)` before anything is booked.
  - De-duplicate `u.fills` by id first: an identical copy collapses, a different copy raises
    `_Anomaly("fill_mismatch", f"fill {id} differs within one update")`.
  - `_same(row, fill)` leaves the fee out when `fill.fee_estimated`.
  - `check_cash` tolerance: `max(CASH_TOLERANCE_PER_FILL, CASH_TOLERANCE_PER_FILL * len(rows))`.
  - Docstrings: the module docstring's anomaly list and `_reprice` (qty > 0 is now guaranteed;
    no new guard).
- [ ] **Step 4: Run** `uv run pytest -q` — PASS (the existing in-update duplicate test,
  `test_the_same_fill_twice_in_one_update_is_booked_once`, still passes: identical copies).
- [ ] **Step 5: Commit** `feat(ledger): validate fills, compare estimated fees loosely, 2-cent cash tolerance`.

---

### Task 4: The fee-rounding allowance and its carried pool

**Files:**
- Modify: `src/autotrader/risk/types.py` (`OrderUpdate.fees`), `src/autotrader/risk/engine.py`
  (`_read_order` sets it), `src/autotrader/core/ledger.py` (`_sell`, `_maybe_close`,
  `_external_sale`, `ExternalHoldingSold`)
- Test: `tests/unit/core/test_ledger_alpaca.py`, `tests/unit/risk/test_engine.py`

**Interfaces:**
- Consumes: `FeeSchedule.coin_fee_quantum` (Task 1), the Task 2 columns.
- Produces:
  - `OrderUpdate.fees: FeeSchedule | None = None` (None for local finals); the engine sets
    `fees=self._broker.fee_schedule()` on every broker-read update.
  - `ExternalHoldingSold.allowance_consumed: Decimal = Decimal(0)`.
  - `async def _own_allowance(session, position: Position, quantum: Decimal | None) -> Decimal`
    = `quantum * n - position.fee_rounding_qty`, `n` = booked fill rows with `side == "buy"` and
    `fee_asset == "base"` of orders whose `position_id == position.id`; `0` for `quantum` None. It
    flushes the session first, so fills added in the same unit count.

- [ ] **Step 1: Write the failing tests** (`test_ledger_alpaca.py`). Each opens a position with
  Alpaca buy fills (`estimated=True`, `fees=ALPACA`), then sells. Expected values:

```python
async def test_an_exit_selling_one_quantum_more_books_it_as_fee_rounding(ledger, sessions):
    # buy 0.0002 @100 in one fill: fee 5E-7, position qty 0.0001995
    # exit sells 0.000199501 (journal qty + 1e-9, the broker's holding), status filled
    # -> "applied"; position closed, qty 0, fee_rounding_qty == Q, no anomaly,
    #    realized_pnl == sum of cash effects; log `ledger.fee_rounding` own="0.000000001"
    #    carried="0" bound="0.000000001" (values as `str(_norm(x))`; fields position_id, own,
    #    carried, bound), logged once, after the commit


async def test_fee_rounding_is_not_logged_for_a_rolled_back_unit(ledger, sessions):
    # dry run C: one update whose first sell fill uses 1e-9 of allowance and whose second fill
    # is an oversell -> "anomaly", no `ledger.fee_rounding` record, fee_rounding_qty still 0


async def test_beyond_the_allowance_without_dust_is_oversell(ledger, sessions):
    # one buy fill (n = 1), exit sells journal qty + 2e-9 -> "anomaly", kind oversell


async def test_dust_is_consumed_before_the_allowance(ledger, sessions):
    # symbol_dust BTC qty 3e-9; position (one buy fill); exit sells journal + 4e-9
    # -> dust 0, dust_consumed 3e-9, fee_rounding_qty 1e-9


async def test_a_symbol_with_carried_dust_passes_the_holdings_check_after_its_exit(ledger, sessions):
    # as above, then repo.symbol_dust_balances / the admission holdings comparison
    # (journal open qty + dust <= broker qty 0) holds: open 0, dust 0


async def test_a_dust_close_carries_the_unused_allowance(ledger, sessions):
    # two buy fills (n = 2), exit leaves 0.00005 (< min_qty 0.0001) -> position closes with dust
    # -> symbol_dust.qty 0.00005, rounding_allowance 2e-9


async def test_the_next_exit_uses_the_carried_allowance(ledger, sessions):
    # carried rounding_allowance 2e-9 + dust 0.00005; new position (one buy fill, n = 1);
    # exit sells journal + dust + 3e-9 -> applied; own 1e-9, carried 2e-9 (allowance 0 left)


async def test_a_multi_fill_exit_uses_dust_then_own_then_carried_allowance(ledger, sessions):
    # Review Focus 4: first sell fill = journal qty + all of the dust; second fill = 2e-9
    # with n = 1 and carried 1e-9 -> applied; fee_rounding_qty == 1e-9 (never above Q*n),
    # rounding_allowance 0


async def test_the_carried_allowance_is_never_reset(ledger, sessions):
    # (a) a filled sell while another sell row on the symbol is unsettled keeps it
    # (b) an external sell that sells exactly the dust and is cancelled keeps it


async def test_an_external_sale_consumes_the_carried_allowance(ledger, sessions):
    # dust 0.00005 + carried 1e-9, external sell (no position) of 0.00005 + 1e-9:
    # ExternalHoldingSold dust_consumed 0.00005, allowance_consumed 1e-9, external_qty 0


async def test_a_close_at_zero_carries_nothing(ledger, sessions): ...
async def test_sim_fees_get_no_allowance(ledger, sessions): ...
    # same as the first test with fees=QUOTE-like schedule (coin_fee_quantum None) -> oversell
async def test_an_excess_external_row_takes_the_allowance_before_the_external_part(ledger, sessions): ...
    # excess_external row selling journal + 1e-9 + 0.001 -> external_qty 0.001, fee_rounding_qty 1e-9
```

In `test_engine.py` add `test_sync_updates_carry_the_fee_schedule` (every broker-read update of a
sync pass has `fees == sim.fee_schedule()`, a local final has `fees is None`).

- [ ] **Step 2: Run** them — FAIL.
- [ ] **Step 3: Implement.** `_sell(..., quantum: Decimal | None)` replaces its excess branch with
  this order (spec 4, 4.1); `quantum = u.fees.coin_fee_quantum if u.fees else None`:

```python
rest = excess
dust = await session.get(SymbolDust, position.symbol)
from_dust = min(rest, dust.qty if dust else _D0); rest -= from_dust
own = min(rest, await _own_allowance(session, position, quantum)); rest -= own
carried = min(rest, dust.rounding_allowance if dust else _D0); rest -= carried
if rest > 0 and not order.excess_external:
    raise _Anomaly("oversell", f"sells {excess} beyond the open qty, carried dust "
                   f"{dust.qty if dust else _D0}, rounding allowance {own + carried}")
# write: dust.qty -= from_dust, dust.rounding_allowance -= carried (dust.updated_at = now),
# position.dust_consumed += from_dust, position.fee_rounding_qty += own, position.qty = 0,
# fill_row.external_qty = rest (0 unless excess_external); if own or carried, append
# (position.id, own, carried, bound) to unit.fee_rounding (logged after the commit)
```

  *(dry run C)* `_Unit` gains `fee_rounding: list[tuple[int, Decimal, Decimal, Decimal]]`;
  `_sell` gets the unit passed in. `bound` *(Fable I3)* is the position's total own allowance,
  `quantum * n` (not what is left of it). `Ledger.apply` logs one `ledger.fee_rounding` (info;
  `position_id`, `own`, `carried`, `bound` as `str(_norm(...))`) per entry only when
  `publish_tx` returned an event and `unit.error is None`, so a rolled-back or anomalous unit
  logs nothing.

  The anomaly detail must stay the same for the same input (the repeat check compares it).
  `_maybe_close(..., quantum)`: when it writes a remainder to `symbol_dust`, it also adds
  `await _own_allowance(...)` to `rounding_allowance` (new row or existing). `_external_sale`
  consumes `min(sold - consumed, dust.rounding_allowance)` after the dust and reports it as
  `allowance_consumed`; `external_qty = sold - consumed - allowance`. Docstrings of `_sell`,
  `_maybe_close`, `_external_sale` and the module say where the allowance applies and that it is
  never reset.
- [ ] **Step 4: Run** `uv run pytest -q` plus the `risk/` coverage command — PASS, 100 %.
- [ ] **Step 5: Commit** `feat(ledger): bounded coin-fee rounding allowance, carried with dust`.

---

### Task 5: `AlpacaBroker.order_fills` by order id

**Files:**
- Modify: `src/autotrader/broker/alpaca.py`, `tests/unit/broker/alpaca_mock.py` (a `fills_probe()`
  loader), `tests/unit/broker/test_alpaca.py` (replace
  `test_order_fills_is_not_implemented_until_wp_1_6b`)
- Test: `tests/unit/broker/test_alpaca_fills.py` (new)

**Interfaces:**
- Consumes: `estimate_fee`, `Fill.fee_estimated` (Task 1).
- Produces:
  - `AlpacaBroker.order_fills(order_id, *, since, filled_qty) -> list[Fill]`, sorted by
    `(ts, fill_id)`. This task reads by `order_id` only; Task 6 adds the fallback.
  - `FILLS_PATH = "/account/activities/FILL"`, `FILLS_PAGE_SIZE = 100`, `FILLS_MAX_PAGES = 10`,
    `_ACTIVITY_ID = re.compile(r"[0-9]{17}::[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}")`
  - `def _activity_fill(self, raw: object, order_id: str, rid: str | None) -> Fill` (validates one
    activity that belongs to `order_id`; used by Task 6).
  - `def _merge(fills: Iterable[Fill]) -> list[Fill]` (identical ids collapse, different values
    raise `BrokerError("alpaca fill activity <id> differs between reads")`).
  - `alpaca_mock.fills_probe() -> dict[str, Any]` (the fixture file).

- [ ] **Step 1: Write the failing tests** in `test_alpaca_fills.py` (Router routes
  `GET /v2/account/activities/FILL`; assert the query of each recorded request):

```python
async def test_order_fills_maps_the_recorded_buy(): ...
    # fixture fills_by_order_id[...0001]: one Fill, symbol "BTC/USD", side buy, qty 0.000118113,
    # price 82994.2, fee 2.96E-7 "base", fee_estimated True, ts 2026-10-11T10:06:56.916636Z,
    # fill_id == activity id; query: order_id=<id>, direction=asc, page_size=100, no page_token


async def test_order_fills_returns_both_fills_of_the_two_fill_sell(): ...
    # ...0004: two fills, USD fees per fill rounded up to the cent, in transaction order


async def test_order_fills_pages_until_a_short_page(): ...
    # page 1: 100 activities, page 2: 3 -> 103 fills; second request page_token = page 1's last id


async def test_an_exact_multiple_of_100_ends_on_an_empty_page(): ...
    # 100, then [] -> 100 fills, 2 requests


async def test_exactly_1000_fills_are_returned(): ...
    # Codex PR #46 P2-2: 10 full pages, then an empty 11th -> 1000 fills, 11 requests
async def test_more_than_1000_fills_is_a_broker_error(): ...
    # 10 full pages, then an 11th with 1 entry -> BrokerError naming the request id, 11 requests


async def test_fill_order_id_is_the_requested_spelling():  # Review Focus 2
    # request with the id upper-cased; activity carries lower case -> Fill.order_id is upper


@pytest.mark.parametrize("field, value", [
    ("activity_type", "CFEE"), ("order_id", "<another uuid>"), ("side", "sell_short"),
    ("qty", "0"), ("qty", 0.5), ("price", "-1"), ("transaction_time", "2026-10-11T10:06:56"),
    ("id", "123::x"), ("id", "1" * 17 + "::" + "a" * 60), ("symbol", "BTC-USD"),
])
async def test_a_malformed_activity_is_a_broker_error(field, value): ...
    # BrokerError naming the request id; for the string cases (activity_type, order_id, side,
    # id, symbol) the raw value is not in the message. Not asserted for the numeric cases: the
    # mock's request id `rid-1` contains "-1" and "0" (dry run).


async def test_a_non_list_body_or_non_object_entry_is_a_broker_error(): ...
async def test_order_fills_checks_the_order_id_before_any_request(): ...  # "../x" -> no request
async def test_duplicate_ids_across_pages_collapse_and_different_ones_raise(): ...
async def test_a_slashless_symbol_is_normalised(): ...  # "BTCUSD" -> "BTC/USD"
```

- [ ] **Step 2: Run** `uv run pytest tests/unit/broker/test_alpaca_fills.py -q` — FAIL.
- [ ] **Step 3: Implement.** `_check_order_id(order_id)` first. Loop: `self._http.get(FILLS_PATH,
  FILLS_PATH, order_id=order_id, params={...})` with `page_token` from page 2 on; `_body` for the
  status; the body must be a list, each entry a dict. Page ends: `len(page) < 100` stops. *(Codex
  PR #46 P2-2)* A full 10th page proves at least 1,000 fills, not more: read one more page; empty
  -> return the 1,000; any entry -> raise `BrokerError(f"alpaca order_fills: more than 1000 fills
  for one order (request {rid})")` without validating it. `_activity_fill` checks inside `_parsing("order_fills", rid)`:
  `activity_type == "FILL"`, `order_id.lower() == requested.lower()`, `side in ("buy", "sell")`,
  `qty`/`price` via `_positive`, `transaction_time` via `_aware`, `id` a str matching
  `_ACTIVITY_ID` with `len <= 64`, symbol via `_safe_symbol`; fee via
  `estimate_fee(side, qty, price, self._fees)`; `Fill(order_id=<requested>, fee_estimated=True)`.
  Update the module docstring's `order_fills` sentence.
- [ ] **Step 4: Run** `uv run pytest -q` — PASS.
- [ ] **Step 5: Commit** `feat(alpaca): order_fills from FILL activities with estimated fees`.

---

### Task 6: The time read for fills that don't show up

**Files:**
- Modify: `src/autotrader/broker/alpaca.py`
- Test: `tests/unit/broker/test_alpaca_fills.py`

**Interfaces:**
- Consumes: `_activity_fill`, `_merge` (Task 5).
- Produces: `FILLS_LOOKBACK = timedelta(minutes=5)`, `FILLS_LOOKAHEAD = timedelta(seconds=10)`,
  `FILLS_TIME_MAX_PAGES = 3`, `def _rfc3339(at: datetime) -> str` (UTC, `...Z`, microseconds).
  `order_fills` runs the time read when the `order_id` read sums to less than `filled_qty`.

- [ ] **Step 1: Write the failing tests:**

```python
async def test_a_short_order_id_read_falls_back_to_the_time_read(): ...
    # order_id read: [] ; filled_qty 0.000118113; time read page: the 0001 activity plus a
    # foreign one -> one Fill (the match). Second request params: direction=asc, page_size=100,
    # after = since - 5 min, until = since + 5 min + 10 s (both `...Z`), no order_id


async def test_the_time_read_merges_with_the_order_id_read(): ...
    # order_id read returns fill A, time read returns A (identical) and B -> [A, B]
async def test_a_time_read_copy_with_other_values_is_a_broker_error(): ...


async def test_the_time_read_ignores_malformed_foreign_activities():  # Review Focus 1
    # foreign entries: {"order_id": <other>, "side": "sell_short"}, an equity fill with
    # symbol "AAPL", one without qty -> ignored; the match is returned
async def test_a_non_object_entry_or_non_string_order_id_fails_the_time_read(): ...
async def test_a_malformed_matching_activity_fails_the_time_read(): ...


async def test_the_time_read_stops_at_three_pages_and_returns_the_matches(): ...
    # three full pages of foreign activities, one match on page 2 -> [match], exactly 4
    # requests (1 order_id + 3 time), no exception
async def test_no_time_read_when_the_order_id_read_is_complete(): ...  # exactly 1 request


def test_the_lookback_is_the_resolvers_created_at_skew() -> None:
    assert FILLS_LOOKBACK == CREATED_AT_SKEW  # risk.resolve


def test_the_lookahead_is_the_engines_io_budget() -> None:  # Fable N2
    default = inspect.signature(RiskEngine.__init__).parameters["io_timeout_s"].default
    assert FILLS_LOOKAHEAD == timedelta(seconds=default)
```

- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement.** Params `after=_rfc3339(since - FILLS_LOOKBACK)`,
  `until=_rfc3339(since + FILLS_LOOKBACK + FILLS_LOOKAHEAD)`, `direction=asc`, `page_size=100`,
  `page_token` from page 2 on (the last entry's `id`, which must be a str matching
  `_ACTIVITY_ID`, else `BrokerError`). Filter each entry: not a dict or `order_id` not a str ->
  `BrokerError`; `order_id.lower() != requested.lower()` -> skip; else `_activity_fill`. Stop at a
  short page or after 3 pages (no raise). `_merge` both reads. Docstring: the fallback, its bounds
  and that `until` carries the upper bound (plan call 3).
- [ ] **Step 4: Run** `uv run pytest -q` — PASS.
- [ ] **Step 5: Commit** `feat(alpaca): bounded time read for fills missing from the order_id read`.

---

### Task 7: Shortfall detection and the `fills_missing` incident

**Files:**
- Modify: `src/autotrader/risk/resolve.py` (`IncidentReason`), `src/autotrader/risk/types.py`
  (`OrderResolution.broker_order_id` doc), `src/autotrader/risk/engine.py`
  (`_Read.shortfalls`, `_read`, `_read_order`, `_resolve`), `src/autotrader/core/ledger.py`
  (`_incident` third guard)
- Test: `tests/unit/risk/test_fills_missing.py` (new), `tests/unit/core/test_ledger_alpaca.py`

**Interfaces:**
- Produces:
  - `IncidentReason` gains `"fills_missing"` (fits `String(24)`).
  - `_Read.shortfalls: list[Order]`; `RiskEngine._fills_pending_logged: dict[int, float]`.
  - `OrderResolution(action="incident", reason="fills_missing", broker_order_id=<row's>, at=now)`,
    emitted by `_resolve` only.
  - `_read_order` resolves asset rules **before** `order_fills` (needed by Task 11).
- Test harness in `test_fills_missing.py`: `import tests.unit.risk.test_engine as te`,
  `import tests.unit.risk.test_resolver as tr`; fixtures `db_url`, `sessions`, `gate` and `r` as in
  `tests/unit/core/test_repair.py`; a SimBroker subclass:

```python
class Fills(SimBroker):
    """Hides, fails or hangs `order_fills` per broker order id."""
    hidden: set[str]; failing: set[str]; hanging: set[str]   # set in __init__
    async def order_fills(self, order_id, *, since=None, filled_qty=None):
        if order_id in self.hanging: await asyncio.Event().wait()
        if order_id in self.failing: raise BrokerError("fills read failed")
        return [] if order_id in self.hidden else await super().order_fills(order_id)
```

- [ ] **Step 1: Write the failing tests** (`test_fills_missing.py`; an entry via `r.entry()` that
  fills, its broker id added to `hidden` before the first sync):

```python
async def test_a_final_shortfall_warns_and_raises_no_incident_before_the_bound(): ...
    # sync_at(10): row unsettled, incident None, log risk.fills_pending (once per 60 s mono)
async def test_fills_missing_is_raised_80_s_after_submitted_at(): ...
    # sync_at(2) books the final status; sync_at(79): no incident; sync_at(80): incident
    # "fills_missing", OrderIncident event, risk.order_incident_open logged
async def test_a_first_final_read_past_the_bound_raises_one_pass_later(): ...
    # plan call 13: no pass before sync_at(90); sync_at(90): status booked, no incident row
    # yet, though that pass's SyncResult already carries the incident resolution (Fable M3:
    # risk.order_incident_open may name it one pass early); sync_at(92): incident written
async def test_check_reads_but_never_raises_fills_missing(): ...
    # r.engine.check(...) at +120 s: rejected (BTC unsettled), row incident still None
async def test_a_caught_up_row_is_no_candidate(): ...  # fills visible again before 80 s: settles
async def test_a_read_that_omits_a_booked_fill_but_brings_the_rest_is_no_candidate(): ...
    # Codex PR #46 P2-1: a GTC order (as in the non-final test) fills A, a pass books A; then
    # it fills B and is canceled (final, A + B); the read returns only B (A hidden by id).
    # Past the bound: no fills_missing resolution in the SyncResult, no OrderIncident event,
    # B booked, row settled
async def test_a_read_that_omits_a_booked_fill_and_a_new_one_is_a_candidate(): ...
    # same, but the read returns nothing new while A + B is final -> shortfall, incident at 80 s
async def test_a_fill_booked_during_the_broker_read_is_no_shortfall(): ...
    # Codex round 2 P2: the row has A booked; the order is final with A + B and the read returns
    # A and B. A stub broker's order_fills books B through the ledger (Ledger.apply with an
    # update carrying B) before it returns, so the engine's row snapshot (filled = A) is stale
    # while the journal holds A and B. Past the bound: no shortfall, no risk.fills_pending, no
    # fills_missing resolution (with row.filled_qty + unbooked read qty it would be A < A + B)
async def test_booked_fills_maps_each_fill_id_to_its_qty(): ...  # repo, two fills, other row's excluded
async def test_a_non_final_shortfall_is_no_candidate(): ...
    # partially_filled with lag. Not via r.entry(): entries are IOC, so a partial fill ends
    # canceled (final). Submit a GTC limit buy on the sim and journal it linked (dry run).
async def test_a_failing_read_is_failed_not_a_shortfall(): ...  # failing -> SyncResult.failed
async def test_entries_on_other_symbols_go_on(): ...  # ETH entry approved while BTC is an incident
```

In `test_ledger_alpaca.py`: `test_the_fills_missing_guard` — the resolution writes only when the
row has no incident, is unsettled, has that broker id and a final status; each of the four
violated (incl. a re-linked row with another broker id, and status `new`) writes nothing.

- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement.** Add `async def booked_fills(session, order_row_id: int) ->
  dict[str, Decimal]` to `journal/repo.py` (`broker_fill_id -> qty` of the row's fill rows, one
  query). In `_read`, after a successful `_read_order`: if `update.status in FINAL` and
  `update.filled_qty > row.filled_qty`, read the row's booked fills (outside any `wait_for`, as
  every journal read) and compute `seen = sum(booked.values()) + sum(qty of distinct fills read
  whose id is not in booked)` (plan call 5; one snapshot, never `row.filled_qty`); if `seen < update.filled_qty`, append the row to `read.shortfalls` and log `risk.fills_pending` (warning; `order_row`,
  `broker_order_id`, `filled_qty`, `seen_qty`) at most once per 60 s per row on `self._monotonic`.
  In `_resolve`, for each shortfall row with `now >= row.submitted_at +
  self._resolution_timeout`, append the incident resolution and add it to `incidents`. In
  `Ledger._incident`, `r.reason == "fills_missing"` takes the guard `incident IS NULL`,
  `settled_at IS NULL`, `broker_order_id == r.broker_order_id`, `status IN FINAL` (no clock, no
  type (a) clause). Engine module docstring: the shortfall path (spec 6.1). Prune
  `_fills_pending_logged` to unsettled rows each pass.
  *(Fable M3)* Call 13's side effects, stated in the `_resolve` comment and the D23 note
  (Task 14): on the delayed pass `_resolve` already lists the row in `incidents` (the reminder
  can name it one pass before the ledger writes it) and Task 8's cadence stamp is set (pruned by
  the next `_read` if no incident was written). If the row's own update never books because an
  earlier row holds its symbol, its journal status never turns final, so no incident is raised;
  the earlier row's own failure or incident is what the operator sees.
  *Note 2026-12-05 (implementation review, supersedes the two side effects above):* the
  reminder names `fills_missing` only for a row that is final in the journal (the ledger writes
  it on that pass), so it no longer names a row one pass early; and a past-bound shortfall's
  stamp is kept while the row has no incident, so a held row (behind an earlier row on its
  symbol that the pass already leaves held: an open incident, a failed read, a candidate
  without a broker id, or a held row) is read at most every 30 s after its last successful read (by `check()` too) instead
  of on every pass; an unheld one is read every pass (spec 6.1 note).
- [ ] **Step 4: Run** `uv run pytest -q` plus the `risk/` coverage command — PASS, 100 %.
- [ ] **Step 5: Commit** `feat(risk): fills_missing incident for final orders whose fills stay missing`.

---

### Task 8: Living with `fills_missing`: re-read, hold-back, self-clearing

**Files:**
- Modify: `src/autotrader/risk/engine.py` (`_read`), `src/autotrader/core/ledger.py`
  (`apply_all`, `_book`, `OrderIncidentCleared`), `src/autotrader/core/position_manager.py`
  (comment at `_alert_unsettled`)
- Test: `tests/unit/risk/test_fills_missing.py`, `tests/unit/core/test_repair.py`

**Interfaces:**
- Produces:
  - `RiskEngine._fills_missing_read_at: dict[int, float]` (monotonic time of the last read attempt);
    `FILLS_MISSING_REREAD_S = 30.0` in `engine.py`.
  - `class OrderIncidentCleared(LedgerEvent)`: `order_row_id: int`, `reason: str`,
    `broker_order_id: str | None`.

- [ ] **Step 1: Write the failing tests** (`test_fills_missing.py`, starting from an open
  `fills_missing` row; advance `r.mono.t` and `r.clock.now` together):

```python
async def test_an_open_fills_missing_row_is_read_at_most_every_30_s(): ...
    # spy on get_order calls for its id: one read at the incident pass, none at +2..+28 s,
    # one at +30 s; the row is in read.incidents (SyncResult reaches the ledger with no update
    # for it on the skipped passes) and in the first risk.order_incident_open line (the
    # reminder itself repeats only every 60 s)
async def test_it_holds_its_symbol_on_every_pass_also_on_a_noop(): ...
    # a later BTC sell row (journaled, fills visible) stays unbooked while the incident is open
async def test_its_fills_appearing_book_settle_and_clear_the_incident(): ...
    # remove from hidden, advance 30 s: fills booked, settled, incident/incident_at None,
    # OrderIncidentCleared event, log risk.order_incident_cleared; next pass books the later row
async def test_a_buy_row_stays_open_with_nothing_booked_while_fills_stay_missing(): ...
    # five passes over 200 s and a restart (tr Rig.restart()): no fill, no position, unsettled
async def test_check_never_reads_an_open_fills_missing_row(): ...
    # plan call 14 (a): due row; r.engine.check(ETH intent): no get_order/order_fills call for
    # its id, the ETH entry is approved; the BTC entry is rejected (incident blocks BTC)
async def test_a_hanging_incident_reread_does_not_starve_a_healthy_order(): ...
    # Codex PR #46 P2-3, two symbols: a due BTC fills_missing row whose order_fills hangs
    # (`hanging`) and an unsettled ETH order with visible fills whose row id is higher than
    # BTC's (so row order alone would read BTC first). Engine io_timeout_s=0.05 and a still
    # te.Mono (as in Task 11). One sync_orders pass: the ETH update is in the result and books,
    # the BTC row is in `failed`. (check() is covered by the test above: it never reads it.)
async def test_a_hanging_incident_reread_does_not_starve_the_resolver(): ...
    # Codex round 2 P2: a due BTC fills_missing row whose order_fills hangs, and an ETH pending
    # row without broker id (type (a)) whose order exists on the sim under its client id, past
    # the link bound. Engine io_timeout_s=0.05; a te.Mono that advances by the time each awaited
    # call spent (the hang moves it to the deadline), so a spent budget is visible. One
    # sync_orders pass: a `link` resolution for the ETH row is in the result (the resolver ran
    # before the incident read), the BTC row is in `failed`, its incident reason unchanged
async def test_a_spent_budget_leaves_unattempted_incident_reads_due(): ...
    # Codex round 3 P2: a fresh engine (as after a restart, nothing stamped) with two open
    # fills_missing rows: BTC's order_fills hangs; ETH (higher row id) has its fills visible.
    # Engine io_timeout_s=0.05, a te.Mono that advances by the time each awaited call spent.
    # Pass 1: both rows in `failed`, only BTC stamped, no broker call for ETH. Pass 2 (+2 s):
    # no read for BTC (not due), ETH read: fills book, settled, incident cleared
async def test_its_failing_read_is_failed_and_never_a_type_b_candidate(): ...
    # get_order raises OrderNotFound for its id: in SyncResult.failed, no start_clock, no
    # get_order_by_client_id call, incident reason unchanged
async def test_a_restart_neither_delays_nor_resets_fills_missing():  # Review Focus 3
    # (a) restart at +60 s, sync_at(80) on the new rig -> incident raised
    # (b) restart with the incident open -> the row is read on the first pass of the new rig
async def test_a_fills_missing_sell_oversell_is_repaired_by_repair_oversell(): ...
    # late fills exceed position + dust + allowance (coins bought outside the journal on the
    # sim: 0.05 BTC, above the minimum notional) -> oversell anomaly, incident stays;
    # prepare_oversell/commit; next pass books excess_external, settles, clears the incident
```

In `test_repair.py`: `test_link_and_not_submitted_refuse_a_fills_missing_row` (both
`RepairRefused`). This one pins existing behaviour and already passes before Step 3 (`link`
accepts only `LINKABLE_INCIDENTS`, `not-submitted` only rows without a broker id).

- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement.**
  - `_read(deadline)` reads no incident row: an incident row is added to `read.incidents` as
    today, and a due `fills_missing` row (no attempt recorded or `mono - last >= 30.0`) is also
    appended to a new `_Read.due_incidents: list[Order]`. *(Codex round 2 P2)* `sync_orders`
    becomes `read = await self._read(deadline)`, `result = await self._resolve(read, deadline)`,
    then `return await self._reread_incidents(read.due_incidents, result, deadline)`: the due
    rows are read with `_read_order` **after every other row and after the resolver's lookups**
    (plan call 14 (b)); per row, in row order: *(Codex round 3 P2)* if `self._monotonic() >=
    deadline`, the row goes to `failed` **unstamped** (no read was attempted, so it stays due
    for the next pass, as a spent budget fails an ordinary row); otherwise record the attempt,
    then read (a read that started and hangs stays stamped and waits 30 s). The method returns
    `result` with
    their updates appended to `updates` and their failures to `failed`. `_sync` (`check()`)
    ignores `due_incidents`, so `check()` never reads them (call 14 (a)). *(dry run)* `_resolve` records `mono` for the row when it emits
    the `fills_missing` incident: that pass already read it, so the next read is 30 s later.
    After a restart nothing is recorded, so the first pass reads it (Review Focus 3). Its failures (`OrderNotFound`, `UnknownOrderStatus`, any `Exception`)
    go to the sync loop's `result.failed` only (plan call 14: `check()` never sees them), never to
    `read.candidates`, never `_status_unknown`. Its successful
    update goes to `result.updates`, not to `shortfalls`. Prune the dict to open `fills_missing` rows.
  - `apply_all`: after a row with `row.incident is not None` was applied (any outcome), add its
    symbol to `held` (plan call 7).
  - `_book`: defer only `order.incident not in (None, "fills_missing")`. When the unit settles a
    `fills_missing` row: `order.incident = None`, `order.incident_at = None`, append
    `OrderIncidentCleared(...)`; `apply` logs `risk.order_incident_cleared` (info) after commit.
  - Comments that this falsifies (spec 10): the ledger module docstring ("only an operator
    repair clears it"), the `_book` deferral comment, the engine docstring's "Incident rows are
    skipped by the read", the `_read` docstring, `position_manager.py` `_alert_unsettled`.
- [ ] **Step 4: Run** `uv run pytest -q` plus the `risk/` coverage command — PASS, 100 %.
- [ ] **Step 5: Commit** `feat(risk,ledger): re-read fills_missing rows slowly; book and clear on arrival`.

---

### Task 9: `repair fills-missing` (sell rows) and the repair CLI follow-ups

**Files:**
- Modify: `src/autotrader/core/repair.py`, `src/autotrader/risk/engine.py`
  (`read_order_status`), `src/autotrader/cli_repair.py`
- Test: `tests/unit/core/test_repair.py`, `tests/unit/test_cli_repair.py`

**Interfaces:**
- Produces:
  - `Action = Literal["link", "not_submitted", "oversell", "fills_missing"]`;
    `StatusRead = Callable[[str], Awaitable[OrderStatus]]`.
  - `async def prepare_fills_missing(sessions, row_id: int, read_status: StatusRead) -> RepairPlan`
    with `after == {"fills_override": True}` and `broker_view == {"order_id", "status",
    "filled_qty", "avg_fill_price"}` (JSON strings).
  - `async def read_order_status(broker: Broker, order_id: str, *, timeout_s: float) -> OrderStatus`
    in `risk/engine.py` (`asyncio.wait_for(broker.get_order(order_id), timeout_s)`).
  - `BUY_FILLS_MISSING = "a buy row with missing fills is not repairable: follow
    docs/runbook.md, 'A buy order whose fills are missing'"` in `core/repair.py` (it raises it).
  - CLI `autotrader repair fills-missing ORDER_ROW --evidence ... [--yes] [--config]`;
    `CONNECT_TIMEOUT_S = 10.0` in `cli_repair.py`.

- [ ] **Step 1: Write the failing tests** (`test_repair.py`, journal rows set up directly):

```python
async def test_fills_missing_flags_a_sell_row_and_records_the_status(): ...
    # final canceled, filled 0.0005, avg 100 -> fills_override True, OperatorRepair action
    # fills_missing with broker_view, no fill or position touched
@pytest.mark.parametrize("case", ["buy", "no_incident", "other_incident", "settled",
                                  "not_final", "zero_fill", "no_avg_price", "read_fails"])
async def test_fills_missing_refusals(case): ...
    # buy -> message == BUY_FILLS_MISSING; read_fails -> "broker read failed: ..."
async def test_fills_missing_commit_refuses_a_row_changed_since_prepare(): ...
```

In `test_cli_repair.py`: `test_fills_missing_reads_the_status_and_closes_the_broker`,
`test_a_connect_that_hangs_is_refused_after_the_deadline` (a fake `connect_broker` awaiting an
unset event; `CONNECT_TIMEOUT_S` patched to 0.01; exit 1, "refused: broker lookup failed:
TimeoutError"), `test_a_failing_aclose_is_logged_not_raised` (the command's own outcome is kept;
`repair.broker_close_failed` warning). *(Fable I1)* In `tests/unit/risk/test_resolver.py`, next
to the `read_order_by_client_id` tests (around line 1044), add
`test_read_order_status_returns_the_brokers_status`,
`test_read_order_status_propagates_a_broker_error` and
`test_read_order_status_times_out` (a hanging `get_order`, `timeout_s=0.01` -> `TimeoutError`),
so `risk/` stays at 100 % at this commit. Existing: `test_help_lists_the_three_commands` lists
`fills-missing` too (rename it `test_help_lists_the_repair_commands`).

- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement.** `prepare_fills_missing` uses `_row` (unsettled), then: side `sell`
  else `RepairRefused(BUY_FILLS_MISSING)`; `incident == "fills_missing"` and a broker id; the read
  (exceptions -> `RepairRefused("broker read failed: <type>: <msg>")`, `CancelledError`
  propagates); status in `("filled", "canceled", "rejected")`, `filled_qty > 0`,
  `avg_fill_price is not None`. In `cli_repair.py` one helper
  `async def _with_broker(settings, connect_broker, use: Callable[[Broker], Awaitable[RepairPlan]]) -> RepairPlan`
  wraps `connect_broker` in `asyncio.wait_for(..., CONNECT_TIMEOUT_S)` and closes in `finally`
  with `aclose` errors suppressed and logged `repair.broker_close_failed`; `link` and
  `fills_missing` both use it. `_show` titles the view "broker order found by client id:" for
  `link` and "broker order status:" for `fills_missing`. Docstrings of both modules list the
  command (spec 6.2: sell rows only, a flag, booking happens in the ledger).
- [ ] **Step 4: Run** `uv run pytest -q` plus the `risk/` coverage command — PASS, 100 %.
- [ ] **Step 5: Commit** `feat(repair): fills-missing for sell rows; bounded connect and safe close`.

---

### Task 10: The synthetic sell fill in the ledger

**Files:**
- Modify: `src/autotrader/risk/types.py` (`OrderUpdate.avg_fill_price`),
  `src/autotrader/core/ledger.py` (`_book`)
- Test: `tests/unit/core/test_ledger_alpaca.py`

**Interfaces:**
- Consumes: `Order.fills_override` (Task 2), `estimate_fee` (Task 1), `OrderUpdate.fees` (Task 4).
- Produces: `OrderUpdate.avg_fill_price: Dec | None = None`.

- [ ] **Step 1: Write the failing tests** (a sell row with `incident="fills_missing"`,
  `fills_override=True`, over an open position from Alpaca buys):

```python
async def test_a_flagged_row_books_one_synthetic_fill_for_the_shortfall(): ...
    # nothing booked; upd(r, "canceled", "0.0005", avg="100") -> one fill
    # "override:<broker id>", qty 0.0005, price 100, ts = submitted_at, fee/fee_asset ==
    # estimate_fee("sell", 0.0005, 100, ALPACA), fee_estimated True; settled; incident cleared
async def test_the_synthetic_price_completes_the_rows_notional(): ...
    # booked real fill 0.0002 @ 101; final 0.0005 avg 100.4 -> synthetic qty 0.0003,
    # price ((0.0005 * 100.4) - 0.0002 * 101) / 0.0003 quantized to 1e-12
async def test_qty_counts_from_the_booked_total_when_a_booked_fill_is_missing_from_the_read(): ...
async def test_a_non_positive_price_falls_back_to_the_average(): ...  # warning logged
async def test_no_synthetic_fill_when_the_real_fills_arrived(): ...  # filled == applied
async def test_real_fills_arriving_partly_after_the_repair_book_and_the_rest_is_synthetic(): ...
async def test_a_synthetic_fill_beyond_the_position_is_oversell_and_repair_oversell_settles_it(): ...
    # Fable M4 (spec 9): the synthetic fill exceeds position + dust + allowances -> "anomaly",
    # kind oversell, incident stays; prepare_oversell + commit; the next apply books the
    # excess as external, settles, clears the incident, ExternalHoldingSold reported
async def test_the_override_never_builds_a_fill_on_a_buy_row(): ...
    # Fable N4: a buy row with fills_override set by SQL -> invalid_fill anomaly, nothing booked
async def test_a_flagged_update_without_avg_price_books_no_fill(): ...
    # -> "applied" (the status still moves to canceled), no fill row, unsettled,
    # ledger.override_without_price logged
async def test_a_late_update_after_the_override_settled_is_a_noop(): ...
    # settle by override; then `ledger.apply(...)` (directly, not apply_all: apply_all reads
    # only unsettled rows and never hands a settled row's update to apply; dry run B) with a
    # real fill -> "noop", ledger.late_fill_after_override (a defensive branch since call 14:
    # no engine path produces an update for a flagged row outside the sync loop, Codex round 3); an ordinary settled row with a new
    # fill stays fill_after_settle (existing test still passes)
```

- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** in `_book` after `new` and `applied` are computed: if
  `order.fills_override` and `u.status in FINAL` and `u.filled_qty > applied`: if
  `u.avg_fill_price is None` log and skip; else build the synthetic `Fill` (qty `u.filled_qty -
  applied`; price `((u.filled_qty * avg) - booked and new notional) / qty` quantized to
  `Decimal("1e-12")`, or `avg` with `ledger.override_price_fallback` when not positive; `ts =
  order.submitted_at`; fee from `estimate_fee("sell", qty, price, u.fees)`; `u.fees` None,
  `order.broker_order_id` None or `order.side != "sell"` (Fable N4) ->
  `_Anomaly("invalid_fill", ...)`, never `assert` (S101)),
  append it to `new` and set `applied = u.filled_qty`. For a settled row: when `new` is
  non-empty and a booked `broker_fill_id` starts with `"override:"`, log
  `ledger.late_fill_after_override` and return None. Its comment says when it runs (dry run B):
  only for a row that settled after `apply_all` read the unsettled rows and before this unit,
  or a direct `apply`; `apply_all` itself skips rows that are already settled. Since plan call 14
  only the sync loop reads a flagged row, so no engine path delivers such a stale update: the
  branch is defensive (Codex round 3). Docstring: the
  override path (spec 6.2).
- [ ] **Step 4: Run** `uv run pytest -q` — PASS.
- [ ] **Step 5: Commit** `feat(ledger): synthetic sell fill for an operator-flagged fills_missing row`.

---

### Task 11: The engine reads a flagged row from its status

**Files:**
- Modify: `src/autotrader/risk/engine.py` (`_read_order`)
- Test: `tests/unit/risk/test_fills_missing.py`

**Interfaces:**
- Consumes: `OrderUpdate.avg_fill_price` (Task 10), `Fills` test broker (Task 7).
- Produces: every broker-read `OrderUpdate` carries `avg_fill_price=status.avg_fill_price`.

- [ ] **Step 1: Write the failing tests** (an exit row that becomes `fills_missing`, then
  `prepare_fills_missing` + `commit` with the core's engine, then passes):

```python
async def test_a_flagged_row_settles_from_the_status_alone(): ...
async def test_a_flagged_row_settles_when_order_fills_raises(): ...  # failing
async def test_a_flagged_row_settles_when_order_fills_hangs_to_the_deadline(): ...
    # hanging; this rig's engine is built with te.make_engine_(..., io_timeout_s=0.05) and a
    # te.Mono that stays put, so `_within` gives the hang 0.05 s; rules were resolved before
    # the fills read; risk.override_fills_unread logged; row settled
async def test_a_flagged_row_whose_get_order_fails_stays_failed(): ...
async def test_a_settled_row_is_not_read_again(): ...  # no get_order for it on later passes
async def test_a_stale_real_fill_update_after_the_override_settled_is_ignored(): ...
    # dry run B, revised Codex round 3: check() never reads a flagged row (call 14), so the
    # stale update is captured at the ledger boundary. With the row flagged, make its fills
    # visible and `captured = await r.engine._read_order(row, row.broker_order_id, {},
    # deadline)`; assert captured.fills holds the real fill id; hide the fills again. A
    # sync_orders pass settles the row by override (the `override:<id>` fill is booked). Then
    # (a) `apply_all(SyncResult(updates=(captured,)))` -> the row is skipped (no longer
    # unsettled), nothing booked, no pause; (b) `ledger.apply(captured)` -> "noop",
    # ledger.late_fill_after_override, no pause
```

- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement.** In `_read_order`, after the rules: when `row.fills_override`, an
  `Exception` from the `order_fills` call (a `TimeoutError` from `_within` included) logs
  `risk.override_fills_unread` (warning, `order_row`, `error` type name) and continues with no
  fills; otherwise as before. Pass `avg_fill_price`. `get_order` failures are unchanged.
- [ ] **Step 4: Run** `uv run pytest -q` plus the `risk/` coverage command — PASS, 100 %.
- [ ] **Step 5: Commit** `feat(risk): book a flagged fills_missing row past a failing fills read`.

---

### Task 12: 1.6a follow-ups in the adapter and transport

**Files:**
- Modify: `src/autotrader/broker/alpaca.py`, `src/autotrader/broker/alpaca_http.py`
- Test: `tests/unit/broker/test_alpaca.py`, `tests/unit/broker/test_alpaca_http.py`

**Interfaces:**
- Produces: `class _Answered(BrokerError)` (an error whose message already names the request id).

- [ ] **Step 1: Write the failing tests:**
  - `test_a_boolean_crypto_tier_is_refused` (`crypto_tier: true` -> `BrokerError`; today it maps
    to tier 1) and `test_a_string_crypto_tier_is_refused` (`"1"`).
  - `test_get_order_for_another_id_says_so` (message contains "another order" and the request id,
    not the response id).
  - `test_parsing_keeps_a_broker_error_subclass_by_type` (an `OrderNotFound` whose message lacks
    "(request " passes `_parsing` unchanged, type and text).
  - `test_a_non_2xx_without_message_logs_no_message_field` (dict body `{}` and a non-dict body:
    the `alpaca.http` record has no `message` key).
  - `test_an_off_pattern_ack_field_is_withheld_in_the_mismatch_log` (ack `side` = 70 chars:
    `alpaca.ack_mismatch` field shows `<withheld: 70 chars>`).
  - `test_a_403_with_a_non_dict_body_is_rejected_without_message` (`OrderRejected`,
    "<no message>").
  - extend `test_a_transport_error_text_is_not_echoed_by_connect` (in `test_alpaca.py`):
    `__cause__ is None` and both clients closed.
- [ ] **Step 2: Run** — FAIL: the boolean tier, another-order, subclass-by-type and
  no-message-field tests. The string tier, off-pattern ack and 403 non-dict tests already pass
  (coverage pins); the `__cause__` extension passes too.
- [ ] **Step 3: Implement.** `_parsing`: `except BrokerError as e: if type(e) is not BrokerError:
  raise` (unchanged) else append the request id. `order_state`'s two contradictions, the ack
  mismatch and the new "another order" error raise `_Answered`. Existing tests that assert
  `type(e.value) is BrokerError` for those errors (3 tests, 23 parametrized cases in
  `test_alpaca.py`, dry run) expect `_Answered`; tests that only use `pytest.raises(BrokerError)`
  stay. In `connect`, inside
  `_parsing("account", rid)`: `if type(tier) is not int: raise ValueError(...)`. In `_send`, add
  `message=` only when the body is a dict that has `"message"`. Docstrings of `_parsing` and the
  module updated.
- [ ] **Step 4: Run** `uv run pytest -q` — PASS.
- [ ] **Step 5: Commit** `fix(alpaca): 1.6a follow-ups (tier type, error typing, log fields, coverage)`.

---

### Task 13: Engine-level acceptance with the real adapter

**Files:**
- Modify: `tests/integration/test_alpaca_engine.py`

**Interfaces:**
- Consumes: everything above; `alpaca_mock.Router`, `fills_probe()`.

- [ ] **Step 1: Write the tests** (engine + ledger + `AlpacaBroker` on a `Router`, as the
  module's existing tests build them):
  - `test_a_recorded_buy_books_with_its_estimated_coin_fee`: a linked buy row for fixture order
    `...0001` (qty = its `filled_qty`); routes `GET /v2/orders/{id}` (fixture order) and the
    activities read -> one sync pass books one fill, `fee == 2.96E-7`, `fee_estimated` True,
    position qty `0.000118113 - 0.000000296`, row settled, no pause.
  - `test_an_exit_of_the_brokers_holding_books_the_rounding_quantum`: then a sell row of
    `position qty + 1e-9`, filled, its activity synthesised -> settled, `fee_rounding_qty == 1e-9`,
    no anomaly; cash check over both fills with Alpaca-like cash (USD fee one cent lower than
    estimated) is `ok`.
  - `test_a_short_activities_read_falls_back_and_books`: the order_id read returns `[]`, the time
    read returns the fill -> booked.
- [ ] **Step 2: Run** `uv run pytest tests/integration/test_alpaca_engine.py -q` — PASS (these
  pin behaviour built in Tasks 1-11; a failure is a bug in those tasks, fix it there).
- [ ] **Step 3: Commit** `test(integration): Alpaca fills through engine and ledger`.

---

### Task 14: Docs alignment (spec section 10)

**Files:**
- Modify: `PLAN.md`, `docs/alpaca-notes.md`, `docs/runbook.md`,
  `docs/superpowers/specs/2026-10-15-fill-position-accounting-design.md` (dated note in 4.4),
  `CLAUDE.md` (repair command line), module docstrings not yet touched.

- [ ] **Step 1: Search for falsified claims** and fix every hit:
  `rg -n "order_fills|1\.6b|only an operator repair|Incident rows are skipped|waits for the operator|1 cent|CENT \*|one cent per" src docs PLAN.md CLAUDE.md SPEC.md`
  (Fable M1: `SPEC.md`'s protocol block shows `order_fills(self, order_id: str)`; it gets the
  new signature)
  plus `rg -n "never|only|cannot" src/autotrader/core/ledger.py src/autotrader/risk/engine.py` on
  the touched paragraphs.
- [ ] **Step 2: Write:**
  - PLAN: 1.6 row (1.6b done, what it delivered), state line, D23 dated note with this plan's
    calls 1-14 (read all of D23 and the 1.6 row for claims the calls change, not only the new
    note; call 14 departs from spec 6.1 and gets a dated note in the spec's 6.1 too; the
    `order_fills` page cap is "10 data pages plus one overflow check" and gets a dated note in
    spec 6, which says 10 pages), D20 (10)
    dated note (a `fills_missing` row books and clears itself), the 1.6d list (partial-IOC and
    multi-fill paper tests, a deterministically failing `order_fills` under I1, one
    `fills_missing` row in the request-rate measurement, a hanging `order_fills` of an ordinary
    linked row using an entry's budget (call 14), the missing-buy-fills decision before live).
  - `docs/alpaca-notes.md`: fee rule as implemented, G10 consequence 3 now an upper-bound
    estimate, the two open questions of spec 8 still open.
  - `docs/runbook.md`: `invalid_fill`; `ledger.fee_rounding`; `risk.fills_pending`; "Resolving
    an order incident" gains `fills_missing` (self-clearing, 30 s re-read); `repair fills-missing`
    for a sell (check the order and its activities at Alpaca, run it, a possible single
    `CashDiscrepancy` pause, late real fills not booked); "A buy order whose fills are missing"
    (stop, contain, escalate, spec 6.2 verbatim in substance); the 2-cent cash tolerance in
    "Cash discrepancy"; "Current limits" heading moves to WP 1.6b.
    *(Fable M2)* Also the plan's other operator-facing lines and fields, each with what it means
    and what to do: `ledger.override_without_price` (a flagged row stays unsettled: check the
    order at Alpaca; the row books once a status read carries `filled_avg_price`; if Alpaca
    never reports one, escalate), `risk.override_fills_unread`, `ledger.override_price_fallback`,
    `ledger.late_fill_after_override`, `risk.order_incident_cleared` / `OrderIncidentCleared`,
    and `ExternalHoldingSold.allowance_consumed` under "Accounting for an external sale".
  - `docs/alpaca-notes.md` already carries the 2026-12-05 `until` probe (committed with this
    plan); add `until`'s unsettled inclusivity to the open questions.
- [ ] **Step 3: Run** `uv run ruff format --check`, `uv run ruff check`, `uv run mypy`,
  `uv run pytest -q` — PASS.
- [ ] **Step 4: Commit** `docs: align PLAN, runbook and Alpaca notes with WP 1.6b`.

---

## Spec coverage

| Spec | Task |
|---|---|
| 3.2 fee rule, quantum, bound property | 1 |
| 4 allowance, `fee_rounding_qty`, order dust -> own -> external | 4 |
| 4.1 carried allowance, never reset, external sale | 4 |
| 5 `invalid_fill`, in-update duplicate, `fee_estimated`, cash 2 cents | 2, 3 |
| 6 `order_fills` by id, paging, cap, refusals, requested id | 5 |
| 6.1 time read (filter first, 3 pages, bounds, merge) | 6 |
| 6.1 shortfall, bound on `submitted_at`, incident, third guard | 7 |
| 6.1 30 s re-read, hold-back, not type (b), self-clearing, repairs refuse/accept | 8 |
| 6.2 `repair fills-missing` (sells), buy refused with runbook pointer | 9 |
| 6.2 synthetic fill, price, fallback, `ts`, fee, late update dropped | 10 |
| 6.2 flagged row past a failing or hanging fills read; settled row not re-read | 11 |
| 7 1.6a follow-ups, M8 | 9, 12 |
| 9 tests; migration up/down | all; 2 |
| 10 docs | 8 (comments), 14 |
