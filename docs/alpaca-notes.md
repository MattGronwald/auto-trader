# Alpaca crypto — verified facts (WP 0.7)

Verified **2026-10-11** against the docs and the paper API (paper account, `alpaca-py` 0.44.0).
Re-verify before Phase 5. Alpaca notes these values "could change".

Sources:
- Crypto trading docs: <https://docs.alpaca.markets/docs/crypto-trading>
- Paper API, read-only calls: `get_account`, `get_all_positions`, `get_asset` (`raw_data=True`)

## G2 — order types: no brackets

- Crypto supports **market, limit and stop-limit** orders only. Time in force: `gtc`, `ioc`.
- **No bracket, OCO, OTO or trailing orders** are listed for crypto.
- **Consequence:** stops stay client-side in the Position Manager, as planned. A broker-side stop-limit could act as a backup stop. The docs don't describe its trigger behaviour, and a stop-limit can fail to fill in a gap, so it is no substitute. Undecided; it needs a paper test first (PLAN §4, pre-live).

## G10 — fee mechanics: fee comes out of what you receive, posted end of day

- "The crypto fee will be charged on the credited crypto asset/fiat (what you receive) per trade":
  - **buy BTC/USD:** fee in **BTC** (the position ends up smaller than the ordered qty);
  - **sell BTC/USD:** fee in **USD**.
- "Fees are currently calculated and **posted end of day**". Same-day queries may return nothing. Alpaca says real-time posting is planned.
- Fees are retrievable only as account **activities** (`activity_type` `CFEE` / `FEE`). The docs don't say whether order or fill objects carry fees.
- **Paper observation (fee checks 2026-10-11/12, re-query 2026-10-14):** paper posted one `CFEE` for each leg of that round trip (per leg vs per fill is not established; see the fill activities probe). Queries on 2026-10-12 (~32 h after the buy, and right after the sell) returned none; the 2026-10-14 query returned both, dated 2026-10-12. The posting/visibility time is unverified; "posted end of day" is Alpaca's documented claim, not an observed paper rule. Live is unverified.

**Consequences:**
1. **`SimBroker` mirrors this** (D10): coin-denominated buy fees rounded up to 1e-9, USD sell fees, dust. `FeeSchedule.buy_fee_asset` states the denomination (`AlpacaBroker`: `base`); risk sizing and expectancy use the matching cash-flow equation.
2. **Reconciliation:** both fees are deducted at fill (buy from the coin, step 1; sell from the USD proceeds, step 2), so gross fill qty and net broker position differ at once. The difference is explained by fee denomination and bounded rounding; an unexplained discrepancy pauses new entries. Local qty is never overwritten unconditionally.
3. **Journal:** the posted fee record is not available at fill time, so each Alpaca fill's fee is an **upper-bound estimate** (D23 (1), "Fees" below): computed from the tier's taker rate, rounded **up** per fill and marked `fills.fee_estimated`. The journal therefore never holds more coins than the broker; the broker holds at most 1e-9 per booked coin-fee buy fill more, absorbed as fee rounding on the exit (`positions.fee_rounding_qty`, `symbol_dust.rounding_allowance`). A sell fee estimate is at most a cent per fill above Alpaca's, which the 2-cent-per-fill cash tolerance covers. WP 3.1 reconciles the estimates with the posted `CFEE` records, keyed on the activity `id` (the buy record carries the coin `qty` and `price`, `net_amount` 0), without double counting the deductions already applied.
   - **A gross-minus-net residual is not the fee.** The residual is gross fill qty minus net received qty (buys), or gross fill notional minus cash credited (sells). It mixes fee and rounding. In the step-2 sell, the residual is 0.0305 USD; at 25 bps the fee would be 0.0243, and the other 0.0063 would be rounding.
   - **It is only per-order in isolated probes.** Account cash and position qty are aggregates, so another fill between snapshots contaminates the delta; inferring the fee from position deltas is rejected for that reason.
   - Don't use Alpaca's position P&L either: `cost_basis` is net qty × entry price, so the buy fee doesn't appear in `unrealized_pl` at all.
4. **Exits sell the actual free position qty** (`qty_available`), not the ordered entry qty, or they can hit "insufficient qty" immediately after the fill.

## Fees

Volume tiers (30-day volume in USD → maker / taker bps):

| Tier | 30D volume (USD) | Maker | Taker |
|---|---|---|---|
| 1 | 0 – 100k | 15 | 25 |
| 2 | 100k – 500k | 12 | 22 |
| 3 | 500k – 1M | 10 | 20 |
| 4 | 1M – 10M | 8 | 18 |
| 5 | 10M – 25M | 5 | 15 |
| 6 | 25M – 50M | 2 | 13 |
| 7 | 50M – 100M | 2 | 12 |
| 8 | 100M+ | 0 | 10 |

- The account reports its tier as `crypto_tier` (paper account: **1**). `AlpacaBroker.fee_schedule()` maps it via `FEE_TIERS`. An unknown tier refuses to connect rather than guess.
- At ~1,000 EUR the PoC stays in tier 1. A round trip with market orders costs **~50 bps** (25 in, 25 out). That is the bar the Risk Engine's expectancy check (§4.5 #11) has to clear.
- **Fee rule (D23 (1)).** A `FILL` activity carries no fee, so `AlpacaBroker.order_fills` sets each fill's fee with `estimate_fee` (`broker/base.py`) from `fee_schedule().taker_bps` (always taker: our entries are marketable IOC limits, our exits market orders): buy `ceil(qty × taker_bps / 10,000, 1e-9)` in the coin (`fee_asset` `base`), sell `ceil(qty × price × taker_bps / 10,000, 0.01)` in USD (`quote`), both rounded **up per fill**, `fee_estimated` true. Every tier's schedule carries `coin_fee_quantum` 1e-9 (SimBroker: none, its fee is exact). The tier is read once at `connect()`; a tier change during a run is outside the bound (it fails closed as an `oversell` or a holdings shortfall). Matches so far: every one of the 7 single-fill buy `CFEE`s and the 11 sell fees in total (fill activities probe below).

## Asset rules (paper API, 2026-10-11)

| Symbol | `min_order_size` | `min_trade_increment` | `price_increment` |
|---|---|---|---|
| BTC/USD | 0.000012054 | 0.000000001 | 0.000000001 |
| ETH/USD | 0.000398852 | 0.000000001 | 0.000000001 |
| SOL/USD | 0.009084302 | 0.000000001 | 0.000000001 |

- **The docs' BTC example (`0.0001` / `0.0001` / `1`) is outdated.** Use the API values.
- `min_order_size` differs per asset and looks like **~1 USD at current prices**. This is inferred, not documented, so it likely moves with price. `AlpacaBroker` caches asset rules for 5 minutes (see "Trading transport"); for a buy the $10 minimum dominates (WP 1.6a probes, 2026-11-12, one sample per symbol). `min_order_size` is `AssetRules.min_qty` and still decides dust, check 7's minimum qty and exits.
- **Notional limits.** No minimum notional is published, but paper refuses a **buy** worth under $10 (403, "cost basis must be >= minimal amount of order 10"), measured at qty × limit price; market sells of about $6 were accepted (WP 1.6a probes, 2026-11-12, one sample per symbol; "Order endpoint probes"). The maximum is $200,000 notional per order, stated on Alpaca's broker-API crypto page ("Trading Limits", https://docs.alpaca.markets/docs/broker/integration/crypto-trading-broker/), not on the trading-API crypto pages. `AlpacaBroker.asset_rules` returns `min_notional = 10` and `max_notional = 200000`, both buy-side at qty × limit price; the Risk Engine rejects an entry outside them (never shrinks), sells and full closes are exempt, and SimBroker applies both to buys only (D25). Re-verify both values on a live account before Phase 5.
- `price_increment` is mapped into `AssetRules.price_increment` (WP 1.3) and used to round the marketable entry limit up.
- **The API returns these as strings.** `AlpacaBroker` reads the JSON itself and requires them to be JSON strings, decoded as exact `Decimal`s (see "Trading transport"); the `alpaca-py` models would turn them into floats. `alpaca-py` (with `raw_data=True`) is used for the market-data stream only.

## Account

- Paper account: `status` ACTIVE, `crypto_status` ACTIVE, currency USD, $100,000 paper cash.
- No margin and no shorting for crypto (`marginable`/`shortable` false). Buys are checked against `non_marginable_buying_power`.
  `Account.buying_power` reads this field, and the Risk Engine's cash cap sizes from `min(cash, buying_power)`; a missing, malformed or negative value reads as unavailable (`broker.buying_power_unavailable`) and rejects entries only. Whether Alpaca reserves more than qty × limit for a buy sized right at that cap is unmeasured (1.6d-2 paper acceptance).

## Empirical fee check — step 1 (2026-10-11, paper)

Owner-approved paper order: market buy, notional $10 BTC/USD, `gtc`.

| | Value |
|---|---|
| Fill | 0.000118113 BTC @ 82,994.20 (`filled_avg_price`) |
| Cash debited | 9.80 USD (= fill qty × price, rounded to cents) |
| Position qty / `qty_available` | **0.000117817** = fill qty − **25.06 bps** |
| Position symbol | **`BTCUSD`** (FILL activity: `BTC/USD`) |
| Fee fields on order | none |
| `CFEE`/`FEE` activity | none yet (same day) |

- **The buy fee comes out of the coin at fill time.** The position is short by the taker fee right away; it isn't deducted at end of day. Only the `CFEE` *record* is posted later.
- **The cash side carries no fee on a buy.** It's exactly the fill value.
- **A $10 notional market order used only ~$9.80.** That's probably a buffer for crypto notional orders (inference). The Risk Engine submits `qty` orders, so this doesn't affect us.
- **Crypto positions report the symbol without a slash.** `AlpacaBroker`'s normalisation is required.

## Empirical fee check — step 2 (2026-10-12, paper)

Owner-approved paper order: market sell of the full position, `qty` 0.000117817 BTC/USD, `gtc`. Raw payloads (order ids replaced): `tests/fixtures/alpaca/fee_check_btcusd_20261012.json`.

| | Value |
|---|---|
| Pre-sell read (~32 h after the buy) | position unchanged (0.000117817, `cost_basis` 9.778128 = net qty × entry); no `CFEE`/`FEE` activity |
| Fill | 0.000117817 BTC @ 82,420.56, filled in ~2 ms, `position_intent` `sell_to_close` |
| Gross notional | 9.71054 USD |
| Cash credited | **9.68** USD (99,990.20 → 99,999.88) |
| Gross − cash credit | 0.0305 USD (31.5 bps of gross). This is fee plus rounding, not separable from one sample; see below |
| Position after | none (full close, no dust) |
| `CFEE`/`FEE` activity | none, queried right after the sell |
| Round trip | −0.12 USD on ~$9.80 (fees ≈ 0.025 + 0.024, rest is price move and rounding) |

- **The sell fee comes out of the USD proceeds at fill time.** The FILL activity shows the gross price, and nothing records the fee.
- **Cash looks rounded down to cents on both legs.** 25 bps of the gross gives 9.6863. That truncates to 9.68 but rounds half-up to 9.69. The buy also truncated (9.8027 → 9.80). "25 bps taker, cash truncated to cents" explains both legs. On a $10 trade one cent is ~10 bps, so a larger trade would be needed to separate this from a slightly higher fee rounded normally (inference, not verified).
- **Selling the exact `qty_available` closes the position cleanly.** After a coin-fee buy, the net qty (9 decimals) was accepted as-is, with no increment rejection and no dust left behind.
- **No `CFEE`/`FEE` activity was visible then:** none ~32 h after the buy, none right after the sell. Both were posted later, dated 2026-10-12 (re-query section), so accounting never blocks on a posting.

## Fee check re-query (2026-10-14, paper, read-only)

Raw payloads (order ids replaced): `tests/fixtures/alpaca/fee_check_cfee_20261014.json`. No orders were placed.

| | Value |
|---|---|
| Buy `CFEE` | `qty` **-0.000000296** BTC, `price` 82994.2, `net_amount` 0, "Coin Pair Transaction Fee (Non USD)", symbol `BTCUSD`, `date` 2026-10-12, `created_at` 2026-10-11T10:07:01Z |
| Sell `CFEE` | `net_amount` **-0.03** USD, "Coin Pair Transaction Fee (USD)", `date` 2026-10-12, `created_at` 2026-10-12T18:03:03Z |
| `FEE` activities | none |
| All activities on the account | 5: `JNLC` +100000 (2026-10-09), two `FILL`, two `CFEE` |
| Orders since 2026-10-10 | only the two fee-check orders |
| Cash | **99980.04**; positions none |

**Paper posts a `CFEE` per leg.** Each leg has one record, dated 2026-10-12, the buy's dated later than its 2026-10-11 trade and the sell's dated the same day as its trade.
- **Visibility, as observed:** `GET /account/activities/CFEE` with `after=2026-10-10T00:00:00Z` (default page; at most 2 results, well inside one page) returned nothing at 2026-10-12 17:59Z, nothing a few seconds after the 18:03:03Z sell, and both records at 2026-10-14 16:37Z.
- **Timing is unverified.** `created_at` is 4.9 s after the buy fill and 0.37 s after the sell fill, but neither field says when a query could first return the record. All that was observed is earlier absence and later presence, not that posting happens after the trade day.

 The buy record's coin qty, 2.96e-7, is the taker fee **rounded up** to 1e-9 (2.952825e-7 exact), the rule SimBroker and the D23 estimate use. The sell record of -0.03 USD is the 25 bps fee on 9.7105 (0.0243) rounded to a cent.

**Cash doesn't reconcile.**
- **Observed change:** cash was **99999.88** right after the sell (2026-10-12 18:03Z) and **99980.04** at 2026-10-14 16:37Z: **-19.84 USD**, with no position.
- **Activity baseline:** replaying the gross `FILL` amounts and every cash-bearing activity once gives 100000 - 9.8026939446 (buy, 0.000118113 x 82994.2) + 9.71054311752 (sell, 0.000117817 x 82420.56) - 0.03 (sell `CFEE`) = **99999.8778**. That rounds to the post-sell 99999.88. The buy `CFEE` is in coin (`net_amount` 0) and moves no cash.
- So the activities explain the post-sell balance, and nothing on the account explains the later -19.84.
- The cause is unknown (one observation). It could be a paper-account artifact or a movement the activities API doesn't list. Don't infer more.
- The ledger cash check (D17) treats such a change as a discrepancy and pauses entries.
- **The sell fee was charged once, as the `CFEE`.** The 9.68 credit seen in step 2 is the gross 9.71 less this -0.03 record, not a separate deduction. A reconciliation that subtracted the `CFEE` from the already-netted cash delta would double count it.
- **Alternative reading of the step-2 "cash truncated to cents" note (one sample, inference):** the data also fit gross amounts rounded to cents (9.8027 -> 9.80, 9.7105 -> 9.71) plus a sell fee rounded *up* to a cent (0.0243 -> 0.03). The two readings can't be told apart from one fill.

## Order endpoint probes (WP 1.6a, 2026-11-12, paper)

Two owner-run probe runs against the paper trading API, plain HTTP with 3 s connect / 5 s read timeouts and no retries. One sample per symbol (BTC/USD, ETH/USD, SOL/USD) per probe, about $15 per order; every position was closed again. Raw responses (order ids replaced): `tests/fixtures/alpaca/order_probes_20261112.json`.

| Probe | Observed (all three symbols unless noted) |
|---|---|
| Marketable IOC limit buy (entry shape) | 200, ack status `pending_new`; `qty`, `limit_price`, `type`, `time_in_force` echoed **exactly** as sent; `filled` on the first lookup (fill ~2 ms after creation) |
| Market sell of the full `qty_available` (exit shape) | 200, `qty` echoed exactly; filled; no position left (no dust) |
| Client-id lookup after submit | found on the **first** lookup, 0.22–0.30 s after the POST was sent |
| Same `client_order_id` submitted again | **422** "client_order_id must be unique", no order in the body. The body's `code` differed by symbol (`40010001` BTC/SOL, `42210000` ETH) |
| Buy worth under $10 at its limit price | **403** `40310000` "cost basis must be >= minimal amount of order 10" (also for qty below `min_order_size`: the $10 check answers first) |
| Market sell worth about $6 (partial, then the full remaining holding) | accepted and filled; the holding closed with nothing left |
| Non-marketable IOC limit buy | ack `pending_new`, final **`canceled`** (`canceled_at` set, `expired_at` null), zero fill |
| Resting GTC limit buy | `pending_new` → `new`; cancel **204**, status `canceled` on the next read (no `pending_cancel` seen); cancelling it again **204** |
| Cancel of a filled order | **422** `42210000` "order is already in \"filled\" state" |
| Unknown order id (get, cancel) and unknown client id (lookup) | **404** `40410000` "order not found for ..." |

- **The $10 minimum applies to buys, measured at the limit price.** A $15 qty priced at half the market was refused. `min_order_size` (about $1) never decides. Market sells of about $6 were not refused, so in these samples a holding under $10 stays sellable. Limit sells were not probed. *Bounded:* one sample per symbol, paper only.
- **A duplicate client id is refused with 422 and does not return the existing order.** The first order is unaffected. The error `code` is not stable across requests, so the adapter must not branch on it.
- **Status codes, not body codes, carry the meaning.** 403 and 422 on submit were refusals (no order created). 404 means unknown; every recorded 404 carried a JSON object body, and the adapter takes a 404 as "not found" only with one (any other 404 body proves nothing: `MalformedResponse` on an order read, a failed cancel). Cancel is idempotent for a cancelled order (204) but not for a filled one (422).
- **Visibility within 0.3 s is three samples, not a guarantee.** The 60 s `order_visibility_allowance_s` stays an operational bound.

## Fill activities probe (WP 1.6b, 2026-12-04, paper, read-only)

Spec `docs/superpowers/specs/2026-12-04-alpaca-fills-ledger-design.md` section 8. GET requests only (60, all 200), no orders. The account's history: the two fee-check orders and the 1.6a probe orders, 17 closed orders with fills, 18 `FILL` activities. Raw responses (ids replaced): `tests/fixtures/alpaca/fills_probe_20261204.json`.

| Probe | Observed |
|---|---|
| `GET /account/activities/FILL?order_id=<id>` | For each of the 17 orders: only that order's fills (no foreign activity), summing exactly to the order's `filled_qty`. |
| Multi-fill order | One: a ~$15 BTC/USD market sell (one of the 1.6a probe orders) filled in two executions 13 µs apart, `type` `partial_fill` then `fill`, `cum_qty` / `leaves_qty` consistent. The `order_id` filter returned both. |
| Paging, `page_size=1`, `direction=asc`, `page_token` = last id | 18 activities, no repeats, same ids in the same order as one `page_size=100` page; an empty page at the end. |
| Symbols, ids | Every `FILL` symbol has the slash (`BTC/USD`, `ETH/USD`, `SOL/USD`); every id matches `^\d{17}::<uuid>$`, at most 55 chars. Keys: `activity_type`, `cum_qty`, `id`, `leaves_qty`, `order_id`, `order_status`, `price`, `qty`, `side`, `swap_rate`, `symbol`, `transaction_time`, `type`. No fee field. |
| Time read (`after` = order `created_at` - 5 min, no `order_id`) | For each order, the activities with its `order_id` were exactly those of the `order_id` read. |
| `after` / `until` precision | `after` = an activity's exact `transaction_time` (microseconds) **excluded** it; `after` = the same time truncated to the second included it. `until` = the exact time excluded it. Both bounds behave as strict at microsecond precision in this sample. |
| `CFEE` | 18 records: 7 coin records (symbol `BTCUSD`/`ETHUSD`/`SOLUSD`, `qty`, `price`, `net_amount` 0) for the 7 buy fills, each **equal** to `ceil(qty x 25 bps, 1e-9)` of its fill; 11 USD records (no symbol, no qty) for 11 sell fills (10 sell orders, one with two fills), summing to 0.28, **equal** to the per-fill ceilings (spec 3.2) of those 11 fills, also 0.28. Still **no `order_id`** on any `CFEE`. |

- **The `order_id` filter and paging behave as spec 6 assumes,** for fully filled orders. A partly filled, then cancelled IOC order was not available: whether the filter returns its fills stays open (1.6d-2 paper acceptance, spec 8).
- **The coin fee rule matched every buy** (7 single-fill buys). Per-fill versus per-order coin rounding stays unobserved: no buy had more than one fill.
- **The USD sell fees posted equalled the per-fill estimate in total** (0.28 against 0.28 over 11 fills). 11 records for 11 sell fills fits one record per fill, but the records can't be mapped to fills reliably (no `order_id`; `created_at` is not unique), so whether the two-fill sell got one record or two is not established. Consistent with the spec's upper-bound rule and inside the 2-cent-per-fill cash tolerance; the tolerance's second cent rests on the earlier fee-check samples, where one rounded fee per order was charged. *Bounded:* one account, one multi-fill order, paper only.
- **`after` is exclusive at microsecond precision** in this sample, so the spec's 5-minute lead before `submitted_at` is what makes the time read safe, not the bound's inclusivity.

**Follow-up probe, 2026-12-05, read-only, paper.** The time read as the plan builds it: `after` + `until` + `direction=asc` together, `page_size=100` and `page_size=1` with `page_token`. 10 GETs, all 200, no orders. Fixture: `tests/fixtures/alpaca/fills_until_probe_20261205.json`.

| Probe | Observed |
|---|---|
| Window `after` = an activity's time - 5 min, `until` = halfway between two later activities, `page_size=100` | Exactly the 6 activities strictly inside the window, in order. |
| Same window, `page_size=1`, `page_token` = last id | The same 6 ids in the same order over 6 pages, then an empty page (7 requests). |
| `until` = an activity's exact `transaction_time` (with `after` set) | That activity was **included**. |

- **The combination works,** so the time read can send its upper bound as `until` (plan call 3).
- **`until`'s inclusivity is not settled:** included here with `after` set; the 2026-12-04 `until`-only sample returned nothing at the earliest activity's exact time. The design does not depend on it: the upper bound is 5 min + 10 s past `submitted_at`, far from any of the order's own fills. *Bounded:* one account, one window, paper only.

## Trading transport (WP 1.6a, verified 2026-11-22)

Every trading-API call (orders, account, positions, asset rules) goes through
`broker/alpaca_http.py` on `httpx`.

**Why not `alpaca-py` for trading.** Its `TradingClient` (0.44) is built on `requests` and sends
every request without a timeout; `TradingClient.__init__` exposes no timeout or retry setting, so
neither can be changed without writing private attributes. It retries 429 and 504 (including
POST). A retried `POST /orders` or a hang
the engine's I/O budget cannot cut off defeats the "not sent" argument (SPEC §4.6, decisions.md D22).
Its sync calls also needed `to_thread`, which cannot be cancelled once running. Our transport
has fixed timeouts, no retries, and no threads other than its own bounded DNS-lookup threads
(below).

**Settings.** `httpx.Timeout(connect=3, write=5, read=5, pool=2)`. The connect timeout applies to
TCP and to the TLS handshake **separately**, so a connect that never completes raises
`RequestNotSent` after up to 6 s (3 s TCP + 3 s TLS), under the engine's 10 s budget. Read client: keep-alive
pool, 4 connections; write client (`POST /orders`, `DELETE /orders/{id}`): 4 connections, no
keep-alive, a fresh connection per write: a silently dropped keep-alive connection would accept
the write locally and then fail, turning an unprocessed order into `unknown`; a fresh TLS
connection costs ~0.1 s of the 10 s budget. `retries=0`, no redirects, `trust_env=False`, TLS
verification on, no cookies kept.

**Rate limit and request budget.** Alpaca's trading API allows 200 requests per minute. The 2 s
order-sync loop and the Position Manager call `asset_rules` per symbol, so uncached, three
unsettled orders on three symbols already use about 180 of the 200. `AlpacaBroker` caches
`asset_rules` per symbol for 5 minutes (`ASSET_RULES_TTL_S`); `min_order_size` (`min_qty`) is about $1
and likely moves with price, and for buys the $10 minimum dominates, so a 5-minute cache is acceptable. Both clients log the
real rate per minute (`alpaca.request_rate`, `docs/runbook.md`, with the rate-limit headers
below); the 1.6d-2 paper acceptance measures it before `broker.orders: on` (PLAN §4).

**Response values.** Decimals must be plain decimal strings (`-?digits(.digits)?`, the form every
recorded response uses; whitespace, `_`, a `+`, an exponent, NaN or Infinity fail the read) and in
range: equity, a position's qty and entry price at least 0, `qty_available` between 0 and `qty`,
one position row per symbol, an order's `qty` and `filled_avg_price` above 0, `filled_qty` at most
`qty`, and equal to `qty` for a `filled` order (every recorded `filled` response with a `qty`
reports equality). Account `cash` is not range-checked (a margin account can show it below zero). A value
out of range is a `BrokerError` naming the request id, never the value (on an order read its
subclass `MalformedResponse`, which the resolver bounds as `unreadable_order`, SPEC §4.6). Every broker order id
must be Alpaca's UUID form. A positions read must be a JSON array of objects each carrying a
known `asset_class`: only `crypto` rows are holdings, the other known classes (`us_equity`,
`us_option`, `crypto_perp`) are skipped, and a blank or unknown class fails the read (a new
Alpaca class blocks positions reads until it is listed). A crypto row whose symbol does not map
to `BASE/QUOTE` after normalisation is skipped, and the read raises `PartialPositions` with the
rows that parsed (`alpaca.position_unparsed`; SPEC §4.6); any other fault fails the whole read.

**Order status mapping** (`broker/alpaca.py` `order_state`). The status is classified before
`filled_qty` is decoded, on every order read and the ack:

| Alpaca status | Ours |
|---|---|
| `pending_new`, `accepted`, `new`, `pending_cancel` | `new`, or `partially_filled` if `filled_qty > 0` (not final) |
| `partially_filled` | `partially_filled` |
| `filled` | `filled` |
| `canceled`, `expired` | `canceled` (`expired` documented, not observed) |
| `rejected` | `rejected` |
| anything else (`held`, `suspended`, `replaced`, `done_for_day`, ...) | `UnknownOrderStatus`; the resolver's bounded path, normally the incident `unknown_status` (exceptions: SPEC §4.6) |

A negative `filled_qty`, or `filled`/`partially_filled` without a positive one, contradicts itself
and fails the read (`MalformedResponse`: the row stays unsettled, and if the answer persists it
becomes `unreadable_order` at the resolver's bound), not a fill of nothing. From the submit ack it
first logs `alpaca.ack_invalid` with the broker order id.

**Logging.** One `alpaca.http` line per call that returns or raises: method, path template, order
id (own field), status or error type, elapsed ms, `X-Request-ID`; Alpaca's `message` for a non-2xx.
No other header (the three rate-limit values go to `alpaca.request_rate`), never keys. A call
cancelled in flight (the engine's I/O budget, a data call's deadline, a shutdown) writes a
`warning` line with `error="Cancelled"`, its elapsed ms and no request id, and the cancellation
propagates.
The request id is also in every `BrokerError` message raised from a response, so an operator can
quote it to Alpaca.

### Why a connect failure proves "not sent" (httpx/httpcore verification)

`RequestNotSent` (recorded `not_submitted`, no resolver, no incident) rests on httpcore/httpx
internals. Verified 2026-11-22 by reading the installed sources: **httpx 0.28.1, httpcore 1.0.9,
anyio 4.16.0** (h11 0.16.0 transitive). The mapping `ConnectError`, `ConnectTimeout` and
`PoolTimeout` to `RequestNotSent` is safe only if these five facts hold:

1. **The connection is fully established before the first request byte.** In
   `httpcore/_async/connection.py` `AsyncHTTPConnection.handle_async_request`, `_connect()`
   (`connect_tcp`, then `start_tls` for https) returns before the request reaches the HTTP/1.1
   connection. `ConnectError` / `ConnectTimeout` are raised only by the exception maps in
   `httpcore/_backends/anyio.py` (`connect_tcp`, `connect_unix_socket`, `start_tls`); there is no
   other raise site (`connection.py` only catches them, in the retry loop that `retries=0`
   disables).
2. **A write-phase failure closes the connection.** `httpcore/_async/http11.py`
   `handle_async_request`: `WriteError` is suppressed and the response is read (so the outcome
   is a read error or a status, never a connect error); any other exception, `CancelledError`
   included, runs `_response_closed` under `AsyncShieldCancellation` in the `except BaseException`
   path, which closes the stream. A cancelled write is cut off, not finished.
3. **`PoolTimeout` only around the wait for a connection.** `httpcore/_synchronization.py`
   `AsyncEvent.wait` is its only async raise site, reached from
   `AsyncPoolRequest.wait_for_connection` (`connection_pool.py`) before any connection handles the
   request. The pool's retry loop re-queues only on `ConnectionNotAvailable`, which HTTP/1.1
   raises only in a state check before any write (`http11.py`).
4. **httpx maps the three 1:1.** `httpx/_transports/default.py` `_load_httpcore_exceptions` /
   `map_httpcore_exceptions` map `httpcore.ConnectError`, `ConnectTimeout` and `PoolTimeout` to the
   `httpx` exceptions of the same name. None of the three has a subclass and httpx raises them
   nowhere else.
5. **(C1) `start_tls` closes the socket only on `Exception`.** `httpcore/_backends/anyio.py`
   `AnyIOStream.start_tls`: `except Exception: await self.aclose(); raise`. A `CancelledError`
   during the TLS handshake skips the close and would leak the socket. Nothing is written by
   then, so the request is still "not sent", but the connection must not leak.

**Conditions** the transport keeps and the argument needs (each pinned by a unit test,
`test_production_transports_ignore_env_and_never_retry`):
- **no proxy**: the proxy modules call `start_tls` after bytes were written. A plain
  `httpcore.AsyncConnectionPool` is built (`proxy` unset) and the clients use `trust_env=False`;
  the test checks the pool's type is exactly `AsyncConnectionPool` (`AsyncHTTPProxy` subclasses
  it) and that no proxy transport is mounted;
- **HTTP/1.1 only**: `http2=False` (ALPN offers `http/1.1` only);
- **`retries=0`** on the transport;
- **the anyio backend**: `ClosingBackend` delegates to `httpcore.AnyIOBackend`.

**The closing backend (C1).** `ClosingBackend` wraps httpcore's anyio backend and closes the
inner stream when `start_tls` ends in a `BaseException` (cancellation), then re-raises. httpx has
no public hook for a network backend, so `make_transport` sets the **private**
`transport._pool._network_backend` after construction (httpcore reads it per new connection). A
loopback test (a server that never answers the handshake) pins the closing; removing the line
makes it fail. If that close raises too, the handshake's own error is kept.

**Connect phase after close (M7).** httpx checks that a client is closed only before a request
starts, and closing the pool does not reach a connection that is still connecting. A test that
holds a connect in its TLS handshake, closes the client and then lets the handshake complete
showed the request was sent on the fresh connection anyway. The fix: each client sets a
"closing" flag when its `aclose` begins, and `ClosingBackend` closes and refuses (`ConnectError`,
so `RequestNotSent`) a stream whose TCP connect or TLS handshake finishes after that; nothing of
the request is written. The same test pins it.

**Re-check all of this on any httpx, httpcore or anyio upgrade:** facts 1-5, the four conditions
and the private `_pool._network_backend` hook (and the private pool attributes
`test_production_transports_ignore_env_and_never_retry` reads). The verified versions are
the ones `uv.lock` resolves (exact pins there). `pyproject.toml` declares ranges
(`httpx>=0.28.1,<0.29`, `httpcore>=1.0.9,<1.1`, `anyio>=4.16,<5`) that allow upgrades, for
example a `uv lock --upgrade`; any version change in the lock requires re-running this
verification. `test_the_transport_runs_on_the_versions_the_not_sent_proof_was_verified_on`
(`tests/unit/broker/test_alpaca_http.py`, `VERIFIED_TRANSPORT_VERSIONS`, also pins h11) fails on
any such change until the pin is moved, which is done only after this verification. If a fact no longer holds, `RequestNotSent` is unsafe: stop and take it to
the owner.

### DNS on the trading clients' own threads (WP 1.6c-1)

`alpaca-py` is used for the market-data **stream** only; market-data REST runs on
`alpaca_http.py` too (`AlpacaDataHttp`, see "Market data (2026-12-06, v1beta3 probe)"). Every
`alpaca.http` line carries `api` (`"trading"` or `"data"`).

Each trading
client's `ClosingBackend` resolves the host with `socket.getaddrinfo` on a daemon thread per
lookup (`broker/alpaca_dns.py`, `ThreadResolver`), bounded per client: read 2 lookups in flight
(threads `alpaca-trading-dns-read`), write 4 (`alpaca-trading-dns-write`), so hung read lookups
cannot starve an exit's lookup. The lookup is bounded by the connect timeout (3 s, also with
`timeout=None`); a hung lookup keeps its slot until its thread returns, and once a client's
slots are all held a further lookup times out without starting a thread (`ConnectTimeout`, not
sent). Every lookup failure is `ConnectError`, a timeout `ConnectTimeout`, both `RequestNotSent`.
An IP-literal host skips the lookup. The addresses are then tried **one after another** in the
resolver's order, address *k* of *n* getting `remaining / (n - k)` of the connect timeout, each
through httpcore's anyio backend with the IP as host: this replaces anyio's Happy Eyeballs for
the trading clients. `ConnectTimeout` if every attempt timed out, else `ConnectError`; an empty
answer is `ConnectError`. SNI and certificate checks still use the hostname (httpcore passes the
origin host to `start_tls`). `AlpacaHttp.aclose` closes both resolvers, even if a client close
raises; a lookup after that is `ConnectError` without a thread.
The trading clients never connect to a **scoped** IPv6 address (`fe80::…%zone`): asyncio would
look it up again on the default executor (its `_ipaddr_info` fast path returns `None` for any
host containing `%`). Such addresses are skipped (logged as
`alpaca.dns_scoped_skipped`, `info`, count only), and a scoped IP-literal host is refused
(`ConnectError`, not sent). Alpaca's hostnames never resolve to link-local addresses. With
that, the trading path (exits included) does not depend on asyncio's default executor.

- **Fact 1, new raise sites.** `ConnectError` / `ConnectTimeout` are still raised only by the
  exception maps in `httpcore/_backends/anyio.py` *within httpcore/httpx*. Our own code now
  raises them too, inside `connect_tcp` and before any socket exists: `ThreadResolver.resolve`
  (`broker/alpaca_dns.py`; lookup failure, malformed lookup row, timeout, closed resolver) and
  `ClosingBackend.connect_tcp` (`broker/alpaca_http.py`; no usable address, every address
  attempt failed). There is no other raise site.
- **Fact 4, one subclass.** "None of the three has a subclass" now holds for httpcore/httpx
  only: our own `_ResolverClosed` (`broker/alpaca_dns.py`) subclasses `httpcore.ConnectError`,
  and httpx's most-specific exception mapping turns it into `httpx.ConnectError` (verified for
  httpx 0.28.1), so the argument holds.
- **Condition "the anyio backend".** `ClosingBackend` delegates TCP to `httpcore.AnyIOBackend`
  (per resolved address for the trading clients) and TLS to its stream.
- **Re-check list.** On any httpx, httpcore or anyio upgrade also re-check our own raise sites
  above, the `_ResolverClosed` mapping, and asyncio's numeric-host fast path (`_ipaddr_info`)
  that keeps `ClosingBackend`'s per-address connects (no `%`) off the default executor.

## Market data (2026-10-11)

- **REST bars:** `{symbol: [{"t": "…Z", "o", "h", "l", "c", "v", "n", "vw"}]}`, prices as JSON numbers. Fine for bars, which are indicator input.
- **The stream** sends msgpack payloads: `"S"` (symbol) and `"t"` as a msgpack `Timestamp`, not a string.
- **The feed is sparse.** Over 2 days:

  | Symbol | 1m bars missing |
  |---|---|
  | BTC/USD | 475 of 2,880 (16 %) |
  | SOL/USD | 1,454 of 2,880 (**50 %**) |

  Over an 8.5-day backfill there were 11,009 BTC, 5,303 ETH and 6,893 SOL bars (of ~12,240 minutes). Some bars have zero trades (`n: 0`). BTC volume per minute is tiny (e.g. 0.00015 BTC).
- **Density depends strongly on time.** Share of minutes with a 1m bar, from the 8.5-day backfill (Fri 2026-10-02 22:00 → Sun 2026-10-11 10:00 UTC):

  | Symbol | Weekday | Weekend | Best UTC hour |
  |---|---|---|---|
  | BTC/USD | 98 % | 78 % | 15:00 (96 %) |
  | ETH/USD | 55 % | 26 % | 14:00 (68 %) |
  | SOL/USD | 67 % | 40 % | 14:00 (80 %) |

  The peak is 13:00–16:00 UTC (US open overlapping Europe), the low 20:00–23:00 UTC. Weekends are roughly half as dense. BTC is fine on weekdays; ETH stays thin even at peak. The two-day figures above include a weekend, so they understate weekday quality.
- **Quotes only arrive on book changes.** In a 65 s live probe: BTC 0–4 quotes, ETH 5, SOL 0.
- **Consequences:**
  - "No data for 60 s" can't tell a broken feed from a quiet market. The feed uses split health instead (decisions.md D11).
  - **Verify before finalising:** stream bars are only pending until one REST fetch per 5m window (all symbols) confirms the window. Missed minutes are merged in before higher timeframes are built; empty buckets become flat bars (G5).
  - **Strategy concern:** thin volume makes `vol_z`-style signals on this venue suspect. Check in WP 1.7 before relying on ETH/SOL.
- **Library internals:** the live stream runs via `CryptoDataStream._run_forever()` (private; the public `run()` starts its own loop), and `connected()` reads the private `_running` flag. Re-check both on `alpaca-py` upgrades.

## Market data (2026-12-06, v1beta3 probe)

Read-only probe against `https://data.alpaca.markets/v1beta3` with the paper keys (2026-12-06
19:2x UTC), cross-checked with the paths `alpaca-py` 0.44 called. These calls go through our own
client (`AlpacaDataHttp` in `broker/alpaca_http.py`); `alpaca-py` is used for the stream only.

- **Endpoints and shapes:**

  | Call | Request | Response |
  |---|---|---|
  | bars | `GET /crypto/us/bars?symbols=BTC/USD,SOL/USD&timeframe=1Min&start=…Z&end=…Z&limit=N[&page_token=…]` | `{"bars": {sym: [bar, …]}, "next_page_token": str \| null}` |
  | latest bar | `GET /crypto/us/latest/bars?symbols=BTC/USD` | `{"bars": {sym: bar}}` |
  | latest quote | `GET /crypto/us/latest/quotes?symbols=BTC/USD` | `{"quotes": {sym: quote}}` |

  A bar is `{"t", "o", "h", "l", "c", "v", "n", "vw"}` with JSON numbers (int or float) and `t`
  in RFC 3339 UTC with `Z` at whole minutes. A quote is `{"t", "bp", "bs", "ap", "as"}`.
- **Quote times carry nanoseconds** (`"…T19:23:20.568620767Z"`). Python 3.12's
  `datetime.fromisoformat` accepts them and truncates to microseconds (pinned by a unit test).
- **`limit` counts bars across all symbols of a request**, not per symbol (`limit=3` for two
  symbols returned three BTC bars and a token). We page with `limit=10000`, as `alpaca-py` did,
  and fail a `history` call if a token remains after 10 pages.
- **Unknown symbols and empty windows are empty maps, not errors:** `{"quotes": {}}` /
  `{"bars": {}}` with 200; an empty bars window (future window or unknown symbol) is
  `{"bars": {}, "next_page_token": null}`. A per-symbol `null` was never observed (we reject it).
- **Every response carries `X-Request-ID` and `X-RateLimit-Limit: 200`.** Whether the data
  API's 200/min is a budget separate from the trading API's is **not verified**. It must be
  answered (paper evidence or Alpaca's docs) before `broker.orders: on`, because a shared budget
  would let a failing data API push `POST /orders` into 429 (PLAN §4).

## Rate-limit headers (verified in the docs 2026-12-19)

- Names: `X-RateLimit-Limit` (requests per minute), `X-RateLimit-Remaining`,
  `X-RateLimit-Reset` (UNIX epoch of the reset). Sources: the market-data OpenAPI reference
  (https://docs.alpaca.markets/us/reference/stockbars, response headers `ratelimit_limit`,
  `ratelimit_remaining`, `ratelimit_reset`) and the Broker API rate-limit page
  (https://docs.alpaca.markets/us/docs/broker-api-rate-limits, "returned on every response").
  The trading API reference documents no rate-limit headers.
- Observed: the market-data probe above (2026-12-06) recorded `X-RateLimit-Limit: 200` on data
  responses. Whether the trading API sends all three is checked in the paper acceptance run.
- `AlpacaHttp` (`RATE_LIMIT_HEADERS`) reads these names on both clients and logs the minute's last
  values in `alpaca.request_rate`; a value that is absent or not digits is logged as null.

## Paper acceptance (WP 1.6d-2)

Observations from the owner-run acceptance (`docs/runbook.md`, "Paper acceptance (1.6d-2)"),
recorded as bounded observations (date, sample, symbol). Pending until the run:

- Required items 1-9 (admission under `operator`; filled operator entries on BTC, ETH and SOL; a
  `check()` rejection; a gate drop and an expired request; flatten; a Position Manager exit; kill;
  restart with a position; resolver bounds): pending.
- Request rate per window (pending flatten with positions; startup holdings retries; an admitted
  operator entry), per template, against the 1.6d-1 model: pending.
- Shared rate budget (trading `X-RateLimit-Remaining` against counted trading requests while
  the data API is active): pending.
- Trading-API rate-limit headers present (all three names above): pending.
- Submit answered 401 or 429, with the resolver's outcome: pending (recorded if one occurs).
- Best-effort items (partial fill then cancel, multi-fill buy, close-at-0 residue, cash-cap
  sizing, `qty_available` under a resting sell, delayed visibility, an order final more than 80 s
  after `submitted_at`, a partly booked `fills_missing` buy before an exit): pending.

## Not verified yet

- **`CFEE`/`FEE` posting time, paper and live.** Paper posted a `CFEE` per leg (re-query 2026-10-14), but when a record first becomes visible is unverified. Check live behaviour on the first live fills (Phase 5).
- **Unexplained paper cash change of -19.84 USD** between the 2026-10-12 18:03Z and 2026-10-14 16:37Z snapshots, with the activities reconciling the earlier balance (re-query section). Re-check, and ask Alpaca if it persists.
- **`until`'s inclusivity on the `FILL` activities read** (2026-12-05 follow-up probe above): included with `after` set, not in the 2026-12-04 `until`-only sample. Nothing depends on it (the time read's upper bound lies 5 min 10 s after `submitted_at`).
- **Partly filled, then cancelled IOC orders, and multi-fill buys.** Whether the `FILL` `order_id` filter returns the fills of an order that ended `canceled` after a partial fill, and whether Alpaca rounds a multi-fill buy's coin fee per fill or once per order. Neither occurred in the paper history (fill activities probe above); the design handles both outcomes (the fallback time read, the per-fill ceiling). Both need real orders: 1.6d-2 paper acceptance (decisions.md D23 (5)).
- **Exact cash rounding rule** (truncate vs round) at sizes where the difference exceeds one cent. One $10 sample can't settle it.
- **Stop-limit behaviour** on crypto (trigger price source, gaps). Paper-test before deciding on a broker-side backup stop (PLAN §4, pre-live).
- **Order placement beyond the 1.6a probes.** The probes (2026-11-12, one sample per symbol) showed exact-qty sells of the free holding closing cleanly on BTC, ETH and SOL, `qty` echoed unchanged for the entry and exit shapes, a duplicate client id refused with 422 without the existing order, and each order visible to the client-id lookup within 0.3 s. Still open: the `qty_available` mapping under a resting sell, and behaviour beyond one sample per symbol (1.6d-2 paper acceptance).
- **Live availability for German residents** (SPEC §2, open risk). Unchanged; not checkable from a paper account.
