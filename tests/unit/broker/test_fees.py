from decimal import ROUND_CEILING
from decimal import Decimal as D

from hypothesis import given
from hypothesis import strategies as st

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
