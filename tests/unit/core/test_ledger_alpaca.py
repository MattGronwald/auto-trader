"""Ledger against Alpaca-shaped fills (WP 1.6b; spec 2026-12-04-alpaca-fills-ledger-
design.md): fill validation, loose comparison of estimated fees, the coin-fee rounding
allowance (spec 4, 4.1), the fills_missing guard (6.1) and the synthetic sell fill of a
`fills_override` row (6.2). Shared harness for the later 1.6b ledger tests."""

from collections.abc import AsyncIterator, MutableMapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from decimal import Decimal as D
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from autotrader.broker.alpaca import FEE_TIERS
from autotrader.broker.base import FeeSchedule, Fill, estimate_fee
from autotrader.core.admission import journal_holdings
from autotrader.core.bus import EventBus
from autotrader.core.kill import PAUSED_KEY
from autotrader.core.ledger import Ledger
from autotrader.core.repair import commit, prepare_oversell
from autotrader.journal import models as m
from autotrader.journal import repo
from autotrader.journal.db import make_engine, make_sessionmaker, upgrade
from autotrader.risk.types import OrderResolution, OrderUpdate

Q = D("1e-9")
ALPACA = FEE_TIERS[1]
BTC = "BTC/USD"
T0 = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)


@pytest.fixture
def db_url(tmp_path: Path) -> str:
    url = f"sqlite+aiosqlite:///{tmp_path / 'test.db'}"
    upgrade(url)
    return url


@pytest.fixture
async def sessions(db_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = make_engine(db_url)
    yield make_sessionmaker(engine)
    await engine.dispose()


@pytest.fixture
async def bus(sessions: async_sessionmaker[AsyncSession]) -> AsyncIterator[EventBus]:
    b = EventBus(sessions)
    yield b
    await b.close()


@pytest.fixture
def ledger(bus: EventBus, sessions: async_sessionmaker[AsyncSession]) -> Ledger:
    return Ledger(bus, sessions, clock=lambda: T0)


async def row(
    sessions: async_sessionmaker[AsyncSession],
    side: str,
    qty: str,
    *,
    broker_id: str,
    symbol: str = BTC,
    status: str = "new",
    cycle_id: int | None = None,
    submitted_at: datetime = T0,
    external: bool = False,
) -> int:
    """Journal an order row already linked to its broker order."""
    async with sessions() as s:
        order = await repo.insert_order(
            s,
            cycle_id=cycle_id,
            client_order_id=None,
            symbol=symbol,
            mode="paper",
            type_="market",
            side=side,
            qty=D(qty),
            limit_price=None,
            stop_price=None,
            tp_price=None,
            status=status,
            now=submitted_at,
            exit_reason="flatten" if side == "sell" else None,
            external=external,
        )
        await repo.update_order(
            s, order.id, status=status, now=submitted_at, broker_order_id=broker_id
        )
        return order.id


def fill(
    fid: str,
    broker_id: str,
    side: str,
    qty: str,
    price: str,
    *,
    fee: str | None = None,
    ts: datetime = T0,
    symbol: str = BTC,
    estimated: bool = True,
) -> Fill:
    """One execution; its fee is `estimate_fee(..., ALPACA)` unless `fee` is given."""
    estimate, asset = estimate_fee(side, D(qty), D(price), ALPACA)  # type: ignore[arg-type]
    return Fill(
        fill_id=fid,
        order_id=broker_id,
        symbol=symbol,
        side=side,
        qty=D(qty),
        price=D(price),
        fee=estimate if fee is None else D(fee),
        fee_asset=asset,
        ts=ts,
        fee_estimated=estimated,
    )


def upd(
    row_id: int,
    status: str,
    filled: str,
    *fills: Fill,
    fees: FeeSchedule | None = ALPACA,
    avg: str | None = None,
) -> OrderUpdate:
    return OrderUpdate(
        order_row_id=row_id,
        status=status,
        filled_qty=D(filled),
        fills=fills,
        min_qty=D("0.0001"),
        fees=fees,
        avg_fill_price=None if avg is None else D(avg),
    )


async def fill_rows(sessions: async_sessionmaker[AsyncSession]) -> list[m.Fill]:
    async with sessions() as s:
        return list(await s.scalars(select(m.Fill).order_by(m.Fill.id)))


async def anomalies(sessions: async_sessionmaker[AsyncSession]) -> list[dict[str, Any]]:
    async with sessions() as s:
        rows = await s.scalars(select(m.Event).where(m.Event.type == "LedgerAnomaly"))
        return [e.payload for e in rows]


async def is_paused(sessions: async_sessionmaker[AsyncSession]) -> bool:
    async with sessions() as s:
        return await repo.get_control(s, PAUSED_KEY) is True


async def filled_qty(sessions: async_sessionmaker[AsyncSession], row_id: int) -> Decimal:
    async with sessions() as s:
        order = await s.get(m.Order, row_id)
        assert order is not None
        return order.filled_qty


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
async def test_an_impossible_fill_is_invalid_fill_and_books_nothing(
    ledger: Ledger,
    sessions: async_sessionmaker[AsyncSession],
    change: dict[str, Any],
    detail: str,
) -> None:
    r = await row(sessions, "buy", "0.0001", broker_id="b1")
    bad = fill("f1", "b1", "buy", "0.0001", "100").model_copy(update=change)

    assert await ledger.apply(upd(r, "filled", "0.0001", bad)) == "anomaly"

    (anomaly,) = await anomalies(sessions)
    assert anomaly["kind"] == "invalid_fill"
    assert detail in anomaly["detail"]
    assert await fill_rows(sessions) == []
    assert await is_paused(sessions)


async def test_one_bad_fill_rolls_back_the_good_ones_of_the_update(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    r = await row(sessions, "buy", "0.0002", broker_id="b1")
    good = fill("f1", "b1", "buy", "0.0001", "100")
    bad = fill("f2", "b1", "buy", "0.0001", "100", ts=T0 + timedelta(seconds=1)).model_copy(
        update={"price": D(0)}
    )

    assert await ledger.apply(upd(r, "filled", "0.0002", good, bad)) == "anomaly"

    assert await fill_rows(sessions) == []
    assert await filled_qty(sessions, r) == 0
    assert (await anomalies(sessions))[0]["kind"] == "invalid_fill"


async def test_one_id_twice_with_other_values_in_one_update_is_fill_mismatch(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    r = await row(sessions, "buy", "0.0002", broker_id="b1")
    one = fill("f1", "b1", "buy", "0.0001", "100")
    other = fill("f1", "b1", "buy", "0.0002", "100")

    assert await ledger.apply(upd(r, "filled", "0.0002", one, other)) == "anomaly"

    assert (await anomalies(sessions))[0]["kind"] == "fill_mismatch"
    assert await fill_rows(sessions) == []


async def test_an_estimated_fee_is_not_compared_on_re_read(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:  # Review Focus 5
    r = await row(sessions, "buy", "0.0002", broker_id="b1")
    first = fill("f1", "b1", "buy", "0.0001", "100")
    assert await ledger.apply(upd(r, "partially_filled", "0.0001", first)) == "applied"
    again = first.model_copy(update={"fee": first.fee + Q})  # tier changed after a restart
    second = fill("f2", "b1", "buy", "0.0001", "100", ts=T0 + timedelta(seconds=1))

    assert await ledger.apply(upd(r, "filled", "0.0002", again, second)) == "applied"

    booked = {f.broker_fill_id: f.fee for f in await fill_rows(sessions)}
    assert booked["f1"] == first.fee


async def test_an_exact_fee_is_still_compared(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    r = await row(sessions, "buy", "0.0002", broker_id="b1")
    first = fill("f1", "b1", "buy", "0.0001", "100", estimated=False)
    assert await ledger.apply(upd(r, "partially_filled", "0.0001", first)) == "applied"
    again = first.model_copy(update={"fee": first.fee + Q})
    second = fill("f2", "b1", "buy", "0.0001", "100", ts=T0 + timedelta(seconds=1))

    assert await ledger.apply(upd(r, "filled", "0.0002", again, second)) == "anomaly"

    assert (await anomalies(sessions))[-1]["kind"] == "fill_mismatch"


# --- the coin-fee rounding allowance (spec 4, 4.1) ---------------------------------------

SIM = FeeSchedule(maker_bps=D(15), taker_bps=D(25), buy_fee_asset="base")  # no quantum
JOURNAL = D("0.0001995")  # a 0.0002 buy @100 nets 0.0002 - 5E-7


async def open_btc(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession], *qtys: str, broker_id: str = "b1"
) -> m.Position:
    """One filled entry, one Alpaca buy fill per qty (n = len(qtys)), all @100."""
    total = sum((D(q) for q in qtys), D(0))
    r = await row(sessions, "buy", str(total), broker_id=broker_id)
    fills = [
        fill(f"{broker_id}-{i}", broker_id, "buy", q, "100", ts=T0 + timedelta(seconds=i))
        for i, q in enumerate(qtys)
    ]
    assert await ledger.apply(upd(r, "filled", str(total), *fills)) == "applied"
    async with sessions() as s:
        position = await s.scalar(select(m.Position).where(m.Position.closed_at.is_(None)))
        assert position is not None
        return position


async def sell(
    ledger: Ledger,
    sessions: async_sessionmaker[AsyncSession],
    *qtys: D,
    broker_id: str = "s1",
    status: str = "filled",
    external: bool = False,
    excess_external: bool = False,
    fees: FeeSchedule | None = ALPACA,
) -> tuple[int, str]:
    """One sell row with one fill per qty (@110, one second apart)."""
    total = sum(qtys, D(0))
    r = await row(sessions, "sell", str(total), broker_id=broker_id, external=external)
    if excess_external:
        async with sessions() as s:
            order = await s.get(m.Order, r)
            assert order is not None
            order.excess_external = True
            await s.commit()
    fills = [
        fill(f"{broker_id}-{i}", broker_id, "sell", str(q), "110", ts=T0 + timedelta(seconds=i))
        for i, q in enumerate(qtys)
    ]
    return r, await ledger.apply(upd(r, status, str(total), *fills, fees=fees))


async def seed_dust(
    sessions: async_sessionmaker[AsyncSession], qty: str, allowance: str = "0"
) -> None:
    async with sessions() as s:
        s.add(m.SymbolDust(symbol=BTC, qty=D(qty), rounding_allowance=D(allowance), updated_at=T0))
        await s.commit()


async def get_position(sessions: async_sessionmaker[AsyncSession], pid: int) -> m.Position:
    async with sessions() as s:
        position = await s.get(m.Position, pid)
        assert position is not None
        return position


async def get_dust(sessions: async_sessionmaker[AsyncSession]) -> m.SymbolDust | None:
    async with sessions() as s:
        return await s.get(m.SymbolDust, BTC)


def rounding_logs(logs: list[MutableMapping[str, Any]]) -> list[MutableMapping[str, Any]]:
    return [x for x in logs if x["event"] == "ledger.fee_rounding"]


def cash_effect(f: m.Fill) -> Decimal:
    notional = f.qty * f.price
    if f.side == "buy":
        return -notional - (f.fee if f.fee_asset == "quote" else D(0))
    return notional - f.fee


async def test_an_exit_selling_one_quantum_more_books_it_as_fee_rounding(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    position = await open_btc(ledger, sessions, "0.0002")
    assert position.qty == JOURNAL

    with capture_logs() as logs:
        _, outcome = await sell(ledger, sessions, JOURNAL + Q)

    assert outcome == "applied"
    closed = await get_position(sessions, position.id)
    assert closed.closed_at is not None
    assert (closed.qty, closed.fee_rounding_qty) == (D(0), Q)
    assert await anomalies(sessions) == []
    assert not await is_paused(sessions)
    assert closed.realized_pnl == sum((cash_effect(f) for f in await fill_rows(sessions)), D(0))
    (entry,) = rounding_logs(logs)
    assert entry["log_level"] == "info"
    assert {k: entry[k] for k in ("position_id", "own", "carried", "bound")} == {
        "position_id": position.id,
        "own": "0.000000001",
        "carried": "0",
        "bound": "0.000000001",
    }


async def test_fee_rounding_is_not_logged_for_a_rolled_back_unit(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:  # dry run C
    position = await open_btc(ledger, sessions, "0.0002")

    with capture_logs() as logs:
        _, outcome = await sell(ledger, sessions, JOURNAL + Q, Q)

    assert outcome == "anomaly"
    assert (await anomalies(sessions))[0]["kind"] == "oversell"
    assert rounding_logs(logs) == []
    assert (await get_position(sessions, position.id)).fee_rounding_qty == 0


async def test_beyond_the_allowance_without_dust_is_oversell(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.0002")  # n = 1

    _, outcome = await sell(ledger, sessions, JOURNAL + 2 * Q)

    assert outcome == "anomaly"
    (anomaly,) = await anomalies(sessions)
    assert anomaly["kind"] == "oversell"
    assert await is_paused(sessions)


async def test_dust_is_consumed_before_the_allowance(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await seed_dust(sessions, "0.000000003")
    position = await open_btc(ledger, sessions, "0.0002")

    _, outcome = await sell(ledger, sessions, JOURNAL + 4 * Q)

    assert outcome == "applied"
    dust = await get_dust(sessions)
    assert dust is not None and dust.qty == 0
    closed = await get_position(sessions, position.id)
    assert (closed.dust_consumed, closed.fee_rounding_qty) == (3 * Q, Q)


async def test_a_symbol_with_carried_dust_passes_the_holdings_check_after_its_exit(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await seed_dust(sessions, "0.000000003")
    await open_btc(ledger, sessions, "0.0002")

    _, outcome = await sell(ledger, sessions, JOURNAL + 4 * Q)

    assert outcome == "applied"
    open_qty, dust_qty = (await journal_holdings(sessions)).get(BTC, (D(0), D(0)))
    assert (open_qty, dust_qty) == (D(0), D(0))
    assert open_qty + dust_qty <= 0  # the broker holds nothing after the exit


async def test_a_dust_close_carries_the_unused_allowance(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    position = await open_btc(ledger, sessions, "0.0001", "0.0001")  # n = 2, qty 0.0001995

    _, outcome = await sell(ledger, sessions, JOURNAL - D("0.00005"))

    assert outcome == "applied"
    closed = await get_position(sessions, position.id)
    assert (closed.closed_at is not None, closed.dust_qty) == (True, D("0.00005"))
    dust = await get_dust(sessions)
    assert dust is not None
    assert (dust.qty, dust.rounding_allowance) == (D("0.00005"), 2 * Q)


async def test_a_dust_close_adds_to_an_existing_carried_allowance(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await seed_dust(sessions, "0", "0.000000001")
    await open_btc(ledger, sessions, "0.0002")  # n = 1

    _, outcome = await sell(ledger, sessions, JOURNAL - D("0.00005"))

    assert outcome == "applied"
    dust = await get_dust(sessions)
    assert dust is not None
    assert (dust.qty, dust.rounding_allowance) == (D("0.00005"), 2 * Q)


async def test_the_next_exit_uses_the_carried_allowance(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await seed_dust(sessions, "0.00005", "0.000000002")
    position = await open_btc(ledger, sessions, "0.0002")  # n = 1

    with capture_logs() as logs:
        _, outcome = await sell(ledger, sessions, JOURNAL + D("0.00005") + 3 * Q)

    assert outcome == "applied"
    dust = await get_dust(sessions)
    assert dust is not None
    assert (dust.qty, dust.rounding_allowance) == (D(0), D(0))
    assert (await get_position(sessions, position.id)).fee_rounding_qty == Q
    (entry,) = rounding_logs(logs)
    assert (entry["own"], entry["carried"], entry["bound"]) == (
        "0.000000001",
        "0.000000002",
        "0.000000001",
    )


async def test_a_multi_fill_exit_uses_dust_then_own_then_carried_allowance(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:  # Review Focus 4
    await seed_dust(sessions, "0.00005", "0.000000001")
    position = await open_btc(ledger, sessions, "0.0002")  # n = 1

    _, outcome = await sell(ledger, sessions, JOURNAL + D("0.00005"), 2 * Q)

    assert outcome == "applied"
    closed = await get_position(sessions, position.id)
    assert (closed.dust_consumed, closed.fee_rounding_qty) == (D("0.00005"), Q)  # never > Q*n
    dust = await get_dust(sessions)
    assert dust is not None
    assert (dust.qty, dust.rounding_allowance) == (D(0), D(0))


async def test_the_carried_allowance_is_never_reset(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await seed_dust(sessions, "0.00005", "0.000000001")
    await open_btc(ledger, sessions, "0.0002")
    # (a) a filled sell while another sell row on the symbol is unsettled
    await row(sessions, "sell", "0.0001", broker_id="s0")
    _, outcome = await sell(ledger, sessions, D("0.00005"), broker_id="s1")
    assert outcome == "applied"
    dust = await get_dust(sessions)
    assert dust is not None and dust.rounding_allowance == Q

    # (b) an external sell that sells exactly the dust and is cancelled
    async with sessions() as s:  # clear the open position: the sell is external
        for p in await s.scalars(select(m.Position)):
            p.closed_at = T0
        for o in await s.scalars(select(m.Order)):
            o.settled_at = T0
        await s.commit()
    _, outcome = await sell(
        ledger, sessions, D("0.00005"), broker_id="s3", status="canceled", external=True
    )
    assert outcome == "applied"
    dust = await get_dust(sessions)
    assert dust is not None
    assert (dust.qty, dust.rounding_allowance) == (D(0), Q)


async def test_an_external_sale_consumes_the_carried_allowance(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await seed_dust(sessions, "0.00005", "0.000000001")

    _, outcome = await sell(ledger, sessions, D("0.00005") + Q, external=True)

    assert outcome == "applied"
    async with sessions() as s:
        (event,) = await s.scalars(
            select(m.Event.payload).where(m.Event.type == "ExternalHoldingSold")
        )
    assert (
        D(event["dust_consumed"]),
        D(event["allowance_consumed"]),
        D(event["external_qty"]),
    ) == (D("0.00005"), Q, D(0))
    dust = await get_dust(sessions)
    assert dust is not None
    assert (dust.qty, dust.rounding_allowance) == (D(0), D(0))


async def test_a_close_at_zero_carries_nothing(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    position = await open_btc(ledger, sessions, "0.0001", "0.0001")  # n = 2

    _, outcome = await sell(ledger, sessions, JOURNAL)

    assert outcome == "applied"
    closed = await get_position(sessions, position.id)
    assert (closed.closed_at is not None, closed.qty, closed.fee_rounding_qty) == (True, D(0), D(0))
    assert await get_dust(sessions) is None


async def test_sim_fees_get_no_allowance(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.0002")

    _, outcome = await sell(ledger, sessions, JOURNAL + Q, fees=SIM)

    assert outcome == "anomaly"
    assert (await anomalies(sessions))[0]["kind"] == "oversell"


async def test_an_excess_external_row_takes_the_allowance_before_the_external_part(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    position = await open_btc(ledger, sessions, "0.0002")

    _, outcome = await sell(ledger, sessions, JOURNAL + Q + D("0.001"), excess_external=True)

    assert outcome == "applied"
    (exit_fill,) = [f for f in await fill_rows(sessions) if f.side == "sell"]
    assert exit_fill.external_qty == D("0.001")
    assert (await get_position(sessions, position.id)).fee_rounding_qty == Q


# --- the fills_missing incident guard (spec 6.1) --------------------------------------


async def test_the_fills_missing_guard(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    """Written only on a row with no incident, unsettled, with the decision's broker id and a
    final status; each violated clause writes nothing (no clock, no type (a) clause)."""
    ok = await row(sessions, "buy", "0.01", broker_id="b-ok", status="filled")
    marked = await row(sessions, "buy", "0.01", broker_id="b-marked", status="filled")
    settled = await row(sessions, "buy", "0.01", broker_id="b-settled", status="canceled")
    relinked = await row(sessions, "buy", "0.01", broker_id="b-new", status="filled")
    live = await row(sessions, "buy", "0.01", broker_id="b-live", status="new")
    async with sessions() as s:
        await s.execute(
            update(m.Order).where(m.Order.id == marked).values(incident="not_found", incident_at=T0)
        )
        await s.execute(update(m.Order).where(m.Order.id == settled).values(settled_at=T0))
        await s.commit()

    def decide(row_id: int, broker_id: str) -> OrderResolution:
        return OrderResolution(
            order_row_id=row_id,
            action="incident",
            reason="fills_missing",
            broker_order_id=broker_id,
            at=T0 + timedelta(seconds=80),
        )

    await ledger.apply_resolutions(
        [
            decide(ok, "b-ok"),
            decide(marked, "b-marked"),
            decide(settled, "b-settled"),
            decide(relinked, "b-old"),  # re-linked since the decision: another broker id
            decide(live, "b-live"),  # status `new`: not final
        ]
    )

    async with sessions() as s:
        rows = {o.id: o for o in await s.scalars(select(m.Order))}
        events = list(await s.scalars(select(m.Event).where(m.Event.type == "OrderIncident")))
    assert (rows[ok].incident, rows[ok].incident_at) == (
        "fills_missing",
        T0 + timedelta(seconds=80),
    )
    assert rows[marked].incident == "not_found"
    assert [rows[i].incident for i in (settled, relinked, live)] == [None, None, None]
    assert [(e.payload["order_row_id"], e.payload["reason"]) for e in events] == [
        (ok, "fills_missing")
    ]


# --- the synthetic sell fill of a `fills_override` row (spec 6.2) ------------------------

SUBMITTED = T0 + timedelta(seconds=30)  # the sell row's submitted_at: the synthetic fill's ts
TWELVE = D("1e-12")


async def flagged(
    sessions: async_sessionmaker[AsyncSession],
    qty: str = "0.0005",
    *,
    side: str = "sell",
    broker_id: str = "s1",
    incident: str | None = "fills_missing",
) -> int:
    """A row `repair fills-missing` flagged: `fills_override` set, the incident still open."""
    r = await row(sessions, side, qty, broker_id=broker_id, submitted_at=SUBMITTED)
    async with sessions() as s:
        await s.execute(
            update(m.Order)
            .where(m.Order.id == r)
            .values(
                fills_override=True,
                incident=incident,
                incident_at=None if incident is None else SUBMITTED,
            )
        )
        await s.commit()
    return r


async def get_order(sessions: async_sessionmaker[AsyncSession], row_id: int) -> m.Order:
    async with sessions() as s:
        order = await s.get(m.Order, row_id)
        assert order is not None
        return order


async def events_of(sessions: async_sessionmaker[AsyncSession], type_: str) -> list[Any]:
    async with sessions() as s:
        return list(await s.scalars(select(m.Event.payload).where(m.Event.type == type_)))


def sell_fill(fid: str, qty: str, price: str, *, seconds: int = 31) -> Fill:
    return fill(fid, "s1", "sell", qty, price, ts=T0 + timedelta(seconds=seconds))


async def test_a_flagged_row_books_one_synthetic_fill_for_the_shortfall(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)

    with capture_logs() as logs:
        assert await ledger.apply(upd(r, "canceled", "0.0005", avg="100")) == "applied"

    (synthetic,) = [f for f in await fill_rows(sessions) if f.side == "sell"]
    fee, asset = estimate_fee("sell", D("0.0005"), D(100), ALPACA)
    assert (synthetic.broker_fill_id, synthetic.qty, synthetic.price, synthetic.ts) == (
        "override:s1",
        D("0.0005"),
        D(100),
        SUBMITTED,
    )
    assert (synthetic.fee, synthetic.fee_asset, synthetic.fee_estimated) == (fee, asset, True)
    order = await get_order(sessions, r)
    assert order.settled_at is not None
    assert (order.filled_qty, order.incident, order.incident_at) == (D("0.0005"), None, None)
    (cleared,) = await events_of(sessions, "OrderIncidentCleared")
    assert (cleared["order_row_id"], cleared["reason"]) == (r, "fills_missing")
    assert "risk.order_incident_cleared" in [x["event"] for x in logs]
    assert await anomalies(sessions) == []


async def test_the_synthetic_price_completes_the_rows_notional(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)
    real = sell_fill("f1", "0.0002", "101")
    assert await ledger.apply(upd(r, "partially_filled", "0.0002", real)) == "applied"

    assert await ledger.apply(upd(r, "canceled", "0.0005", real, avg="100.4")) == "applied"

    synthetic = {f.broker_fill_id: f for f in await fill_rows(sessions)}["override:s1"]
    expected = ((D("0.0005") * D("100.4")) - D("0.0002") * D(101)) / D("0.0003")
    assert (synthetic.qty, synthetic.price) == (D("0.0003"), expected.quantize(TWELVE))
    assert (await get_order(sessions, r)).settled_at is not None


async def test_qty_counts_from_the_booked_total_when_a_booked_fill_is_missing_from_the_read(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)
    first = sell_fill("f1", "0.0002", "101")
    assert await ledger.apply(upd(r, "partially_filled", "0.0002", first)) == "applied"
    second = sell_fill("f2", "0.0001", "100", seconds=32)

    # f1 is booked but missing from this read: it still counts
    assert await ledger.apply(upd(r, "canceled", "0.0005", second, avg="100.4")) == "applied"

    booked = {f.broker_fill_id: f for f in await fill_rows(sessions) if f.side == "sell"}
    assert set(booked) == {"f1", "f2", "override:s1"}
    expected = (D("0.0005") * D("100.4") - D("0.0002") * D(101) - D("0.0001") * D(100)) / D(
        "0.0002"
    )
    assert (booked["override:s1"].qty, booked["override:s1"].price) == (
        D("0.0002"),
        expected.quantize(TWELVE),
    )
    order = await get_order(sessions, r)
    assert (order.filled_qty, order.settled_at is not None) == (D("0.0005"), True)


async def test_a_non_positive_price_falls_back_to_the_average(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)
    real = sell_fill("f1", "0.0004", "200")  # 0.08 of notional > 0.0005 * 100
    assert await ledger.apply(upd(r, "partially_filled", "0.0004", real)) == "applied"

    with capture_logs() as logs:
        assert await ledger.apply(upd(r, "canceled", "0.0005", real, avg="100")) == "applied"

    synthetic = {f.broker_fill_id: f for f in await fill_rows(sessions)}["override:s1"]
    assert (synthetic.qty, synthetic.price) == (D("0.0001"), D(100))
    (warning,) = [x for x in logs if x["event"] == "ledger.override_price_fallback"]
    assert warning["log_level"] == "warning"
    assert warning["order_row"] == r


async def test_no_synthetic_fill_when_the_real_fills_arrived(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)
    one, two = sell_fill("f1", "0.0002", "101"), sell_fill("f2", "0.0003", "100", seconds=32)

    assert await ledger.apply(upd(r, "filled", "0.0005", one, two, avg="100.4")) == "applied"

    assert {f.broker_fill_id for f in await fill_rows(sessions) if f.side == "sell"} == {
        "f1",
        "f2",
    }
    order = await get_order(sessions, r)
    assert (order.settled_at is not None, order.incident) == (True, None)


async def test_real_fills_arriving_partly_after_the_repair_book_and_the_rest_is_synthetic(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)
    real = sell_fill("f1", "0.0002", "101")

    assert await ledger.apply(upd(r, "canceled", "0.0005", real, avg="100.4")) == "applied"

    booked = {f.broker_fill_id: f for f in await fill_rows(sessions) if f.side == "sell"}
    assert set(booked) == {"f1", "override:s1"}
    expected = ((D("0.0005") * D("100.4")) - D("0.0002") * D(101)) / D("0.0003")
    assert (booked["override:s1"].qty, booked["override:s1"].price) == (
        D("0.0003"),
        expected.quantize(TWELVE),
    )
    order = await get_order(sessions, r)
    assert (order.settled_at is not None, order.incident) == (True, None)


async def test_a_synthetic_fill_beyond_the_position_is_oversell_and_repair_oversell_settles_it(
    ledger: Ledger, bus: EventBus, sessions: async_sessionmaker[AsyncSession]
) -> None:  # Fable M4 (spec 9)
    position = await open_btc(ledger, sessions, "0.0002")  # qty JOURNAL, allowance Q (n = 1)
    r = await flagged(sessions, "0.0003")
    final = upd(r, "canceled", "0.0003", avg="100")

    assert await ledger.apply(final) == "anomaly"

    (anomaly,) = await anomalies(sessions)
    assert anomaly["kind"] == "oversell"
    assert [f.side for f in await fill_rows(sessions)] == ["buy"]
    order = await get_order(sessions, r)
    assert (order.incident, order.settled_at) == ("fills_missing", None)

    plan = await prepare_oversell(sessions, r)
    await commit(bus, plan, evidence="checked the order at Alpaca", operator="op", now=T0)

    assert await ledger.apply(final) == "applied"

    (synthetic,) = [f for f in await fill_rows(sessions) if f.side == "sell"]
    assert (synthetic.broker_fill_id, synthetic.qty) == ("override:s1", D("0.0003"))
    assert synthetic.external_qty == D("0.0003") - JOURNAL - Q
    order = await get_order(sessions, r)
    assert (order.settled_at is not None, order.incident) == (True, None)
    assert (await get_position(sessions, position.id)).closed_at is not None
    (sold,) = await events_of(sessions, "ExternalHoldingSold")
    assert (sold["order_row_id"], D(sold["external_qty"])) == (r, D("0.0003") - JOURNAL - Q)
    assert len(await events_of(sessions, "OrderIncidentCleared")) == 1


async def test_the_override_never_builds_a_fill_on_a_buy_row(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:  # Fable N4
    r = await flagged(sessions, side="buy", broker_id="b1", incident=None)

    assert await ledger.apply(upd(r, "canceled", "0.0005", avg="100")) == "anomaly"

    (anomaly,) = await anomalies(sessions)
    assert anomaly["kind"] == "invalid_fill"
    assert "buy" in anomaly["detail"]
    assert await fill_rows(sessions) == []
    assert (await get_order(sessions, r)).settled_at is None


@pytest.mark.parametrize("avg", ["0", "-1"])
async def test_a_non_positive_average_is_invalid_fill(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession], avg: str
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)

    assert await ledger.apply(upd(r, "canceled", "0.0005", avg=avg)) == "anomaly"

    (anomaly,) = await anomalies(sessions)
    assert (anomaly["kind"], "price" in anomaly["detail"]) == ("invalid_fill", True)
    assert [f.side for f in await fill_rows(sessions)] == ["buy"]
    order = await get_order(sessions, r)
    assert (order.incident, order.settled_at) == ("fills_missing", None)


async def test_an_override_without_a_broker_id_is_invalid_fill(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)
    async with sessions() as s:
        await s.execute(update(m.Order).where(m.Order.id == r).values(broker_order_id=None))
        await s.commit()

    assert await ledger.apply(upd(r, "canceled", "0.0005", avg="100")) == "anomaly"

    (anomaly,) = await anomalies(sessions)
    assert (anomaly["kind"], "broker id None" in anomaly["detail"]) == ("invalid_fill", True)
    assert [f.side for f in await fill_rows(sessions)] == ["buy"]
    assert (await get_order(sessions, r)).incident == "fills_missing"


async def test_an_override_without_a_fee_schedule_is_invalid_fill(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)

    assert await ledger.apply(upd(r, "canceled", "0.0005", fees=None, avg="100")) == "anomaly"

    (anomaly,) = await anomalies(sessions)
    assert (anomaly["kind"], "fee schedule" in anomaly["detail"]) == ("invalid_fill", True)
    assert [f.side for f in await fill_rows(sessions)] == ["buy"]


async def test_a_flagged_update_without_avg_price_books_no_fill(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)

    with capture_logs() as logs:
        assert await ledger.apply(upd(r, "canceled", "0.0005")) == "applied"

    assert [f.side for f in await fill_rows(sessions)] == ["buy"]
    order = await get_order(sessions, r)
    assert (order.status, order.settled_at, order.incident) == ("canceled", None, "fills_missing")
    (warning,) = [x for x in logs if x["event"] == "ledger.override_without_price"]
    assert warning["order_row"] == r
    assert await anomalies(sessions) == []


async def test_a_late_update_after_the_override_settled_is_a_noop(
    ledger: Ledger, sessions: async_sessionmaker[AsyncSession]
) -> None:  # dry run B: `apply` directly, `apply_all` reads only unsettled rows
    await open_btc(ledger, sessions, "0.001")
    r = await flagged(sessions)
    assert await ledger.apply(upd(r, "canceled", "0.0005", avg="100")) == "applied"
    before = await fill_rows(sessions)

    with capture_logs() as logs:
        late = upd(r, "filled", "0.0005", sell_fill("f1", "0.0005", "100"), avg="100")
        assert await ledger.apply(late) == "noop"

    assert [f.id for f in await fill_rows(sessions)] == [f.id for f in before]
    (warning,) = [x for x in logs if x["event"] == "ledger.late_fill_after_override"]
    assert (warning["log_level"], warning["order_row"]) == ("warning", r)
    assert await anomalies(sessions) == []
