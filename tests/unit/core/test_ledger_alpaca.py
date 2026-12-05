"""Ledger against Alpaca-shaped fills (WP 1.6b; spec 2026-12-04-alpaca-fills-ledger-
design.md): fill validation, loose comparison of estimated fees. Shared harness for the
later 1.6b ledger tests."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from decimal import Decimal as D
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autotrader.broker.alpaca import FEE_TIERS
from autotrader.broker.base import Fill, estimate_fee
from autotrader.core.bus import EventBus
from autotrader.core.kill import PAUSED_KEY
from autotrader.core.ledger import Ledger
from autotrader.journal import models as m
from autotrader.journal import repo
from autotrader.journal.db import make_engine, make_sessionmaker, upgrade
from autotrader.risk.types import OrderUpdate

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


def upd(row_id: int, status: str, filled: str, *fills: Fill) -> OrderUpdate:
    """Tasks 4 and 10 add the `fees` and `avg` parameters with the fields they need."""
    return OrderUpdate(
        order_row_id=row_id,
        status=status,
        filled_qty=D(filled),
        fills=fills,
        min_qty=D("0.0001"),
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
