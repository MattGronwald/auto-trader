"""fee rounding, estimated fees and fill overrides (WP 1.6b)

Positions get `fee_rounding_qty`, symbol dust the carried `rounding_allowance`, fills the
`fee_estimated` flag and orders the `fills_override` flag.

Revision ID: 0008
Revises: 0007
Create Date: 2026-12-04 12:00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

import autotrader.journal.types

revision: str = "0008"
down_revision: str | Sequence[str] | None = "0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

Money = autotrader.journal.types.Money


def upgrade() -> None:
    with op.batch_alter_table("positions") as batch:
        batch.add_column(sa.Column("fee_rounding_qty", Money(), server_default="0", nullable=False))
    with op.batch_alter_table("symbol_dust") as batch:
        batch.add_column(
            sa.Column("rounding_allowance", Money(), server_default="0", nullable=False)
        )
    with op.batch_alter_table("fills") as batch:
        batch.add_column(
            sa.Column("fee_estimated", sa.Boolean(), server_default=sa.false(), nullable=False)
        )
    with op.batch_alter_table("orders") as batch:
        batch.add_column(
            sa.Column("fills_override", sa.Boolean(), server_default=sa.false(), nullable=False)
        )


def downgrade() -> None:
    with op.batch_alter_table("orders") as batch:
        batch.drop_column("fills_override")
    with op.batch_alter_table("fills") as batch:
        batch.drop_column("fee_estimated")
    with op.batch_alter_table("symbol_dust") as batch:
        batch.drop_column("rounding_allowance")
    with op.batch_alter_table("positions") as batch:
        batch.drop_column("fee_rounding_qty")
