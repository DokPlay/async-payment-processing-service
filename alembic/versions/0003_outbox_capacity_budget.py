"""Add a transactionally locked pending outbox capacity budget.

Revision ID: 0003_outbox_capacity_budget
Revises: 0002_outbox_retention_index
Create Date: 2026-07-13
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0003_outbox_capacity_budget"
down_revision: str | None = "0002_outbox_retention_index"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("outbox", sa.Column("reserved_bytes", sa.Integer(), nullable=True))
    op.execute(
        """
        UPDATE outbox
        SET reserved_bytes = GREATEST(
            octet_length(payload::text) + octet_length(headers::text)
            + octet_length(event_type) + 64,
            1
        )
        """
    )
    op.alter_column("outbox", "reserved_bytes", nullable=False)
    op.create_check_constraint(
        "ck_outbox_reserved_bytes_positive",
        "outbox",
        "reserved_bytes > 0",
    )
    op.create_table(
        "outbox_capacity",
        sa.Column("id", sa.SmallInteger(), nullable=False),
        sa.Column("pending_rows", sa.BigInteger(), nullable=False),
        sa.Column("pending_bytes", sa.BigInteger(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("id = 1", name="ck_outbox_capacity_singleton"),
        sa.CheckConstraint(
            "pending_rows >= 0",
            name="ck_outbox_capacity_pending_rows_nonnegative",
        ),
        sa.CheckConstraint(
            "pending_bytes >= 0",
            name="ck_outbox_capacity_pending_bytes_nonnegative",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_outbox_capacity"),
    )
    op.execute(
        """
        INSERT INTO outbox_capacity (id, pending_rows, pending_bytes)
        SELECT 1, count(*), COALESCE(sum(reserved_bytes), 0)
        FROM outbox
        WHERE published_at IS NULL
        """
    )


def downgrade() -> None:
    op.drop_table("outbox_capacity")
    op.drop_constraint("ck_outbox_reserved_bytes_positive", "outbox", type_="check")
    op.drop_column("outbox", "reserved_bytes")
