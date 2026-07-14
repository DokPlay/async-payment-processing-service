"""Singleton counter used to bound the pending transactional outbox."""

from datetime import datetime

from sqlalchemy import BigInteger, CheckConstraint, DateTime, SmallInteger, func
from sqlalchemy.orm import Mapped, mapped_column

from payment_service.db.base import Base


class OutboxCapacity(Base):
    __tablename__ = "outbox_capacity"
    __table_args__ = (
        CheckConstraint("id = 1", name="singleton"),
        CheckConstraint("pending_rows >= 0", name="pending_rows_nonnegative"),
        CheckConstraint("pending_bytes >= 0", name="pending_bytes_nonnegative"),
    )

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, default=1)
    pending_rows: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    pending_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )
