from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def compose(
    *arguments: str,
    stdin: str | None = None,
    timeout_seconds: float = 30,
) -> str:
    docker = shutil.which("docker")
    if docker is None:
        pytest.skip("Docker CLI is unavailable")
    result = subprocess.run(  # noqa: S603
        [docker, "compose", *arguments],
        cwd=PROJECT_ROOT,
        check=False,
        capture_output=True,
        input=stdin,
        text=True,
        timeout=timeout_seconds,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"docker compose {' '.join(arguments)} failed ({result.returncode})\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}",
        )
    return result.stdout.strip()


ATOMIC_ROLLBACK_PROBE = r"""
import asyncio
from typing import Any
from uuid import uuid4

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from payment_service.core.config import get_settings
from payment_service.db.models import Outbox, Payment
from payment_service.schemas.payments import PaymentCreate
from payment_service.services.payment_service import PaymentService


class InjectedOutboxFailure(RuntimeError):
    pass


class FailOutboxFlushSession(AsyncSession):
    async def flush(self, objects: Any = None) -> None:
        if any(isinstance(instance, Outbox) for instance in self.new):
            raise InjectedOutboxFailure("outbox insert failed")
        await super().flush(objects)


async def main() -> None:
    engine = create_async_engine(get_settings().database_url, pool_pre_ping=True)
    failing_sessions = async_sessionmaker(
        engine,
        class_=FailOutboxFlushSession,
        expire_on_commit=False,
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    marker = f"atomic-rollback-{uuid4()}"
    request = PaymentCreate(
        amount="10.00",
        currency="RUB",
        metadata={"probe": marker},
        webhook_url="https://example.com/webhook",
    )

    try:
        try:
            async with failing_sessions() as session:
                await PaymentService(session).create_payment(
                    request,
                    idempotency_key=marker,
                    request_id=marker,
                )
        except InjectedOutboxFailure:
            pass
        else:
            raise AssertionError("the injected outbox failure was not raised")

        async with sessions() as session:
            payment_count = await session.scalar(
                select(func.count()).select_from(Payment).where(Payment.idempotency_key == marker)
            )
            outbox_count = await session.scalar(
                select(func.count())
                .select_from(Outbox)
                .where(Outbox.headers["request_id"].astext == marker)
            )
        assert payment_count == 0, payment_count
        assert outbox_count == 0, outbox_count
    finally:
        await engine.dispose()


asyncio.run(main())
"""


CONCURRENT_RELAY_PROBE = r"""
import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from payment_service.core.config import get_settings
from payment_service.db.models import Outbox, OutboxCapacity, Payment
from payment_service.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_service.services.outbox_relay import OutboxRelay


class BarrierPublisher:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self._arrivals = 0
        self._lock = asyncio.Lock()
        self._both_relays_publishing = asyncio.Event()

    async def publish(self, payload: object, **kwargs: Any) -> bool:
        async with self._lock:
            self.calls.append(str(kwargs["message_id"]))
            self._arrivals += 1
            if self._arrivals >= 2:
                self._both_relays_publishing.set()
        await asyncio.wait_for(self._both_relays_publishing.wait(), timeout=5)
        return True


async def main() -> None:
    engine = create_async_engine(get_settings().database_url, pool_pre_ping=True)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    now = datetime.now(UTC)
    marker = f"concurrent-relay-{uuid4()}"
    payment_ids = [uuid4() for _ in range(6)]
    outbox_ids = [uuid4() for _ in range(6)]

    try:
        async with sessions() as session, session.begin():
            for payment_id in payment_ids:
                session.add(
                    Payment(
                        id=payment_id,
                        amount=Decimal("1.00"),
                        currency=Currency.RUB,
                        status=PaymentStatus.PENDING,
                        idempotency_key=f"{marker}-{payment_id}",
                        request_fingerprint="0" * 64,
                        webhook_url="https://example.com/webhook",
                        webhook_event_id=uuid4(),
                        webhook_status=WebhookStatus.PENDING,
                        created_at=now,
                        updated_at=now,
                    )
                )
            # The models intentionally expose no ORM relationship, so establish
            # the foreign-key parents before adding the outbox children.
            await session.flush()
            for payment_id, outbox_id in zip(payment_ids, outbox_ids, strict=True):
                session.add(
                    Outbox(
                        id=outbox_id,
                        aggregate_id=payment_id,
                        event_type="payment.created.v1",
                        schema_version=1,
                        payload={"payment_id": str(payment_id), "probe": marker},
                        headers={"request_id": marker},
                        created_at=now,
                        attempts=0,
                        next_attempt_at=now,
                        reserved_bytes=1,
                    )
                )
            capacity = await session.scalar(
                select(OutboxCapacity).where(OutboxCapacity.id == 1).with_for_update()
            )
            assert capacity is not None
            capacity.pending_rows += len(outbox_ids)
            capacity.pending_bytes += len(outbox_ids)

        publisher = BarrierPublisher()
        relay_one = OutboxRelay(
            session_factory=sessions,
            publisher=publisher,
            batch_size=3,
            clock=lambda: now,
        )
        relay_two = OutboxRelay(
            session_factory=sessions,
            publisher=publisher,
            batch_size=3,
            clock=lambda: now,
        )

        selected = await asyncio.gather(relay_one.run_once(), relay_two.run_once())

        assert sorted(selected) == [3, 3], selected
        assert len(publisher.calls) == 6, publisher.calls
        assert len(set(publisher.calls)) == 6, publisher.calls
        assert set(publisher.calls) == {str(event_id) for event_id in outbox_ids}

        async with sessions() as session:
            published_count = await session.scalar(
                select(func.count())
                .select_from(Outbox)
                .where(Outbox.id.in_(outbox_ids), Outbox.published_at.is_not(None))
            )
        assert published_count == 6, published_count
    finally:
        async with sessions() as session, session.begin():
            await session.execute(delete(Outbox).where(Outbox.id.in_(outbox_ids)))
            await session.execute(delete(Payment).where(Payment.id.in_(payment_ids)))
            pending_rows, pending_bytes = (
                await session.execute(
                    select(
                        func.count(),
                        func.coalesce(func.sum(Outbox.reserved_bytes), 0),
                    ).where(Outbox.published_at.is_(None))
                )
            ).one()
            capacity = await session.scalar(
                select(OutboxCapacity).where(OutboxCapacity.id == 1).with_for_update()
            )
            assert capacity is not None
            capacity.pending_rows = int(pending_rows)
            capacity.pending_bytes = int(pending_bytes)
        await engine.dispose()


asyncio.run(main())
"""


OUTBOX_RETENTION_PROBE = r"""
import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import uuid4

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from payment_service.core.config import get_settings
from payment_service.db.models import Outbox, Payment
from payment_service.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_service.services.outbox_relay import OutboxRelay


class UnusedPublisher:
    async def publish(self, payload: object, **kwargs: Any) -> bool:
        raise AssertionError("retention cleanup must never publish")


async def main() -> None:
    engine = create_async_engine(get_settings().database_url, pool_pre_ping=True)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    now = datetime.now(UTC)
    marker = f"retention-{uuid4()}"
    payment_ids = [uuid4() for _ in range(6)]
    outbox_ids = [uuid4() for _ in range(6)]
    old_ids = outbox_ids[:2]
    fresh_id = outbox_ids[2]
    pending_id = outbox_ids[3]
    pending_payment_id = outbox_ids[4]
    pending_webhook_id = outbox_ids[5]

    try:
        async with sessions() as session, session.begin():
            for index, payment_id in enumerate(payment_ids):
                payment_status = (
                    PaymentStatus.PENDING if index == 4 else PaymentStatus.SUCCEEDED
                )
                webhook_status = (
                    WebhookStatus.PENDING
                    if index in {4, 5}
                    else WebhookStatus.EXHAUSTED
                    if index == 1
                    else WebhookStatus.DELIVERED
                )
                session.add(
                    Payment(
                        id=payment_id,
                        amount=Decimal("1.00"),
                        currency=Currency.RUB,
                        status=payment_status,
                        idempotency_key=f"{marker}-{payment_id}",
                        request_fingerprint="0" * 64,
                        webhook_url="https://example.com/webhook",
                        webhook_event_id=uuid4(),
                        webhook_status=webhook_status,
                        webhook_attempts=0 if webhook_status == WebhookStatus.PENDING else 1,
                        webhook_delivered_at=(
                            now if webhook_status == WebhookStatus.DELIVERED else None
                        ),
                        processed_at=(
                            None if payment_status == PaymentStatus.PENDING else now
                        ),
                        created_at=now - timedelta(days=10),
                        updated_at=now,
                    )
                )
            await session.flush()

            published_times = [
                now - timedelta(days=10),
                now - timedelta(days=9),
                now - timedelta(hours=1),
                None,
                now - timedelta(days=8),
                now - timedelta(days=8),
            ]
            for payment_id, outbox_id, published_at in zip(
                payment_ids,
                outbox_ids,
                published_times,
                strict=True,
            ):
                session.add(
                    Outbox(
                        id=outbox_id,
                        aggregate_id=payment_id,
                        event_type="payment.created.v1",
                        schema_version=1,
                        payload={"payment_id": str(payment_id), "probe": marker},
                        headers={"retention_probe": marker},
                        created_at=now - timedelta(days=10),
                        published_at=published_at,
                        attempts=0,
                        next_attempt_at=now + timedelta(days=365),
                    )
                )

        relay = OutboxRelay(
            session_factory=sessions,
            publisher=UnusedPublisher(),
            retention_hours=168,
            cleanup_batch_size=1,
            clock=lambda: now,
        )

        assert await relay.cleanup_published() == 1
        async with sessions() as session:
            old_remaining = await session.scalar(
                select(func.count()).select_from(Outbox).where(Outbox.id.in_(old_ids))
            )
            fresh_remaining = await session.scalar(
                select(func.count()).select_from(Outbox).where(Outbox.id == fresh_id)
            )
            pending_remaining = await session.scalar(
                select(func.count()).select_from(Outbox).where(Outbox.id == pending_id)
            )
            unfinished_remaining = await session.scalar(
                select(func.count())
                .select_from(Outbox)
                .where(Outbox.id.in_((pending_payment_id, pending_webhook_id)))
            )
        assert old_remaining == 1, old_remaining
        assert fresh_remaining == 1, fresh_remaining
        assert pending_remaining == 1, pending_remaining
        assert unfinished_remaining == 2, unfinished_remaining

        assert await relay.cleanup_published() == 1
        assert await relay.cleanup_published() == 0
        async with sessions() as session:
            retained_ids = set(
                await session.scalars(select(Outbox.id).where(Outbox.id.in_(outbox_ids)))
            )
        assert retained_ids == {
            fresh_id,
            pending_id,
            pending_payment_id,
            pending_webhook_id,
        }, retained_ids
    finally:
        async with sessions() as session, session.begin():
            await session.execute(delete(Outbox).where(Outbox.id.in_(outbox_ids)))
            await session.execute(delete(Payment).where(Payment.id.in_(payment_ids)))
        await engine.dispose()


asyncio.run(main())
"""


def run_owner_python_probe(probe: str, *, timeout_seconds: float = 30) -> str:
    """Run database-maintenance probes in an ephemeral owner container."""

    return compose(
        "run",
        "--rm",
        "--no-deps",
        "--entrypoint",
        "python",
        "migration",
        "-",
        stdin=probe,
        timeout_seconds=timeout_seconds,
    )


def test_payment_and_outbox_rollback_as_one_database_transaction() -> None:
    run_owner_python_probe(ATOMIC_ROLLBACK_PROBE)


@pytest.mark.chaos
def test_two_concurrent_relays_publish_each_locked_outbox_row_once() -> None:
    compose("stop", "consumer", timeout_seconds=45)
    try:
        run_owner_python_probe(CONCURRENT_RELAY_PROBE)
    finally:
        compose(
            "up",
            "--detach",
            "--no-build",
            "--wait",
            "consumer",
            timeout_seconds=90,
        )


def test_published_outbox_retention_is_bounded_and_preserves_pending() -> None:
    run_owner_python_probe(OUTBOX_RETENTION_PROBE)
