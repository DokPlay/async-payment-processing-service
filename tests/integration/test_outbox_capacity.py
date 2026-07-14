"""Database-backed regression coverage for the global pending outbox budget."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def compose(*arguments: str, stdin: str | None = None) -> str:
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
        timeout=45,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"docker compose {' '.join(arguments)} failed ({result.returncode})\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}",
        )
    return result.stdout.strip()


OUTBOX_CAPACITY_PROBE = r"""
import asyncio
from typing import Any
from uuid import uuid4

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from payment_service.core.config import get_settings
from payment_service.db.models import Outbox, OutboxCapacity, Payment
from payment_service.domain.errors import OutboxCapacityExceededError
from payment_service.schemas.payments import PaymentCreate
from payment_service.services.outbox_relay import OutboxRelay
from payment_service.services.payment_service import CreatePaymentResult, PaymentService


class ConfirmingPublisher:
    async def publish(self, payload: object, **kwargs: Any) -> bool:
        return True


async def main() -> None:
    engine = create_async_engine(get_settings().database_url, pool_pre_ping=True)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    request = PaymentCreate(
        amount="1.00",
        currency="RUB",
        webhook_url="https://example.com/webhook",
    )
    keys = [f"capacity-{uuid4()}" for _ in range(2)]

    async def create(key: str) -> tuple[str, CreatePaymentResult]:
        async with sessions() as session:
            result = await PaymentService(
                session,
                max_pending_outbox_rows=1,
                max_pending_outbox_bytes=1_000_000,
            ).create_payment(request, idempotency_key=key, request_id=key)
            return key, result

    try:
        outcomes = await asyncio.gather(*(create(key) for key in keys), return_exceptions=True)
        accepted = [outcome for outcome in outcomes if isinstance(outcome, tuple)]
        rejected = [
            outcome for outcome in outcomes if isinstance(outcome, OutboxCapacityExceededError)
        ]
        assert len(accepted) == 1, outcomes
        assert len(rejected) == 1, outcomes

        accepted_key, accepted_result = accepted[0]
        assert accepted_result.replayed is False
        replay_key, replay_result = await create(accepted_key)
        assert replay_key == accepted_key
        assert replay_result.replayed is True

        async with sessions() as session:
            payment_count = await session.scalar(
                select(func.count())
                .select_from(Payment)
                .where(Payment.idempotency_key.in_(keys))
            )
            pending_count = await session.scalar(
                select(func.count())
                .select_from(Outbox)
                .join(Payment, Payment.id == Outbox.aggregate_id)
                .where(
                    Payment.idempotency_key.in_(keys),
                    Outbox.published_at.is_(None),
                )
            )
            capacity = await session.get(OutboxCapacity, 1)
        assert payment_count == 1
        assert pending_count == 1
        assert capacity is not None
        assert capacity.pending_rows == 1

        relay = OutboxRelay(
            session_factory=sessions,
            publisher=ConfirmingPublisher(),
        )
        assert await relay.run_once() == 1
        async with sessions() as session:
            released = await session.get(OutboxCapacity, 1)
        assert released is not None
        assert released.pending_rows == 0
        assert released.pending_bytes == 0
    finally:
        async with sessions() as session, session.begin():
            payment_ids = list(
                await session.scalars(
                    select(Payment.id).where(Payment.idempotency_key.in_(keys))
                )
            )
            if payment_ids:
                await session.execute(
                    delete(Outbox).where(Outbox.aggregate_id.in_(payment_ids))
                )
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


def test_concurrent_admission_is_bounded_and_replay_survives_full_budget() -> None:
    consumer_was_running = (
        "consumer"
        in compose(
            "ps",
            "--services",
            "--status",
            "running",
        ).splitlines()
    )
    if consumer_was_running:
        compose("stop", "consumer")
    try:
        compose(
            "run",
            "--rm",
            "--no-deps",
            "--entrypoint",
            "python",
            "migration",
            "-",
            stdin=OUTBOX_CAPACITY_PROBE,
        )
    finally:
        if consumer_was_running:
            compose("up", "-d", "--no-build", "--wait", "consumer")
