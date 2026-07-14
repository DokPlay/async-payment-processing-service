# ruff: noqa: S608

from __future__ import annotations

import shutil
import subprocess

import pytest

# The formatted strings below are Python programs executed inside fixed local
# Docker services; no SQL text is interpolated from untrusted input.

pytestmark = pytest.mark.integration

PAYMENT_ID = "8fd618aa-d36d-4c64-a120-b8646956cab8"
EVENT_ID = "5a2e18bf-1e5a-4e0a-aa77-b479a2895f05"


def compose(*arguments: str, stdin: str | None = None) -> str:
    docker = shutil.which("docker")
    if docker is None:
        pytest.skip("Docker CLI is unavailable")
    result = subprocess.run(  # noqa: S603
        [docker, "compose", *arguments],
        check=False,
        capture_output=True,
        input=stdin,
        text=True,
        timeout=60,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"docker compose {' '.join(arguments)} failed ({result.returncode})\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}",
        )
    return result.stdout.strip()


SEED = f'''  # noqa: S608
import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import delete

from payment_service.db.models import Outbox, Payment
from payment_service.db.session import async_session_factory, engine
from payment_service.domain.enums import Currency, PaymentStatus, WebhookStatus


async def main() -> None:
    payment_id = UUID("{PAYMENT_ID}")
    event_id = UUID("{EVENT_ID}")
    now = datetime.now(UTC)
    async with async_session_factory() as session, session.begin():
        await session.execute(delete(Outbox).where(Outbox.id == event_id))
        await session.execute(delete(Payment).where(Payment.id == payment_id))
        session.add(
            Payment(
                id=payment_id,
                amount=Decimal("1.00"),
                currency=Currency.RUB,
                status=PaymentStatus.PENDING,
                idempotency_key="consumer-serialization-integration",
                request_fingerprint="0" * 64,
                webhook_url="https://example.com/webhook",
                webhook_event_id=UUID("069b9f10-471d-4ed6-a7a4-c6245991ebec"),
                webhook_status=WebhookStatus.PENDING,
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        session.add(
            Outbox(
                id=event_id,
                aggregate_id=payment_id,
                event_type="payment.created.v1",
                schema_version=1,
                payload={{
                    "event_id": str(event_id),
                    "event_type": "payment.created.v1",
                    "schema_version": 1,
                    "occurred_at": now.isoformat(),
                    "payment_id": str(payment_id),
                }},
                headers={{"x-attempt": 1}},
                created_at=now,
                published_at=now,
                attempts=1,
                next_attempt_at=now,
                reserved_bytes=1,
            )
        )
    await engine.dispose()


asyncio.run(main())
'''


PROBE = f'''  # noqa: S608
import asyncio
from types import SimpleNamespace
from uuid import UUID

from sqlalchemy import select

from payment_service.db.models import Outbox, Payment
from payment_service.db.session import async_session_factory, engine
from payment_service.domain.enums import PaymentStatus, WebhookStatus
from payment_service.messaging.consumer import PaymentConsumer
from payment_service.services.fake_gateway import GatewayResult
from payment_service.services.webhook_sender import WebhookDeliveryResult


PAYMENT_ID = UUID("{PAYMENT_ID}")
EVENT_ID = UUID("{EVENT_ID}")


class Message:
    def __init__(self) -> None:
        self.headers = {{
            "x-attempt": 1,
            "x-original-event-id": str(EVENT_ID),
        }}
        self.message_id = str(EVENT_ID)
        self.correlation_id = str(PAYMENT_ID)
        self.acks = 0
        self.nacks = 0
        self.rejects = 0

    async def ack(self, multiple: bool = False) -> None:
        self.acks += 1

    async def nack(self, multiple: bool = False, requeue: bool = True) -> None:
        self.nacks += 1

    async def reject(self, requeue: bool = False) -> None:
        self.rejects += 1


class Gateway:
    def __init__(self) -> None:
        self.calls = 0
        self.active = 0
        self.max_active = 0

    async def process(self, payment_id: UUID) -> GatewayResult:
        assert payment_id == PAYMENT_ID
        self.calls += 1
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        await asyncio.sleep(0.25)
        self.active -= 1
        return GatewayResult(PaymentStatus.SUCCEEDED)


class Sender:
    def __init__(self) -> None:
        self.calls = 0

    async def send(self, payment: Payment) -> WebhookDeliveryResult:
        assert payment.id == PAYMENT_ID
        self.calls += 1
        await asyncio.sleep(0.1)
        return WebhookDeliveryResult(delivered=True, retryable=False, status_code=204)


class Topology:
    def retry_publisher(self, current_attempt: int) -> SimpleNamespace:
        raise AssertionError("successful delivery must not schedule a retry")


async def main() -> None:
    async with async_session_factory() as session:
        outbox = await session.scalar(select(Outbox).where(Outbox.id == EVENT_ID))
        assert outbox is not None
        payload = dict(outbox.payload)

    gateway = Gateway()
    sender = Sender()
    topology = Topology()
    consumers = [
        PaymentConsumer(
            session_factory=async_session_factory,
            topology=topology,
            gateway=gateway,
            webhook_sender=sender,
        )
        for _ in range(2)
    ]
    messages = [Message(), Message()]

    await asyncio.gather(
        *(consumer.handle(payload, message) for consumer, message in zip(consumers, messages))
    )

    assert gateway.calls == 1, gateway.calls
    assert gateway.max_active == 1, gateway.max_active
    assert sender.calls == 1, sender.calls
    assert [message.acks for message in messages] == [1, 1]
    assert all(message.nacks == 0 and message.rejects == 0 for message in messages)
    async with async_session_factory() as session:
        payment = await session.get(Payment, PAYMENT_ID)
        assert payment is not None
        assert payment.status == PaymentStatus.SUCCEEDED
        assert payment.webhook_status == WebhookStatus.DELIVERED
        assert payment.webhook_attempts == 1
    await engine.dispose()


asyncio.run(main())
'''


CLEANUP = f'''  # noqa: S608
import asyncio
from uuid import UUID

from sqlalchemy import delete

from payment_service.db.models import Outbox, Payment
from payment_service.db.session import async_session_factory, engine


async def main() -> None:
    async with async_session_factory() as session, session.begin():
        await session.execute(delete(Outbox).where(Outbox.id == UUID("{EVENT_ID}")))
        await session.execute(delete(Payment).where(Payment.id == UUID("{PAYMENT_ID}")))
    await engine.dispose()


asyncio.run(main())
'''


def run_owner_script(script: str) -> None:
    compose(
        "run",
        "--rm",
        "--no-deps",
        "-T",
        "migration",
        "python",
        "-",
        stdin=script,
    )


def test_duplicate_deliveries_are_serialized_before_external_side_effects() -> None:
    run_owner_script(SEED)
    try:
        compose("exec", "-T", "consumer", "python", "-", stdin=PROBE)
    finally:
        run_owner_script(CLEANUP)
