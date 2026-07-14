from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from payment_service.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_service.messaging.consumer import (
    PaymentConsumer,
    PaymentCreatedEvent,
    RetryLineageError,
)
from payment_service.services.fake_gateway import GatewayResult
from payment_service.services.webhook_sender import WebhookDeliveryResult

EVENT_ID = UUID("92246093-9874-4fc6-9ddd-31e7448fb36c")
PAYMENT_ID = UUID("7221b75b-b307-4b52-805d-558793a5f068")
NOW = datetime(2026, 7, 12, 12, 0, tzinfo=UTC)


def event_payload() -> dict[str, object]:
    return {
        "event_id": str(EVENT_ID),
        "event_type": "payment.created.v1",
        "schema_version": 1,
        "occurred_at": NOW.isoformat(),
        "payment_id": str(PAYMENT_ID),
    }


def pending_payment() -> SimpleNamespace:
    return SimpleNamespace(
        id=PAYMENT_ID,
        amount=Decimal("1250.50"),
        currency=Currency.RUB,
        status=PaymentStatus.PENDING,
        failure_code=None,
        processed_at=None,
        webhook_event_id=UUID("c1aad2f2-bd61-4ac2-bae9-9c7651ec414c"),
        webhook_url="https://client.example/webhook",
        webhook_status=WebhookStatus.PENDING,
        webhook_attempts=0,
        webhook_last_status=None,
        webhook_last_error=None,
        webhook_delivered_at=None,
        updated_at=NOW,
    )


class RecordingMessage:
    def __init__(self, attempt: int = 1) -> None:
        self.headers: dict[str, Any] = {
            "x-attempt": attempt,
            "x-original-event-id": str(EVENT_ID),
        }
        self.message_id = str(EVENT_ID)
        self.correlation_id = str(PAYMENT_ID)
        self.ack_count = 0
        self.nack_count = 0
        self.reject_calls: list[bool] = []

    async def ack(self, multiple: bool = False) -> None:
        self.ack_count += 1

    async def nack(self, multiple: bool = False, requeue: bool = True) -> None:
        self.nack_count += 1

    async def reject(self, requeue: bool = False) -> None:
        self.reject_calls.append(requeue)


class RecordingPublisher:
    def __init__(self) -> None:
        self.calls: list[tuple[object, dict[str, Any]]] = []

    async def publish(self, payload: object, **kwargs: Any) -> bool:
        self.calls.append((payload, kwargs))
        return True


class RecordingTopology:
    def __init__(self) -> None:
        self.first_retry = RecordingPublisher()
        self.second_retry = RecordingPublisher()

    def retry_publisher(self, current_attempt: int) -> RecordingPublisher:
        if current_attempt == 1:
            return self.first_retry
        if current_attempt == 2:
            return self.second_retry
        raise ValueError(current_attempt)


class RecordingGateway:
    def __init__(self, result: GatewayResult) -> None:
        self.result = result
        self.calls: list[UUID] = []

    async def process(self, payment_id: UUID) -> GatewayResult:
        self.calls.append(payment_id)
        return self.result


class SequencedWebhookSender:
    def __init__(self, results: Sequence[WebhookDeliveryResult]) -> None:
        self._results = iter(results)
        self.calls: list[SimpleNamespace] = []

    async def send(self, payment: SimpleNamespace) -> WebhookDeliveryResult:
        self.calls.append(payment)
        return next(self._results)


class StatefulConsumer(PaymentConsumer):
    def __init__(
        self,
        *,
        payment: SimpleNamespace,
        topology: RecordingTopology,
        gateway: RecordingGateway,
        sender: SequencedWebhookSender,
    ) -> None:
        super().__init__(
            session_factory=lambda: None,  # type: ignore[arg-type,return-value]
            topology=topology,  # type: ignore[arg-type]
            gateway=gateway,  # type: ignore[arg-type]
            webhook_sender=sender,  # type: ignore[arg-type]
            clock=lambda: NOW,
        )
        self.payment = payment
        self.checkpoints: list[GatewayResult] = []
        self.webhook_updates: list[tuple[WebhookDeliveryResult, bool]] = []
        self.authoritative_attempt = 1

    @asynccontextmanager
    async def _serialize_event(
        self,
        event: PaymentCreatedEvent,
    ) -> AsyncIterator[None]:
        yield

    async def _load_authoritative_payment(self, event: Any) -> SimpleNamespace:  # type: ignore[override]
        assert event.payment_id == self.payment.id
        return self.payment

    async def _load_payment(self, payment_id: UUID) -> SimpleNamespace:  # type: ignore[override]
        assert payment_id == self.payment.id
        return self.payment

    async def _authoritative_attempt(self, event: PaymentCreatedEvent) -> int:
        return self.authoritative_attempt

    async def _advance_retry_generation(
        self,
        event: PaymentCreatedEvent,
        attempt: int,
    ) -> None:
        if attempt != self.authoritative_attempt:
            raise RetryLineageError
        self.authoritative_attempt += 1

    async def _persist_terminal_checkpoint(
        self,
        payment_id: UUID,
        result: GatewayResult,
    ) -> None:
        assert payment_id == self.payment.id
        self.checkpoints.append(result)
        self.payment.status = result.status
        self.payment.failure_code = result.failure_code
        self.payment.processed_at = NOW

    async def _persist_webhook_result(
        self,
        event: PaymentCreatedEvent,
        attempt: int,
        delivery: WebhookDeliveryResult,
        *,
        exhausted: bool,
        advance_retry: bool,
    ) -> None:
        if attempt != self.authoritative_attempt:
            raise RetryLineageError
        self.webhook_updates.append((delivery, exhausted))
        self.payment.webhook_attempts += 1
        if delivery.delivered:
            self.payment.webhook_status = WebhookStatus.DELIVERED
        elif exhausted:
            self.payment.webhook_status = WebhookStatus.EXHAUSTED
        if advance_retry:
            self.authoritative_attempt += 1


@pytest.mark.asyncio
async def test_business_decline_is_terminal_and_successful_webhook_acks_without_retry() -> None:
    payment = pending_payment()
    topology = RecordingTopology()
    gateway = RecordingGateway(
        GatewayResult(PaymentStatus.FAILED, failure_code="gateway_declined"),
    )
    delivered = WebhookDeliveryResult(
        delivered=True,
        retryable=False,
        status_code=204,
    )
    sender = SequencedWebhookSender([delivered])
    consumer = StatefulConsumer(
        payment=payment,
        topology=topology,
        gateway=gateway,
        sender=sender,
    )
    message = RecordingMessage()

    await consumer.handle(event_payload(), message)

    assert gateway.calls == [PAYMENT_ID]
    assert consumer.checkpoints == [
        GatewayResult(PaymentStatus.FAILED, failure_code="gateway_declined"),
    ]
    assert payment.status == PaymentStatus.FAILED
    assert payment.failure_code == "gateway_declined"
    assert consumer.webhook_updates == [(delivered, False)]
    assert message.ack_count == 1
    assert message.reject_calls == []
    assert topology.first_retry.calls == []
    assert topology.second_retry.calls == []


@pytest.mark.asyncio
async def test_redelivery_after_terminal_checkpoint_never_invokes_gateway_twice() -> None:
    payment = pending_payment()
    topology = RecordingTopology()
    gateway = RecordingGateway(GatewayResult(PaymentStatus.SUCCEEDED))
    retryable = WebhookDeliveryResult(
        delivered=False,
        retryable=True,
        status_code=503,
        error="HTTP 503",
    )
    delivered = WebhookDeliveryResult(
        delivered=True,
        retryable=False,
        status_code=204,
    )
    sender = SequencedWebhookSender([retryable, delivered])
    consumer = StatefulConsumer(
        payment=payment,
        topology=topology,
        gateway=gateway,
        sender=sender,
    )

    first_delivery = RecordingMessage(attempt=1)
    await consumer.handle(event_payload(), first_delivery)

    assert payment.status == PaymentStatus.SUCCEEDED
    assert gateway.calls == [PAYMENT_ID]
    assert first_delivery.ack_count == 1
    assert first_delivery.reject_calls == []
    assert len(topology.first_retry.calls) == 1

    redelivery = RecordingMessage(attempt=2)
    await consumer.handle(event_payload(), redelivery)

    assert gateway.calls == [PAYMENT_ID]
    assert len(consumer.checkpoints) == 1
    assert len(sender.calls) == 2
    assert payment.webhook_status == WebhookStatus.DELIVERED
    assert redelivery.ack_count == 1
    assert redelivery.reject_calls == []
    assert topology.second_retry.calls == []
