"""Idempotent payment consumer with explicit ACK/retry/DLQ transitions."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, Protocol
from uuid import UUID

from faststream import AckPolicy
from faststream.rabbit import RabbitMessage
from pydantic import AwareDatetime, BaseModel, ConfigDict, ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service.db.models import Payment
from payment_service.domain.enums import PaymentStatus, WebhookStatus
from payment_service.messaging.retry import (
    DEFAULT_MAX_ATTEMPTS,
    ORIGINAL_EVENT_HEADER,
    InvalidAttemptHeader,
    parse_attempt,
    require_confirmation,
    retry_headers,
)
from payment_service.messaging.topology import RabbitTopology
from payment_service.observability import record_handled_outcome
from payment_service.services.fake_gateway import FakePaymentGateway, GatewayResult
from payment_service.services.webhook_sender import (
    WebhookDeliveryResult,
    WebhookSender,
)

if TYPE_CHECKING:
    from faststream.rabbit import RabbitBroker

SessionFactory = Callable[[], AsyncSession]
Clock = Callable[[], datetime]

logger = logging.getLogger(__name__)


def utcnow() -> datetime:
    return datetime.now(UTC)


class PaymentCreatedEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    event_type: Literal["payment.created.v1"]
    schema_version: Literal[1]
    occurred_at: AwareDatetime
    payment_id: UUID


class IncomingPaymentMessage(Protocol):
    headers: dict[str, Any]
    message_id: str

    async def ack(self, multiple: bool = False) -> None: ...

    async def nack(self, multiple: bool = False, requeue: bool = True) -> None: ...

    async def reject(self, requeue: bool = False) -> None: ...


class PaymentMissingError(LookupError):
    pass


def _value(value: Any) -> str:
    return str(getattr(value, "value", value))


def _event_from_payload(payload: Any) -> PaymentCreatedEvent:
    if isinstance(payload, (bytes, bytearray, str)):
        return PaymentCreatedEvent.model_validate_json(payload)
    return PaymentCreatedEvent.model_validate(payload)


class PaymentConsumer:
    def __init__(
        self,
        *,
        session_factory: SessionFactory,
        topology: RabbitTopology,
        gateway: FakePaymentGateway,
        webhook_sender: WebhookSender,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        clock: Clock = utcnow,
    ) -> None:
        if max_attempts != DEFAULT_MAX_ATTEMPTS:
            raise ValueError("this topology implements exactly three attempts")
        self._session_factory = session_factory
        self._topology = topology
        self._gateway = gateway
        self._webhook_sender = webhook_sender
        self._max_attempts = max_attempts
        self._clock = clock

    async def handle(
        self,
        payload: Any,
        message: IncomingPaymentMessage,
    ) -> None:
        """Handle one delivery and explicitly commit it exactly once."""

        try:
            event = _event_from_payload(payload)
            attempt = parse_attempt(
                message.headers,
                max_attempts=self._max_attempts,
            )
            self._validate_original_event_header(event, message.headers)
        except (ValidationError, InvalidAttemptHeader, ValueError):
            logger.warning("invalid payment event rejected to DLQ")
            record_handled_outcome(
                "payment.message.rejected",
                attributes={"payment.outcome": "dlq", "payment.reason": "invalid_event"},
                error_type="InvalidPaymentEvent",
            )
            await message.reject(requeue=False)
            return

        try:
            payment = await self._load_payment(event.payment_id)
        except Exception as exc:
            await self._handle_technical_failure(event, attempt, message, exc)
            return

        if payment is None:
            logger.error(
                "payment event references a missing payment",
                extra={"payment_id": str(event.payment_id)},
            )
            record_handled_outcome(
                "payment.message.rejected",
                attributes={
                    "payment.id": str(event.payment_id),
                    "payment.outcome": "dlq",
                    "payment.reason": "missing_payment",
                },
                error_type="PaymentMissingError",
            )
            await message.reject(requeue=False)
            return

        if _value(payment.webhook_status) == WebhookStatus.DELIVERED.value:
            record_handled_outcome(
                "payment.message.acknowledged",
                attributes={
                    "payment.id": str(event.payment_id),
                    "payment.reason": "already_delivered",
                },
            )
            await message.ack()
            return
        if _value(payment.webhook_status) == WebhookStatus.EXHAUSTED.value:
            record_handled_outcome(
                "payment.message.rejected",
                attributes={
                    "payment.id": str(event.payment_id),
                    "payment.outcome": "dlq",
                    "payment.reason": "already_exhausted",
                },
                error_type="WebhookExhausted",
            )
            await message.reject(requeue=False)
            return

        if _value(payment.status) == PaymentStatus.PENDING.value:
            try:
                gateway_result = await self._gateway.process(payment.id)
                await self._persist_terminal_checkpoint(payment.id, gateway_result)
            except Exception as exc:
                await self._handle_technical_failure(event, attempt, message, exc)
                return

        # Reload after the terminal checkpoint so the callback never depends on
        # uncommitted ORM state and a redelivery never invokes the gateway again.
        try:
            payment = await self._load_payment(event.payment_id)
            if payment is None:
                raise PaymentMissingError(str(event.payment_id))
            delivery = await self._webhook_sender.send(payment)
        except Exception as exc:
            await self._handle_technical_failure(event, attempt, message, exc)
            return

        final_failure = delivery.permanent_failure or attempt >= self._max_attempts
        try:
            await self._persist_webhook_result(
                payment.id,
                delivery,
                exhausted=final_failure,
            )
        except Exception as exc:
            # The receiver may already have accepted this webhook. A retry uses
            # the same event ID/body so the receiver can deduplicate it.
            await self._handle_technical_failure(event, attempt, message, exc)
            return

        if delivery.delivered:
            delivered_attributes: dict[str, str | int] = {
                "payment.id": str(event.payment_id),
                "payment.attempt": attempt,
            }
            if delivery.status_code is not None:
                delivered_attributes["http.response.status_code"] = delivery.status_code
            record_handled_outcome(
                "payment.webhook.delivered",
                attributes=delivered_attributes,
            )
            await message.ack()
            return

        failed_attributes: dict[str, str | int] = {
            "payment.id": str(event.payment_id),
            "payment.attempt": attempt,
            "payment.outcome": "dlq" if final_failure else "retry",
        }
        if delivery.status_code is not None:
            failed_attributes["http.response.status_code"] = delivery.status_code
        record_handled_outcome(
            "payment.webhook.delivery_failed",
            attributes=failed_attributes,
            error_type="WebhookDeliveryFailed",
        )
        if final_failure:
            await message.reject(requeue=False)
            return

        await self._publish_retry_then_ack(event, attempt, message)

    @staticmethod
    def _validate_original_event_header(
        event: PaymentCreatedEvent,
        headers: Mapping[str, Any],
    ) -> None:
        original = headers.get(ORIGINAL_EVENT_HEADER)
        if isinstance(original, bytes):
            original = original.decode("ascii")
        if original is not None and str(original) != str(event.event_id):
            raise ValueError("x-original-event-id does not match event_id")

    async def _load_payment(self, payment_id: UUID) -> Payment | None:
        async with self._session_factory() as session:
            return await session.get(Payment, payment_id)

    async def _persist_terminal_checkpoint(
        self,
        payment_id: UUID,
        result: GatewayResult,
    ) -> None:
        async with self._session_factory() as session, session.begin():
            payment = await self._locked_payment(session, payment_id)
            if _value(payment.status) == PaymentStatus.PENDING.value:
                payment.status = result.status
                payment.failure_code = result.failure_code
                payment.processed_at = self._clock()
            payment.updated_at = self._clock()

    async def _persist_webhook_result(
        self,
        payment_id: UUID,
        delivery: WebhookDeliveryResult,
        *,
        exhausted: bool,
    ) -> None:
        async with self._session_factory() as session, session.begin():
            payment = await self._locked_payment(session, payment_id)
            payment.webhook_attempts = (payment.webhook_attempts or 0) + 1
            payment.webhook_last_status = delivery.status_code
            payment.webhook_last_error = delivery.error[:1000] if delivery.error else None
            if delivery.delivered:
                payment.webhook_status = WebhookStatus.DELIVERED
                payment.webhook_delivered_at = self._clock()
            elif exhausted:
                payment.webhook_status = WebhookStatus.EXHAUSTED
            payment.updated_at = self._clock()

    @staticmethod
    async def _locked_payment(
        session: AsyncSession,
        payment_id: UUID,
    ) -> Payment:
        statement = select(Payment).where(Payment.id == payment_id).with_for_update()
        payment = await session.scalar(statement)
        if payment is None:
            raise PaymentMissingError(str(payment_id))
        return payment

    async def _handle_technical_failure(
        self,
        event: PaymentCreatedEvent,
        attempt: int,
        message: IncomingPaymentMessage,
        exc: Exception,
    ) -> None:
        logger.warning(
            "technical payment processing failure",
            extra={
                "payment_id": str(event.payment_id),
                "attempt": attempt,
                "error_type": type(exc).__name__,
            },
        )
        record_handled_outcome(
            "payment.processing.failure",
            attributes={
                "payment.id": str(event.payment_id),
                "payment.attempt": attempt,
                "payment.outcome": "dlq" if attempt >= self._max_attempts else "retry",
            },
            error_type=type(exc).__name__,
        )
        if attempt >= self._max_attempts:
            await message.reject(requeue=False)
            return
        await self._publish_retry_then_ack(event, attempt, message)

    async def _publish_retry_then_ack(
        self,
        event: PaymentCreatedEvent,
        attempt: int,
        message: IncomingPaymentMessage,
    ) -> None:
        publisher = self._topology.retry_publisher(attempt)
        try:
            confirmation = await publisher.publish(
                event.model_dump(mode="json"),
                headers=retry_headers(
                    message.headers,
                    current_attempt=attempt,
                    event_id=str(event.event_id),
                ),
                message_id=str(event.event_id),
                correlation_id=str(event.payment_id),
                message_type=event.event_type,
                content_type="application/json",
                persist=True,
                mandatory=True,
            )
            require_confirmation(confirmation)
        except Exception as exc:
            # AckPolicy.MANUAL deliberately disables FastStream's automatic
            # exception acknowledgement. Explicit NACK prevents an unacked
            # delivery from occupying the only prefetch slot indefinitely.
            logger.warning(
                "retry publication failed; original delivery requeued",
                extra={
                    "payment_id": str(event.payment_id),
                    "attempt": attempt,
                    "error_type": type(exc).__name__,
                },
            )
            record_handled_outcome(
                "payment.retry.publish_failed",
                attributes={
                    "payment.id": str(event.payment_id),
                    "payment.attempt": attempt,
                    "payment.outcome": "requeue",
                },
                error_type=type(exc).__name__,
            )
            await message.nack(requeue=True)
            return
        record_handled_outcome(
            "payment.retry.scheduled",
            attributes={
                "payment.id": str(event.payment_id),
                "payment.attempt": attempt,
                "payment.next_attempt": attempt + 1,
            },
        )
        await message.ack()


def register_consumer(
    broker: RabbitBroker,
    topology: RabbitTopology,
    consumer: PaymentConsumer,
) -> Any:
    """Register the single manual-ack handler on payments.new."""

    subscriber = broker.subscriber(
        topology.main_queue,
        topology.events_exchange,
        ack_policy=AckPolicy.MANUAL,
        no_reply=True,
        title="Process a newly created payment",
    )

    @subscriber
    async def consume_payment(payload: Any, message: RabbitMessage) -> None:
        await consumer.handle(payload, message)

    return consume_payment
