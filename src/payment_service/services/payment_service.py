"""Payment creation and retrieval use cases."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service.db.models import Outbox, Payment
from payment_service.db.repositories import PaymentRepository
from payment_service.domain.enums import PaymentStatus, WebhookStatus
from payment_service.domain.errors import PaymentNotFoundError, ServiceUnavailableError
from payment_service.observability import inject_trace_context
from payment_service.schemas.payments import PaymentCreate
from payment_service.services.idempotency import (
    ensure_matching_fingerprint,
    request_fingerprint,
)

PAYMENT_CREATED_EVENT = "payment.created.v1"
WebhookValidator = Callable[[str], Awaitable[None]]


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _rfc3339(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True, slots=True)
class CreatePaymentResult:
    payment: Payment
    replayed: bool


class PaymentService:
    def __init__(
        self,
        session: AsyncSession,
        *,
        webhook_validator: WebhookValidator | None = None,
    ) -> None:
        self._session = session
        self._payments = PaymentRepository(session)
        self._webhook_validator = webhook_validator

    async def create_payment(
        self,
        request: PaymentCreate,
        *,
        idempotency_key: str,
        request_id: str,
    ) -> CreatePaymentResult:
        fingerprint = request_fingerprint(request)
        payment_id = uuid4()
        webhook_event_id = uuid4()
        outbox_id = uuid4()
        created_at = _utcnow()

        payment_values = {
            "id": payment_id,
            "amount": request.amount,
            "currency": request.currency,
            "description": request.description,
            "metadata_": request.metadata,
            "status": PaymentStatus.PENDING,
            "idempotency_key": idempotency_key,
            "request_fingerprint": fingerprint,
            "webhook_url": str(request.webhook_url),
            "webhook_event_id": webhook_event_id,
            "webhook_status": WebhookStatus.PENDING,
            "webhook_attempts": 0,
            "created_at": created_at,
            "updated_at": created_at,
        }
        statement = (
            insert(Payment)
            .values(**payment_values)
            .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
            .returning(Payment)
        )

        async with self._session.begin():
            inserted = await self._session.scalar(statement)
            if inserted is None:
                existing = await self._payments.get_by_idempotency_key(idempotency_key)
                if existing is None:
                    raise ServiceUnavailableError
                ensure_matching_fingerprint(existing.request_fingerprint, fingerprint)
                return CreatePaymentResult(payment=existing, replayed=True)

            # Outbound-target validation belongs after the idempotency decision:
            # a safe replay must not depend on today's DNS, and a reused key with
            # different input must deterministically remain a 409 conflict.
            if self._webhook_validator is not None:
                await self._webhook_validator(str(request.webhook_url))

            event_payload = {
                "event_id": str(outbox_id),
                "event_type": PAYMENT_CREATED_EVENT,
                "schema_version": 1,
                "occurred_at": _rfc3339(created_at),
                "payment_id": str(payment_id),
            }
            event_headers: dict[str, object] = {
                "request_id": request_id,
                "correlation_id": str(payment_id),
                "x-attempt": 1,
            }
            # Persist the HTTP trace context atomically with the event. The
            # background relay can run long after the originating span ended.
            inject_trace_context(event_headers)
            self._session.add(
                Outbox(
                    id=outbox_id,
                    aggregate_id=payment_id,
                    event_type=PAYMENT_CREATED_EVENT,
                    schema_version=1,
                    payload=event_payload,
                    headers=event_headers,
                    created_at=created_at,
                    next_attempt_at=created_at,
                    attempts=0,
                )
            )
            await self._session.flush()

        return CreatePaymentResult(payment=inserted, replayed=False)

    async def get_payment(self, payment_id: UUID) -> Payment:
        payment = await self._payments.get(payment_id)
        if payment is None:
            raise PaymentNotFoundError
        return payment
