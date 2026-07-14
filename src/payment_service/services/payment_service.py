"""Payment creation and retrieval use cases."""

import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service.db.models import Outbox, OutboxCapacity, Payment
from payment_service.db.repositories import PaymentRepository
from payment_service.domain.enums import PaymentStatus, WebhookStatus
from payment_service.domain.errors import (
    OutboxCapacityExceededError,
    PaymentNotFoundError,
    ServiceUnavailableError,
)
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
    remaining_outbox_rows: int | None = None
    remaining_outbox_bytes: int | None = None


class PaymentService:
    def __init__(
        self,
        session: AsyncSession,
        *,
        webhook_validator: WebhookValidator | None = None,
        max_pending_outbox_rows: int = 100_000,
        max_pending_outbox_bytes: int = 268_435_456,
        capacity_retry_after_seconds: int = 5,
    ) -> None:
        self._session = session
        self._payments = PaymentRepository(session)
        self._webhook_validator = webhook_validator
        self._max_pending_outbox_rows = max_pending_outbox_rows
        self._max_pending_outbox_bytes = max_pending_outbox_bytes
        self._capacity_retry_after_seconds = capacity_retry_after_seconds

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
            reserved_bytes = len(
                json.dumps(
                    {
                        "event_type": PAYMENT_CREATED_EVENT,
                        "payload": event_payload,
                        "headers": event_headers,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                    sort_keys=True,
                ).encode("utf-8")
            )
            capacity = await self._session.scalar(
                select(OutboxCapacity).where(OutboxCapacity.id == 1).with_for_update()
            )
            if capacity is None:
                raise ServiceUnavailableError

            remaining_rows = self._max_pending_outbox_rows - capacity.pending_rows
            remaining_bytes = self._max_pending_outbox_bytes - capacity.pending_bytes
            if remaining_rows < 1 or remaining_bytes < reserved_bytes:
                raise OutboxCapacityExceededError(
                    retry_after_seconds=self._capacity_retry_after_seconds,
                    remaining_rows=remaining_rows,
                    remaining_bytes=remaining_bytes,
                )

            capacity.pending_rows += 1
            capacity.pending_bytes += reserved_bytes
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
                    reserved_bytes=reserved_bytes,
                )
            )
            await self._session.flush()

        return CreatePaymentResult(
            payment=inserted,
            replayed=False,
            remaining_outbox_rows=remaining_rows - 1,
            remaining_outbox_bytes=remaining_bytes - reserved_bytes,
        )

    async def get_payment(self, payment_id: UUID) -> Payment:
        payment = await self._payments.get(payment_id)
        if payment is None:
            raise PaymentNotFoundError
        return payment
