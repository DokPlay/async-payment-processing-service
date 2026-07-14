"""Canonical fingerprint and idempotency decision tests."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

import pytest
from opentelemetry.sdk.trace import TracerProvider

from payment_service.db.models import Outbox, OutboxCapacity, Payment
from payment_service.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_service.domain.errors import (
    IdempotencyConflictError,
    InvalidWebhookURLError,
    OutboxCapacityExceededError,
    PaymentNotFoundError,
    ServiceUnavailableError,
)
from payment_service.schemas.payments import PaymentCreate
from payment_service.services.idempotency import (
    canonical_request,
    ensure_matching_fingerprint,
    request_fingerprint,
)
from payment_service.services.payment_service import PaymentService


def payment_request(**overrides: object) -> PaymentCreate:
    values: dict[str, object] = {
        "amount": "1.00",
        "currency": "RUB",
        "description": "Invoice",
        "metadata": {"b": 2, "a": 1},
        "webhook_url": "https://CLIENT.example:443/webhook",
    }
    values.update(overrides)
    return PaymentCreate.model_validate(values)


def test_logically_equivalent_requests_have_same_fingerprint() -> None:
    first = payment_request(amount="1", metadata={"b": 2, "a": 1})
    second = payment_request(amount="1.0", metadata={"a": 1, "b": 2})

    assert canonical_request(first) == canonical_request(second)
    assert request_fingerprint(first) == request_fingerprint(second)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("amount", "1.01"),
        ("currency", "USD"),
        ("description", "Another invoice"),
        ("metadata", {"a": 1}),
        ("webhook_url", "https://client.example/another"),
    ],
)
def test_each_logical_field_changes_fingerprint(field: str, value: object) -> None:
    baseline = payment_request()
    changed = payment_request(**{field: value})

    assert request_fingerprint(baseline) != request_fingerprint(changed)


def test_matching_fingerprint_is_replay_and_different_is_conflict() -> None:
    fingerprint = request_fingerprint(payment_request())
    ensure_matching_fingerprint(fingerprint, fingerprint)

    with pytest.raises(IdempotencyConflictError):
        ensure_matching_fingerprint(fingerprint, "0" * 64)


class FakeTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_: object) -> None:
        return None


class FakeSession:
    def __init__(
        self,
        scalar_results: list[Payment | OutboxCapacity | None],
        get_result: Payment | None = None,
    ) -> None:
        self.scalar_results = scalar_results
        self.get_result = get_result
        self.added: list[Any] = []
        self.flushed = False

    def begin(self) -> FakeTransaction:
        return FakeTransaction()

    async def scalar(self, _: object) -> Payment | OutboxCapacity | None:
        return self.scalar_results.pop(0)

    async def get(self, _: object, __: object) -> Payment | None:
        return self.get_result

    def add(self, value: Any) -> None:
        self.added.append(value)

    async def flush(self) -> None:
        self.flushed = True


def existing_payment(fingerprint: str) -> Payment:
    now = datetime.now(UTC)
    return Payment(
        id=uuid4(),
        amount=Decimal("1.00"),
        currency=Currency.RUB,
        description="Invoice",
        metadata_={"a": 1, "b": 2},
        status=PaymentStatus.PENDING,
        idempotency_key="invoice-1",
        request_fingerprint=fingerprint,
        webhook_url="https://client.example/webhook",
        webhook_event_id=uuid4(),
        webhook_status=WebhookStatus.PENDING,
        webhook_attempts=0,
        created_at=now,
        updated_at=now,
    )


def outbox_capacity(*, rows: int = 0, bytes_: int = 0) -> OutboxCapacity:
    return OutboxCapacity(id=1, pending_rows=rows, pending_bytes=bytes_)


@pytest.mark.asyncio
async def test_service_returns_existing_payment_for_safe_replay() -> None:
    request = payment_request()
    existing = existing_payment(request_fingerprint(request))
    session = FakeSession([None, existing])

    async def unavailable_validator(_: str) -> None:
        raise AssertionError("safe replay must not revalidate the original webhook")

    service = PaymentService(  # type: ignore[arg-type]
        session,
        webhook_validator=unavailable_validator,
    )

    result = await service.create_payment(
        request,
        idempotency_key="invoice-1",
        request_id="request-1",
    )

    assert result.payment is existing
    assert result.replayed is True
    assert session.added == []
    assert session.flushed is False


@pytest.mark.asyncio
async def test_service_rejects_reused_key_with_different_body() -> None:
    request = payment_request()
    existing = existing_payment("0" * 64)
    session = FakeSession([None, existing])

    async def unavailable_validator(_: str) -> None:
        raise AssertionError("idempotency conflict must win over webhook validation")

    service = PaymentService(  # type: ignore[arg-type]
        session,
        webhook_validator=unavailable_validator,
    )

    with pytest.raises(IdempotencyConflictError):
        await service.create_payment(
            request,
            idempotency_key="invoice-1",
            request_id="request-1",
        )


@pytest.mark.asyncio
async def test_service_creates_one_payment_and_one_outbox_intent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request = payment_request()
    inserted = existing_payment(request_fingerprint(request))
    generated_ids = iter([inserted.id, uuid4(), uuid4()])
    monkeypatch.setattr(
        "payment_service.services.payment_service.uuid4",
        lambda: next(generated_ids),
    )
    capacity = outbox_capacity(rows=2, bytes_=100)
    session = FakeSession([inserted, capacity])
    validated_urls: list[str] = []

    async def validator(url: str) -> None:
        validated_urls.append(url)

    service = PaymentService(session, webhook_validator=validator)  # type: ignore[arg-type]

    tracer_provider = TracerProvider()
    tracer = tracer_provider.get_tracer(__name__)
    with tracer.start_as_current_span("create payment") as span:
        expected_trace_id = format(span.get_span_context().trace_id, "032x")
        result = await service.create_payment(
            request,
            idempotency_key="invoice-1",
            request_id="request-1",
        )
    tracer_provider.shutdown()

    assert result.payment is inserted
    assert result.replayed is False
    assert validated_urls == [str(request.webhook_url)]
    assert session.flushed is True
    assert len(session.added) == 1
    event = session.added[0]
    assert isinstance(event, Outbox)
    assert event.aggregate_id == inserted.id
    assert event.event_type == "payment.created.v1"
    assert event.payload["payment_id"] == str(inserted.id)
    assert event.payload["event_id"] == str(event.id)
    assert event.headers["request_id"] == "request-1"
    assert event.headers["x-attempt"] == 1
    assert event.headers["traceparent"].split("-")[1] == expected_trace_id
    assert "baggage" not in event.headers
    assert event.reserved_bytes > 0
    assert capacity.pending_rows == 3
    assert capacity.pending_bytes == 100 + event.reserved_bytes
    assert result.remaining_outbox_rows == 99_997
    assert result.remaining_outbox_bytes == 268_435_356 - event.reserved_bytes


@pytest.mark.asyncio
async def test_new_payment_is_rejected_when_global_outbox_budget_is_full() -> None:
    request = payment_request()
    inserted = existing_payment(request_fingerprint(request))
    capacity = outbox_capacity(rows=10, bytes_=100)
    session = FakeSession([inserted, capacity])
    service = PaymentService(  # type: ignore[arg-type]
        session,
        max_pending_outbox_rows=10,
        max_pending_outbox_bytes=10_000,
        capacity_retry_after_seconds=7,
    )

    with pytest.raises(OutboxCapacityExceededError) as raised:
        await service.create_payment(
            request,
            idempotency_key="invoice-new",
            request_id="request-new",
        )

    assert raised.value.response_headers == {
        "Retry-After": "7",
        "X-Outbox-Remaining-Rows": "0",
        "X-Outbox-Remaining-Bytes": "9900",
    }
    assert capacity.pending_rows == 10
    assert capacity.pending_bytes == 100
    assert session.added == []


@pytest.mark.asyncio
async def test_new_payment_webhook_validation_failure_prevents_outbox() -> None:
    request = payment_request()
    inserted = existing_payment(request_fingerprint(request))
    session = FakeSession([inserted])

    async def validator(_: str) -> None:
        raise InvalidWebhookURLError

    service = PaymentService(session, webhook_validator=validator)  # type: ignore[arg-type]

    with pytest.raises(InvalidWebhookURLError):
        await service.create_payment(
            request,
            idempotency_key="invoice-1",
            request_id="request-1",
        )

    assert session.added == []
    assert session.flushed is False


@pytest.mark.asyncio
async def test_service_reports_unavailable_if_conflict_row_disappears() -> None:
    session = FakeSession([None, None])
    service = PaymentService(session)  # type: ignore[arg-type]

    with pytest.raises(ServiceUnavailableError):
        await service.create_payment(
            payment_request(),
            idempotency_key="invoice-1",
            request_id="request-1",
        )


@pytest.mark.asyncio
async def test_service_get_returns_payment_or_not_found() -> None:
    payment = existing_payment("1" * 64)
    found_service = PaymentService(FakeSession([], payment))  # type: ignore[arg-type]
    missing_service = PaymentService(FakeSession([]))  # type: ignore[arg-type]

    assert await found_service.get_payment(payment.id) is payment
    with pytest.raises(PaymentNotFoundError):
        await missing_service.get_payment(uuid4())
