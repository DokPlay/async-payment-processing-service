from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from payment_service.db.models import Outbox
from payment_service.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_service.messaging.broker import build_broker
from payment_service.messaging.consumer import (
    PaymentConsumer,
    PaymentMissingError,
)
from payment_service.messaging.retry import (
    InvalidAttemptHeader,
    PublishNotConfirmed,
    is_retryable_http_status,
    outbox_backoff_seconds,
    parse_attempt,
    require_confirmation,
    retry_headers,
    retry_routing_key,
)
from payment_service.messaging.topology import register_topology
from payment_service.services.fake_gateway import GatewayResult
from payment_service.services.outbox_relay import OutboxRelay
from payment_service.services.webhook_sender import WebhookDeliveryResult

EVENT_ID = UUID("ae64e3ae-7a82-4f55-a58a-6fc83a1291ee")
PAYMENT_ID = UUID("2c48c6c4-47ae-4ad2-8fb4-c70cdb268e53")
NOW = datetime(2026, 7, 11, 18, 15, 34, tzinfo=UTC)
TRACE_ID_HEX = "4bf92f3577b34da6a3ce929d0e0e4736"
TRACEPARENT = f"00-{TRACE_ID_HEX}-00f067aa0ba902b7-01"
TRACESTATE = "vendor=value"


def event_payload() -> dict[str, object]:
    return {
        "event_id": str(EVENT_ID),
        "event_type": "payment.created.v1",
        "schema_version": 1,
        "occurred_at": NOW.isoformat(),
        "payment_id": str(PAYMENT_ID),
    }


def payment_record(
    *,
    status: PaymentStatus = PaymentStatus.SUCCEEDED,
    webhook_status: WebhookStatus = WebhookStatus.PENDING,
) -> SimpleNamespace:
    return SimpleNamespace(
        id=PAYMENT_ID,
        amount=Decimal("1250.50"),
        currency=Currency.RUB,
        status=status,
        failure_code=None,
        processed_at=NOW if status != PaymentStatus.PENDING else None,
        webhook_event_id=UUID("5ab00d0e-2ac4-44b2-a6b3-e252ef509f29"),
        webhook_url="https://client.example/hook",
        webhook_status=webhook_status,
        webhook_attempts=0,
        webhook_last_status=None,
        webhook_last_error=None,
        webhook_delivered_at=None,
        updated_at=NOW,
    )


class FakeMessage:
    def __init__(self, attempt: int = 1) -> None:
        self.headers: dict[str, Any] = {
            "x-attempt": attempt,
            "x-original-event-id": str(EVENT_ID),
        }
        self.message_id = str(EVENT_ID)
        self.acked = False
        self.nacked = False
        self.rejected = False
        self.requeue: bool | None = None

    async def ack(self, multiple: bool = False) -> None:
        self.acked = True

    async def nack(self, multiple: bool = False, requeue: bool = True) -> None:
        self.nacked = True
        self.requeue = requeue

    async def reject(self, requeue: bool = False) -> None:
        self.rejected = True
        self.requeue = requeue


class FakePublisher:
    def __init__(self, confirmation: object = True) -> None:
        self.confirmation = confirmation
        self.calls: list[tuple[object, dict[str, Any]]] = []
        self.trace_ids: list[int] = []

    async def publish(self, payload: object, **kwargs: Any) -> object:
        self.calls.append((payload, kwargs))
        self.trace_ids.append(trace.get_current_span().get_span_context().trace_id)
        if isinstance(self.confirmation, Exception):
            raise self.confirmation
        return self.confirmation


class FakeTopology:
    def __init__(self) -> None:
        self.retry_publisher_1 = FakePublisher()
        self.retry_publisher_2 = FakePublisher()

    def retry_publisher(self, current_attempt: int) -> FakePublisher:
        if current_attempt == 1:
            return self.retry_publisher_1
        if current_attempt == 2:
            return self.retry_publisher_2
        raise ValueError(current_attempt)


class FakeGateway:
    def __init__(self, result: GatewayResult | Exception) -> None:
        self.result = result
        self.calls: list[UUID] = []

    async def process(self, payment_id: UUID) -> GatewayResult:
        self.calls.append(payment_id)
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


class FakeWebhookSender:
    def __init__(self, result: WebhookDeliveryResult | Exception) -> None:
        self.result = result
        self.calls: list[SimpleNamespace] = []

    async def send(self, payment: SimpleNamespace) -> WebhookDeliveryResult:
        self.calls.append(payment)
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


class StubPaymentConsumer(PaymentConsumer):
    def __init__(
        self,
        *,
        payment: SimpleNamespace | None,
        topology: FakeTopology,
        gateway: FakeGateway,
        sender: FakeWebhookSender,
        load_error: Exception | None = None,
    ) -> None:
        super().__init__(
            session_factory=lambda: None,  # type: ignore[arg-type,return-value]
            topology=topology,  # type: ignore[arg-type]
            gateway=gateway,  # type: ignore[arg-type]
            webhook_sender=sender,  # type: ignore[arg-type]
            clock=lambda: NOW,
        )
        self.payment = payment
        self.load_error = load_error
        self.checkpoints: list[GatewayResult] = []
        self.delivery_updates: list[tuple[WebhookDeliveryResult, bool]] = []

    async def _load_payment(self, payment_id: UUID) -> SimpleNamespace | None:  # type: ignore[override]
        if self.load_error is not None:
            raise self.load_error
        return self.payment

    async def _persist_terminal_checkpoint(
        self,
        payment_id: UUID,
        result: GatewayResult,
    ) -> None:
        self.checkpoints.append(result)
        assert self.payment is not None
        self.payment.status = result.status
        self.payment.failure_code = result.failure_code
        self.payment.processed_at = NOW

    async def _persist_webhook_result(
        self,
        payment_id: UUID,
        delivery: WebhookDeliveryResult,
        *,
        exhausted: bool,
    ) -> None:
        self.delivery_updates.append((delivery, exhausted))


def make_consumer(
    *,
    payment: SimpleNamespace | None = None,
    delivery: WebhookDeliveryResult | Exception | None = None,
    gateway_result: GatewayResult | Exception | None = None,
    load_error: Exception | None = None,
) -> tuple[StubPaymentConsumer, FakeTopology, FakeGateway, FakeWebhookSender]:
    topology = FakeTopology()
    gateway = FakeGateway(
        gateway_result or GatewayResult(PaymentStatus.SUCCEEDED),
    )
    sender = FakeWebhookSender(
        delivery
        or WebhookDeliveryResult(
            delivered=True,
            retryable=False,
            status_code=204,
        ),
    )
    consumer = StubPaymentConsumer(
        payment=payment,
        topology=topology,
        gateway=gateway,
        sender=sender,
        load_error=load_error,
    )
    return consumer, topology, gateway, sender


@pytest.mark.parametrize("raw", [1, "1", b"1", 2, "3"])
def test_parse_attempt_accepts_canonical_values(raw: object) -> None:
    assert parse_attempt({"x-attempt": raw}) == int(raw)


@pytest.mark.parametrize("raw", [None, True, 0, 4, "01", "1.0", b"no"])
def test_parse_attempt_rejects_invalid_values(raw: object) -> None:
    with pytest.raises(InvalidAttemptHeader):
        parse_attempt({"x-attempt": raw})


def test_retry_routes_exactly_three_total_attempts() -> None:
    assert retry_routing_key(1) == "payments.retry.1"
    assert retry_routing_key(2) == "payments.retry.2"
    assert retry_routing_key(3) is None


def test_retry_headers_preserve_event_id_without_copying_broker_death_history() -> None:
    headers = retry_headers(
        {
            "x-attempt": 1,
            "traceparent": TRACEPARENT,
            "tracestate": TRACESTATE,
            "x-death": [{"count": 1}],
        },
        current_attempt=1,
        event_id="event-1",
    )

    assert headers["x-attempt"] == 2
    assert headers["x-original-event-id"] == "event-1"
    assert headers["traceparent"] == TRACEPARENT
    assert headers["tracestate"] == TRACESTATE
    assert "x-death" not in headers


def test_publisher_confirmation_is_required_before_ack_path() -> None:
    require_confirmation(True)
    with pytest.raises(PublishNotConfirmed):
        require_confirmation(None)
    with pytest.raises(PublishNotConfirmed):
        require_confirmation(False)


def test_http_and_outbox_retry_policies() -> None:
    assert is_retryable_http_status(408)
    assert is_retryable_http_status(429)
    assert is_retryable_http_status(500)
    assert not is_retryable_http_status(302)
    assert not is_retryable_http_status(409)
    assert [outbox_backoff_seconds(i) for i in range(1, 5)] == [1.0, 2.0, 4.0, 8.0]


def test_registered_topology_leaves_mutable_ttl_and_dlx_to_broker_policies() -> None:
    broker = build_broker("amqp://guest:guest@localhost/")
    topology = register_topology(broker)

    immutable_arguments = {"x-queue-type": "quorum"}
    assert topology.main_queue.arguments == immutable_arguments
    assert topology.retry_queue_1.arguments == immutable_arguments
    assert topology.retry_queue_2.arguments == immutable_arguments
    assert topology.dead_letter_queue.arguments == immutable_arguments


@pytest.mark.asyncio
async def test_consumer_pending_happy_path_checkpoints_before_webhook_and_acks() -> None:
    payment = payment_record(status=PaymentStatus.PENDING)
    consumer, topology, gateway, sender = make_consumer(payment=payment)
    message = FakeMessage()

    await consumer.handle(event_payload(), message)

    assert gateway.calls == [PAYMENT_ID]
    assert consumer.checkpoints[0].status == PaymentStatus.SUCCEEDED
    assert sender.calls == [payment]
    assert payment.status == PaymentStatus.SUCCEEDED
    assert consumer.delivery_updates[0][0].delivered is True
    assert message.acked is True
    assert message.rejected is False
    assert topology.retry_publisher_1.calls == []


@pytest.mark.asyncio
async def test_consumer_duplicate_delivered_message_acks_without_side_effects() -> None:
    payment = payment_record(webhook_status=WebhookStatus.DELIVERED)
    consumer, _, gateway, sender = make_consumer(payment=payment)
    message = FakeMessage()

    await consumer.handle(event_payload(), message)

    assert message.acked is True
    assert gateway.calls == []
    assert sender.calls == []
    assert consumer.checkpoints == []


@pytest.mark.asyncio
async def test_consumer_terminal_payment_retries_only_webhook_after_confirm() -> None:
    payment = payment_record(status=PaymentStatus.FAILED)
    delivery = WebhookDeliveryResult(
        delivered=False,
        retryable=True,
        status_code=503,
        error="HTTP 503",
    )
    consumer, topology, gateway, sender = make_consumer(
        payment=payment,
        delivery=delivery,
    )
    message = FakeMessage(attempt=1)

    await consumer.handle(event_payload(), message)

    assert gateway.calls == []
    assert sender.calls == [payment]
    assert consumer.delivery_updates == [(delivery, False)]
    assert len(topology.retry_publisher_1.calls) == 1
    _, publish_options = topology.retry_publisher_1.calls[0]
    assert publish_options["headers"]["x-attempt"] == 2
    assert publish_options["message_id"] == str(EVENT_ID)
    assert publish_options["persist"] is True
    assert publish_options["mandatory"] is True
    assert message.acked is True


@pytest.mark.asyncio
async def test_retry_publish_failure_explicitly_nacks_original_delivery() -> None:
    payment = payment_record(status=PaymentStatus.FAILED)
    delivery = WebhookDeliveryResult(
        delivered=False,
        retryable=True,
        status_code=503,
        error="HTTP 503",
    )
    consumer, topology, _, _ = make_consumer(payment=payment, delivery=delivery)
    topology.retry_publisher_1.confirmation = RuntimeError("retry queue unavailable")
    message = FakeMessage(attempt=1)

    await consumer.handle(event_payload(), message)

    assert message.nacked is True
    assert message.requeue is True
    assert message.acked is False
    assert message.rejected is False


@pytest.mark.asyncio
async def test_consumer_technical_failure_retries_then_finally_rejects_to_dlq() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer(__name__)

    first_consumer, topology, _, _ = make_consumer(
        load_error=RuntimeError("database unavailable"),
    )
    first_message = FakeMessage(attempt=2)
    with tracer.start_as_current_span("attempt-2"):
        await first_consumer.handle(event_payload(), first_message)

    assert len(topology.retry_publisher_2.calls) == 1
    assert first_message.acked is True

    final_consumer, final_topology, _, _ = make_consumer(
        load_error=RuntimeError("database unavailable"),
    )
    final_message = FakeMessage(attempt=3)
    with tracer.start_as_current_span("attempt-3"):
        await final_consumer.handle(event_payload(), final_message)

    provider.force_flush()
    provider.shutdown()

    assert final_message.acked is False
    assert final_message.rejected is True
    assert final_message.requeue is False
    assert final_topology.retry_publisher_1.calls == []
    assert final_topology.retry_publisher_2.calls == []
    spans = {span.name: span for span in exporter.get_finished_spans()}
    assert spans["attempt-2"].status.status_code.name == "ERROR"
    assert {event.name for event in spans["attempt-2"].events} == {
        "payment.processing.failure",
        "payment.retry.scheduled",
    }
    assert spans["attempt-3"].status.status_code.name == "ERROR"
    assert [event.name for event in spans["attempt-3"].events] == ["payment.processing.failure"]


@pytest.mark.asyncio
async def test_consumer_permanent_webhook_failure_is_immediate_dlq() -> None:
    payment = payment_record()
    delivery = WebhookDeliveryResult(
        delivered=False,
        retryable=False,
        status_code=400,
        error="HTTP 400",
    )
    consumer, topology, _, _ = make_consumer(payment=payment, delivery=delivery)
    message = FakeMessage(attempt=1)

    await consumer.handle(event_payload(), message)

    assert consumer.delivery_updates == [(delivery, True)]
    assert message.rejected is True
    assert message.requeue is False
    assert message.acked is False
    assert topology.retry_publisher_1.calls == []


@pytest.mark.asyncio
async def test_consumer_invalid_event_and_exhausted_duplicate_are_rejected() -> None:
    consumer, _, gateway, sender = make_consumer(payment=payment_record())
    invalid_message = FakeMessage()
    invalid = event_payload() | {"schema_version": 2}

    await consumer.handle(invalid, invalid_message)

    assert invalid_message.rejected is True
    assert gateway.calls == []
    assert sender.calls == []

    exhausted_consumer, _, _, _ = make_consumer(
        payment=payment_record(webhook_status=WebhookStatus.EXHAUSTED),
    )
    exhausted_message = FakeMessage()
    await exhausted_consumer.handle(event_payload(), exhausted_message)
    assert exhausted_message.rejected is True


@pytest.mark.asyncio
async def test_consumer_missing_payment_and_mismatched_event_header_are_dlq() -> None:
    consumer, _, _, _ = make_consumer(payment=None)
    missing_message = FakeMessage()
    await consumer.handle(event_payload(), missing_message)
    assert missing_message.rejected is True

    mismatch_message = FakeMessage()
    mismatch_message.headers["x-original-event-id"] = "different"
    await consumer.handle(event_payload(), mismatch_message)
    assert mismatch_message.rejected is True


class FakeTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_: object) -> None:
        return None


class FakeSession:
    def __init__(self, payment: SimpleNamespace | None = None) -> None:
        self.payment = payment

    async def __aenter__(self) -> FakeSession:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    def begin(self) -> FakeTransaction:
        return FakeTransaction()

    async def get(self, model: object, payment_id: UUID) -> SimpleNamespace | None:
        return self.payment

    async def scalar(self, statement: object) -> SimpleNamespace | None:
        return self.payment


@pytest.mark.asyncio
async def test_consumer_database_checkpoint_and_delivery_state_helpers() -> None:
    payment = payment_record(status=PaymentStatus.PENDING)
    topology = FakeTopology()
    consumer = PaymentConsumer(
        session_factory=lambda: FakeSession(payment),  # type: ignore[arg-type,return-value]
        topology=topology,  # type: ignore[arg-type]
        gateway=FakeGateway(GatewayResult(PaymentStatus.SUCCEEDED)),  # type: ignore[arg-type]
        webhook_sender=FakeWebhookSender(  # type: ignore[arg-type]
            WebhookDeliveryResult(True, False, 204),
        ),
        clock=lambda: NOW,
    )

    assert await consumer._load_payment(PAYMENT_ID) is payment
    await consumer._persist_terminal_checkpoint(
        PAYMENT_ID,
        GatewayResult(PaymentStatus.FAILED, "gateway_declined"),
    )
    assert payment.status == PaymentStatus.FAILED
    assert payment.failure_code == "gateway_declined"
    assert payment.processed_at == NOW

    delivered = WebhookDeliveryResult(True, False, 204)
    await consumer._persist_webhook_result(PAYMENT_ID, delivered, exhausted=False)
    assert payment.webhook_attempts == 1
    assert payment.webhook_status == WebhookStatus.DELIVERED
    assert payment.webhook_delivered_at == NOW

    missing_consumer = PaymentConsumer(
        session_factory=lambda: FakeSession(None),  # type: ignore[arg-type,return-value]
        topology=topology,  # type: ignore[arg-type]
        gateway=FakeGateway(GatewayResult(PaymentStatus.SUCCEEDED)),  # type: ignore[arg-type]
        webhook_sender=FakeWebhookSender(delivered),  # type: ignore[arg-type]
    )
    with pytest.raises(PaymentMissingError):
        await missing_consumer._locked_payment(FakeSession(None), PAYMENT_ID)  # type: ignore[arg-type]


class FakeScalarResult:
    def __init__(self, rows: list[Outbox]) -> None:
        self.rows = rows

    def all(self) -> list[Outbox]:
        return self.rows


class FakeOutboxSession(FakeSession):
    def __init__(self, rows: list[Outbox]) -> None:
        super().__init__()
        self.rows = rows

    async def scalars(self, statement: object) -> FakeScalarResult:
        return FakeScalarResult(self.rows)


def outbox_event() -> Outbox:
    return Outbox(
        id=EVENT_ID,
        aggregate_id=PAYMENT_ID,
        event_type="payment.created.v1",
        schema_version=1,
        payload={"payment_id": str(PAYMENT_ID)},
        headers={"traceparent": TRACEPARENT, "tracestate": TRACESTATE},
        created_at=NOW,
        published_at=None,
        attempts=0,
        next_attempt_at=NOW,
        last_error=None,
    )


@pytest.mark.asyncio
async def test_outbox_relay_marks_published_only_after_confirm() -> None:
    event = outbox_event()
    publisher = FakePublisher(True)
    relay = OutboxRelay(
        session_factory=lambda: FakeOutboxSession([event]),  # type: ignore[arg-type,return-value]
        publisher=publisher,  # type: ignore[arg-type]
        clock=lambda: NOW,
    )

    selected = await relay.run_once()

    assert selected == 1
    assert event.published_at == NOW
    assert event.last_error is None
    payload, options = publisher.calls[0]
    assert payload["event_id"] == str(EVENT_ID)
    assert options["headers"]["x-attempt"] == 1
    assert options["message_id"] == str(EVENT_ID)
    assert options["correlation_id"] == str(PAYMENT_ID)
    assert publisher.trace_ids == [int(TRACE_ID_HEX, 16)]


@pytest.mark.asyncio
async def test_outbox_relay_failure_is_rescheduled_without_terminal_cutoff() -> None:
    event = outbox_event()
    event.attempts = 7
    publisher = FakePublisher(RuntimeError("broker unavailable"))
    relay = OutboxRelay(
        session_factory=lambda: FakeOutboxSession([event]),  # type: ignore[arg-type,return-value]
        publisher=publisher,  # type: ignore[arg-type]
        clock=lambda: NOW,
        error_backoff_base_seconds=1,
        error_backoff_cap_seconds=300,
    )

    selected = await relay.run_once()

    assert selected == 1
    assert event.published_at is None
    assert event.attempts == 8
    assert event.next_attempt_at == NOW + timedelta(seconds=128)
    assert event.last_error == "RuntimeError: broker unavailable"


@pytest.mark.asyncio
async def test_outbox_relay_stops_cleanly_without_polling() -> None:
    relay = OutboxRelay(
        session_factory=lambda: FakeOutboxSession([]),  # type: ignore[arg-type,return-value]
        publisher=FakePublisher(),  # type: ignore[arg-type]
    )
    relay.stop()
    await relay.run()

    with pytest.raises(ValueError, match="batch_size"):
        OutboxRelay(
            session_factory=lambda: FakeOutboxSession([]),  # type: ignore[arg-type,return-value]
            publisher=FakePublisher(),  # type: ignore[arg-type]
            batch_size=0,
        )


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"retention_hours": 0}, "retention_hours"),
        ({"cleanup_interval_seconds": 0}, "cleanup_interval_seconds"),
        ({"cleanup_batch_size": 0}, "cleanup_batch_size"),
    ],
)
def test_outbox_retention_requires_positive_bounds(
    options: dict[str, int],
    message: str,
) -> None:
    with pytest.raises(ValueError, match=message):
        OutboxRelay(
            session_factory=lambda: FakeOutboxSession([]),  # type: ignore[arg-type,return-value]
            publisher=FakePublisher(),  # type: ignore[arg-type]
            **options,  # type: ignore[arg-type]
        )
