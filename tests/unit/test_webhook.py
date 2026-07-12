import asyncio
import hashlib
import hmac
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import httpx
import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from payment_service.domain.enums import Currency, PaymentStatus
from payment_service.services.webhook_sender import (
    WebhookSender,
    build_webhook_request,
)


def payment() -> SimpleNamespace:
    return SimpleNamespace(
        id=UUID("2c48c6c4-47ae-4ad2-8fb4-c70cdb268e53"),
        amount=Decimal("1250.50"),
        currency=Currency.RUB,
        status=PaymentStatus.SUCCEEDED,
        processed_at=datetime(2026, 7, 11, 18, 15, 34, tzinfo=UTC),
        webhook_event_id=UUID("5ab00d0e-2ac4-44b2-a6b3-e252ef509f29"),
        webhook_url="https://client.example/webhooks/payments",
    )


def test_webhook_body_and_event_id_are_stable_while_timestamp_is_fresh() -> None:
    first_time = datetime(2026, 7, 11, 18, 16, tzinfo=UTC)
    second_time = first_time + timedelta(seconds=30)

    first = build_webhook_request(payment(), "test-secret", timestamp=first_time)
    second = build_webhook_request(payment(), "test-secret", timestamp=second_time)

    assert first.body == second.body
    assert first.headers["X-Webhook-Id"] == second.headers["X-Webhook-Id"]
    assert first.headers["X-Webhook-Timestamp"] != second.headers["X-Webhook-Timestamp"]
    assert first.headers["X-Webhook-Signature"] != second.headers["X-Webhook-Signature"]

    timestamp = first.headers["X-Webhook-Timestamp"]
    event_id = first.headers["X-Webhook-Id"]
    signed = b".".join((timestamp.encode(), event_id.encode(), first.body))
    expected = hmac.new(b"test-secret", signed, hashlib.sha256).hexdigest()
    assert first.headers["X-Webhook-Signature"] == f"v1={expected}"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status_code", "delivered", "retryable"),
    [
        (204, True, False),
        (400, False, False),
        (408, False, True),
        (429, False, True),
        (503, False, True),
        (302, False, False),
    ],
)
async def test_webhook_status_classification(
    status_code: int,
    delivered: bool,
    retryable: bool,
) -> None:
    async def resolver(_: str, __: int) -> tuple[str, ...]:
        return ("93.184.216.34",)

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, request=request, content=b"not-buffered")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        sender = WebhookSender(
            secret="test-secret",
            client=client,
            resolver=resolver,
        )
        result = await sender.send(payment())

    assert result.delivered is delivered
    assert result.retryable is retryable
    assert result.status_code == status_code


@pytest.mark.asyncio
async def test_transport_timeout_is_retryable() -> None:
    async def resolver(_: str, __: int) -> tuple[str, ...]:
        return ("93.184.216.34",)

    async def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        sender = WebhookSender(
            secret="test-secret",
            client=client,
            resolver=resolver,
        )
        result = await sender.send(payment())

    assert result.delivered is False
    assert result.retryable is True
    assert result.status_code is None


@pytest.mark.asyncio
async def test_total_deadline_bounds_a_hung_resolver() -> None:
    async def resolver(_: str, __: int) -> tuple[str, ...]:
        await asyncio.Event().wait()
        return ()

    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: None)) as client:
        sender = WebhookSender(
            secret="test-secret",
            client=client,
            resolver=resolver,
            connect_timeout_seconds=10,
            total_timeout_seconds=0.01,
        )
        started = asyncio.get_running_loop().time()
        result = await sender.send(payment())
        elapsed = asyncio.get_running_loop().time() - started

    assert result.delivered is False
    assert result.retryable is True
    assert result.error == "WebhookTotalTimeout"
    assert elapsed < 0.5


@pytest.mark.asyncio
async def test_transport_failure_falls_back_to_next_validated_address() -> None:
    attempted_hosts: list[str] = []

    async def resolver(_: str, __: int) -> tuple[str, ...]:
        return ("1.1.1.1", "8.8.8.8")

    async def handler(request: httpx.Request) -> httpx.Response:
        attempted_hosts.append(str(request.url.host))
        assert request.headers["Host"] == "client.example"
        assert request.extensions["sni_hostname"] == "client.example"
        if request.url.host == "1.1.1.1":
            raise httpx.ConnectError("first address unavailable", request=request)
        return httpx.Response(204, request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        sender = WebhookSender(
            secret="test-secret",
            client=client,
            resolver=resolver,
        )
        result = await sender.send(payment())

    assert result.delivered is True
    assert result.status_code == 204
    assert attempted_hosts == ["1.1.1.1", "8.8.8.8"]


@pytest.mark.asyncio
async def test_dns_rebinding_cannot_change_the_connected_address() -> None:
    resolution_count = 0

    async def rebinding_resolver(_: str, __: int) -> tuple[str, ...]:
        nonlocal resolution_count
        resolution_count += 1
        if resolution_count == 1:
            return ("93.184.216.34",)
        return ("127.0.0.1",)

    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "93.184.216.34"
        assert request.headers["Host"] == "client.example"
        assert request.extensions["sni_hostname"] == "client.example"
        return httpx.Response(204, request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        sender = WebhookSender(
            secret="test-secret",
            client=client,
            resolver=rebinding_resolver,
        )
        result = await sender.send(payment())

    assert result.delivered is True
    assert resolution_count == 1


@pytest.mark.asyncio
async def test_pinned_request_preserves_query_and_non_default_local_authority() -> None:
    target_payment = payment()
    target_payment.webhook_url = "http://localhost:8080/hook?tenant=luna"

    async def resolver(_: str, __: int) -> tuple[str, ...]:
        return ("127.0.0.1",)

    async def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "http://127.0.0.1:8080/hook?tenant=luna"
        assert request.headers["Host"] == "localhost:8080"
        return httpx.Response(204, request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        sender = WebhookSender(
            secret="test-secret",
            allow_insecure=True,
            client=client,
            resolver=resolver,
        )
        result = await sender.send(target_payment)

    assert result.delivered is True


@pytest.mark.asyncio
async def test_redirect_to_private_target_is_not_followed() -> None:
    requests: list[httpx.Request] = []

    async def resolver(_: str, __: int) -> tuple[str, ...]:
        return ("93.184.216.34",)

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            302,
            headers={"Location": "http://127.0.0.1/admin"},
            request=request,
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        sender = WebhookSender(
            secret="test-secret",
            client=client,
            resolver=resolver,
        )
        result = await sender.send(payment())

    assert result.delivered is False
    assert result.retryable is False
    assert result.status_code == 302
    assert len(requests) == 1


@pytest.mark.asyncio
async def test_webhook_propagates_trace_without_recording_sensitive_url() -> None:
    target_payment = payment()
    target_payment.webhook_url = "https://client.example/webhooks/payments?token=super-secret-query"
    requests: list[httpx.Request] = []

    async def resolver(_: str, __: int) -> tuple[str, ...]:
        return ("93.184.216.34",)

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(204, request=request)

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer(__name__)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        sender = WebhookSender(
            secret="test-secret",
            client=client,
            resolver=resolver,
            tracer=tracer,
        )
        with tracer.start_as_current_span("consumer") as parent:
            expected_trace_id = format(parent.get_span_context().trace_id, "032x")
            result = await sender.send(target_payment)

    provider.force_flush()
    provider.shutdown()

    assert result.delivered is True
    assert len(requests) == 1
    request = requests[0]
    traceparent = request.headers["traceparent"]
    assert traceparent.split("-")[1] == expected_trace_id

    signed = b".".join(
        (
            request.headers["X-Webhook-Timestamp"].encode(),
            request.headers["X-Webhook-Id"].encode(),
            request.content,
        )
    )
    expected_signature = hmac.new(b"test-secret", signed, hashlib.sha256).hexdigest()
    assert request.headers["X-Webhook-Signature"] == f"v1={expected_signature}"

    webhook_span = next(
        span for span in exporter.get_finished_spans() if span.name == "POST webhook"
    )
    attributes = dict(webhook_span.attributes or {})
    assert attributes["server.address"] == "client.example"
    assert attributes["http.response.status_code"] == 204
    assert "url.full" not in attributes
    assert "url.query" not in attributes
    assert "super-secret-query" not in repr(attributes)
