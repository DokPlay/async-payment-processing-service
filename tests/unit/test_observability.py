from __future__ import annotations

from typing import Any

import pytest
from faststream.rabbit.opentelemetry import RabbitTelemetryMiddleware
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from pydantic import ValidationError

from payment_service.core.config import Settings
from payment_service.messaging.broker import build_broker
from payment_service.observability import (
    attached_trace_context,
    configure_tracing,
    current_trace_log_fields,
    extract_trace_context,
    inject_trace_context,
    record_handled_outcome,
)


def test_tracecontext_round_trip_excludes_baggage_and_rejects_invalid_parent() -> None:
    provider = TracerProvider()
    tracer = provider.get_tracer(__name__)
    carrier: dict[str, Any] = {}

    with tracer.start_as_current_span("request") as span:
        expected = span.get_span_context()
        inject_trace_context(carrier)

    assert set(carrier) <= {"traceparent", "tracestate"}
    assert "baggage" not in carrier
    extracted = trace.get_current_span(extract_trace_context(carrier)).get_span_context()
    assert extracted.trace_id == expected.trace_id
    assert extracted.span_id == expected.span_id
    assert extracted.is_remote is True

    with attached_trace_context(carrier):
        current = trace.get_current_span().get_span_context()
        assert current.trace_id == expected.trace_id
        assert current.span_id == expected.span_id

    invalid = extract_trace_context(
        {
            "traceparent": "00-not-a-trace-id-00f067aa0ba902b7-01",
            "baggage": "customer=must-not-cross-the-boundary",
        }
    )
    assert not trace.get_current_span(invalid).get_span_context().is_valid
    provider.shutdown()


def test_role_aware_tracing_without_endpoint_performs_no_exporter_io(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_exporter(**_: object) -> object:
        raise AssertionError("an empty OTLP endpoint must not create an exporter")

    monkeypatch.setattr(
        "payment_service.observability.OTLPSpanExporter",
        unexpected_exporter,
    )
    runtime = configure_tracing(
        Settings(
            service_role="api",
            otel_tracing_enabled=True,
            otel_exporter_otlp_traces_endpoint="",
            _env_file=None,
        )
    )
    assert runtime.provider is not None
    assert runtime.provider.resource.attributes["service.name"] == "payment-api"
    with runtime.tracer.start_as_current_span("probe") as span:
        assert span.get_span_context().is_valid
    runtime.shutdown()


def test_rabbit_broker_uses_native_telemetry_middleware_when_enabled() -> None:
    provider = TracerProvider()
    broker = build_broker(
        "amqp://guest:guest@localhost/",
        tracer_provider=provider,
    )
    assert len(broker.middlewares) == 1
    assert isinstance(broker.middlewares[0], RabbitTelemetryMiddleware)
    provider.shutdown()


def test_handled_failure_is_visible_on_the_current_span() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer(__name__)

    with tracer.start_as_current_span("consume"):
        record_handled_outcome(
            "payment.retry.scheduled",
            attributes={"payment.attempt": 1, "payment.outcome": "retry"},
            error_type="GatewayTimeout",
        )
        fields = current_trace_log_fields()
        assert fields["trace_id"] != "0" * 32
        assert fields["span_id"] != "0" * 16

    provider.force_flush()
    provider.shutdown()
    span = exporter.get_finished_spans()[0]
    assert span.status.status_code.name == "ERROR"
    assert span.attributes["error.type"] == "GatewayTimeout"
    assert span.events[0].name == "payment.retry.scheduled"


@pytest.mark.parametrize(
    "endpoint",
    [
        "grpc://collector:4317",
        "https://user:password@collector.example/v1/traces",
        "https://collector.example/v1/traces?token=secret",
        "https://collector.example/v1/traces#fragment",
    ],
)
def test_otlp_endpoint_rejects_unsafe_or_ambiguous_shapes(endpoint: str) -> None:
    with pytest.raises(ValidationError, match="OTLP traces endpoint"):
        Settings(
            otel_exporter_otlp_traces_endpoint=endpoint,
            _env_file=None,
        )
