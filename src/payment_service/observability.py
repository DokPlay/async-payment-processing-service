"""OpenTelemetry tracing without coupling the service to a local backend."""

from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping, MutableMapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context, attach, detach
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import set_global_textmap
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider as SDKTracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
from opentelemetry.trace import Status, StatusCode, Tracer
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from payment_service import __version__
from payment_service.core.config import Settings

_INSTRUMENTATION_NAME = "payment_service"
_TRACE_PROPAGATOR = TraceContextTextMapPropagator()
_trace_log_factory_configured = False


@dataclass(frozen=True, slots=True)
class TracingRuntime:
    """Process-local tracer provider and tracer.

    A provider may intentionally have no exporter. In that mode it still
    creates and propagates W3C context without making any telemetry network
    calls, which keeps the four-service Compose topology self-contained.
    """

    provider: SDKTracerProvider | None
    tracer: Tracer

    @property
    def enabled(self) -> bool:
        return self.provider is not None

    def shutdown(self) -> None:
        if self.provider is not None:
            self.provider.shutdown()


def configure_tracing(settings: Settings) -> TracingRuntime:
    """Create role-aware tracing and an optional external OTLP exporter."""

    # Payment metadata must never leak through caller-controlled baggage.
    # TraceContext still carries both traceparent and tracestate.
    set_global_textmap(_TRACE_PROPAGATOR)

    if not settings.otel_tracing_enabled:
        return TracingRuntime(
            provider=None,
            tracer=trace.get_tracer(_INSTRUMENTATION_NAME, __version__),
        )

    service_name = {
        "api": "payment-api",
        "consumer": "payment-consumer",
        "all": "payment-service",
    }[settings.service_role]
    provider = SDKTracerProvider(
        resource=Resource.create(
            {
                "service.name": service_name,
                "service.version": __version__,
                "deployment.environment.name": settings.app_env,
            }
        ),
        sampler=ParentBased(TraceIdRatioBased(settings.otel_trace_sample_ratio)),
    )

    endpoint = settings.otel_exporter_otlp_traces_endpoint
    if endpoint:
        exporter = OTLPSpanExporter(
            endpoint=endpoint,
            timeout=settings.otel_export_timeout_seconds,
        )
        provider.add_span_processor(
            BatchSpanProcessor(
                exporter,
                export_timeout_millis=settings.otel_export_timeout_seconds * 1000,
            )
        )

    return TracingRuntime(
        provider=provider,
        tracer=provider.get_tracer(_INSTRUMENTATION_NAME, __version__),
    )


def inject_trace_context(headers: MutableMapping[str, Any]) -> None:
    """Inject only W3C Trace Context into a persistent/message carrier."""

    _TRACE_PROPAGATOR.inject(headers)


def extract_trace_context(headers: Mapping[str, Any]) -> Context:
    """Extract an ASCII W3C carrier while ignoring all non-trace headers."""

    carrier: dict[str, str] = {}
    allowed_fields = {field.casefold() for field in _TRACE_PROPAGATOR.fields}
    for raw_key, raw_value in headers.items():
        key = str(raw_key).casefold()
        if key not in allowed_fields:
            continue
        if isinstance(raw_value, bytes):
            try:
                value = raw_value.decode("ascii")
            except UnicodeDecodeError:
                continue
        elif isinstance(raw_value, str):
            value = raw_value
        else:
            continue
        carrier[key] = value
    return _TRACE_PROPAGATOR.extract(carrier)


@contextmanager
def attached_trace_context(headers: Mapping[str, Any]) -> Iterator[None]:
    """Make persisted W3C context current for a background publish attempt."""

    context = extract_trace_context(headers)
    span_context = trace.get_current_span(context).get_span_context()
    if not span_context.is_valid:
        yield
        return

    token = attach(context)
    try:
        yield
    finally:
        detach(token)


def record_handled_outcome(
    event_name: str,
    *,
    attributes: Mapping[str, str | bool | int | float] | None = None,
    error_type: str | None = None,
) -> None:
    """Expose retry/DLQ outcomes that resilient application code handles."""

    span = trace.get_current_span()
    if not span.is_recording():
        return
    span.add_event(event_name, attributes=attributes)
    if error_type is not None:
        span.set_attribute("error.type", error_type)
        span.set_status(Status(StatusCode.ERROR, error_type))


def current_trace_log_fields() -> dict[str, str]:
    """Return stable fields for correlation in ordinary Python logs."""

    span_context = trace.get_current_span().get_span_context()
    if not span_context.is_valid:
        return {"trace_id": "0" * 32, "span_id": "0" * 16}
    return {
        "trace_id": format(span_context.trace_id, "032x"),
        "span_id": format(span_context.span_id, "016x"),
    }


def configure_trace_log_record_factory() -> None:
    """Add trace identifiers to every LogRecord without exporting log bodies."""

    global _trace_log_factory_configured
    if _trace_log_factory_configured:
        return

    previous_factory = logging.getLogRecordFactory()

    def factory(*args: Any, **kwargs: Any) -> logging.LogRecord:
        record = previous_factory(*args, **kwargs)
        fields = current_trace_log_fields()
        record.trace_id = fields["trace_id"]
        record.span_id = fields["span_id"]
        return record

    logging.setLogRecordFactory(factory)
    _trace_log_factory_configured = True
