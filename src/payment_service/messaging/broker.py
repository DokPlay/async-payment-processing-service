"""FastStream broker configuration shared by relay and consumer."""

from faststream import AckPolicy
from faststream.rabbit import Channel, RabbitBroker
from faststream.rabbit.opentelemetry import RabbitTelemetryMiddleware
from opentelemetry.trace import TracerProvider


def build_broker(
    rabbitmq_url: str,
    *,
    tracer_provider: TracerProvider | None = None,
) -> RabbitBroker:
    """Build a broker with safety-critical delivery options enabled.

    Publisher confirms and returned-message errors make an awaited publish a
    meaningful hand-off. Manual acknowledgement keeps the payment message
    unacked until the handler has persisted its result or confirmed a retry.
    """

    return RabbitBroker(
        rabbitmq_url,
        default_channel=Channel(
            prefetch_count=1,
            publisher_confirms=True,
            on_return_raises=True,
        ),
        ack_policy=AckPolicy.MANUAL,
        app_id="payment-service-worker",
        middlewares=(
            (RabbitTelemetryMiddleware(tracer_provider=tracer_provider),)
            if tracer_provider is not None
            else ()
        ),
    )
