"""Worker entrypoint: payment consumer plus independent outbox relay loop."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any

from faststream import FastStream
from faststream.rabbit import RabbitBroker

from payment_service.core.config import Settings, get_settings
from payment_service.db.session import async_session_factory
from payment_service.messaging.broker import build_broker
from payment_service.messaging.consumer import PaymentConsumer, register_consumer
from payment_service.messaging.topology import RabbitTopology, register_topology
from payment_service.observability import (
    TracingRuntime,
    configure_trace_log_record_factory,
    configure_tracing,
)
from payment_service.services.fake_gateway import FakePaymentGateway
from payment_service.services.outbox_relay import OutboxRelay
from payment_service.services.webhook_sender import WebhookSender

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class WorkerRuntime:
    app: FastStream
    broker: RabbitBroker
    topology: RabbitTopology
    consumer: PaymentConsumer
    relay: OutboxRelay
    webhook_sender: WebhookSender
    tracing: TracingRuntime


def _secret_value(secret: Any) -> str:
    getter = getattr(secret, "get_secret_value", None)
    return str(getter() if getter is not None else secret)


def create_worker(settings: Settings) -> WorkerRuntime:
    """Wire one worker process without opening network connections yet."""

    if settings.service_role not in {"all", "consumer"}:
        raise RuntimeError("consumer runtime requires SERVICE_ROLE=consumer or SERVICE_ROLE=all")
    tracing = configure_tracing(settings)
    broker = build_broker(
        str(settings.rabbitmq_url),
        tracer_provider=tracing.provider,
    )
    topology = register_topology(broker)
    webhook_sender = WebhookSender(
        secret=_secret_value(settings.webhook_secret),
        allow_insecure=settings.allow_insecure_webhooks,
        connect_timeout_seconds=settings.webhook_connect_timeout_seconds,
        read_timeout_seconds=settings.webhook_read_timeout_seconds,
        total_timeout_seconds=settings.webhook_total_timeout_seconds,
        tracer=tracing.tracer,
    )
    consumer = PaymentConsumer(
        session_factory=async_session_factory,
        topology=topology,
        gateway=FakePaymentGateway(),
        webhook_sender=webhook_sender,
        max_attempts=settings.max_attempts,
    )
    register_consumer(broker, topology, consumer)

    relay = OutboxRelay(
        session_factory=async_session_factory,
        publisher=topology.events_publisher,
        batch_size=settings.outbox_batch_size,
        poll_seconds=settings.outbox_poll_seconds,
        retention_hours=settings.outbox_retention_hours,
        cleanup_interval_seconds=settings.outbox_cleanup_interval_seconds,
        cleanup_batch_size=settings.outbox_cleanup_batch_size,
    )
    relay_task: asyncio.Task[None] | None = None

    async def start_relay() -> None:
        nonlocal relay_task
        if relay_task is not None:
            raise RuntimeError("outbox relay was started twice")
        relay_task = asyncio.create_task(
            relay.run(),
            name="payment-outbox-relay",
        )
        logger.info("outbox relay started")

    async def stop_relay() -> None:
        nonlocal relay_task
        relay.stop()
        if relay_task is not None:
            await relay_task
            relay_task = None
        await webhook_sender.aclose()
        logger.info("outbox relay and webhook client stopped")

    async def shutdown_tracing() -> None:
        await asyncio.to_thread(tracing.shutdown)

    # after_startup runs after RabbitMQ endpoints are declared. on_shutdown
    # stops the relay while the confirmed publisher is still connected.
    app = FastStream(
        broker,
        after_startup=(start_relay,),
        on_shutdown=(stop_relay,),
        after_shutdown=(shutdown_tracing,),
    )
    return WorkerRuntime(
        app=app,
        broker=broker,
        topology=topology,
        consumer=consumer,
        relay=relay,
        webhook_sender=webhook_sender,
        tracing=tracing,
    )


async def main() -> None:
    settings = get_settings()
    configure_trace_log_record_factory()
    # HTTPX's INFO message contains the complete request URL, including a
    # merchant-controlled query string. Delivery outcome is recorded safely by
    # the webhook span and application state instead.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.basicConfig(
        level=getattr(logging, settings.log_level),
        format=(
            "%(asctime)s %(levelname)s %(name)s "
            "trace_id=%(trace_id)s span_id=%(span_id)s %(message)s"
        ),
    )
    runtime = create_worker(settings)
    await runtime.app.run()


if __name__ == "__main__":
    asyncio.run(main())
