"""Durable RabbitMQ exchanges, queues, bindings, and publishers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from faststream.rabbit import QueueType, RabbitExchange, RabbitQueue

if TYPE_CHECKING:
    from faststream.rabbit import RabbitBroker
    from faststream.rabbit.publisher import RabbitPublisher


EVENTS_EXCHANGE_NAME = "payments.events"
RETRY_EXCHANGE_NAME = "payments.retry"
DEAD_LETTER_EXCHANGE_NAME = "payments.dlx"

MAIN_QUEUE_NAME = "payments.new"
RETRY_QUEUE_1_NAME = "payments.retry.1"
RETRY_QUEUE_2_NAME = "payments.retry.2"
DEAD_LETTER_QUEUE_NAME = "payments.dlq"
DEAD_LETTER_ROUTING_KEY = "payments.dead"


@dataclass(frozen=True, slots=True)
class RabbitTopology:
    events_exchange: RabbitExchange
    retry_exchange: RabbitExchange
    dead_letter_exchange: RabbitExchange
    main_queue: RabbitQueue
    retry_queue_1: RabbitQueue
    retry_queue_2: RabbitQueue
    dead_letter_queue: RabbitQueue
    events_publisher: RabbitPublisher
    retry_publisher_1: RabbitPublisher
    retry_publisher_2: RabbitPublisher

    def retry_publisher(self, current_attempt: int) -> RabbitPublisher:
        if current_attempt == 1:
            return self.retry_publisher_1
        if current_attempt == 2:
            return self.retry_publisher_2
        raise ValueError(f"attempt {current_attempt} has no retry queue")


def register_topology(broker: RabbitBroker) -> RabbitTopology:
    """Register the complete topology before the broker starts.

    FastStream declares and binds queues that are registered as subscribers.
    The delay/DLQ subscribers intentionally have no handler, so they declare
    topology without consuming messages. Registered publishers declare their
    exchanges and provide the only publishing paths used by the application.
    """

    events_exchange = RabbitExchange(EVENTS_EXCHANGE_NAME, durable=True)
    retry_exchange = RabbitExchange(RETRY_EXCHANGE_NAME, durable=True)
    dead_letter_exchange = RabbitExchange(
        DEAD_LETTER_EXCHANGE_NAME,
        durable=True,
    )

    main_queue = RabbitQueue(
        MAIN_QUEUE_NAME,
        queue_type=QueueType.QUORUM,
        durable=True,
        routing_key=MAIN_QUEUE_NAME,
    )
    retry_queue_1 = RabbitQueue(
        RETRY_QUEUE_1_NAME,
        queue_type=QueueType.QUORUM,
        durable=True,
        routing_key=RETRY_QUEUE_1_NAME,
    )
    retry_queue_2 = RabbitQueue(
        RETRY_QUEUE_2_NAME,
        queue_type=QueueType.QUORUM,
        durable=True,
        routing_key=RETRY_QUEUE_2_NAME,
    )
    dead_letter_queue = RabbitQueue(
        DEAD_LETTER_QUEUE_NAME,
        queue_type=QueueType.QUORUM,
        durable=True,
        routing_key=DEAD_LETTER_ROUTING_KEY,
    )

    # These registrations declare/bind queues on startup. Only main_queue gets
    # a handler later in consumer.register_consumer().
    broker.subscriber(retry_queue_1, retry_exchange, include_in_schema=False)
    broker.subscriber(retry_queue_2, retry_exchange, include_in_schema=False)
    broker.subscriber(
        dead_letter_queue,
        dead_letter_exchange,
        include_in_schema=False,
    )

    events_publisher = broker.publisher(
        exchange=events_exchange,
        routing_key=MAIN_QUEUE_NAME,
        message_type="payment.created.v1",
        mandatory=True,
        persist=True,
        content_type="application/json",
    )
    retry_publisher_1 = broker.publisher(
        exchange=retry_exchange,
        routing_key=RETRY_QUEUE_1_NAME,
        message_type="payment.created.v1",
        mandatory=True,
        persist=True,
        content_type="application/json",
    )
    retry_publisher_2 = broker.publisher(
        exchange=retry_exchange,
        routing_key=RETRY_QUEUE_2_NAME,
        message_type="payment.created.v1",
        mandatory=True,
        persist=True,
        content_type="application/json",
    )

    return RabbitTopology(
        events_exchange=events_exchange,
        retry_exchange=retry_exchange,
        dead_letter_exchange=dead_letter_exchange,
        main_queue=main_queue,
        retry_queue_1=retry_queue_1,
        retry_queue_2=retry_queue_2,
        dead_letter_queue=dead_letter_queue,
        events_publisher=events_publisher,
        retry_publisher_1=retry_publisher_1,
        retry_publisher_2=retry_publisher_2,
    )
