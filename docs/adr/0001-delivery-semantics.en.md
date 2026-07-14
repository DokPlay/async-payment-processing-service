# ADR-0001: At-Least-Once Delivery, Transactional Outbox, and Idempotency Boundaries

**English** | [Русский](0001-delivery-semantics.md)

- Status: accepted
- Date: 2026-07-12

## Context

PostgreSQL, RabbitMQ, and HTTP webhooks do not participate in a shared distributed transaction.
A failure may occur after a commit or publisher confirmation but before the next checkpoint is
persisted. Therefore, claiming exactly-once delivery would be incorrect.

## Decision

1. The API atomically persists the `payment` and `outbox` records in a single PostgreSQL
   transaction.
2. The relay publishes a persistent message with publisher confirmation and only then sets
   `published_at`. Republishing the same `event_id` is permitted.
3. The consumer uses manual acknowledgements and `prefetch=1`. A terminal payment status acts as
   a checkpoint: the fake gateway is not invoked again on redelivery.
4. A technical failure receives no more than three processing attempts in total: the initial
   attempt and two delayed retries. After the third attempt, the message is sent to
   `payments.dlq`. A business decline is not retried.
5. The webhook uses a stable event ID and HMAC. The recipient must deduplicate by event ID because
   a 2xx response may be received while the acknowledgement or local checkpoint is lost.

## Consequences

- RabbitMQ availability is not part of the synchronous POST request path.
- Duplicates are an expected scenario, but they must not repeat the business operation.
- The delivery guarantee is at-least-once; exactly-once delivery is explicitly not promised.
- To enable independent scaling in the future, webhook delivery should be moved to a separate
  table and worker. This is outside the current MVP contract of a "single consumer."
