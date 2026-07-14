# Requirements Traceability

[Русская версия](requirements_traceability.md)

This document maps the public MVP contract to the adopted design decisions and reproducible
verification procedures. Internal research materials are intentionally excluded from the repository.

| ID | Requirement | Source | Implementation | Verification |
|---|---|---|---|---|
| R-01 | `POST /api/v1/payments`, mandatory `Idempotency-Key`, `202` response | Baseline MVP contract | Strict Pydantic schema, `Location` header, UTC timestamp | API smoke + integration test |
| R-02 | `GET /api/v1/payments/{payment_id}` | Baseline MVP contract | Detailed payment and webhook state; `404` for an unknown UUID | API smoke + unit schema test |
| R-03 | Decimal amount, RUB/USD/EUR, metadata, status, webhook URL, timestamps | Baseline MVP contract | `NUMERIC(18,2)`, JSONB, database constraints, terminal state | Migration + validation tests |
| R-04 | Static `X-API-Key` | Baseline MVP contract | `APIKeyHeader`, constant-time comparison, and no key logging; operational `/health/*` endpoints are outside the business API and do not require the key | `401` smoke; zero database rows |
| R-05 | Event published to `payments.new` | Baseline MVP contract | Direct exchange `payments.events`, routing key/queue `payments.new`; the queue is declared as a durable quorum queue | RabbitMQ topology inspection |
| R-06 | Outbox pattern | Baseline MVP contract | Payment + outbox in one PostgreSQL transaction; relay with publisher confirms; published rows have bounded retention only after both the payment and webhook reach terminal state | Atomicity, broker-outage, and retention tests |
| R-07 | Duplicate protection | Baseline MVP contract | UNIQUE idempotency key + SHA-256 fingerprint; replay/`409` | Concurrent idempotency test |
| R-08 | One consumer, 2–5 seconds, 90/10 outcome split, database update, webhook | Baseline MVP contract | Exactly one FastStream handler on `payments.new` performs the provenance check, deterministic fake gateway, terminal checkpoint, webhook delivery, and retry/DLQ handling; the adjacent Outbox Relay is a publisher task, not a second broker consumer | Unit boundary + end-to-end smoke |
| R-09 | 3 attempts, exponential delay, DLQ | Baseline MVP contract | A retryable failure receives three processing attempts in total: main, retry.1, retry.2; it then goes to `payments.dlq`. Permanent 3xx and 4xx responses (except 408/429) go to the DLQ after the first processing attempt. TTL/DLX are configured through RabbitMQ policies, while a separate broker `delivery-limit` acts as an emergency fuse | Retry/permanent webhook + policy/queue inspection |
| R-10 | FastAPI/Pydantic v2/async SQLAlchemy/PostgreSQL/RabbitMQ FastStream/Alembic | Baseline MVP contract | Versions are pinned by the lock file | Lock sync + imports + build |
| R-11 | Compose: postgres, rabbitmq, api, consumer | Baseline MVP contract | Exactly 4 long-running services, health checks, and one application image; a separate one-shot `migration` job isolates the owner credential, while OTel and the optional demo profile do not alter the mandatory runtime topology | `docker compose config/up --wait` |
| R-12 | README with startup instructions and examples | Baseline MVP contract | Default English `README.md` and `README.ru.md`: one-command start, optional local webhook receiver, PowerShell/curl examples, expected responses, retry/DLQ, HMAC, rationale, and troubleshooting | Manual clean-room smoke + local-link validation |
| R-13 | Durable queues and controlled broker configuration | Production-minded hardening | `rabbitmq:4.3.2-management-alpine`; all four queues are quorum queues. The application owns immutable topology, while `payments-main-dlx`, two retry policies, and the DLQ capacity policy own TTL/DLX, at-least-once dead-lettering, `reject-publish`, `delivery-limit`, and byte limits and are applied before the broker becomes healthy | Topology unit test + RabbitMQ policy integration test |
| R-14 | Webhook replay protection | Production-minded hardening | Every attempt receives a fresh signed timestamp; the event ID and body remain stable. `verify_webhook` verifies the exact bytes, HMAC, and permitted time window. The receiver must atomically record the unique event ID before applying the business effect and acknowledge a duplicate without processing it again | Verifier unit tests + signed-webhook integration flow |
| R-15 | End-to-end tracing without expanding the mandatory Compose topology | Production-minded hardening | The optional process-local OTel SDK propagates only W3C `traceparent`/`tracestate` across HTTP → outbox → AMQP → retry → webhook and adds correlation IDs to logs. An empty OTLP endpoint causes no network calls; an external exporter/collector is optional | Observability, retry, and propagation tests |
| R-16 | Bounded growth of the outbox table | ADR-0002 | The relay deletes, in batches, only published rows older than `OUTBOX_RETENTION_HOURS` (168 by default) for which both the payment and webhook are terminal; provenance for incomplete delivery is retained regardless of age. A retention index and `SKIP LOCKED` are used; the interval and batch size are configurable, and no separate service is required | Retention integration test covering delivered/exhausted and incomplete payment/webhook states |

## Adopted P0 assumptions

1. Three attempts means three processing attempts in total (`1 + 2 retries`).
2. The random 10% outcome is a business-level `failed` result, not a technical error; it does not enter retry/DLQ processing.
3. Technical failures are retried: timeout/transport errors, HTTP 408, 429, and 5xx. Redirect following
   is disabled; 3xx and all other 4xx responses are considered permanent.
4. The same idempotency key with an equivalent body returns the original payment; a different logical body produces `409 idempotency_conflict`.
5. The delivery guarantee is at least once. Duplicate publishes, messages, and webhooks are expected and are suppressed with stable IDs and checkpoint state.
6. The API does not depend on RabbitMQ availability: an unavailable broker does not break a successful `POST`.
7. The Outbox Relay runs in the consumer container as a separate asynchronous task to preserve the four
   mandatory MVP services.
8. Local HTTP/private webhook targets are allowed only by an explicit development flag; the production policy requires HTTPS and blocks private, loopback, link-local, and reserved IP addresses.
9. A quorum queue in the single-node local Compose environment verifies the queue type and broker semantics,
   but does not provide HA; a production quorum requires at least three RabbitMQ nodes.
10. `MAX_ATTEMPTS=3` defines the number of business-processing attempts, while RabbitMQ `delivery-limit` is an independent
    protective ceiling for broker redelivery and is intentionally greater than three.
11. Signature and freshness verification do not replace stateful deduplication: the webhook receiver
    retains `X-Webhook-Id` with a UNIQUE/atomic claim for at least the agreed retry/redrive window.
12. OTel is enabled in Compose without mandatory export: the absence of an external OTLP endpoint
    does not affect the business path and does not add a service to the mandatory set of four.

## Critical failure-path scenarios

- RabbitMQ is unavailable during `POST`: the payment/outbox transaction commits and returns `202`; after recovery, the relay resumes delivery.
- The relay fails after publisher confirmation but before setting `published_at`: a duplicate is possible, but business processing is not repeated.
- The consumer fails after the terminal database checkpoint: redelivery skips the gateway and retries only the webhook.
- The webhook returns `500, 500, 204`: three callbacks use one event ID; the DLQ remains empty.
- The webhook consistently times out or returns 5xx: after attempt 3, the message enters `payments.dlq`, while the payment remains terminal `succeeded`/`failed`.
- A webhook is replayed with an old or excessively future timestamp: the verifier rejects it before business logic;
  a fresh replay with an already processed `X-Webhook-Id` is acknowledged by the receiver without repeating the effect.
- Outbox cleanup: old published rows are removed in bounded batches, while recent and
  all pending rows are retained even when a backlog has accumulated.
- The OTLP endpoint is unset or the external collector is unavailable: the mandatory four services
  continue operating, while the W3C context remains available for propagation and log correlation.
