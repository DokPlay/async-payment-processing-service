# Acceptance Report

[Русская версия](acceptance_report.md)

Reverification date: 2026-07-14. Environment: Docker Desktop, with a full rebuild of the Compose stack
using the public local demo credentials included in the repository.

## Outcome

The implementation satisfies the mandatory MVP flow and the decisions recorded in the
[requirements traceability matrix](requirements_traceability.en.md). Exactly four long-running services
start by default: `postgres`, `rabbitmq`, `api`, and `consumer`; all four pass their health checks.

## Automated checks

| Scope | Result |
|---|---|
| Ruff lint + format | passed |
| strict mypy | passed, 43 source files |
| unit tests | 290 passed |
| branch coverage | 85.21% against an 80% threshold |
| Compose integration/chaos | 17 passed |
| Alembic | `0003_outbox_capacity_budget (head)`, owner-role drift check passed |
| Docker runtime | UID/GID `10001`, read-only application filesystem, dropped capabilities |
| Secret scan | 0 matches across `docker inspect`, logs, and the environment of every long-running process |
| RabbitMQ policies | TTL `2000/4000 ms` and DLX are supplied through effective policies; they are absent from queue arguments |
| Least privilege | API mounts the 2 required secret files, consumer mounts 3; RabbitMQ user does not have `administrator` |
| Optional demo profile | HMAC/freshness verified; `500→500→204` delivered, permanent `400` sent directly to the DLQ, invalid signature returns `401` |
| Remediation reverification | PostgreSQL outage, outbox provenance retention, future-function ACL, and capacity isolation passed real Docker regression tests |

## Confirmed failure paths

- Payment and outbox are rolled back together when an artificial outbox write failure is introduced;
- 20 concurrent POST requests with one key produce one payment and one outbox record;
- Replay and conflict handling for `Idempotency-Key` do not depend on current DNS/webhook availability, while network validation runs only for a new payment;
- Two relays concurrently claim rows through `FOR UPDATE SKIP LOCKED` without duplicates;
- The API returns `202` while RabbitMQ is stopped, and the relay delivers the event after recovery;
- With PostgreSQL stopped, liveness remains `200`, while readiness/POST/GET return a stable `503`; the API recovers after the database starts;
- Retention deletes only old published events whose payment and webhook are terminal and preserves the provenance of incomplete processing;
- New functions created by the migration owner do not receive `PUBLIC EXECUTE`; access is denied to the API and consumer;
- Redelivery after the terminal checkpoint does not invoke the fake gateway a second time;
- Webhook responses `500 → 500 → 204` use one event ID and an unchanged body;
- Three retryable failures send the message to `payments.dlq` exactly after the third processing attempt;
- A business decline remains a normal terminal `failed` result and does not create retry/DLQ traffic;
- HMAC is verified against the actual raw bytes, timestamp, and event ID;
- The production SSRF guard blocks private/literal targets, DNS rebinding, and redirects.

## Post-verification state

The complete demo stack was left running and healthy. The main and retry queues, pending outbox, and
its capacity counters are empty; the DLQ contains intentional messages from negative regression tests.
PostgreSQL retains test payments produced by the integration/smoke checks.
The tracked `.env` and `.secrets/*` files contain only intentionally public demo values; they
must be replaced before any shared, Internet-facing, or production deployment.
