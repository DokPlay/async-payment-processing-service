# Luna Payments — asynchronous payment processing service

**English** | [Русская версия](README.ru.md)

Luna Payments is a production-minded MVP. FastAPI accepts a payment, PostgreSQL remains the
source of truth and stores a Transactional Outbox record in the same transaction, a worker
publishes the event to RabbitMQ, emulates an acquiring gateway, and delivers an HMAC-signed
webhook. The delivery contract is deliberately **at least once**: stable identifiers, durable
lineage checks, idempotency, and terminal checkpoints make expected duplicates safe.

The repository is designed for a clean local start, architecture review, and continued MVP
development. The original brief and internal research are kept outside the public repository;
they are not required to build, run, or evaluate the service.

Public implementation evidence:
[delivery semantics](docs/adr/0001-delivery-semantics.en.md),
[Outbox evolution](docs/adr/0002-outbox-evolution.en.md),
[requirements traceability](docs/requirements_traceability.en.md), and the
[acceptance report](docs/acceptance_report.en.md).

## Assignment coverage

| MVP requirement | Implementation |
|---|---|
| `payments` and `outbox` models plus migrations | PostgreSQL models, constraints, and Alembic; `payment + outbox` commit atomically |
| `POST /api/v1/payments` | mandatory `X-API-Key` and `Idempotency-Key`, `202 Accepted`, `Location`, and stable replay |
| `GET /api/v1/payments/{payment_id}` | detailed payment, terminal outcome, timestamps, and webhook state |
| One consumer, 2–5 seconds, 90/10 outcome | exactly one FastStream handler; the deterministic gateway profile is derived from `payment_id` |
| Transactional Outbox | a relay publishes a persistent message and waits for publisher confirmation before `published_at` |
| Three exponential attempts | initial processing + `retry.1` + `retry.2` (`base`, then `base × 2`) |
| Dead Letter Queue | final technical failures go to `payments.dlq`; a business decline is not a technical failure |
| Docker Compose | four long-running services — `postgres`, `rabbitmq`, `api`, `consumer` — plus a one-shot `migration` job |
| Startup guide and examples | this English guide and the [Russian guide](README.ru.md), Swagger, PowerShell/curl, retry/DLQ, and diagnostics |

## Technology stack

| Component | Why it is used |
|---|---|
| [FastAPI](https://fastapi.tiangolo.com/) + [Pydantic v2](https://docs.pydantic.dev/latest/concepts/models/) | typed asynchronous API, OpenAPI/Swagger, and strict boundary validation |
| [SQLAlchemy 2 asyncio](https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html) + asyncpg | PostgreSQL transactions and row locking without blocking the event loop |
| PostgreSQL 17 + [Alembic](https://alembic.sqlalchemy.org/en/latest/tutorial.html) | source of truth, `NUMERIC`, JSONB, constraints, migrations, and the outbox |
| RabbitMQ 4 + [FastStream](https://faststream.ag2.ai/latest/rabbit/) | durable AMQP transport, confirms, manual ACK, retry/DLX, and a typed handler |
| [Docker Compose](https://docs.docker.com/reference/cli/docker/compose/up/) | reproducible full-stack startup without local PostgreSQL or RabbitMQ installation |
| OpenTelemetry | W3C trace propagation across HTTP → outbox → AMQP → webhook without a mandatory collector |

## Quick start

### Prerequisites

Install Docker Desktop with Docker Compose v2.20 or newer. Local Python, PostgreSQL, and RabbitMQ
are not required.

Clone the repository, or download and extract its ZIP archive:

```powershell
git clone https://github.com/DokPlay/async-payment-processing-service.git
Set-Location async-payment-processing-service
```

From the project root on Windows, start the complete demonstration flow with one command:

```powershell
.\scripts\start.ps1 -Demo
```

If Windows blocks a local script through the execution policy, use this one-process bypass:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Demo
```

The repository includes a tracked `.env` and six `.secrets/*` files with intentionally public,
test-only values. The script asks no configuration questions: it re-materializes all six secret
files, builds one application image, starts the stack, and waits for health checks.

The default runtime consists of four long-running services (`postgres`, `rabbitmq`, `api`, and
`consumer`) plus a one-shot `migration` job. The job provisions least-privilege database roles,
runs Alembic as the owner, applies exact grants, and exits. The optional `demo` profile adds only
a local webhook receiver.

> **Security notice:** bundled credentials are safe only as public defaults for an isolated local
> demonstration. Replace `API_KEY`, all three PostgreSQL passwords, `RABBITMQ_PASSWORD`, and
> `WEBHOOK_SIGNING_SECRET` before any shared, staging, Internet-facing, or production deployment.

After startup:

- API: <http://localhost:8000>
- Swagger UI: <http://localhost:8000/docs>
- demo webhook health: <http://localhost:9000/health>
- liveness: <http://localhost:8000/health/live>
- readiness, including PostgreSQL: <http://localhost:8000/health/ready>

The API, demo receiver, and optional RabbitMQ UI are bound to `127.0.0.1` by default. Public demo
credentials therefore do not expose these ports to the local network.

To run only the mandatory runtime:

```powershell
.\scripts\start.ps1
```

To include the localhost-only RabbitMQ Management UI:

```powershell
.\scripts\start.ps1 -Tools -Demo
```

The UI is available at <http://localhost:15672>; its public local-demo username and password are
in `.env`. The `tools` profile uses a separate TCP forwarder, so the management port is not
published during a normal run.

On Linux or macOS, materialize the demo secrets, build the image, and start the demo profile:

```bash
sh scripts/materialize-secrets.sh
docker build --pull --tag payment-service:local .
docker compose --profile demo up --detach --no-build --wait
```

Build and Compose startup are intentionally separate. In particular, Docker Desktop Compose
5.1.4 on Windows can fail with the gRPC
`x-docker-expose-session-sharedkey` error when the project path contains Cyrillic characters.
A plain `docker build` followed by `compose --no-build` avoids that defect without moving the
project.

Tracked demo values start with `local-`. The application refuses them in `staging` and
`production`. A real API key must contain at least 32 random printable ASCII bytes and should be
provided through a secret manager or a private secret file.

## API contract

| Method | Required headers | Result |
|---|---|---|
| `POST /api/v1/payments` | `X-API-Key`; `Idempotency-Key`, 1–255 characters | `202 Accepted`, `Location`, `payment_id`, `status`, and `created_at`; a replay also has `Idempotency-Replayed: true` |
| `GET /api/v1/payments/{payment_id}` | `X-API-Key` | full payment resource with amount, currency, metadata, business outcome, timestamps, and webhook state |

The POST body is strict; unknown fields are rejected.

| Field | Rule |
|---|---|
| `amount` | decimal greater than zero, up to 18 total digits and two decimal places; a JSON string is recommended |
| `currency` | `RUB`, `USD`, or `EUR` |
| `description` | optional string, at most 500 characters |
| `metadata` | JSON object, defaults to `{}`, canonical representation at most 16 KiB |
| `webhook_url` | HTTP(S) URL, at most 2048 characters, no userinfo or fragment; production policy requires a public HTTPS/443 target |

The brief requires `X-API-Key` on the API. Every **business endpoint** under
`/api/v1/payments*` is protected with FastAPI `APIKeyHeader` and constant-time comparison.
`/health/live`, `/health/ready`, `/docs`, and `/openapi.json` are an intentional operational
exception: Docker, probes, and reviewers must be able to inspect service readiness and the
contract without a business credential, and these routes neither read nor mutate payments.
A production gateway may restrict Swagger/OpenAPI independently.

### Create and poll a payment in PowerShell

Open <http://localhost:8000/docs>, click **Authorize**, and paste `API_KEY` from `.env`. You can
execute both business endpoints in Swagger.

For a complete copy-and-paste flow, start with `-Demo` and run:

```powershell
$apiKey = (Select-String '^API_KEY=(.+)$' .env).Matches.Groups[1].Value
$idempotencyKey = "order-418-$([guid]::NewGuid())"
$body = @{
  amount = "1250.50"
  currency = "RUB"
  description = "Order 418"
  metadata = @{ order_id = "418" }
  webhook_url = "http://demo-webhook:9000/webhooks/payments"
} | ConvertTo-Json -Depth 4

$created = Invoke-RestMethod -Method Post `
  -Uri http://localhost:8000/api/v1/payments `
  -Headers @{ "X-API-Key" = $apiKey; "Idempotency-Key" = $idempotencyKey } `
  -ContentType application/json `
  -Body $body
$created

$payment = $null
for ($attempt = 1; $attempt -le 30; $attempt++) {
  Start-Sleep -Seconds 1
  $payment = Invoke-RestMethod `
    -Uri "http://localhost:8000/api/v1/payments/$($created.payment_id)" `
    -Headers @{ "X-API-Key" = $apiKey }
  if (
    $payment.status -ne "pending" -and
    $payment.webhook.status -in @("delivered", "exhausted")
  ) { break }
}
$payment

docker compose --profile demo logs --tail 50 demo-webhook
```

Expected result: POST returns `202 Accepted`. After 2–5 seconds, the payment becomes
`succeeded` for approximately 90% of payment IDs or `failed` for approximately 10%. Both are
valid terminal business outcomes. The demo receiver log shows the JSON callback, stable
`X-Webhook-Id`, a fresh timestamp, and an HMAC signature.

The worker reaches the receiver through
`http://demo-webhook:9000/webhooks/payments`. This private HTTP address is allowed only because
the local `.env` has `ALLOW_INSECURE_WEBHOOKS=true`. Replace it with an HTTPS endpoint reachable
from Docker when running without the demo profile.

The same `Idempotency-Key` and the same normalized body return the original payment. Reusing the
key with a different logical body returns `409 idempotency_conflict`. A safe replay preserves
identity and `Location`, adds `Idempotency-Replayed: true`, and returns the current payment status.
POST returns `202` only after the atomic `payment + outbox` commit; RabbitMQ availability is not
part of the synchronous request path.

A shortened response looks like this:

```http
HTTP/1.1 202 Accepted
Location: /api/v1/payments/3f81aef4-2234-4f74-91da-169f924b07ef

{
  "payment_id": "3f81aef4-2234-4f74-91da-169f924b07ef",
  "status": "pending",
  "created_at": "2026-07-14T09:00:00Z"
}
```

GET serializes the amount as a decimal string and includes `failure_code`, `processed_at`, and
a nested webhook state (`pending`, `delivered`, or `exhausted`). All errors use one envelope:
`error.code`, `error.message`, `error.request_id`, and optional `error.details`.

| HTTP | Meaning |
|---:|---|
| `202` | a new payment or a safe replay of the same logical request |
| `401` | `X-API-Key` is missing or invalid |
| `404` | a valid payment UUID does not exist |
| `408` | the request body was not read within the total deadline |
| `409` | the idempotency key is bound to a different logical body |
| `413` | the request body exceeds `MAX_REQUEST_BODY_BYTES` |
| `422` | headers, JSON, fields, or webhook target fail validation |
| `503` | PostgreSQL is unavailable or the bounded outbox budget is exhausted; capacity responses include `Retry-After` |

### Minimal curl requests

```bash
API_KEY="$(sed -n 's/^API_KEY=//p' .env | tail -n 1)"

curl -i http://localhost:8000/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H "X-API-Key: $API_KEY" \
  -H 'Idempotency-Key: order-418-attempt-1' \
  --data '{"amount":"1250.50","currency":"RUB","description":"Order 418","metadata":{"order_id":"418"},"webhook_url":"http://demo-webhook:9000/webhooks/payments"}'

PAYMENT_ID='paste-the-response-uuid'
curl -i "http://localhost:8000/api/v1/payments/$PAYMENT_ID" \
  -H "X-API-Key: $API_KEY"
```

### Exercise retry, DLQ, and Outbox recovery

The demo receiver accepts an optional `statuses` query parameter and returns those HTTP statuses
in order for one stable event ID; after the list ends, it repeats the last value.

| Webhook URL | Expected result |
|---|---|
| `http://demo-webhook:9000/webhooks/payments?statuses=500,500,204` | two delay queues, success on the third processing, `webhook.status=delivered` |
| `http://demo-webhook:9000/webhooks/payments?statuses=500` | three retryable processings, then `webhook.status=exhausted` and one DLQ message |
| `http://demo-webhook:9000/webhooks/payments?statuses=400` | permanent failure, no pointless retry, immediate `exhausted` and DLQ |

The receiver keeps delivery counters in memory only, limits them to 10,000 event IDs, and resets
them on restart. It is a diagnostic tool, not a production deduplication implementation.

Inspect queue counts:

```powershell
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged
```

Prove that POST is independent of the broker:

```powershell
docker compose stop rabbitmq
# Run the POST example above. It still returns 202 and commits the outbox record.
docker compose start rabbitmq
docker compose logs -f consumer
```

After RabbitMQ recovers, the relay publishes the pending record and processing continues.

## Architecture and processing flow

One immutable application image runs as `migration`, `api`, and `consumer` roles. The one-shot
migration job prepares least-privilege runtime roles, executes `alembic upgrade head` as the
owner, applies exact grants, and exits. The API waits for successful completion and only then
starts Uvicorn. The consumer waits for healthy API, PostgreSQL, and RabbitMQ.

Long-running API and worker containers never mount the owner secret and cannot run migrations.

```mermaid
flowchart LR
    C["API client"] -->|"POST /payments"| A["FastAPI"]
    A -->|"one DB transaction"| P[("PostgreSQL: payments + outbox")]
    P --> R["Outbox Relay"]
    R -->|"persistent publish + confirm"| Q["RabbitMQ payments.new"]
    Q --> W["Single payment handler"]
    W -->|"terminal checkpoint"| P
    W -->|"HMAC webhook"| H["Client HTTPS endpoint"]
    W -->|"technical failure"| T["TTL retry.1 / retry.2"]
    T --> Q
    W -->|"final retryable or first permanent failure"| D["payments.dlq"]
```

The worker process has two independent tasks: an Outbox Relay and **exactly one broker consumer
handler** for `payments.new`. The relay is a PostgreSQL→RabbitMQ publisher, not a second consumer.
Retry and DLQ queues are declared as topology but have no extra handlers. The single payment
handler verifies message provenance, invokes the fake gateway, persists a terminal checkpoint,
sends the webhook, and chooses ACK, retry, or DLQ.

PostgreSQL remains authoritative; RabbitMQ is durable transport, not canonical payment storage.

### Data model

| Table | Responsibility |
|---|---|
| `payments` | `NUMERIC(18,2)` amount, currency, JSONB metadata, idempotency fingerprint, business/webhook state, and UTC timestamps |
| `outbox` | immutable `payment.created.v1` envelope, stable event ID, trace headers, publication/retry state, and reserved bytes |
| `outbox_capacity` | singleton pending-row and pending-byte counters for atomic bounded admission |

API creation reserves capacity and inserts `payments` plus `outbox` in one transaction. Exhausted
capacity returns controlled `503 + Retry-After` instead of allowing unbounded table growth.
Cleanup removes only sufficiently old published rows whose payment and webhook are both terminal;
unfinished delivery provenance is retained regardless of age.

### Why these choices were made

- **`202 Accepted` and `Location`.** Processing continues after the HTTP response, so the client
  gets a resource to poll rather than a false synchronous success. This follows
  [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html#name-202-accepted).
- **Transactional Outbox instead of a dual write.** Payment and event commit together. A crash
  between a database commit and broker publication cannot silently lose an accepted event.
- **Publisher confirmations.** The relay sets `published_at` only after RabbitMQ confirms the
  message. A crash between confirm and the database update creates a safe duplicate with the
  same event ID, not a loss. See [RabbitMQ confirms](https://www.rabbitmq.com/docs/confirms).
- **At least once instead of a false exactly-once claim.** PostgreSQL, RabbitMQ, and an HTTP
  receiver share no global transaction. Idempotency keys, stable IDs, durable lineage, and
  terminal checkpoints make expected duplicates safe.
- **Deterministic fake gateway.** A SHA-256 profile of `payment_id` selects the required 2–5 second
  delay and 90/10 outcome. One ID always gives the same result, keeping tests and redelivery
  reproducible.
- **One handler plus a colocated relay.** This preserves the brief's one-consumer rule and four
  long-running services. The relay can be separated later without changing the API or event
  envelope.
- **One-shot migration owner and least privilege.** Schema operations are isolated from API and
  consumer identities. Runtime roles receive only required tables and columns, following
  [PostgreSQL privileges](https://www.postgresql.org/docs/current/ddl-priv.html).
- **Quorum queues, manual ACK, TTL retry, and DLQ.** Failures remain durable, bounded, observable,
  and reproducible instead of becoming a hot loop or a silent loss.
- **HMAC plus SSRF controls.** A signed callback authenticates exact bytes; URL validation, DNS
  pinning, and disabled redirects prevent a merchant-controlled URL from becoming a network
  pivot.

## RabbitMQ topology and retry semantics

RabbitMQ 4.3.2 is used. The application idempotently declares immutable topology at startup.
All four durable queues use the `quorum` type. Mutable TTL, DLX, delivery limit, overflow, and
byte-limit settings are applied as policies before the broker health check succeeds.

| Object | Purpose |
|---|---|
| `payments.events` → `payments.new` | new `payment.created.v1` events |
| `payments.retry` → `payments.retry.1` | `base` delay before processing 2 |
| `payments.retry` → `payments.retry.2` | `base × 2` delay before processing 3 |
| `payments.dlx` → `payments.dlq` | final technical failure |

Three attempts mean **three processings in total**: the initial handling plus two delayed retries.
The message retains `message_id/event_id`, `payment_id`, and the durable attempt generation.
A retry publication is confirmed before the original delivery is ACKed. After the third retryable
failure, the message is rejected without requeue and reaches the DLQ.

Timeouts, transport failures, HTTP 408, 429, and 5xx are retryable. Any 2xx is success. Redirects
are not followed; 3xx and other 4xx responses are permanent and go to the DLQ after the first
processing. A deterministic 10% business decline is a normal terminal `failed` result and never
enters retry or DLQ.

Broker `delivery-limit=20` is an independent poison-redelivery fuse; it is not the three-attempt
business policy. Main and retry queues use at-least-once dead lettering and `reject-publish`
overflow, creating visible backpressure instead of hidden loss. Before external effects, the
consumer verifies `message_id`, `correlation_id`, original event ID, attempt generation, and the
entire payload against the persisted outbox record.

A single-node local quorum queue validates queue semantics but provides no node-level high
availability. Production requires at least three clustered RabbitMQ nodes across independent
failure domains. An existing queue type cannot be changed through policy or redeclaration; use a
new queue/vhost and a controlled drain or blue-green migration.

## Guarantees and explicit limits

| Boundary | Guarantee | Acceptable failure consequence |
|---|---|---|
| API → PostgreSQL | atomic payment + outbox + capacity reservation | all records commit or none do |
| Outbox → RabbitMQ | at least once + publisher confirm | a duplicate after confirm but before `published_at` |
| RabbitMQ → worker | at least once + manual ACK | redelivery after a channel/process failure |
| Worker → PostgreSQL | terminal checkpoint and durable lineage | gateway business processing is not repeated after terminal state |
| Worker → webhook | at least once | callback may repeat after the receiver returned 2xx |

End-to-end exactly once is not promised. A webhook receiver must deduplicate by `X-Webhook-Id`.

## Webhook contract: HMAC and SSRF

The logical body is serialized once as canonical JSON. Retry keeps the event ID and body stable,
while each HTTP attempt receives a fresh signed timestamp.

Headers:

- `X-Webhook-Id`: stable event UUID;
- `X-Webhook-Timestamp`: Unix timestamp;
- `X-Webhook-Signature`: `v1=<hex HMAC-SHA256>`;
- `X-Payment-Id`: correlation ID.

Readable payload example (actual bytes are compact canonical JSON):

```json
{
  "api_version": "v1",
  "created_at": "2026-07-14T09:00:04Z",
  "data": {
    "payment": {
      "amount": "1250.50",
      "currency": "RUB",
      "id": "3f81aef4-2234-4f74-91da-169f924b07ef",
      "processed_at": "2026-07-14T09:00:04Z",
      "status": "succeeded"
    }
  },
  "id": "94bb98ab-ec8a-4b86-9227-0bb06ac696f1",
  "type": "payment.succeeded"
}
```

The signature covers the exact bytes:

```text
timestamp + "." + event_id + "." + raw_body
```

Verify the raw body before JSON reserialization, timestamp freshness, event-ID uniqueness, and
the signature through constant-time comparison. The CLI rejects both stale and excessively future
timestamps; its default clock-skew window is 300 seconds:

```powershell
$env:WEBHOOK_SIGNING_SECRET = '<receiver-secret>'
python scripts/verify_webhook.py `
  --timestamp '<X-Webhook-Timestamp>' `
  --event-id '<X-Webhook-Id>' `
  --signature '<X-Webhook-Signature>' `
  --body-file webhook-body.json
```

A correct receiver performs these steps in order: validate timestamp freshness, compute HMAC over
the exact raw bytes with constant-time comparison, atomically claim the unique `X-Webhook-Id`,
apply the business effect once, and return any 2xx. Keep the ID at least as long as the larger of
the replay window and the agreed retry/redrive reconciliation window. See
[Python HMAC](https://docs.python.org/3/library/hmac.html).

With `ALLOW_INSECURE_WEBHOOKS=false`, only HTTPS/443 and public DNS/IP targets are allowed.
Userinfo, fragments, redirect following, and private, loopback, link-local, or reserved addresses
are rejected. DNS is resolved with a strict timeout before each delivery, every A/AAAA result is
validated, and the connection is pinned to a validated IP while preserving the original Host/SNI.
This prevents a second lookup and DNS rebinding. The design follows
[OWASP SSRF Prevention](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html).

`ALLOW_INSECURE_WEBHOOKS=true` exists only for the local demo receiver.

## Observability

OpenTelemetry runs inside `api` and `consumer`, so it adds no long-running service to the required
four; the one-shot migration job remains separate. FastAPI and SQLAlchemy create server/internal
spans. W3C `traceparent` and `tracestate` are stored atomically in the outbox, restored by the
relay, and propagated through RabbitMQ, retries/DLQ, and the outgoing webhook. Logs include
`trace_id`, `span_id`, event/payment IDs, and checkpoint outcome.

With no endpoint, the SDK only creates and propagates context; it makes no export network calls.
For an external collector, configure an exact OTLP/HTTP `/v1/traces` endpoint. Telemetry does not
record payment bodies, secrets, the complete webhook URL, or its query string.

## Development and verification

Dependencies are fully pinned in `uv.lock`. Local development requires
[uv](https://docs.astral.sh/uv/):

```powershell
uv sync --frozen --all-groups --python 3.12
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -m "not integration"
```

Integration tests use the real Compose stack; SQLite is deliberately not used because it cannot
validate JSONB, PostgreSQL row locks, or `SKIP LOCKED`:

```powershell
.\scripts\start.ps1
uv run pytest -m integration -v
```

Tests read demo credentials from `.env`. `INTEGRATION_API_KEY` and
`INTEGRATION_WEBHOOK_SECRET` may be set explicitly for an external test environment.

The integration/chaos suite covers concurrent idempotency replay, signed webhooks,
`500 → 500 → 204`, DLQ, broker outage and outbox recovery, controlled PostgreSQL `503` and
recovery, terminal-aware retention, outbox capacity isolation, and default ACLs for runtime roles.
The current reproducible results are recorded in the
[acceptance report](docs/acceptance_report.en.md).

## Configuration

| Variable | Bundled demo/default | Purpose |
|---|---:|---|
| `API_KEY` | public demo value | local/test API authentication; known, weak, and Unicode keys are rejected in staging/production |
| `SERVICE_ROLE` | `all` outside Compose | process boundary: API accepts `api/all`, worker `consumer/all`, migration cannot serve traffic |
| `API_PORT` | `8000` | localhost API port |
| `DEMO_WEBHOOK_PORT` | `9000` | localhost port for the optional demo profile |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | `payments` / public demo value | owner identity used only for PostgreSQL bootstrap and the one-shot migration job |
| `POSTGRES_API_USER` / `POSTGRES_API_PASSWORD` | `payments_api` / public demo value | non-owner API login with exact table/column grants |
| `POSTGRES_CONSUMER_USER` / `POSTGRES_CONSUMER_PASSWORD` | `payments_consumer` / public demo value | non-owner worker login with exact payment/outbox checkpoint grants |
| `RABBITMQ_PASSWORD` | public demo value | file-backed RabbitMQ secret and application DSN input |
| `DATABASE_URL` | not passed by Compose | complete async SQLAlchemy DSN override for an external orchestrator |
| `RABBITMQ_URL` | not passed by Compose | complete AMQP/AMQPS DSN override for an external orchestrator |
| `WEBHOOK_SIGNING_SECRET` | public demo value | file-backed HMAC secret; use at least 32 random bytes outside demo |
| `MAX_ATTEMPTS` | exactly `3` | total processings including the initial one; any other value is rejected |
| `RETRY_BASE_SECONDS` | `2` | TTL for the first delay queue |
| `OUTBOX_POLL_SECONDS` | `1` | relay sleep when a batch is empty |
| `OUTBOX_BATCH_SIZE` | `50` | maximum outbox rows selected per relay batch |
| `OUTBOX_RETENTION_HOURS` | `168` | minimum age for terminal published-row cleanup |
| `OUTBOX_CLEANUP_INTERVAL_SECONDS` | `3600` | retention backlog check cadence |
| `OUTBOX_CLEANUP_BATCH_SIZE` | `1000` | maximum rows in one cleanup transaction |
| `OUTBOX_MAX_PENDING_ROWS` | `100000` | atomic pending-row admission limit |
| `OUTBOX_MAX_PENDING_BYTES` | `268435456` | atomic pending-byte admission budget |
| `OUTBOX_CAPACITY_RETRY_AFTER_SECONDS` | `5` | `Retry-After` for a controlled capacity `503` |
| `MAX_REQUEST_BODY_BYTES` | `65536` | hard request-body limit before JSON parsing |
| `REQUEST_BODY_READ_TIMEOUT_SECONDS` | `10` | total body-read deadline; HTTP 408 on expiry |
| `MAX_INCOMPLETE_BODY_REQUESTS` | `100` | per-process incomplete-body cap; HTTP 503 above it |
| `RABBITMQ_DELIVERY_LIMIT` | `20` | broker redelivery fuse, not the business attempt count |
| `RABBITMQ_QUEUE_MAX_LENGTH_BYTES` | `134217728` | main/retry queue byte limit |
| `RABBITMQ_DLQ_MAX_LENGTH_BYTES` | `536870912` | independent DLQ byte limit |
| `WEBHOOK_*_TIMEOUT_SECONDS` | `2/5/10` | connect/read/total timeouts |
| `ALLOW_INSECURE_WEBHOOKS` | `true` locally | local HTTP/private target only; production rejects `true` |
| `OTEL_TRACING_ENABLED` | `true` | W3C trace creation and propagation |
| `OTEL_TRACE_SAMPLE_RATIO` | `1.0` | parent-based sampling ratio from zero to one |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | empty | optional external OTLP/HTTP `/v1/traces` endpoint |
| `OTEL_EXPORT_TIMEOUT_SECONDS` | `3` | trace export timeout; business flow remains non-blocking |
| `LOG_LEVEL` | `INFO` | structured application log level |

### Public demo credentials and Git/Docker boundaries

Tracked `.env` and `.secrets/*` contain the same intentionally public demo values. Startup
materializes all six files before each run. Compose mounts only the files required by each process
as read-only `/run/secrets` entries.

- Git contains source, migrations, tests, public documentation, `.env`, and six explicitly marked
  local-demo secret files.
- `.env.*`, virtual environments, caches, coverage, build output, and `tmp/` are excluded through
  `.gitignore`.
- Internal source material and research stay local and are not required by a public clone.
- `.dockerignore` excludes `.env`, `.secrets`, documentation, tests, and local artifacts from the
  build context. Credentials enter containers only as runtime
  [Compose secret mounts](https://docs.docker.com/compose/how-tos/use-secrets/), never image layers.
- Never replace the public demo files in Git with real credentials. Use a secret manager and
  private deployment configuration.

The PostgreSQL wrapper uses the official image entrypoint to initialize the owner through
`POSTGRES_PASSWORD_FILE`, then restarts the long-running server without password values in the
environment. The migration job prepares API/consumer roles, runs Alembic as owner, and applies
exact grants. Long-running containers neither mount the owner secret nor run migrations.

The RabbitMQ wrapper performs loopback-only bootstrap, creates the application user from a secret
file, deletes `guest`, applies policies, and only then allows its health check to pass. API and
consumer build percent-encoded DSNs from their own secret files.

### Rotate local demo values

Changing a file-backed secret does not restart a running container. After editing `.env`,
materialize all six files and explicitly recreate consumers of the changed secret.

For `API_KEY` or `WEBHOOK_SIGNING_SECRET`:

```powershell
.\scripts\start.ps1 -SyncOnly
docker compose up --detach --no-build --force-recreate --wait api consumer
docker compose --profile demo up --detach --no-build --force-recreate --wait demo-webhook
```

For `POSTGRES_API_PASSWORD` or `POSTGRES_CONSUMER_PASSWORD`:

```powershell
.\scripts\start.ps1 -SyncOnly
docker compose stop api consumer
docker compose run --rm migration
docker compose up --detach --no-build --force-recreate --wait api consumer
```

For `RABBITMQ_PASSWORD`:

```powershell
.\scripts\start.ps1 -SyncOnly
docker compose up --detach --no-build --force-recreate --wait rabbitmq
docker compose up --detach --no-build --force-recreate --wait consumer
```

The official PostgreSQL image applies the owner password only when it initializes a volume. After
changing `POSTGRES_PASSWORD` for a disposable local demo, remove the local data volume and start
again; this deletes local data:

```powershell
.\scripts\start.ps1 -SyncOnly
docker compose down --volumes
.\scripts\start.ps1 -Demo
```

In production, rotate the database role through a controlled database procedure, update the
secret, and perform a rolling restart. Never delete a production volume to rotate a password.

## Operations and troubleshooting

```powershell
docker compose ps
docker compose logs -f api consumer
docker compose logs --since 10m rabbitmq postgres
docker compose down                 # preserve local data
docker compose down --volumes       # WARNING: delete local test data and queues
```

Common issues:

- Missing `.env`: restore the tracked demo file from Git. Missing or mismatched `.secrets/*`:
  rerun `start.ps1` or `sh scripts/materialize-secrets.sh`; both recreate all six files from
  `.env`.
- API remains unhealthy: inspect `docker compose logs api postgres migration`; the migration job
  may have failed or PostgreSQL may not be ready.
- Consumer does not start: it intentionally waits for healthy API, PostgreSQL, and RabbitMQ.
- API cannot reconnect after changing `POSTGRES_PASSWORD` on an existing local database: restore
  the previous owner password or reset the disposable demo volume as shown above.
- Webhook enters retry: check DNS, public IP classification, TLS, and receiver HTTP status.
- RabbitMQ policy is not ready: inspect wrapper logs and `rabbitmqctl list_policies`. The consumer
  waits for the policy-ready health check.
- Port 8000 is occupied: set `API_PORT` in `.env`. The container still listens on internal port
  8000.

A production deployment additionally requires TLS termination, a secret manager, per-client
credentials, an egress allowlist, HA PostgreSQL, at least three RabbitMQ nodes, centralized
metrics/traces, and managed DLQ redrive. This service stores no card data and makes no PCI DSS
compliance claim.

## Official design references

- API and validation: [FastAPI security](https://fastapi.tiangolo.com/reference/security/),
  [Pydantic models](https://docs.pydantic.dev/latest/concepts/models/),
  [SQLAlchemy asyncio](https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html).
- Persistence and privilege boundary:
  [Alembic](https://alembic.sqlalchemy.org/en/latest/tutorial.html),
  [PostgreSQL privileges](https://www.postgresql.org/docs/current/ddl-priv.html),
  [ALTER DEFAULT PRIVILEGES](https://www.postgresql.org/docs/current/sql-alterdefaultprivileges.html).
- Messaging: [RabbitMQ confirms/ACK](https://www.rabbitmq.com/docs/confirms),
  [dead-letter exchanges](https://www.rabbitmq.com/docs/dlx),
  [FastStream RabbitMQ](https://faststream.ag2.ai/latest/rabbit/).
- Runtime: [Compose startup order](https://docs.docker.com/compose/how-tos/startup-order/),
  [Compose secrets](https://docs.docker.com/compose/how-tos/use-secrets/).
- Webhook boundary: [Python HMAC](https://docs.python.org/3/library/hmac.html),
  [OWASP SSRF Prevention](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html).

## License

[MIT](LICENSE). The license does not make bundled public demo credentials safe for production.
Replace them before every non-local deployment and keep real values in an external secret manager.
