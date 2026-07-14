# Luna Payments — асинхронный сервис процессинга платежей

[English](README.md) | **Русский**

Production-minded MVP: FastAPI принимает платёж, PostgreSQL хранит источник истины и
Transactional Outbox, worker публикует событие в RabbitMQ, эмулирует эквайринг и доставляет
подписанный webhook. Доставка честно реализована как **at-least-once**; повторные операции
защищены стабильными идентификаторами и идемпотентными checkpoint.

Репозиторий предназначен для локального запуска, демонстрации архитектуры и дальнейшего
развития MVP. Публичные технические материалы:
[гарантии доставки](docs/adr/0001-delivery-semantics.md),
[эволюция outbox](docs/adr/0002-outbox-evolution.md),
[матрица требований](docs/requirements_traceability.md) и
[отчёт о проверке](docs/acceptance_report.md). Внутренние исследования и исходное ТЗ остаются
локальными и не требуются для сборки, запуска или проверки опубликованного проекта.

## Соответствие исходному ТЗ

| Требование MVP | Реализация |
|---|---|
| `payments` и `outbox`, миграции | PostgreSQL-модели, ограничения и Alembic; `payment + outbox` фиксируются одной транзакцией |
| `POST /api/v1/payments` | обязательные `X-API-Key` и `Idempotency-Key`, ответ `202 Accepted`, `Location` и стабильный replay |
| `GET /api/v1/payments/{payment_id}` | детальный платёж, terminal outcome и состояние webhook |
| Один consumer, 2–5 секунд, 90/10 | один FastStream handler; профиль gateway детерминирован по `payment_id`, поэтому тест воспроизводим |
| Transactional Outbox | relay публикует persistent message и ждёт publisher confirm до `published_at` |
| 3 попытки с exponential delay | первоначальная обработка + `retry.1` + `retry.2` (`base`, `base × 2`) |
| DLQ | окончательные технические ошибки попадают в `payments.dlq`; business decline не считается технической ошибкой |
| Compose | четыре долгоживущих сервиса `postgres`, `rabbitmq`, `api`, `consumer` плюс одноразовый `migration` job |
| README с запуском и примерами | эта инструкция и [английская версия](README.md), Swagger, PowerShell/curl, retry/DLQ и диагностика |

## Технологический стек

| Компонент | Зачем выбран |
|---|---|
| [FastAPI](https://fastapi.tiangolo.com/) + [Pydantic v2](https://docs.pydantic.dev/latest/concepts/models/) | typed async API, OpenAPI/Swagger и строгая boundary-валидация |
| [SQLAlchemy 2 asyncio](https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html) + asyncpg | транзакции и PostgreSQL row-locking без блокировки event loop |
| PostgreSQL 17 + [Alembic](https://alembic.sqlalchemy.org/en/latest/tutorial.html) | источник истины, `NUMERIC`, JSONB, constraints, migrations и transactional outbox |
| RabbitMQ 4 + [FastStream](https://faststream.ag2.ai/latest/rabbit/) | durable AMQP transport, publisher confirms, manual ACK, retry/DLX и typed handler |
| [Docker Compose](https://docs.docker.com/reference/cli/docker/compose/up/) | воспроизводимый запуск полного контура одной командой без локальной установки БД/broker |
| OpenTelemetry | перенос W3C trace context через HTTP → outbox → AMQP → webhook без обязательного collector-а |

## Быстрый запуск

Нужен Docker Desktop с Compose v2.20+; локальные Python, PostgreSQL и RabbitMQ не требуются.
После `git clone` либо распаковки ZIP откройте PowerShell в корне проекта и выполните одну
команду:

```powershell
.\scripts\start.ps1 -Demo
```

Если Windows блокирует локальный скрипт политикой выполнения, используйте однократный обход
только для этого процесса:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Demo
```

Репозиторий содержит `.env` и шесть `.secrets/*` с намеренно публичными test-only значениями.
Поэтому скрипт не задаёт вопросов: заново синхронизирует demo-значения, собирает один application
image и ждёт healthcheck. Четыре долгоживущих сервиса MVP — `postgres`, `rabbitmq`, `api`,
`consumer`; перед API одноразовый `migration` job создаёт/ужесточает runtime-роли, применяет
Alembic и выдаёт точные grants. Профиль `demo` добавляет локальный webhook-приёмник, чтобы сразу
пройти полный сценарий. Настоящих секретов в репозитории нет.

> **Важно:** встроенные credentials предназначены только для изолированной локальной
> демонстрации. Перед общим, staging, Internet-facing или production-развёртыванием замените
> `API_KEY`, все три PostgreSQL password, `RABBITMQ_PASSWORD` и `WEBHOOK_SIGNING_SECRET`.

- API: <http://localhost:8000>
- Swagger UI: <http://localhost:8000/docs>
- demo webhook health: <http://localhost:9000/health>
- liveness: <http://localhost:8000/health/live>
- readiness (включая БД): <http://localhost:8000/health/ready>

API, demo receiver и optional RabbitMQ UI по умолчанию опубликованы только на `127.0.0.1`,
поэтому намеренно публичные demo credentials не открывают сервис в локальную сеть.

`/health/*` намеренно не требуют API-ключ: это технические probes для Docker/orchestrator,
они не читают и не изменяют бизнес-данные. Все бизнес-эндпоинты
`/api/v1/payments*` защищены обязательным `X-API-Key`.

Запуск только обязательного четырёхсервисного контура:

```powershell
.\scripts\start.ps1
```

Чтобы также открыть RabbitMQ Management UI только на localhost:

```powershell
.\scripts\start.ps1 -Tools -Demo
```

UI будет на <http://localhost:15672>; логин и пароль находятся в локальном `.env`. Профиль
`tools` запускает отдельный TCP-forwarder, поэтому management port не опубликован в обычном
режиме.

На Linux/macOS сначала синхронизируйте demo secrets, затем отдельно соберите image и запустите
полный демонстрационный контур:

```bash
sh scripts/materialize-secrets.sh
docker build --pull --tag payment-service:local .
docker compose --profile demo up --detach --no-build --wait
```

При необходимости синхронизировать изменённые значения `.env` с file-backed secrets вручную:

```bash
sh scripts/materialize-secrets.sh
```

Сборка намеренно отделена от Compose на обеих платформах. В частности, Docker Desktop Compose
5.1.4 на Windows может завершать `compose up --build` ошибкой gRPC
`x-docker-expose-session-sharedkey` в пути с кириллицей. Обычный `docker build`, а затем
`compose --no-build` обходят дефект без переноса проекта.

Значения в отслеживаемом `.env` специально начинаются с `local-`: API в `staging` и
`production` отвергает их при старте. Общий API-ключ в этих режимах должен содержать минимум
32 случайных байта в печатном ASCII без пробелов и Unicode-символов. Для реального окружения
передавайте его через secret manager либо собственный непубличный secret-файл.

## Контракт API

| Метод | Заголовки | Результат |
|---|---|---|
| `POST /api/v1/payments` | `X-API-Key`, `Idempotency-Key` (1–255 символов) | `202 Accepted`, `Location`, `payment_id`, `status`, `created_at`; replay дополнительно получает `Idempotency-Replayed: true` |
| `GET /api/v1/payments/{payment_id}` | `X-API-Key` | полный ресурс: сумма, валюта, metadata, business outcome, timestamps и webhook state |

Тело POST строгое: неизвестные поля запрещены.

| Поле | Правило |
|---|---|
| `amount` | decimal > 0, максимум 18 цифр и 2 знака после точки; в JSON можно передавать строкой |
| `currency` | только `RUB`, `USD` или `EUR` |
| `description` | необязательная строка до 500 символов |
| `metadata` | JSON object, по умолчанию `{}`, canonical JSON не более 16 KiB |
| `webhook_url` | HTTP(S) URL до 2048 символов, без userinfo и fragment; production policy требует публичный HTTPS/443 target |

Исходное ТЗ требует `X-API-Key` для endpoint-ов. В этой реализации все **business endpoints**
`/api/v1/payments*` защищены через FastAPI `APIKeyHeader` и constant-time comparison.
`/health/live`, `/health/ready`, `/docs` и `/openapi.json` — осознанное operational исключение:
Docker/probes и reviewer должны видеть готовность и API-схему без business credential; эти пути
не читают и не изменяют платежи. В production Swagger/OpenAPI при необходимости закрываются на
уровне gateway, не меняя business API.

## Что делать после запуска

Откройте <http://localhost:8000/docs>, нажмите **Authorize** и вставьте значение `API_KEY` из
`.env`. В Swagger можно выполнить оба бизнес-запроса вручную. Полный сценарий ниже делает то же
самое одной вставкой: создаёт платёж, ждёт асинхронную обработку и показывает итоговый ресурс.

Если сервис запущен с `-Demo`, контейнерный worker видит приёмник по адресу
`http://demo-webhook:9000/webhooks/payments`. Этот HTTP/private адрес разрешён только потому,
что локальный `.env` содержит `ALLOW_INSECURE_WEBHOOKS=true`; в production такой режим должен
быть отключён.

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

Ожидаемый результат: POST вернёт `202 Accepted`; через 2–5 секунд статус станет `succeeded`
примерно в 90% случаев либо `failed` примерно в 10%. Оба результата терминальные и корректные.
В логах `demo-webhook` появятся JSON callback, `X-Webhook-Id`, timestamp и HMAC-подпись.
Приёмник проверяет подпись по точным raw bytes и freshness timestamp и нумерует повторные
доставки одного event ID. Он не выполняет бизнес-эффект и предназначен только для demo;
реальный получатель обязан делать atomic claim event ID в durable storage.
Если запущен только основной контур без `-Demo`, замените URL на собственный доступный из
Docker HTTPS endpoint.

Тот же `Idempotency-Key` с тем же нормализованным телом возвращает исходный платёж. Тот же
ключ с другим телом возвращает `409 idempotency_conflict`. Безопасный replay помечается
`Idempotency-Replayed: true`, сохраняет identity/`Location`, а поле `status` отражает текущее
состояние ресурса. POST отвечает `202` только после commit пары `payment + outbox`;
доступность RabbitMQ не входит в синхронный путь.

Сокращённый ответ POST:

```http
HTTP/1.1 202 Accepted
Location: /api/v1/payments/3f81aef4-2234-4f74-91da-169f924b07ef

{
  "payment_id": "3f81aef4-2234-4f74-91da-169f924b07ef",
  "status": "pending",
  "created_at": "2026-07-14T09:00:00Z"
}
```

GET возвращает сумму как decimal-строку, `failure_code`, timestamps и вложенное состояние
webhook (`pending`, `delivered` или `exhausted`). Ошибки всегда имеют единый envelope
`error.code`, `error.message`, `error.request_id` и необязательные `error.details`.

| HTTP | Когда ожидать |
|---:|---|
| `202` | новый платёж либо безопасный replay того же логического запроса |
| `401` | нет или неверен `X-API-Key` |
| `404` | корректный UUID платежа не найден |
| `408` | тело запроса не прочитано за общий deadline |
| `409` | `Idempotency-Key` уже связан с другим логическим телом |
| `413` | тело превышает `MAX_REQUEST_BODY_BYTES` |
| `422` | заголовок, JSON, поля или webhook target не прошли валидацию |
| `503` | PostgreSQL временно недоступна либо исчерпан bounded outbox budget; capacity-ответ содержит `Retry-After` |

Минимальные `curl`-запросы без автоматического polling:

```bash
API_KEY="$(sed -n 's/^API_KEY=//p' .env | tail -n 1)"

curl -i http://localhost:8000/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H "X-API-Key: $API_KEY" \
  -H 'Idempotency-Key: order-418-attempt-1' \
  --data '{"amount":"1250.50","currency":"RUB","description":"Order 418","metadata":{"order_id":"418"},"webhook_url":"http://demo-webhook:9000/webhooks/payments"}'

PAYMENT_ID='вставьте-uuid-из-ответа'
curl -i "http://localhost:8000/api/v1/payments/$PAYMENT_ID" \
  -H "X-API-Key: $API_KEY"
```

### Проверка retry, DLQ и восстановления Outbox

Demo receiver читает необязательный query-параметр `statuses` и возвращает коды по порядку для
одного стабильного `X-Webhook-Id`; после конца списка повторяет последний код. Поэтому в Swagger
или в `$body.webhook_url` выше можно использовать:

| Webhook URL | Ожидаемый результат |
|---|---|
| `http://demo-webhook:9000/webhooks/payments?statuses=500,500,204` | две delay queues, успех на третьей обработке, `webhook.status=delivered` |
| `http://demo-webhook:9000/webhooks/payments?statuses=500` | три retryable обработки, затем `webhook.status=exhausted` и сообщение в DLQ |
| `http://demo-webhook:9000/webhooks/payments?statuses=400` | permanent failure без бессмысленных retry, сразу `exhausted` и DLQ |

Счётчики delivery хранятся только в памяти demo receiver-а, ограничены 10 000 event ID и
сбрасываются при его перезапуске. Не перезапускайте `demo-webhook` посередине одного сценария;
это диагностический инструмент, а не реализация production deduplication.

Счётчики очередей видны командой:

```powershell
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged
```

Для проверки независимости API от broker-а остановите RabbitMQ, создайте платёж тем же POST и
затем верните broker. POST должен ответить `202`, а pending outbox будет опубликован после
восстановления:

```powershell
docker compose stop rabbitmq
# Выполните POST из примера выше: API продолжает принимать платёж.
docker compose start rabbitmq
docker compose logs -f consumer
```

## Архитектура и поток

Один неизменяемый Docker image запускается в application-ролях `migration`, `api` и `consumer`.
Одноразовый `migration` job сначала проверяет и создаёт least-privilege runtime-роли, выполняет
`alembic upgrade head` как owner, затем выдаёт точные grants и завершается. API ждёт успешного
завершения job и только потом запускает Uvicorn; consumer ждёт healthy API, PostgreSQL и
RabbitMQ. Поэтому долгоживущий API и broker-facing worker никогда не получают owner credential
и не могут выполнять миграции. Необязательный профиль `demo` использует тот же image только как
локальный webhook receiver.

```mermaid
flowchart LR
    C["API client"] -->|"POST /payments"| A["FastAPI"]
    A -->|"one DB transaction"| P[("PostgreSQL: payments + outbox")]
    P --> R["Outbox Relay"]
    R -->|"persistent publish + confirm"| Q["RabbitMQ payments.new"]
    Q --> W["Payment consumer"]
    W -->|"terminal checkpoint"| P
    W -->|"HMAC webhook"| H["Client HTTPS endpoint"]
    W -->|"technical failure"| T["TTL retry.1 / retry.2"]
    T --> Q
    W -->|"third retryable or first permanent failure"| D["payments.dlq"]
```

Worker-контейнер содержит две независимые async-задачи: Outbox Relay и **ровно один broker
consumer handler** на `payments.new`. Relay — это DB→RabbitMQ publisher, а не второй consumer.
Retry- и DLQ-очереди регистрируются для topology, но к ним не подключены дополнительные handlers.
Единственный handler последовательно проверяет происхождение сообщения, эмулирует gateway,
фиксирует terminal DB checkpoint, отправляет webhook и выбирает ACK/retry/DLQ. Так требование ТЗ
«один consumer, делающий всё» выполнено без смешивания durable relay с обработкой сообщения.
PostgreSQL остаётся источником истины; RabbitMQ является durable transport, но не хранит
канонический статус платежа.

### Модель данных

| Таблица | Роль |
|---|---|
| `payments` | денежная сумма `NUMERIC(18,2)`, валюта, JSONB metadata, idempotency fingerprint, business/webhook status и UTC timestamps |
| `outbox` | immutable `payment.created.v1` envelope, stable event ID, trace headers, publish/retry state и зарезервированный объём |
| `outbox_capacity` | singleton-счётчик pending rows/bytes для атомарного bounded-admission control |

API создаёт `payments` и `outbox` в одной транзакции. Capacity reservation изменяется в той же
транзакции, поэтому переполнение даёт контролируемый `503 + Retry-After`, а не неограниченный рост
таблицы. Cleanup удаляет только достаточно старые опубликованные строки, когда и payment, и
webhook уже terminal; provenance незавершённой обработки сохраняется независимо от возраста.

### Почему архитектура устроена так

- **`202 Accepted` + `Location`.** Обработка заведомо продолжается после HTTP-ответа, поэтому API
  возвращает ссылку на ресурс для polling, а не притворяется, что платёж завершён синхронно. Это
  соответствует семантике [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html#name-202-accepted).
- **Transactional Outbox вместо dual write.** `payment` и event фиксируются одной DB-транзакцией:
  сбой между SQL commit и RabbitMQ publish не может незаметно потерять принятое событие.
- **Publisher confirms.** Relay ставит `published_at` только после подтверждения broker-а. Crash
  между confirm и DB update создаёт безопасный дубль с тем же event ID, а не потерю; это та же
  граница, которую описывает [RabbitMQ](https://www.rabbitmq.com/docs/confirms).
- **At-least-once вместо ложного exactly-once.** PostgreSQL, RabbitMQ и HTTP receiver не имеют
  общей транзакции. `Idempotency-Key`, stable IDs, durable lineage и terminal checkpoint делают
  допустимые дубли безопасными и наблюдаемыми.
- **Детерминированный fake gateway.** SHA-256 от `payment_id` выбирает задержку 2–5 секунд и
  результат 90/10. Поведение соответствует ТЗ, но один и тот же ID всегда даёт тот же исход —
  тесты и redelivery не превращаются в лотерею.
- **Один handler и соседний relay.** Это сохраняет четыре долгоживущих сервиса и требование
  «один consumer». При росте нагрузки relay можно вынести без изменения API/event envelope.
- **Least privilege.** One-shot owner job отделяет schema operations от API/consumer; runtime-роли
  получают только необходимые таблицы/столбцы согласно модели
  [PostgreSQL privileges](https://www.postgresql.org/docs/current/ddl-priv.html).
- **Quorum queues, manual ACK, TTL retry и DLQ.** Failure path сохраняется, ограничивается и
  воспроизводится, а не превращается в бесконечный hot-loop или скрытую потерю.

## RabbitMQ topology и retry

RabbitMQ 4.3.2 используется как поддерживаемая ветка. Topology идемпотентно объявляется
приложением при старте, а не дублируется в `definitions.json`. Все четыре durable-очереди
имеют неизменяемый тип `quorum`; изменяемые TTL, DLX, delivery limit и ограничения размера
задаются четырьмя точечными policies до прохождения healthcheck.

| Объект | Назначение |
|---|---|
| `payments.events` → `payments.new` | новое `payment.created.v1` |
| `payments.retry` → `payments.retry.1` | задержка `base` перед попыткой 2 |
| `payments.retry` → `payments.retry.2` | задержка `base × 2` перед попыткой 3 |
| `payments.dlx` → `payments.dlq` | окончательная техническая ошибка |

Для retryable сбоя три попытки означают **три обработки всего**: 1 первоначальная + 2 повтора.
В сообщении
сохраняются `message_id/event_id`, `payment_id` и номер попытки. Перепубликация в delay queue
сначала подтверждается broker-ом, затем исходное сообщение ACK-ается. После третьего retryable
сбоя сообщение reject-ится без requeue и попадает в DLQ. Redirect (3xx; following отключён) и
неповторяемый 4xx (кроме 408/429) считаются permanent failure и направляются в DLQ сразу после
первой обработки.

Broker-side `delivery-limit=20` — отдельный предохранитель от poison-redelivery после разрыва
channel/process; он не заменяет три бизнес-попытки, поскольку каждое помещение в delay queue
создаёт новую broker delivery history. Для основной и retry-очередей включены
`dead-letter-strategy=at-least-once` и `overflow=reject-publish`: при недоступной/заполненной
DLQ система создаёт явный backpressure вместо скрытой потери. Дубликаты при этом допустимы и
обрабатываются стабильными ID и checkpoint в БД. Consumer до внешних эффектов сверяет
`message_id`, `correlation_id`, исходный event ID и полный payload с опубликованной outbox row,
а одинаковые event ID сериализует transaction-scoped advisory lock PostgreSQL между всеми
репликами worker-а.

Одноузловой Compose проверяет quorum-семантику, но не является HA: такой broker допускает
ноль отказов узлов. Для production нужны как минимум три заранее объединённых RabbitMQ-узла
в независимых failure domains. Тип существующей очереди нельзя изменить policy или
redeclaration: локальный переход с classic требует пустого Rabbit volume, а production —
drain/blue-green с новыми именами либо vhost.

Повторяются timeout/transport error, HTTP 408, 429 и 5xx webhook. Любой 2xx — успех; 3xx и
остальные 4xx — permanent failure. Redirect following намеренно отключён. Случайный 10%
business decline — нормальный terminal `failed`: он не повторяется и не попадает в DLQ.

## Гарантии и ограничения

| Граница | Гарантия | Допустимое следствие сбоя |
|---|---|---|
| API → PostgreSQL | атомарный payment + outbox | либо обе записи, либо ни одной |
| Outbox → RabbitMQ | at-least-once + confirm | дубль после confirm до `published_at` |
| RabbitMQ → worker | at-least-once + manual ACK | redelivery при обрыве соединения |
| Worker → DB | terminal checkpoint | gateway не запускается повторно |
| Worker → webhook | at-least-once | повтор callback после полученного 2xx |

Exactly-once между независимыми системами не обещается. Получатель webhook должен
дедуплицировать события по `X-Webhook-Id`.

Опубликованные outbox-события хранятся ограниченное время для диагностики, затем удаляются
небольшими батчами через partial index и `FOR UPDATE SKIP LOCKED`. Cleanup никогда не выбирает
pending-строки (`published_at IS NULL`), не участвует в API-транзакции и не меняет гарантию
доставки. Окно, cadence и размер батча конфигурируются отдельно.

## Webhook: HMAC и SSRF

Тело сериализуется один раз в canonical JSON. Заголовки:

- `X-Webhook-Id`: стабильный event UUID;
- `X-Webhook-Timestamp`: Unix timestamp;
- `X-Webhook-Signature`: `v1=<hex HMAC-SHA256>`;
- `X-Payment-Id`: correlation ID.

Логическое тело event остаётся неизменным при retry (пробелы ниже добавлены только для чтения):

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

Подписываются точные байты:

```text
timestamp + "." + event_id + "." + raw_body
```

Проверять нужно сырое HTTP-тело до повторной JSON-сериализации, допустимое окно timestamp,
уникальность event ID и подпись через constant-time comparison. CLI по умолчанию допускает
не более 300 секунд расхождения часов и отклоняет как старые, так и будущие timestamps:

```powershell
$env:WEBHOOK_SIGNING_SECRET = '<receiver-secret>'
python scripts/verify_webhook.py `
  --timestamp '<X-Webhook-Timestamp>' `
  --event-id '<X-Webhook-Id>' `
  --signature '<X-Webhook-Signature>' `
  --body-file webhook-body.json
```

Verifier проверяет подпись и свежесть, но не может заменить состояние получателя. Receiver
должен после успешной проверки **атомарно** зарегистрировать `X-Webhook-Id`, применить бизнес-
эффект только один раз и идемпотентно отвечать на дубли. Запись ID следует хранить не меньше
максимума из replay window и согласованного окна повторной доставки/сверки. Текущий формат
HMAC v1 — собственный стабильный контракт; он намеренно не объявляется совместимым со
Standard Webhooks. Переход на Ed25519 возможен только как версионированный v2 с dual-signing,
`key-id` и документированной ротацией.

Правильный receiver выполняет шаги строго в таком порядке: проверяет freshness timestamp,
вычисляет HMAC по точным raw bytes через constant-time comparison, атомарно claims уникальный
`X-Webhook-Id`, применяет бизнес-эффект один раз и возвращает любой `2xx`. Это сочетает
[Python HMAC](https://docs.python.org/3/library/hmac.html) с stateful deduplication; одна подпись
без durable claim не обеспечивает exactly-once.

При `ALLOW_INSECURE_WEBHOOKS=false` разрешены только HTTPS/443 и публичные DNS/IP;
userinfo, fragments, redirect following и private/loopback/link-local адреса запрещены.
API отклоняет заведомо запрещённый target до записи платежа. Перед каждой доставкой hostname
разрешается с жёстким timeout, проверяются все A/AAAA, а соединение закрепляется за уже
проверенным IP с исходными Host/SNI — повторный DNS lookup и DNS rebinding исключены.
Dev-флаг `true` нужен только для локального тестового receiver-а.
Модель защиты следует рекомендациям
[OWASP SSRF Prevention](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html).

## Наблюдаемость

OpenTelemetry работает внутри существующих `api` и `consumer`, поэтому не добавляет новый
долгоживущий сервис к обязательной четвёрке (one-shot `migration` job остаётся отдельным).
FastAPI и SQLAlchemy создают server/internal spans;
W3C `traceparent`/`tracestate` атомарно сохраняется в outbox, восстанавливается relay-ем и
продолжается через RabbitMQ, retry/DLQ и исходящий webhook. Обычные логи дополнены `trace_id`
и `span_id`, но по-прежнему содержат event/payment IDs и результат checkpoint.

Без endpoint SDK только создаёт и передаёт контекст — сетевых попыток экспорта нет. Для
внешнего collector-а задайте точный OTLP/HTTP `/v1/traces` endpoint; отдельный Jaeger/collector
контейнер в демонстрационный контур не добавляется. В telemetry не записываются тело платежа,
секреты, полный webhook URL или query string.

## Разработка и тесты

Зависимости полностью зафиксированы в `uv.lock`. Для локальной разработки нужен
[uv](https://docs.astral.sh/uv/):

```powershell
uv sync --frozen --all-groups --python 3.12
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -m "not integration"
```

Integration tests используют настоящий Compose stack — SQLite намеренно не применяется,
поскольку не проверяет JSONB, row locks и `SKIP LOCKED`:

```powershell
.\scripts\start.ps1
uv run pytest -m integration -v
```

Тесты читают ключи из локального `.env`; `INTEGRATION_API_KEY` и
`INTEGRATION_WEBHOOK_SECRET` можно задать явно для внешнего стенда.

Integration suite поднимает локальный webhook receiver, проверяет HMAC, 20
конкурентных replay, цепочку `500, 500, 204`, попадание в DLQ и
восстановление outbox после остановки RabbitMQ, стабильный `503`/recovery при
остановке PostgreSQL, terminal-aware retention и default ACL runtime-ролей.

CI повторяет lint, format, mypy, unit tests, Compose validation, owner-role
`alembic check` против PostgreSQL и end-to-end запуск из lock-файла.

## Конфигурация

| Переменная | Bundled demo / fallback без `.env` | Назначение |
|---|---:|---|
| `API_KEY` | публичное demo-значение | локальная/test API-аутентификация; известные, слабые и Unicode-ключи запрещены в staging/production |
| `SERVICE_ROLE` | `all` вне Compose | граница процесса: API допускает только `api/all`, worker — `consumer/all`, migration не может обслуживать трафик |
| `API_PORT` | `8000` | localhost port API |
| `DEMO_WEBHOOK_PORT` | `9000` | localhost port необязательного профиля `demo` |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | `payments` / публичное demo-значение | owner-роль только для PostgreSQL bootstrap и одноразового migration job |
| `POSTGRES_API_USER` / `POSTGRES_API_PASSWORD` | `payments_api` / публичное demo-значение | non-owner API login: `SELECT/INSERT payments`, `INSERT outbox`, `SELECT outbox_capacity` и `UPDATE` только её счётчиков |
| `POSTGRES_CONSUMER_USER` / `POSTGRES_CONSUMER_PASSWORD` | `payments_consumer` / публичное demo-значение | non-owner worker login: чтение рабочих таблиц, `DELETE outbox` и `UPDATE` только status/checkpoint/retry/capacity столбцов |
| `RABBITMQ_PASSWORD` | публичное demo-значение | файловый Compose secret для RabbitMQ и сборки DSN приложением |
| `DATABASE_URL` | не передаётся Compose | полный async SQLAlchemy DSN override для внешнего deploy |
| `RABBITMQ_URL` | не передаётся Compose | полный AMQP/AMQPS DSN override для внешнего deploy |
| `WEBHOOK_SIGNING_SECRET` | публичное demo-значение | файловый HMAC secret; вне demo минимум 32 случайных байта |
| `MAX_ATTEMPTS` | строго `3` | обработок всего, включая первую; иное значение отклоняется |
| `RETRY_BASE_SECONDS` | `2` | TTL первой delay queue |
| `OUTBOX_POLL_SECONDS` | `1` | пауза relay при пустом batch |
| `OUTBOX_BATCH_SIZE` | `50` | максимум outbox rows за выборку |
| `OUTBOX_RETENTION_HOURS` | `168` | минимальный возраст удаления опубликованных outbox rows; незавершённые payment/webhook сохраняются независимо от возраста |
| `OUTBOX_CLEANUP_INTERVAL_SECONDS` | `3600` | период проверки retention backlog |
| `OUTBOX_CLEANUP_BATCH_SIZE` | `1000` | максимум опубликованных rows за cleanup-транзакцию |
| `OUTBOX_MAX_PENDING_ROWS` | `100000` | атомарный лимит количества ещё не опубликованных outbox rows |
| `OUTBOX_MAX_PENDING_BYTES` | `268435456` | атомарный byte budget pending outbox payload/envelope |
| `OUTBOX_CAPACITY_RETRY_AFTER_SECONDS` | `5` | значение `Retry-After` при контролируемом capacity `503` |
| `MAX_REQUEST_BODY_BYTES` | `65536` | жёсткий лимит тела HTTP-запроса до JSON parsing |
| `REQUEST_BODY_READ_TIMEOUT_SECONDS` | `10` | общий deadline чтения тела до dispatch; при превышении HTTP 408 |
| `MAX_INCOMPLETE_BODY_REQUESTS` | `100` | per-process лимит незавершённых тел; сверх лимита HTTP 503 |
| `RABBITMQ_DELIVERY_LIMIT` | `20` | broker fuse для quorum redelivery; не число бизнес-попыток |
| `RABBITMQ_QUEUE_MAX_LENGTH_BYTES` | `134217728` | byte-limit основной и retry-очередей |
| `RABBITMQ_DLQ_MAX_LENGTH_BYTES` | `536870912` | отдельный byte-limit DLQ |
| `WEBHOOK_*_TIMEOUT_SECONDS` | `2/5/10` | connect/read/total timeouts |
| `ALLOW_INSECURE_WEBHOOKS` | `true` / `false` | только локальный HTTP/private target; production запрещает `true` |
| `OTEL_TRACING_ENABLED` | `true` | создание и перенос W3C trace context |
| `OTEL_TRACE_SAMPLE_RATIO` | `1.0` | parent-based sampling ratio от 0 до 1 |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | пусто | необязательный внешний OTLP/HTTP `/v1/traces` endpoint |
| `OTEL_EXPORT_TIMEOUT_SECONDS` | `3` | timeout экспорта traces; бизнес-путь не блокируется |
| `LOG_LEVEL` | `INFO` | уровень структурированных application logs |

Отслеживаемые `.env` и `.secrets/*` содержат одни и те же намеренно публичные demo-значения;
`start.ps1` синхронизирует их перед каждым запуском. Они нужны для запуска клона без ручной
подготовки, но **обязаны быть заменены** в любом общем или реальном окружении. Compose монтирует
каждому процессу только необходимые ему файлы read-only в `/run/secrets`.
PostgreSQL wrapper использует штатный entrypoint для первичной инициализации owner через
`POSTGRES_PASSWORD_FILE`, затем перезапускает долгоживущий server уже без пароля в environment.
Одноразовый `migration` job создаёт или ужесточает API/consumer login, удаляет membership,
останавливается при обнаружении принадлежащих runtime-role объектов, выполняет Alembic как
owner и выдаёт только необходимые table grants. Долгоживущие контейнеры не монтируют owner
secret и не запускают миграции.
RabbitMQ wrapper запускает loopback-only bootstrap, создаёт application user из secret-файла,
удаляет `guest`, применяет policies и только затем разрешает healthcheck. Оба server process
не наследуют значения паролей. API и consumer читают свои secret-файлы напрямую и
percent-encode credentials при сборке DSN. Внешний orchestrator при
необходимости может передать готовые `DATABASE_URL` и `RABBITMQ_URL` напрямую приложению.

### Что попадает в Git и Docker image

- В Git публикуются исходники, миграции, тесты, публичная документация, `.env` и шесть
  `.secrets/*` с одинаковыми явно помеченными local-demo значениями.
- `.env.*`, virtualenv, caches, coverage, build output и `tmp/` исключены через `.gitignore`.
- Локальные исходные материалы/исследования исключены только из этого рабочего дерева и не
  нужны пользователю опубликованного репозитория.
- `.dockerignore` не отправляет `.env`, `.secrets`, документацию, тесты и локальные артефакты в
  build context. Credentials попадают в контейнеры только runtime read-only mounts через
  [Compose secrets](https://docs.docker.com/compose/how-tos/use-secrets/), а не в image layers.
- Никогда не заменяйте public demo-файлы реальными credentials в Git. Для реального deployment
  используйте внешний secret manager и непубличную конфигурацию.

### Ротация локальных demo-значений

Изменение содержимого file-backed secret само по себе не перезапускает уже работающий контейнер.
После правки `.env` синхронизируйте шесть файлов, затем явно пересоздайте нужные процессы.

Для `API_KEY` и/или `WEBHOOK_SIGNING_SECRET`:

```powershell
.\scripts\start.ps1 -SyncOnly
docker compose up --detach --no-build --force-recreate --wait api consumer
docker compose --profile demo up --detach --no-build --force-recreate --wait demo-webhook
```

Для `POSTGRES_API_PASSWORD` и/или `POSTGRES_CONSUMER_PASSWORD` сначала остановите runtime,
запустите одноразовое provisioning с новыми значениями и только затем пересоздайте clients:

```powershell
.\scripts\start.ps1 -SyncOnly
docker compose stop api consumer
docker compose run --rm migration
docker compose up --detach --no-build --force-recreate --wait api consumer
```

Для `RABBITMQ_PASSWORD` wrapper должен обновить application user, а consumer — перечитать secret:

```powershell
.\scripts\start.ps1 -SyncOnly
docker compose up --detach --no-build --force-recreate --wait rabbitmq
docker compose up --detach --no-build --force-recreate --wait consumer
```

Owner-пароль PostgreSQL official image применяет только при первой инициализации volume.
Runtime-пароли API и consumer обновляет идемпотентный migration job при каждом запуске. Для
одноразового локального demo после его изменения синхронизируйте secret, удалите disposable
volume и запустите сервис заново (локальные данные будут удалены):

```powershell
.\scripts\start.ps1 -SyncOnly
docker compose down --volumes
.\scripts\start.ps1 -Demo
```

В production пароль роли нужно сначала ротировать в самой БД контролируемой процедурой, затем
обновить secret и выполнить rolling restart; удалять volume нельзя.

## Эксплуатация и диагностика

```powershell
docker compose ps
docker compose logs -f api consumer
docker compose logs --since 10m rabbitmq postgres
docker compose down                 # данные сохраняются
docker compose down --volumes       # ВНИМАНИЕ: удаляет локальные данные
```

Типовые проблемы:

- `.env` отсутствует: восстановите отслеживаемый demo-файл из Git. `.secrets/*` отсутствуют или
  не совпадают: просто запустите `start.ps1` либо на POSIX `sh scripts/materialize-secrets.sh` —
  оба materializer-а заново создают все шесть файлов из `.env`.
- API остаётся unhealthy: смотрите `docker compose logs api postgres`; чаще всего не прошла
  миграция или не готова БД.
- Consumer не стартует: он намеренно ждёт healthy API, PostgreSQL и RabbitMQ.
- После изменения `POSTGRES_PASSWORD` API не подключается к сохранённой БД: верните прежний
  password либо, только для disposable demo, пересоздайте volume по процедуре выше.
- Webhook уходит в retry: проверьте DNS, публичность IP, TLS и HTTP status receiver-а.
- RabbitMQ policy не применилась: проверьте wrapper logs и `rabbitmqctl list_policies`;
  consumer не стартует, пока policy-ready healthcheck не пройден.
- Порт 8000 занят: задайте `API_PORT` в `.env`; внутри контейнера API всегда слушает 8000.

В production нужны TLS termination, secret manager, per-client credentials, egress allowlist,
HA PostgreSQL и минимум трёхузловой RabbitMQ, централизованные метрики/трейсы и управляемый
redrive DLQ. Сервис не хранит карточные данные и не заявляет соответствие PCI DSS.

## Официальные источники решений

- API и validation: [FastAPI security](https://fastapi.tiangolo.com/reference/security/),
  [Pydantic models](https://docs.pydantic.dev/latest/concepts/models/),
  [SQLAlchemy asyncio](https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html).
- Persistence и privilege boundary: [Alembic](https://alembic.sqlalchemy.org/en/latest/tutorial.html),
  [PostgreSQL privileges](https://www.postgresql.org/docs/current/ddl-priv.html),
  [ALTER DEFAULT PRIVILEGES](https://www.postgresql.org/docs/current/sql-alterdefaultprivileges.html).
- Messaging: [RabbitMQ confirms/ACK](https://www.rabbitmq.com/docs/confirms),
  [dead-letter exchanges](https://www.rabbitmq.com/docs/dlx),
  [FastStream RabbitMQ](https://faststream.ag2.ai/latest/rabbit/).
- Runtime: [Compose startup order](https://docs.docker.com/compose/how-tos/startup-order/),
  [Compose secrets](https://docs.docker.com/compose/how-tos/use-secrets/).
- Webhook boundary: [Python HMAC](https://docs.python.org/3/library/hmac.html),
  [OWASP SSRF Prevention](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html).

## Лицензия

[MIT](LICENSE). Публичные demo credentials лицензией не превращаются в безопасные production
секреты: перед любым нелокальным развёртыванием замените их и храните во внешнем secret manager.
