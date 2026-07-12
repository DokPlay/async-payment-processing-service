# Luna Payments — асинхронный сервис процессинга платежей

Production-minded MVP: FastAPI принимает платёж, PostgreSQL хранит источник истины и
Transactional Outbox, worker публикует событие в RabbitMQ, эмулирует эквайринг и доставляет
подписанный webhook. Доставка честно реализована как **at-least-once**; повторные операции
защищены стабильными идентификаторами и идемпотентными checkpoint.

Репозиторий предназначен для локального изучения, демонстрации архитектуры и дальнейшего
развития MVP. Публичные технические материалы: [гарантии доставки](docs/adr/0001-delivery-semantics.md),
[эволюция outbox](docs/adr/0002-outbox-evolution.md),
[матрица требований](docs/requirements_traceability.md) и
[отчёт о проверке](docs/acceptance_report.md).

## Быстрый запуск

Нужен Docker Desktop с Compose v2.20+; локальные Python, PostgreSQL и RabbitMQ не требуются.
Для первого запуска в PowerShell из корня проекта выполните одну команду:

```powershell
.\scripts\start.ps1 -Demo
```

Репозиторий уже содержит `.env` и `.secrets/*` с намеренно публичными test-only значениями.
Поэтому скрипт не задаёт вопросов: синхронизирует demo-значения, соберёт один application image
и дождётся healthcheck. Четыре постоянных сервиса MVP — `postgres`, `rabbitmq`, `api`,
`consumer`; профиль `demo` добавляет только локальный webhook-приёмник, чтобы сразу пройти
полный сценарий. Настоящих секретов в репозитории нет.

> **Security notice:** bundled credentials work only as public local-demo defaults. Replace
> `API_KEY`, `POSTGRES_PASSWORD`, `RABBITMQ_PASSWORD` and `WEBHOOK_SIGNING_SECRET` before any
> shared, staging, Internet-facing or production deployment.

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

На Linux/macOS сначала синхронизируйте demo secrets, затем запустите полный демонстрационный
контур:

```bash
sh scripts/materialize-secrets.sh
docker compose --profile demo up --build --wait
```

При необходимости синхронизировать изменённые значения `.env` с file-backed secrets вручную:

```bash
sh scripts/materialize-secrets.sh
```

Сборка намеренно отделена от Compose: Docker Desktop Compose 5.1.4 может завершать
`compose up --build` ошибкой gRPC `x-docker-expose-session-sharedkey` в пути с кириллицей.
Plain `docker build`, а затем `compose --no-build` обходят дефект без переноса проекта.

Значения в отслеживаемом `.env` специально начинаются с `local-`: production-валидация
отвергает их. Для реального окружения замените их случайными значениями минимум 32 байта и
передавайте через secret manager либо собственные непубличные secret-файлы.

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

Минимальные `curl`-запросы без автоматического polling:

```bash
curl -i http://localhost:8000/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: <value-from-.env>' \
  -H 'Idempotency-Key: order-418-attempt-1' \
  --data '{"amount":"1250.50","currency":"RUB","description":"Order 418","metadata":{"order_id":"418"},"webhook_url":"http://demo-webhook:9000/webhooks/payments"}'

curl -i http://localhost:8000/api/v1/payments/<payment_id> \
  -H 'X-API-Key: <value-from-.env>'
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

Один неизменяемый Docker image запускается в двух обязательных application-ролях — `api` и
`consumer`. API entrypoint применяет `alembic upgrade head` и только затем запускает Uvicorn.
Consumer ожидает healthy API, поэтому не стартует до успешных миграций. Необязательный профиль
`demo` использует тот же image только как локальный webhook receiver и не входит в основной
четырёхсервисный контур.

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

Worker-контейнер содержит две независимые async-задачи: Outbox Relay и один payment handler.
PostgreSQL остаётся источником истины; RabbitMQ является durable transport, но не хранит
канонический статус платежа.

### Почему архитектура устроена так

- `payment` и outbox event фиксируются одной DB-транзакцией: сбой между SQL commit и RabbitMQ
  publish не может незаметно потерять принятое событие.
- Relay помечает outbox опубликованным только после publisher confirm. Если процесс упадёт между
  confirm и DB update, появится безопасный дубль с тем же event ID, а не потеря.
- Сервис обещает проверяемую семантику at-least-once, а не недостижимое сквозное exactly-once;
  идемпотентность обеспечивают `Idempotency-Key`, стабильные IDs и terminal checkpoint.
- Один consumer выполняет исходный контракт MVP, а Outbox Relay работает рядом отдельной async-
  задачей. Их можно разделить при дальнейшем масштабировании без изменения API и event envelope.
- Quorum queues, manual ACK, TTL retry и DLQ делают failure path наблюдаемым и воспроизводимым.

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
обрабатываются стабильными ID и checkpoint в БД.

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

При `ALLOW_INSECURE_WEBHOOKS=false` разрешены только HTTPS/443 и публичные DNS/IP;
userinfo, fragments, redirect following и private/loopback/link-local адреса запрещены.
API отклоняет заведомо запрещённый target до записи платежа. Перед каждой доставкой hostname
разрешается с жёстким timeout, проверяются все A/AAAA, а соединение закрепляется за уже
проверенным IP с исходными Host/SNI — повторный DNS lookup и DNS rebinding исключены.
Dev-флаг `true` нужен только для локального тестового receiver-а.

## Наблюдаемость

OpenTelemetry работает внутри существующих `api` и `consumer`, поэтому обязательный Compose
по-прежнему содержит ровно четыре сервиса. FastAPI и SQLAlchemy создают server/internal spans;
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
восстановление outbox после остановки RabbitMQ.

CI повторяет lint, format, mypy, unit tests, Compose validation, `alembic check` против
PostgreSQL и end-to-end запуск из lock-файла.

## Конфигурация

| Переменная | Bundled demo / fallback без `.env` | Назначение |
|---|---:|---|
| `API_KEY` | публичное demo-значение | файловый Compose secret для статической API-аутентификации |
| `DEMO_WEBHOOK_PORT` | `9000` | localhost port необязательного профиля `demo` |
| `POSTGRES_PASSWORD` | публичное demo-значение | файловый Compose secret для PostgreSQL и сборки DSN приложением |
| `RABBITMQ_PASSWORD` | публичное demo-значение | файловый Compose secret для RabbitMQ и сборки DSN приложением |
| `DATABASE_URL` | не передаётся Compose | полный async SQLAlchemy DSN override для внешнего deploy |
| `RABBITMQ_URL` | не передаётся Compose | полный AMQP/AMQPS DSN override для внешнего deploy |
| `WEBHOOK_SIGNING_SECRET` | публичное demo-значение | файловый HMAC secret; вне demo минимум 32 случайных байта |
| `MAX_ATTEMPTS` | строго `3` | обработок всего, включая первую; иное значение отклоняется |
| `RETRY_BASE_SECONDS` | `2` | TTL первой delay queue |
| `OUTBOX_POLL_SECONDS` | `1` | пауза relay при пустом batch |
| `OUTBOX_BATCH_SIZE` | `50` | максимум outbox rows за выборку |
| `OUTBOX_RETENTION_HOURS` | `168` | сколько хранить уже опубликованные outbox rows |
| `OUTBOX_CLEANUP_INTERVAL_SECONDS` | `3600` | период проверки retention backlog |
| `OUTBOX_CLEANUP_BATCH_SIZE` | `1000` | максимум опубликованных rows за cleanup-транзакцию |
| `MAX_REQUEST_BODY_BYTES` | `65536` | жёсткий лимит тела HTTP-запроса до JSON parsing |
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
PostgreSQL wrapper использует штатный entrypoint для первичной инициализации через
`POSTGRES_PASSWORD_FILE`, затем перезапускает долгоживущий server уже без пароля в environment.
RabbitMQ wrapper запускает loopback-only bootstrap, создаёт application user из secret-файла,
удаляет `guest`, применяет policies и только затем разрешает healthcheck. Оба server process
не наследуют значения паролей. API и consumer читают свои secret-файлы напрямую и
percent-encode credentials при сборке DSN. Внешний orchestrator при
необходимости может передать готовые `DATABASE_URL` и `RABBITMQ_URL` напрямую приложению.

Для изменения только `API_KEY`, `WEBHOOK_SIGNING_SECRET` и/или `RABBITMQ_PASSWORD` сначала
синхронизируйте file-backed secrets, затем перезапустите процессы, которые читают их при старте.
RabbitMQ wrapper обновляет пароль при старте broker-а, после чего consumer должен перечитать
новый secret:

```powershell
.\scripts\start.ps1 -SyncOnly
docker compose restart api consumer
docker compose --profile demo restart demo-webhook  # если профиль demo запущен
docker compose restart rabbitmq consumer            # если менялся RabbitMQ password
```

Пароль PostgreSQL official image применяет только при первой инициализации volume. Для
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

- `.env` или `.secrets/*` отсутствуют/не совпадают: восстановите публичные demo-файлы из Git и
  запустите `start.ps1`; на POSIX выполните `sh scripts/materialize-secrets.sh`.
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

## Лицензия

[MIT](LICENSE). Публичные demo credentials лицензией не превращаются в безопасные production
секреты: перед любым нелокальным развёртыванием замените их и храните во внешнем secret manager.
