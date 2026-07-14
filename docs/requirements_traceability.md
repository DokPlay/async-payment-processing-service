# Трассировка требований

[English version](requirements_traceability.en.md)

Документ связывает публичный контракт MVP с принятыми проектными решениями и воспроизводимыми
проверками. Внутренние материалы исследования намеренно не являются частью репозитория.

| ID | Требование | Источник | Решение | Проверка |
|---|---|---|---|---|
| R-01 | `POST /api/v1/payments`, обязательный `Idempotency-Key`, ответ `202` | Базовый контракт MVP | Строгая Pydantic-схема, `Location`, UTC timestamp | API smoke + integration test |
| R-02 | `GET /api/v1/payments/{payment_id}` | Базовый контракт MVP | Детальный payment и состояние webhook; `404` для неизвестного UUID | API smoke + unit schema test |
| R-03 | Decimal, RUB/USD/EUR, metadata, status, webhook URL, timestamps | Базовый контракт MVP | `NUMERIC(18,2)`, JSONB, DB constraints, terminal state | Migration + validation tests |
| R-04 | Статический `X-API-Key` | Базовый контракт MVP | `APIKeyHeader`, constant-time comparison, ключ не логируется; технические `/health/*` вынесены за business API и не требуют ключ | `401` smoke; нуль DB rows |
| R-05 | Событие в `payments.new` | Базовый контракт MVP | Direct exchange `payments.events`, routing key/queue `payments.new`; очередь объявляется durable quorum | RabbitMQ topology inspection |
| R-06 | Outbox pattern | Базовый контракт MVP | Payment + outbox в одной PostgreSQL-транзакции; relay с publisher confirm; опубликованные строки имеют ограниченный retention только после terminal payment и webhook | Atomicity, broker-outage и retention tests |
| R-07 | Защита от дублей | Базовый контракт MVP | UNIQUE idempotency key + SHA-256 fingerprint; replay/`409` | Concurrent idempotency test |
| R-08 | Один consumer, 2–5 сек., 90/10, DB update, webhook | Базовый контракт MVP | Ровно один FastStream handler на `payments.new` выполняет provenance check, deterministic fake gateway, terminal checkpoint, webhook и retry/DLQ; соседний Outbox Relay является publisher-задачей, а не вторым broker consumer | Unit boundary + end-to-end smoke |
| R-09 | 3 попытки, exponential delay, DLQ | Базовый контракт MVP | Retryable сбой получает три обработки всего: main, retry.1, retry.2; затем `payments.dlq`. Permanent 3xx и 4xx (кроме 408/429) идут в DLQ после первой обработки. TTL/DLX задаются RabbitMQ policies, а отдельный broker `delivery-limit` служит аварийным fuse | Retry/permanent webhook + policy/queue inspection |
| R-10 | FastAPI/Pydantic v2/async SQLAlchemy/PostgreSQL/RabbitMQ FastStream/Alembic | Базовый контракт MVP | Версии зафиксированы lock-файлом | Lock sync + imports + build |
| R-11 | Compose: postgres, rabbitmq, api, consumer | Базовый контракт MVP | Ровно 4 долгоживущих сервиса, healthchecks и один app image; отдельный one-shot `migration` job изолирует owner credential, OTel и optional demo profile не меняют обязательный runtime-контур | `docker compose config/up --wait` |
| R-12 | README с запуском и примерами | Базовый контракт MVP | Английский `README.md` по умолчанию и `README.ru.md`: one-command start, optional local webhook receiver, PowerShell/curl, ожидаемые ответы, retry/DLQ, HMAC, rationale и troubleshooting | Ручной clean-room smoke + проверка локальных ссылок |
| R-13 | Устойчивые очереди и управляемая конфигурация broker | Production-minded hardening | `rabbitmq:4.3.2-management-alpine`; все четыре очереди — quorum. Приложение владеет immutable topology, а `payments-main-dlx`, две retry-policy и DLQ capacity policy владеют TTL/DLX, at-least-once dead-lettering, `reject-publish`, `delivery-limit` и byte-limits и применяются до healthy | topology unit test + RabbitMQ policy integration test |
| R-14 | Защита webhook от replay | Production-minded hardening | Для каждой попытки формируется свежий подписанный timestamp; event ID и body стабильны. `verify_webhook` проверяет точные байты, HMAC и допустимое окно времени. Получатель обязан атомарно записать уникальный event ID до бизнес-эффекта и подтверждать дубликат без повторной обработки | verifier unit tests + signed-webhook integration flow |
| R-15 | Сквозная трассировка без расширения обязательного Compose | Production-minded hardening | Опциональный process-local OTel SDK переносит только W3C `traceparent`/`tracestate` через HTTP → outbox → AMQP → retry → webhook и добавляет correlation IDs в логи. Пустой OTLP endpoint не делает сетевых вызовов; внешний exporter/collector необязателен | observability, retry и propagation tests |
| R-16 | Ограниченный рост таблицы outbox | ADR-0002 | Relay пакетно удаляет только опубликованные строки старше `OUTBOX_RETENTION_HOURS` (по умолчанию 168), для которых payment и webhook уже terminal; provenance незавершённой доставки сохраняется независимо от возраста. Используются retention-индекс и `SKIP LOCKED`; interval и batch size настраиваются, отдельный сервис не нужен | retention integration test с delivered/exhausted и незавершёнными payment/webhook |

## Принятые P0 assumptions

1. Три попытки означают три обработки всего (`1 + 2 retry`).
2. Случайные 10% — бизнес-исход `failed`, а не техническая ошибка; он не попадает в retry/DLQ.
3. Повторяются технические сбои: timeout/transport, HTTP 408, 429 и 5xx. Redirect following
   отключён; 3xx и прочие 4xx считаются permanent.
4. Тот же idempotency key и эквивалентное body возвращают исходный payment; другое logical body — `409 idempotency_conflict`.
5. Гарантия доставки — at-least-once. Duplicate publish/message/webhook штатны и подавляются стабильными ID и checkpoint-состоянием.
6. API не зависит от RabbitMQ: недоступный broker не ломает успешный `POST`.
7. Outbox Relay живёт в consumer-контейнере отдельной async-задачей, чтобы сохранить четыре
   обязательных сервиса MVP.
8. Локальный HTTP/private webhook разрешается только явным dev-флагом; production policy требует HTTPS и блокирует private/loopback/link-local/reserved IP.
9. Quorum queue в одноузловом локальном Compose проверяет тип очереди и broker semantics,
   но не является HA; production quorum требует минимум трёх RabbitMQ-узлов.
10. `MAX_ATTEMPTS=3` задаёт число бизнес-обработок, а RabbitMQ `delivery-limit` — независимый
    защитный предел broker redelivery и намеренно больше трёх.
11. Проверка подписи и freshness не заменяет stateful deduplication: получатель webhook
    хранит `X-Webhook-Id` с UNIQUE/atomic claim не меньше согласованного окна retry/redrive.
12. OTel включён в Compose без обязательного экспорта: отсутствие внешнего OTLP endpoint
    не влияет на бизнес-путь и не добавляет сервис к обязательной четвёрке.

## Критические failure-path сценарии

- RabbitMQ выключен при `POST`: payment/outbox commit и `202`; после восстановления relay продолжает доставку.
- Relay упал после confirm, но до `published_at`: возможен дубль, бизнес-обработка не повторяется.
- Consumer упал после terminal DB checkpoint: redelivery пропускает gateway и повторяет только webhook.
- Webhook отвечает `500, 500, 204`: три callback с одним event ID; DLQ пуста.
- Webhook постоянно timeout/5xx: после attempt 3 сообщение в `payments.dlq`, payment остаётся terminal succeeded/failed.
- Повтор webhook со старым/слишком будущим timestamp: verifier отклоняет его до бизнес-логики;
  свежий повтор с уже обработанным `X-Webhook-Id` получатель подтверждает без повторного эффекта.
- Очистка outbox: старые опубликованные строки удаляются ограниченными пачками, свежие и
  любые pending строки сохраняются даже при накопившемся backlog.
- OTLP endpoint не задан или внешний collector недоступен: обязательные четыре сервиса
  продолжают работать, а W3C context остаётся доступен для propagation и log correlation.
