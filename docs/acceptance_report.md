# Отчёт о приёмке

[English version](acceptance_report.en.md)

Дата повторной проверки: 2026-07-14. Стенд: Docker Desktop, пересборка полного Compose-стека
с публичными локальными demo credentials, входящими в репозиторий.

## Итог

Реализация соответствует обязательному потоку MVP и принятым решениям из
[матрицы трассировки](requirements_traceability.md). По умолчанию запущены ровно четыре
постоянных сервиса: `postgres`, `rabbitmq`, `api`, `consumer`; все четыре проходят healthcheck.

## Автоматические проверки

| Контур | Результат |
|---|---|
| Ruff lint + format | passed |
| strict mypy | passed, 43 source files |
| unit tests | 290 passed |
| branch coverage | 85.21% при пороге 80% |
| Compose integration/chaos | 17 passed |
| Alembic | `0003_outbox_capacity_budget (head)`, owner-role drift check passed |
| Docker runtime | UID/GID `10001`, read-only app filesystem, dropped capabilities |
| Secret scan | 0 совпадений в `docker inspect`, логах и environment всех долгоживущих процессов |
| RabbitMQ policies | TTL `2000/4000 ms` и DLX приходят через effective policies; в queue arguments их нет |
| Least privilege | API монтирует 2 нужных secret-файла, consumer — 3; RabbitMQ user без `administrator` |
| Optional demo profile | HMAC/freshness verified; `500→500→204` доставлен, permanent `400` сразу в DLQ, неверная подпись даёт `401` |
| Повторная remediation-проверка | PostgreSQL outage, outbox provenance retention, future-function ACL и capacity isolation прошли реальные Docker regression tests |

## Подтверждённые failure paths

- payment и outbox откатываются вместе при искусственном сбое записи outbox;
- 20 конкурентных POST с одним ключом дают один payment и один outbox;
- replay и conflict по `Idempotency-Key` не зависят от текущего DNS/webhook, а сетевая проверка выполняется только для нового payment;
- два relay конкурентно выбирают строки через `FOR UPDATE SKIP LOCKED` без дублей;
- API отвечает `202`, когда RabbitMQ остановлен, а relay доставляет событие после восстановления;
- при остановленной PostgreSQL liveness остаётся `200`, readiness/POST/GET возвращают стабильный `503`, после запуска БД API восстанавливается;
- retention удаляет только старые опубликованные события terminal payment+webhook и сохраняет provenance незавершённой обработки;
- новые функции migration-owner не получают `PUBLIC EXECUTE`; API и consumer получают отказ;
- повторная доставка после terminal checkpoint не вызывает fake gateway второй раз;
- webhook `500 → 500 → 204` использует один event ID и неизменное тело;
- три retryable ошибки приводят к `payments.dlq` ровно после третьей обработки;
- business decline остаётся нормальным terminal `failed` и не создаёт retry/DLQ;
- HMAC проверен по фактическим raw bytes, timestamp и event ID;
- production SSRF guard блокирует private/literal targets, DNS rebinding и redirects.

## Состояние после проверки

Полный demo-стек оставлен запущенным и healthy. Основная и retry-очереди, pending outbox и
его capacity counters пусты; DLQ содержит намеренные сообщения негативных regression-тестов.
В PostgreSQL сохранены тестовые платежи из integration/smoke-проверок.
Отслеживаемые `.env` и `.secrets/*` содержат только намеренно публичные demo-значения; они
обязаны быть заменены перед любым общим, Internet-facing или production развёртыванием.
