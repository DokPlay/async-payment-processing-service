# Отчёт о приёмке

Дата проверки: 2026-07-12. Стенд: Docker Desktop, clean-room запуск с пустыми томами и
публичными локальными demo credentials, входящими в репозиторий.

## Итог

Реализация соответствует обязательному потоку MVP и принятым решениям из
[матрицы трассировки](requirements_traceability.md). По умолчанию запущены ровно четыре
постоянных сервиса: `postgres`, `rabbitmq`, `api`, `consumer`; все четыре проходят healthcheck.

## Автоматические проверки

| Контур | Результат |
|---|---|
| Ruff lint + format | passed |
| strict mypy | passed, 41 source files |
| unit tests | 154 passed |
| branch coverage | 86.48% при пороге 80% |
| Compose integration/chaos | 12 passed |
| Alembic | `0002_outbox_retention_index (head)`, drift отсутствует |
| Docker runtime | UID/GID `10001`, read-only app filesystem, dropped capabilities |
| Secret scan | 0 совпадений в `docker inspect`, логах и environment всех долгоживущих процессов |
| RabbitMQ policies | TTL `2000/4000 ms` и DLX приходят через effective policies; в queue arguments их нет |
| Least privilege | API монтирует 2 нужных secret-файла, consumer — 3; RabbitMQ user без `administrator` |
| Optional demo profile | HMAC/freshness verified; `500→500→204` доставлен, permanent `400` сразу в DLQ, неверная подпись даёт `401` |
| Независимый повторный аудит | открытых P0/P1/P2 не осталось |

## Подтверждённые failure paths

- payment и outbox откатываются вместе при искусственном сбое записи outbox;
- 20 конкурентных POST с одним ключом дают один payment и один outbox;
- replay и conflict по `Idempotency-Key` не зависят от текущего DNS/webhook, а сетевая проверка выполняется только для нового payment;
- два relay конкурентно выбирают строки через `FOR UPDATE SKIP LOCKED` без дублей;
- API отвечает `202`, когда RabbitMQ остановлен, а relay доставляет событие после восстановления;
- повторная доставка после terminal checkpoint не вызывает fake gateway второй раз;
- webhook `500 → 500 → 204` использует один event ID и неизменное тело;
- три retryable ошибки приводят к `payments.dlq` ровно после третьей обработки;
- business decline остаётся нормальным terminal `failed` и не создаёт retry/DLQ;
- HMAC проверен по фактическим raw bytes, timestamp и event ID;
- production SSRF guard блокирует private/literal targets, DNS rebinding и redirects.

## Состояние после проверки

Тестовые тома удалены повторно. Основной сервис оставлен запущенным на чистой БД с пустой DLQ.
Отслеживаемые `.env` и `.secrets/*` содержат только намеренно публичные demo-значения; они
обязаны быть заменены перед любым общим, Internet-facing или production развёртыванием.
