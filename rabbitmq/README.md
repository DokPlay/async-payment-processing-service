# RabbitMQ

Топологией владеет приложение: consumer при старте идемпотентно объявляет durable exchanges,
quorum queues и bindings. Изменяемыми TTL/DLX, delivery limit и byte-limits владеет RabbitMQ
через четыре точечные `quorum_queues` policies, которые wrapper применяет до прохождения
healthcheck. Поэтому здесь намеренно нет `definitions.json`, дублирующего код.

Основная схема:

- `payments.events` (direct) → `payments.new` по ключу `payments.new`;
- `payments.retry` (direct) → delay-очереди `payments.retry.1` и `payments.retry.2`;
- delay-очереди после TTL возвращают событие в `payments.events`;
- `payments.dlx` (direct) → `payments.dlq` по ключу `payments.dead`.

Policies можно обновлять без удаления очереди и повторного развёртывания application image.
`RETRY_BASE_SECONDS` преобразуется в `message-ttl` для двух точных retry-pattern до старта
consumer. Main/retry queues используют `dead-letter-strategy=at-least-once` и
`overflow=reject-publish`; main получает аварийный `delivery-limit`, а все очереди —
настраиваемые byte-limits.

`MAX_ATTEMPTS=3` остаётся числом бизнес-обработок; `RABBITMQ_DELIVERY_LIMIT` — отдельный broker
fuse от бесконечной redelivery после обрыва channel. Одноузловой Compose не является HA.
Production требует минимум три заранее объединённых RabbitMQ-узла. Тип очереди неизменяем:
переход classic → quorum выполняется на пустой локальной volume либо через production
blue-green/drain с новыми queue names/vhost.
