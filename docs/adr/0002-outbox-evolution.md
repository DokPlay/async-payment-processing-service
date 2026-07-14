# ADR-0002: эволюция Transactional Outbox к WAL/CDC

[English](0002-outbox-evolution.en.md) | **Русский**

- Статус: **Proposed**
- Дата: 2026-07-12
- Область решения: путь публикации committed payment events из PostgreSQL в RabbitMQ

## Контекст

Текущий контракт проекта прямо требует:

- таблицы `payments` и `outbox`;
- Transactional Outbox;
- RabbitMQ;
- ровно четырёх постоянных Compose-сервисов: `postgres`, `rabbitmq`, `api`, `consumer`.

Текущая реализация атомарно записывает payment и outbox event в одной PostgreSQL-транзакции.
Relay, работающий внутри consumer-процесса отдельной задачей, выбирает pending-строки через
`FOR UPDATE SKIP LOCKED`, публикует persistent RabbitMQ message с publisher confirm и только
после подтверждения фиксирует `published_at`. Event ID стабилен. Поэтому возможный сбой после
confirm, но до DB update создаёт допустимый дубль, а не скрытую потерю.

Новый исследовательский документ предлагает отказаться от таблицы и вместо неё вызывать
transactional `pg_logical_emit_message`, читать logical decoding stream через Debezium и
передавать сообщения непосредственно в RabbitMQ. Подход технически жизнеспособен, но меняет
приёмочный контракт, добавляет runtime-компонент и переносит операционные риски из polling/table
maintenance в replication slot, WAL retention, connector offsets и CDC recovery.

## Решение на текущем этапе

1. Сохранить табличный Transactional Outbox для текущей версии и приёмки.
2. Не добавлять Debezium в обязательный четырёхсервисный Compose.
3. Не выполнять dual write «commit в PostgreSQL, затем publish в RabbitMQ» без transactional
   boundary.
4. Сначала ограничить жизненный цикл уже опубликованных outbox-строк:
   - не удалять `published_at IS NULL`;
   - согласовать окно аудита и disaster recovery;
   - удалять опубликованные строки малыми батчами;
   - измерять pending count, oldest pending age, published-table/index size и cleanup failures.
5. Оставить WAL/CDC кандидатом версии 2. Переход разрешён только после выполнения exit criteria
   из этого ADR и отдельного окончательного ADR со статусом Accepted.

Это ADR имеет статус **Proposed**: оно задаёт план проверки, но не разрешает production cutover.

## Рассматриваемая архитектура версии 2

Кандидатный путь выглядит так:

1. API в той же транзакции, где создаёт payment, вызывает
   `pg_logical_emit_message(true, prefix, content)`.
2. Payload содержит версионированный event envelope, стабильный event ID, payment ID, event type,
   occurred-at и безопасные technical headers, включая W3C trace context.
3. Debezium PostgreSQL Connector с `pgoutput` читает committed logical messages из отдельного
   replication slot. Rollback-сообщения не выходят в stream.
4. Встроенный Debezium decoder logical message content преобразует содержимое. Custom SMT
   добавляется только если встроенной конфигурации недостаточно для утверждённого envelope/routing.
5. Debezium Server RabbitMQ sink публикует в изолированный exchange с publisher-side delivery
   guarantees, совместимыми с целевой эксплуатацией.
6. Существующий consumer сохраняет at-least-once модель, стабильные ID, terminal checkpoints,
   retry и deduplication. CDC не превращает распределённый поток в exactly-once.

Kafka не является обязательной частью этого кандидата: Debezium Server имеет RabbitMQ sink.
Однако сам Debezium всё равно становится дополнительным управляемым сервисом.

## Предварительные условия benchmark

До сравнения должны быть зафиксированы, а не подобраны после результатов:

- target workload: средняя и пиковая частота POST, burst profile, payload distribution и доля
  duplicate idempotency requests;
- SLO: p95/p99 API commit latency, допустимая outbox-to-Rabbit publish latency и recovery time;
- resource budgets PostgreSQL, RabbitMQ и connector;
- допустимое окно аудита опубликованных событий;
- policy на максимальный объём удерживаемого WAL и alarm thresholds;
- одинаковые версии PostgreSQL/RabbitMQ, одинаковые schema/payload и одинаковый hardware class;
- критерии statistical significance и длительность steady-state прогона;
- ответственный оператор Debezium/replication slot и утверждённый runbook.

Если эти входные параметры не утверждены, benchmark считается исследованием, а не основанием для
архитектурной миграции.

## План benchmark

### Сравниваемые варианты

- **A — baseline:** текущая таблица outbox, индекс pending, batch relay, `SKIP LOCKED`, publisher
  confirms и bounded retention опубликованных строк;
- **B — candidate:** transactional logical message, replication slot, Debezium Server и RabbitMQ
  sink;
- **C — tuned baseline:** вариант A после настройки batch size, poll cadence, индекса и cleanup.
  Этот вариант нужен, чтобы WAL/CDC не сравнивался с заведомо ненастроенной системой.

### Профили нагрузки

Для каждого варианта выполняются одинаковые сценарии:

1. warm-up до стабильных cache/connection conditions;
2. steady-state на target load;
3. согласованный peak и burst;
4. RabbitMQ недоступен, затем восстановлен;
5. relay либо Debezium остановлен, затем восстановлен;
6. PostgreSQL restart/failover в пределах доступного стенда;
7. продолжительная остановка consumer-а с накоплением backlog;
8. schema/event-envelope upgrade с backward-compatible consumer;
9. clean shutdown и unclean process termination в критических checkpoints.

### Измеряемые показатели

**API и end-to-end**

- p50/p95/p99 latency от начала POST до PostgreSQL commit;
- p50/p95/p99 latency от commit до RabbitMQ confirm;
- sustained throughput и error rate;
- возраст самого старого ещё не опубликованного committed event;
- время drain backlog после восстановления.

**PostgreSQL**

- CPU, I/O, fsync, buffer hit ratio и connection count;
- WAL bytes per committed event и общий WAL generation rate;
- размер outbox table/index, dead tuples, autovacuum work и cleanup duration для baseline;
- replication slot lag, retained WAL bytes, confirmed/restart LSN и slot invalidation для candidate;
- lock waits и длительность транзакций.

**RabbitMQ и connector**

- publish confirm latency, NACK/return rate, queue depth и redelivery count;
- Debezium source lag, connector restarts, offset checkpoint age и sink errors;
- duplicates by event ID, ordering violations по одному aggregate/payment и malformed envelopes;
- recovery time после RabbitMQ/connector/PostgreSQL interruption.

**Операционная стоимость**

- число новых runtime-компонентов и credentials;
- обязательные alerts, dashboards, backup/restore и upgrade procedures;
- время диагностики и восстановления по runbook;
- storage amplification таблицы baseline против retained WAL/offset state candidate.

## Fault matrix и критерии корректности

Переход недопустим, если кандидат не проходит каждый сценарий:

| Сбой/граница | Обязательное наблюдаемое свойство |
|---|---|
| Transaction commit | Каждый committed payment создаёт ровно один логический event ID до допустимых транспортных дублей. |
| Transaction rollback | Ни одно rollback-сообщение не попадает в production exchange. |
| Connector restart до/после offset checkpoint | Committed event не теряется; возможный дубль имеет тот же event ID. |
| RabbitMQ недоступен | API commit не зависит от broker; backlog видим и доставляется после восстановления. |
| Сбой после RabbitMQ accept до connector checkpoint | Дубль подавляется существующим idempotent consumer/checkpoint. |
| Replication slot lag приближается к WAL budget | Срабатывает ранний alert и tested operator action до потери continuation. |
| Required WAL segment утрачен/slot invalidated | Существует проверенный rebuild/reconciliation path; silent resume запрещён. |
| Schema/event version меняется | Старый consumer либо корректно читает envelope, либо изменение блокируется compatibility gate. |
| PostgreSQL backup/restore или failover | Slot/offset ownership и reconciliation документированы и проверены. |
| Target exchange/route ошибочен | Publish failure видим; событие не объявляется доставленным без подтверждённого sink outcome. |

Во всех сценариях метрика потерянных committed events должна быть **ноль**. Дубли допустимы только
с исходным стабильным event ID и должны обрабатываться без повторного бизнес-эффекта.

## Exit criteria для перехода от таблицы к WAL/CDC

Окончательный ADR может принять WAL/CDC только если одновременно выполнены все условия:

1. Владелец продукта и архитектуры письменно разрешил отказаться от обязательной таблицы
   outbox и добавить пятый
   runtime-сервис либо Debezium предоставляется как внешняя platform capability.
2. На измеренном target/peak workload baseline после retention и настройки нарушает утверждённый
   publish-latency SLO либо PostgreSQL resource budget; проблема воспроизводима и её нельзя
   разумно устранить настройкой batch/index/polling.
3. Candidate проходит всю fault matrix с нулём потерянных committed events и без публикации
   rollback events.
4. API p99 commit latency не ухудшается сверх заранее утверждённого regression budget.
5. Candidate соблюдает утверждённые publish-latency, recovery-time и resource budgets, а выигрыш
   относительно tuned baseline статистически значим и эксплуатационно существенен.
6. Установлены WAL/slot lag alerts, hard storage budget и escalation до достижения опасного
   порога; проверены slot invalidation, rebuild и event reconciliation.
7. Назначен владелец Debezium, подготовлены upgrade, credentials rotation, backup/restore,
   incident и capacity runbooks.
8. Event envelope, routing, schema compatibility, trace propagation и PII/redaction прошли
   security/architecture review.
9. Shadow/canary сравнение не выявило потерь, необъяснимых расхождений payload или ordering
   violations.
10. Проверен rollback к табличному пути без потери или двойного бизнес-эффекта.

Если хотя бы одно условие не выполнено, табличный Outbox остаётся архитектурой production.

## План безопасной проверки и миграции

### Фаза 0 — укрепить baseline

- bounded retention опубликованных строк уже внедрён; сохранять его regression/integration
  проверки и пересматривать окно хранения по результатам эксплуатации;
- добавить backlog/table-size/oldest-event metrics и alerts;
- зафиксировать SLO и target workload;
- провести tuned-baseline benchmark.

### Фаза 1 — изолированный shadow stream

- emitting logical message добавить в ту же DB-транзакцию, не отключая таблицу;
- публиковать candidate только в изолированный shadow exchange без production consumers;
- использовать тот же semantic event ID для сравнения, но не допускать shadow route к бизнес-
  обработчику;
- сравнивать committed payments, outbox rows и shadow events reconciliation-задачей.

### Фаза 2 — canary

- разрешить candidate route только для детерминированной небольшой доли событий;
- исключить одновременную production-доставку одного event ID двумя путями;
- сохранять table path и данные в течение согласованного rollback window;
- автоматически прекращать canary при потере, lag/WAL alarm, schema mismatch или SLO regression.

### Фаза 3 — controlled cutover

- остановить новые назначения на baseline в контролируемой точке;
- дождаться drain/reconcile обоих путей;
- переключить routing atomically по утверждённому runbook;
- оставить обратимый table path и наблюдение на весь rollback window.

### Фаза 4 — cleanup

- только после подписанной приёмки удалить legacy relay/write path;
- удалить replication/shadow artifacts, которые больше не нужны;
- обновить публичный контракт MVP, ADR-0001, runbooks, threat model и disaster-recovery
  документы.

## Альтернативы

### Оставить таблицу Outbox постоянно

Допустимый и предпочтительный вариант, если tuned baseline укладывается в SLO/resource budget.
Он имеет меньше moving parts и лучше соответствует текущей команде и контракту MVP.

### Debezium Outbox Event Router поверх таблицы

Сохраняет таблицу и заменяет custom relay CDC-коннектором. Может помочь унифицировать платформу,
но не устраняет table retention и всё равно добавляет connector/slot operations. Проверяется тем же
benchmark, если организация уже эксплуатирует Debezium.

### Прямой publish после DB commit

Отклонено: crash между commit и publish теряет событие, а publish до commit способен сообщить о
данных, которые затем откатились.

### Двухфазная транзакция PostgreSQL + RabbitMQ

Отклонено для этого проекта: RabbitMQ и прикладной стек не дают простого общего XA-контракта, а
операционная сложность не соответствует задаче.

### PostgreSQL `LISTEN/NOTIFY`

Отклонено как durable event transport: уведомление не заменяет сохраняемый backlog для
отключённого consumer-а.

## Последствия решения

Положительные:

- текущая приёмка и четыре сервиса остаются неизменными;
- доказанные failure-path guarantees не заменяются гипотезой;
- WAL/CDC получает объективный benchmark и exit criteria;
- ближайший риск роста outbox закрывается более простым retention-механизмом.

Отрицательные:

- baseline продолжает выполнять polling и хранить опубликованные строки до cleanup;
- retention уже реализован и требует сопровождения; table-size monitoring, alerts и capacity
  planning ещё нужно внедрить;
- потенциальный переход потребует временного shadow dual-path и дополнительной инфраструктуры.

## Первичные источники

- [PostgreSQL: `pg_logical_emit_message`](https://www.postgresql.org/docs/current/functions-admin.html)
- [PostgreSQL: replication slots, `max_slot_wal_keep_size` и WAL retention](https://www.postgresql.org/docs/current/warm-standby.html)
- [Debezium PostgreSQL Connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [Debezium Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
- [Debezium logical message content decoder](https://debezium.io/documentation/reference/3.4/transformations/decode-logical-decoding-message-content.html)
- [Debezium Server и RabbitMQ sink](https://debezium.io/documentation/reference/stable/operations/debezium-server.html)
- [RabbitMQ publisher confirms](https://www.rabbitmq.com/docs/confirms)
