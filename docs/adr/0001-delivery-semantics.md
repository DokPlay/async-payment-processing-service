# ADR-0001: at-least-once, Transactional Outbox и идемпотентные границы

[English](0001-delivery-semantics.en.md) | **Русский**

- Статус: принято
- Дата: 2026-07-12

## Контекст

PostgreSQL, RabbitMQ и HTTP webhook не участвуют в общей распределённой транзакции. Сбой
возможен после commit или publisher confirm, но до фиксации следующего checkpoint. Поэтому
заявление exactly-once было бы некорректным.

## Решение

1. API атомарно сохраняет `payment` и `outbox` в одной транзакции PostgreSQL.
2. Relay публикует persistent message с publisher confirm и только затем выставляет
   `published_at`. Повторная публикация одного `event_id` допустима.
3. Consumer использует manual ACK и `prefetch=1`. Терминальный статус платежа является
   checkpoint: fake gateway при redelivery повторно не вызывается.
4. Технический сбой получает максимум три обработки всего: начальную и две отложенные.
   После третьей сообщение оказывается в `payments.dlq`. Business decline не повторяется.
5. Webhook использует стабильный event ID и HMAC. Получатель обязан дедуплицировать event ID,
   потому что ответ 2xx может быть получен, а ACK/локальный checkpoint — потерян.

## Последствия

- Доступность RabbitMQ не входит в синхронный путь POST.
- Дубли являются штатным сценарием, но не должны повторять бизнес-операцию.
- Гарантия доставки — at-least-once; exactly-once явно не обещается.
- Для независимого масштабирования в будущем webhook delivery следует выделить в отдельную
  таблицу и worker, однако это выходит за текущий контракт MVP «один consumer».
