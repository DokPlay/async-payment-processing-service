"""Transactional outbox relay with confirmed at-least-once publishing."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from sqlalchemy import delete, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service.db.models import Outbox, OutboxCapacity, Payment
from payment_service.domain.enums import PaymentStatus, WebhookStatus
from payment_service.messaging.retry import (
    outbox_backoff_seconds,
    require_confirmation,
)
from payment_service.observability import attached_trace_context

if TYPE_CHECKING:
    from faststream.rabbit.publisher import RabbitPublisher

SessionFactory = Callable[[], AsyncSession]
Clock = Callable[[], datetime]

logger = logging.getLogger(__name__)


def utcnow() -> datetime:
    return datetime.now(UTC)


class OutboxRelay:
    """Publish pending rows while holding SKIP LOCKED row locks.

    A broker confirm is awaited before `published_at` is set. If the database
    commit is lost after a confirm, the row is published again; this deliberate
    at-least-once edge is handled by stable event/message IDs downstream.
    """

    def __init__(
        self,
        *,
        session_factory: SessionFactory,
        publisher: RabbitPublisher,
        batch_size: int = 50,
        poll_seconds: float = 0.5,
        error_backoff_base_seconds: float = 1.0,
        error_backoff_cap_seconds: float = 300.0,
        retention_hours: int = 168,
        cleanup_interval_seconds: float = 3600.0,
        cleanup_batch_size: int = 1000,
        clock: Clock = utcnow,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        if poll_seconds <= 0:
            raise ValueError("poll_seconds must be positive")
        if retention_hours < 1:
            raise ValueError("retention_hours must be positive")
        if cleanup_interval_seconds <= 0:
            raise ValueError("cleanup_interval_seconds must be positive")
        if cleanup_batch_size < 1:
            raise ValueError("cleanup_batch_size must be positive")
        self._session_factory = session_factory
        self._publisher = publisher
        self._batch_size = batch_size
        self._poll_seconds = poll_seconds
        self._error_backoff_base_seconds = error_backoff_base_seconds
        self._error_backoff_cap_seconds = error_backoff_cap_seconds
        self._retention = timedelta(hours=retention_hours)
        self._cleanup_interval_seconds = cleanup_interval_seconds
        self._cleanup_batch_size = cleanup_batch_size
        self._clock = clock
        self._stop_event = asyncio.Event()

    def stop(self) -> None:
        self._stop_event.set()

    async def run_once(self) -> int:
        """Lock and process one batch, returning the number of selected rows."""

        now = self._clock()
        statement = (
            select(Outbox)
            .where(
                Outbox.published_at.is_(None),
                or_(
                    Outbox.next_attempt_at.is_(None),
                    Outbox.next_attempt_at <= now,
                ),
            )
            .order_by(Outbox.created_at, Outbox.id)
            .with_for_update(skip_locked=True)
            .limit(self._batch_size)
        )

        async with self._session_factory() as session, session.begin():
            result = await session.scalars(statement)
            rows = list(result.all())
            for event in rows:
                await self._publish_or_reschedule(session, event)
        return len(rows)

    async def _publish_or_reschedule(self, session: AsyncSession, event: Outbox) -> None:
        headers: dict[str, Any] = dict(event.headers or {})
        headers.setdefault("x-attempt", 1)
        headers.setdefault("x-original-event-id", str(event.id))

        payload = dict(event.payload)
        payload.setdefault("event_id", str(event.id))
        payload.setdefault("event_type", event.event_type)
        payload.setdefault("schema_version", event.schema_version)
        payload.setdefault("payment_id", str(event.aggregate_id))
        payload.setdefault("occurred_at", event.created_at.isoformat())

        try:
            with attached_trace_context(headers):
                confirmation = await self._publisher.publish(
                    payload,
                    headers=headers,
                    message_id=str(event.id),
                    correlation_id=str(event.aggregate_id),
                    message_type=event.event_type,
                    content_type="application/json",
                    persist=True,
                    mandatory=True,
                )
            require_confirmation(confirmation)
        except Exception as exc:  # publication errors are retried forever
            event.attempts = (event.attempts or 0) + 1
            delay = outbox_backoff_seconds(
                event.attempts,
                base_seconds=self._error_backoff_base_seconds,
                cap_seconds=self._error_backoff_cap_seconds,
            )
            event.next_attempt_at = self._clock() + timedelta(seconds=delay)
            event.last_error = f"{type(exc).__name__}: {exc}"[:1000]
            logger.warning(
                "outbox publish failed; event remains pending",
                extra={
                    "event_id": str(event.id),
                    "attempts": event.attempts,
                    "retry_in_seconds": delay,
                },
            )
        else:
            capacity = await session.scalar(
                select(OutboxCapacity).where(OutboxCapacity.id == 1).with_for_update()
            )
            if capacity is None:
                raise RuntimeError("outbox capacity singleton is missing")
            if capacity.pending_rows < 1 or capacity.pending_bytes < event.reserved_bytes:
                raise RuntimeError("outbox capacity counter is inconsistent")
            capacity.pending_rows -= 1
            capacity.pending_bytes -= event.reserved_bytes
            event.published_at = self._clock()
            event.last_error = None

    async def cleanup_published(self) -> int:
        """Delete one locked batch of expired, fully-consumed events.

        The outbox row is the consumer's durable provenance and retry-lineage
        record, so age alone is insufficient. It remains available until both
        payment processing and webhook delivery are terminal. `SKIP LOCKED`
        lets multiple relay instances perform maintenance without waiting on a
        row that is still being marked published.
        """

        cutoff = self._clock() - self._retention
        candidates = (
            select(Outbox.id)
            .join(Payment, Payment.id == Outbox.aggregate_id)
            .where(
                Outbox.published_at.is_not(None),
                Outbox.published_at < cutoff,
                Payment.status.in_((PaymentStatus.SUCCEEDED, PaymentStatus.FAILED)),
                Payment.webhook_status.in_((WebhookStatus.DELIVERED, WebhookStatus.EXHAUSTED)),
            )
            .order_by(Outbox.published_at, Outbox.id)
            .with_for_update(skip_locked=True, of=Outbox)
            .limit(self._cleanup_batch_size)
        )

        async with self._session_factory() as session, session.begin():
            selected = await session.scalars(candidates)
            event_ids = list(selected.all())
            if not event_ids:
                return 0

            deletion = (
                delete(Outbox)
                .where(
                    Outbox.id.in_(event_ids),
                    Outbox.published_at.is_not(None),
                    Outbox.published_at < cutoff,
                )
                .returning(Outbox.id)
            )
            deleted = await session.scalars(deletion)
            return len(deleted.all())

    async def run(self) -> None:
        """Poll until stopped; transient DB/broker errors never kill the relay."""

        loop = asyncio.get_running_loop()
        next_cleanup_at = loop.time()
        consecutive_iteration_failures = 0
        while not self._stop_event.is_set():
            selected = 0
            deleted = 0
            try:
                selected = await self.run_once()
            except Exception as exc:
                consecutive_iteration_failures += 1
                retry_in_seconds = outbox_backoff_seconds(
                    consecutive_iteration_failures,
                    base_seconds=self._error_backoff_base_seconds,
                    cap_seconds=self._error_backoff_cap_seconds,
                )
                log_context = {
                    "failure_type": type(exc).__name__,
                    "consecutive_failures": consecutive_iteration_failures,
                    "retry_in_seconds": retry_in_seconds,
                }
                if consecutive_iteration_failures == 1:
                    logger.exception("outbox relay iteration failed", extra=log_context)
                else:
                    logger.warning(
                        "outbox relay still unavailable; retry delayed",
                        extra=log_context,
                    )
                await self._wait_for_stop(retry_in_seconds)
                continue
            else:
                consecutive_iteration_failures = 0

            if loop.time() >= next_cleanup_at:
                try:
                    deleted = await self.cleanup_published()
                    if deleted:
                        logger.info(
                            "expired published outbox events deleted",
                            extra={"deleted_count": deleted},
                        )
                except Exception:
                    logger.exception("published outbox retention cleanup failed")

                # Drain a pre-existing retention backlog in bounded batches.
                # An empty/partial batch restores the configured low cadence.
                next_cleanup_at = (
                    loop.time()
                    if deleted >= self._cleanup_batch_size
                    else loop.time() + self._cleanup_interval_seconds
                )

            # Drain full publish/cleanup batches promptly, but avoid a busy
            # loop once both streams are caught up.
            if selected >= self._batch_size or deleted >= self._cleanup_batch_size:
                continue
            wait_seconds = min(
                self._poll_seconds,
                max(0.0, next_cleanup_at - loop.time()),
            )
            await self._wait_for_stop(wait_seconds)

    async def _wait_for_stop(self, timeout_seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(
                self._stop_event.wait(),
                timeout=timeout_seconds,
            )
