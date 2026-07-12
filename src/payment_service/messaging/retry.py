"""Retry policy helpers independent of FastStream and HTTP clients."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from payment_service.messaging.topology import (
    RETRY_QUEUE_1_NAME,
    RETRY_QUEUE_2_NAME,
)

DEFAULT_MAX_ATTEMPTS = 3
ATTEMPT_HEADER = "x-attempt"
ORIGINAL_EVENT_HEADER = "x-original-event-id"


class InvalidAttemptHeader(ValueError):
    """Raised when an incoming message has no valid delivery attempt."""


class PublishNotConfirmed(RuntimeError):
    """Raised when a publisher does not positively confirm a hand-off."""


def parse_attempt(
    headers: Mapping[str, object],
    *,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> int:
    """Parse a required integer x-attempt header within the configured range."""

    raw = headers.get(ATTEMPT_HEADER)
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("ascii")
        except UnicodeDecodeError as exc:
            raise InvalidAttemptHeader("x-attempt is not ASCII") from exc

    if isinstance(raw, bool):
        raise InvalidAttemptHeader("x-attempt must be an integer")
    if not isinstance(raw, (int, str, bytes)):
        raise InvalidAttemptHeader("x-attempt is required and must be an integer")

    try:
        attempt = int(raw)
    except (TypeError, ValueError) as exc:
        raise InvalidAttemptHeader("x-attempt is required and must be an integer") from exc

    if str(raw).strip() != str(attempt):
        raise InvalidAttemptHeader("x-attempt must use canonical integer form")
    if not 1 <= attempt <= max_attempts:
        raise InvalidAttemptHeader(
            f"x-attempt must be between 1 and {max_attempts}",
        )
    return attempt


def retry_routing_key(
    current_attempt: int,
    *,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> str | None:
    """Return the delay queue for a failed attempt, or None for final DLQ."""

    if max_attempts != 3:
        if current_attempt < 1 or current_attempt > max_attempts:
            raise ValueError("current_attempt is outside the configured range")
        return f"payments.retry.{current_attempt}" if current_attempt < max_attempts else None

    if current_attempt == 1:
        return RETRY_QUEUE_1_NAME
    if current_attempt == 2:
        return RETRY_QUEUE_2_NAME
    if current_attempt == 3:
        return None
    raise ValueError("current_attempt must be 1, 2, or 3")


def retry_headers(
    headers: Mapping[str, Any],
    *,
    current_attempt: int,
    event_id: str,
) -> dict[str, Any]:
    """Copy tracing headers and advance the delivery attempt."""

    # RabbitMQ owns its x-death bookkeeping. Re-publishing those generated
    # fields would blur the actual dead-letter history.
    result = {
        key: value
        for key, value in headers.items()
        if key
        not in {
            "x-death",
            "x-first-death-exchange",
            "x-first-death-queue",
            "x-first-death-reason",
            "x-last-death-exchange",
            "x-last-death-queue",
            "x-last-death-reason",
        }
    }
    result[ATTEMPT_HEADER] = current_attempt + 1
    result.setdefault(ORIGINAL_EVENT_HEADER, event_id)
    return result


def is_retryable_http_status(status_code: int) -> bool:
    return status_code in {408, 429} or 500 <= status_code <= 599


def require_confirmation(confirmation: object) -> None:
    """Reject disabled/negative publisher confirms.

    aio-pika confirmations are frame objects (or True in test doubles). False
    is a negative confirmation; None means confirms were disabled or bypassed.
    """

    if confirmation is None or confirmation is False:
        raise PublishNotConfirmed("RabbitMQ did not confirm the publication")


def outbox_backoff_seconds(
    failure_count: int,
    *,
    base_seconds: float = 1.0,
    cap_seconds: float = 300.0,
) -> float:
    """Capped exponential backoff with no terminal failure count."""

    if failure_count < 1:
        raise ValueError("failure_count must be positive")
    return min(cap_seconds, base_seconds * (2.0 ** min(failure_count - 1, 30)))
