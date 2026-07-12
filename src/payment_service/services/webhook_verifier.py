"""Receiver-side verification for the documented webhook contract."""

from __future__ import annotations

import hashlib
import hmac
import time

DEFAULT_TOLERANCE_SECONDS = 300
MAX_TIMESTAMP_DIGITS = 20
MAX_EVENT_ID_BYTES = 128


def verify_webhook(
    *,
    body: bytes,
    timestamp: str,
    event_id: str,
    signature: str,
    secret: str,
    now: int | None = None,
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
) -> tuple[bool, str]:
    """Verify exact body bytes and reject stale or future replay attempts."""

    if tolerance_seconds < 0:
        raise ValueError("tolerance_seconds must be non-negative")
    if (
        not timestamp
        or len(timestamp) > MAX_TIMESTAMP_DIGITS
        or not timestamp.isascii()
        or not timestamp.isdecimal()
    ):
        return False, "invalid timestamp"
    try:
        event_id_bytes = event_id.encode("ascii")
    except UnicodeEncodeError:
        return False, "invalid event ID"
    if not event_id_bytes or len(event_id_bytes) > MAX_EVENT_ID_BYTES or b"." in event_id_bytes:
        return False, "invalid event ID"

    signed = timestamp.encode("ascii") + b"." + event_id_bytes + b"." + body
    expected = "v1=" + hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, signature):
        return False, "invalid signature"

    current = int(time.time()) if now is None else now
    if abs(current - int(timestamp)) > tolerance_seconds:
        return False, "timestamp is outside the allowed replay window"
    return True, "signature is valid and timestamp is fresh"
