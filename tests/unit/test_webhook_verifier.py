from __future__ import annotations

import hashlib
import hmac

import pytest

from payment_service.services.webhook_verifier import verify_webhook

NOW = 1_750_000_000
EVENT_ID = "fbb69b0a-dc2e-4e49-8073-e3951ec25d3c"
SECRET = "receiver-side-test-secret"
BODY = b'{"status":"succeeded"}'


def signature(timestamp: int, *, body: bytes = BODY) -> str:
    signed = f"{timestamp}.{EVENT_ID}.".encode() + body
    digest = hmac.new(SECRET.encode(), signed, hashlib.sha256).hexdigest()
    return f"v1={digest}"


@pytest.mark.parametrize("skew", [-300, 0, 300])
def test_webhook_verifier_accepts_valid_signature_inside_replay_window(skew: int) -> None:
    timestamp = NOW + skew

    valid, detail = verify_webhook(
        body=BODY,
        timestamp=str(timestamp),
        event_id=EVENT_ID,
        signature=signature(timestamp),
        secret=SECRET,
        now=NOW,
    )

    assert valid is True
    assert detail == "signature is valid and timestamp is fresh"


@pytest.mark.parametrize("skew", [-301, 301])
def test_webhook_verifier_rejects_stale_or_future_replay(skew: int) -> None:
    timestamp = NOW + skew

    valid, detail = verify_webhook(
        body=BODY,
        timestamp=str(timestamp),
        event_id=EVENT_ID,
        signature=signature(timestamp),
        secret=SECRET,
        now=NOW,
    )

    assert valid is False
    assert "replay window" in detail


def test_webhook_verifier_rejects_modified_body_and_invalid_metadata() -> None:
    valid, detail = verify_webhook(
        body=b'{"status":"failed"}',
        timestamp=str(NOW),
        event_id=EVENT_ID,
        signature=signature(NOW),
        secret=SECRET,
        now=NOW,
    )
    assert valid is False
    assert detail == "invalid signature"

    assert verify_webhook(
        body=BODY,
        timestamp="not-a-timestamp",
        event_id=EVENT_ID,
        signature="v1=invalid",
        secret=SECRET,
        now=NOW,
    ) == (False, "invalid timestamp")
    assert verify_webhook(
        body=BODY,
        timestamp=str(NOW),
        event_id="ambiguous.event",
        signature="v1=invalid",
        secret=SECRET,
        now=NOW,
    ) == (False, "invalid event ID")


@pytest.mark.parametrize("timestamp", ["", "1" * 21, "\uff11\uff12\uff13"])
def test_webhook_verifier_rejects_unsafe_timestamp_encodings(timestamp: str) -> None:
    assert verify_webhook(
        body=BODY,
        timestamp=timestamp,
        event_id=EVENT_ID,
        signature="v1=invalid",
        secret=SECRET,
        now=NOW,
    ) == (False, "invalid timestamp")


@pytest.mark.parametrize("event_id", ["событие", "x" * 129])
def test_webhook_verifier_rejects_unsafe_event_ids(event_id: str) -> None:
    assert verify_webhook(
        body=BODY,
        timestamp=str(NOW),
        event_id=event_id,
        signature="v1=invalid",
        secret=SECRET,
        now=NOW,
    ) == (False, "invalid event ID")


def test_webhook_verifier_rejects_negative_tolerance() -> None:
    with pytest.raises(ValueError, match="non-negative"):
        verify_webhook(
            body=BODY,
            timestamp=str(NOW),
            event_id=EVENT_ID,
            signature=signature(NOW),
            secret=SECRET,
            now=NOW,
            tolerance_seconds=-1,
        )
