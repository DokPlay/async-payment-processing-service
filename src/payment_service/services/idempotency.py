"""Canonical request fingerprints for idempotent creation."""

import hashlib
import hmac
import json

from payment_service.domain.errors import IdempotencyConflictError
from payment_service.schemas.payments import PaymentCreate, canonical_json


def canonical_request(request: PaymentCreate) -> str:
    normalized = {
        "amount": f"{request.amount:.2f}",
        "currency": request.currency.value,
        "description": request.description,
        "metadata": json.loads(canonical_json(request.metadata)),
        "webhook_url": str(request.webhook_url),
    }
    return json.dumps(normalized, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def request_fingerprint(request: PaymentCreate) -> str:
    return hashlib.sha256(canonical_request(request).encode("utf-8")).hexdigest()


def fingerprints_match(existing: str, incoming: str) -> bool:
    return hmac.compare_digest(existing.encode("ascii"), incoming.encode("ascii"))


def ensure_matching_fingerprint(existing: str, incoming: str) -> None:
    if not fingerprints_match(existing, incoming):
        raise IdempotencyConflictError
