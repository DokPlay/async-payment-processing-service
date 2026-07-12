"""Authentication helpers."""

import secrets

from payment_service.domain.errors import InvalidApiKeyError, MissingApiKeyError


def verify_api_key(provided: str | None, expected: str) -> None:
    """Validate a static API key without ordinary string comparison."""

    candidate = provided or ""
    matches = secrets.compare_digest(candidate.encode("utf-8"), expected.encode("utf-8"))
    if provided is None:
        raise MissingApiKeyError
    if not matches:
        raise InvalidApiKeyError
