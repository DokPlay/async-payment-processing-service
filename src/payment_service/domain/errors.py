"""Transport-independent application errors."""


class ApplicationError(Exception):
    status_code = 500
    code = "internal_error"
    message = "An unexpected error occurred"

    def __init__(self, message: str | None = None) -> None:
        self.message = message or type(self).message
        super().__init__(self.message)


class MissingApiKeyError(ApplicationError):
    status_code = 401
    code = "missing_api_key"
    message = "X-API-Key header is required"


class InvalidApiKeyError(ApplicationError):
    status_code = 401
    code = "invalid_api_key"
    message = "X-API-Key is invalid"


class PaymentNotFoundError(ApplicationError):
    status_code = 404
    code = "payment_not_found"
    message = "Payment was not found"


class IdempotencyConflictError(ApplicationError):
    status_code = 409
    code = "idempotency_conflict"
    message = "Idempotency-Key is already associated with a different request"


class InvalidWebhookURLError(ApplicationError):
    status_code = 422
    code = "invalid_webhook_url"
    message = "Webhook URL is not an allowed delivery target"


class ServiceUnavailableError(ApplicationError):
    status_code = 503
    code = "service_unavailable"
    message = "The service database is temporarily unavailable"


class OutboxCapacityExceededError(ApplicationError):
    status_code = 503
    code = "outbox_capacity_exhausted"
    message = "Payment intake is temporarily paused while queued events are published"

    def __init__(
        self,
        *,
        retry_after_seconds: int,
        remaining_rows: int,
        remaining_bytes: int,
    ) -> None:
        self.response_headers = {
            "Retry-After": str(retry_after_seconds),
            "X-Outbox-Remaining-Rows": str(max(remaining_rows, 0)),
            "X-Outbox-Remaining-Bytes": str(max(remaining_bytes, 0)),
        }
        super().__init__()
