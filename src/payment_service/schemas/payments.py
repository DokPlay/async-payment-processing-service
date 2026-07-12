"""Payment API schemas and validation rules."""

import json
import math
from datetime import datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID

from pydantic import (
    AnyHttpUrl,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    field_serializer,
    field_validator,
)

from payment_service.domain.enums import Currency, PaymentStatus, WebhookStatus

MAX_METADATA_BYTES = 16 * 1024
Amount = Annotated[
    Decimal,
    Field(gt=0, max_digits=18, decimal_places=2, allow_inf_nan=False),
]


def canonical_json(value: JsonValue) -> str:
    return json.dumps(
        value,
        allow_nan=False,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def _validate_database_json(value: JsonValue) -> None:
    """Reject JSON values that PostgreSQL UTF-8 JSONB cannot represent."""

    pending: list[JsonValue | str] = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, str):
            if "\x00" in item:
                raise ValueError("text values must not contain NUL characters")
            try:
                item.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise ValueError("text values must contain valid Unicode") from exc
        elif isinstance(item, float) and not math.isfinite(item):
            raise ValueError("metadata numbers must be finite")
        elif isinstance(item, dict):
            pending.extend(item.keys())
            pending.extend(item.values())
        elif isinstance(item, list):
            pending.extend(item)


class PaymentCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=False)

    amount: Amount
    currency: Currency
    description: str | None = Field(default=None, max_length=500)
    metadata: dict[str, JsonValue] = Field(default_factory=dict)
    webhook_url: AnyHttpUrl

    @field_validator("description")
    @classmethod
    def description_must_fit_postgresql(cls, value: str | None) -> str | None:
        if value is not None:
            _validate_database_json(value)
        return value

    @field_validator("metadata")
    @classmethod
    def metadata_must_fit(cls, value: dict[str, JsonValue]) -> dict[str, JsonValue]:
        _validate_database_json(value)
        encoded = canonical_json(value).encode("utf-8")
        if len(encoded) > MAX_METADATA_BYTES:
            raise ValueError(f"metadata must not exceed {MAX_METADATA_BYTES} bytes")
        return value

    @field_validator("webhook_url")
    @classmethod
    def validate_webhook_url(cls, value: AnyHttpUrl) -> AnyHttpUrl:
        if len(str(value)) > 2048:
            raise ValueError("webhook_url must not exceed 2048 characters")
        if value.username is not None or value.password is not None:
            raise ValueError("webhook_url must not contain user information")
        if value.fragment is not None:
            raise ValueError("webhook_url must not contain a fragment")
        return value


class PaymentAccepted(BaseModel):
    model_config = ConfigDict(extra="forbid")

    payment_id: UUID
    status: PaymentStatus
    created_at: datetime


class WebhookState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: WebhookStatus
    attempts: int = Field(ge=0)
    delivered_at: datetime | None


class PaymentDetail(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    amount: Decimal
    currency: Currency
    description: str | None
    metadata: dict[str, JsonValue]
    status: PaymentStatus
    failure_code: str | None
    created_at: datetime
    processed_at: datetime | None
    webhook: WebhookState

    @field_serializer("amount", when_used="json")
    def serialize_amount(self, value: Decimal) -> str:
        return f"{value:.2f}"
