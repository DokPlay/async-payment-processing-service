"""Validation and serialization tests for the public API contracts."""

import socket
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI, Request, Response
from pydantic import SecretStr, ValidationError
from pydantic_settings import SettingsError
from sqlalchemy.exc import SQLAlchemyError
from starlette.middleware.base import RequestResponseEndpoint

from payment_service.api.body_limit import RequestBodyLimitMiddleware
from payment_service.api.dependencies import (
    get_payment_service,
    get_session,
    validate_payment_webhook,
)
from payment_service.api.errors import install_exception_handlers
from payment_service.api.routes.health import router as health_router
from payment_service.api.routes.payments import router as payments_router
from payment_service.core.config import MIN_PRODUCTION_SECRET_BYTES, Settings
from payment_service.core.security import verify_api_key
from payment_service.db.models import Payment
from payment_service.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_service.domain.errors import (
    InvalidApiKeyError,
    InvalidWebhookURLError,
    MissingApiKeyError,
    OutboxCapacityExceededError,
    PaymentNotFoundError,
    ServiceUnavailableError,
)
from payment_service.schemas.payments import (
    MAX_METADATA_BYTES,
    PaymentCreate,
    PaymentDetail,
    WebhookState,
)
from payment_service.services.payment_service import CreatePaymentResult


def valid_payment(**overrides: object) -> PaymentCreate:
    values: dict[str, object] = {
        "amount": "1250.50",
        "currency": "RUB",
        "description": "Order 418",
        "metadata": {"order_id": "418"},
        "webhook_url": "https://client.example/webhooks/payments",
    }
    values.update(overrides)
    return PaymentCreate.model_validate(values)


@pytest.mark.parametrize("amount", ["0", "-0.01", "NaN", "Infinity", "1.001"])
def test_amount_rejects_non_positive_non_finite_or_overprecise_values(amount: str) -> None:
    with pytest.raises(ValidationError):
        valid_payment(amount=amount)


def test_amount_rejects_more_than_eighteen_digits() -> None:
    with pytest.raises(ValidationError):
        valid_payment(amount="12345678901234567.89")


@pytest.mark.parametrize("currency", ["rub", "GBP", "", None])
def test_currency_is_a_closed_enum(currency: object) -> None:
    with pytest.raises(ValidationError):
        valid_payment(currency=currency)


def test_metadata_is_measured_as_canonical_utf8_json() -> None:
    oversized = {"value": "я" * MAX_METADATA_BYTES}

    with pytest.raises(ValidationError, match="metadata must not exceed"):
        valid_payment(metadata=oversized)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_metadata_rejects_non_finite_numbers(value: float) -> None:
    with pytest.raises(ValidationError, match="finite"):
        valid_payment(metadata={"nested": [value]})


@pytest.mark.parametrize(
    "overrides",
    [
        {"description": "invalid\x00description"},
        {"metadata": {"value": "invalid\x00text"}},
        {"metadata": {"invalid\x00key": "value"}},
    ],
)
def test_text_fields_reject_postgresql_nul(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError, match="NUL"):
        valid_payment(**overrides)


@pytest.mark.parametrize(
    "url",
    [
        "ftp://client.example/hook",
        "https://user:password@client.example/hook",
        "https://client.example/hook#fragment",
    ],
)
def test_webhook_url_rejects_unsafe_basic_shapes(url: str) -> None:
    with pytest.raises(ValidationError):
        valid_payment(webhook_url=url)


def test_unknown_request_fields_are_rejected() -> None:
    with pytest.raises(ValidationError):
        valid_payment(unexpected=True)


def test_payment_amount_is_serialized_as_two_decimal_string() -> None:
    detail = PaymentDetail(
        id=uuid4(),
        amount=Decimal("10.5"),
        currency=Currency.EUR,
        description=None,
        metadata={},
        status=PaymentStatus.PENDING,
        failure_code=None,
        created_at="2026-07-12T00:00:00Z",
        processed_at=None,
        webhook=WebhookState(
            status=WebhookStatus.PENDING,
            attempts=0,
            delivered_at=None,
        ),
    )

    assert detail.model_dump(mode="json")["amount"] == "10.50"


def test_api_key_accepts_only_the_expected_value() -> None:
    verify_api_key("expected", "expected")

    with pytest.raises(MissingApiKeyError):
        verify_api_key(None, "expected")
    with pytest.raises(InvalidApiKeyError):
        verify_api_key("wrong", "expected")


def test_api_key_uses_compare_digest_even_when_header_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[bytes, bytes]] = []

    def fake_compare_digest(candidate: bytes, expected: bytes) -> bool:
        calls.append((candidate, expected))
        return False

    monkeypatch.setattr(
        "payment_service.core.security.secrets.compare_digest",
        fake_compare_digest,
    )

    with pytest.raises(MissingApiKeyError):
        verify_api_key(None, "expected")

    assert calls == [(b"", b"expected")]


def test_settings_validate_database_and_secret_policy() -> None:
    with pytest.raises(ValidationError, match="asyncpg"):
        Settings(database_url="sqlite+aiosqlite:///test.db", _env_file=None)
    with pytest.raises(ValidationError, match="asyncpg"):
        Settings(
            database_url="postgresql+psycopg://user:secret@db.example/payments",
            _env_file=None,
        )
    with pytest.raises(ValidationError, match="must not be empty"):
        Settings(api_key=SecretStr(""), _env_file=None)
    with pytest.raises(ValidationError, match="must be different"):
        Settings(
            api_key=SecretStr("same-secret"),
            webhook_secret=SecretStr("same-secret"),
            _env_file=None,
        )
    with pytest.raises(ValidationError, match="less than or equal to 3"):
        Settings(max_attempts=4, _env_file=None)
    with pytest.raises(ValidationError, match="AMQP or AMQPS"):
        Settings(rabbitmq_url="https://rabbitmq.example", _env_file=None)
    assert Settings(log_level="debug", _env_file=None).log_level == "DEBUG"  # type: ignore[arg-type]
    with pytest.raises(ValidationError, match="Input should be"):
        Settings(log_level="verbose", _env_file=None)  # type: ignore[arg-type]


def test_settings_load_secret_files_and_build_encoded_urls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for variable in (
        "API_KEY",
        "WEBHOOK_SIGNING_SECRET",
        "WEBHOOK_SECRET",
        "POSTGRES_PASSWORD",
        "RABBITMQ_PASSWORD",
        "DATABASE_URL",
        "RABBITMQ_URL",
    ):
        monkeypatch.delenv(variable, raising=False)

    (tmp_path / "api_key").write_text("file-api-key\n", encoding="utf-8")
    (tmp_path / "webhook_secret").write_text("file-webhook-secret\n", encoding="utf-8")
    (tmp_path / "postgres_password").write_text("db@pass:/?#[]\n", encoding="utf-8")
    (tmp_path / "rabbitmq_password").write_text("mq@pass:/?#[]\n", encoding="utf-8")

    settings = Settings(
        postgres_user="db@user",
        postgres_host="db.internal",
        postgres_port=6543,
        postgres_db="payments/tenant",
        rabbitmq_user="mq:user",
        rabbitmq_host="mq.internal",
        rabbitmq_port=5673,
        rabbitmq_vhost="/tenant/payments",
        _env_file=None,
        _secrets_dir=tmp_path,
    )

    assert settings.api_key.get_secret_value() == "file-api-key"
    assert settings.webhook_secret.get_secret_value() == "file-webhook-secret"
    assert settings.database_url == (
        "postgresql+asyncpg://db%40user:db%40pass%3A%2F%3F%23%5B%5D@"
        "db.internal:6543/payments%2Ftenant"
    )
    assert settings.rabbitmq_url == (
        "amqp://mq%3Auser:mq%40pass%3A%2F%3F%23%5B%5D@mq.internal:5673/tenant%2Fpayments"
    )


def test_explicit_connection_urls_override_component_secrets(tmp_path: Path) -> None:
    database_url = "postgresql+asyncpg://external:secret@db.example:5432/external"
    rabbitmq_url = "amqps://external:secret@mq.example:5671/external"

    settings = Settings(
        database_url=database_url,
        rabbitmq_url=rabbitmq_url,
        _env_file=None,
        _secrets_dir=tmp_path,
    )

    assert settings.database_url == database_url
    assert settings.rabbitmq_url == rabbitmq_url


@pytest.mark.parametrize("service_role", ["api", "all"])
@pytest.mark.parametrize(
    "api_key",
    [
        "local-development-api-key",
        "local-luna-public-demo-api-key-not-for-production",
        "local-" + "a" * MIN_PRODUCTION_SECRET_BYTES,
        "EXAMPLE-" + "b" * MIN_PRODUCTION_SECRET_BYTES,
        "test-" + "c" * MIN_PRODUCTION_SECRET_BYTES,
        "rotated-change-me-" + "d" * MIN_PRODUCTION_SECRET_BYTES,
        "e" * (MIN_PRODUCTION_SECRET_BYTES - 1),
        "\u200blocal-luna-public-demo-api-key-not-for-production",
        "lo\u200bcal-luna-public-demo-api-key-not-for-production",
        "local-luna\u00a0public-demo-api-key-not-for-production",
    ],
)
def test_staging_api_roles_reject_public_or_weak_api_keys(
    service_role: str,
    api_key: str,
) -> None:
    with pytest.raises(ValidationError, match=r"API_KEY.*staging"):
        Settings(
            app_env="staging",
            service_role=service_role,  # type: ignore[arg-type]
            api_key=SecretStr(api_key),
            postgres_password=SecretStr("f1" * MIN_PRODUCTION_SECRET_BYTES),
            _env_file=None,
        )


@pytest.mark.parametrize("source", ["environment", "file"])
@pytest.mark.parametrize(
    "api_key",
    [
        "local-luna-public-demo-api-key-not-for-production",
        "\u2060local-luna-public-demo-api-key-not-for-production",
        "lo\u200ecal-luna-public-demo-api-key-not-for-production",
    ],
)
def test_staging_api_rejects_public_key_from_runtime_sources(
    source: str,
    api_key: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("API_KEY", raising=False)
    if source == "environment":
        monkeypatch.setenv("API_KEY", api_key)
    else:
        (tmp_path / "api_key").write_bytes(api_key.encode("utf-8"))

    with pytest.raises(ValidationError, match=r"API_KEY.*staging"):
        Settings(
            app_env="staging",
            service_role="api",
            postgres_password=SecretStr("f1" * MIN_PRODUCTION_SECRET_BYTES),
            _env_file=None,
            _secrets_dir=tmp_path,
        )


@pytest.mark.parametrize("app_env", ["local", "test"])
def test_isolated_profiles_preserve_public_demo_api_key(app_env: str) -> None:
    api_key = "local-luna-public-demo-api-key-not-for-production"
    settings = Settings(
        app_env=app_env,  # type: ignore[arg-type]
        service_role="api",
        api_key=SecretStr(api_key),
        _env_file=None,
    )

    assert settings.api_key.get_secret_value() == api_key


def test_staging_api_accepts_rotated_ascii_api_key() -> None:
    rotated = "a1" * MIN_PRODUCTION_SECRET_BYTES
    settings = Settings(
        app_env="staging",
        service_role="api",
        api_key=SecretStr(rotated),
        _env_file=None,
    )

    assert settings.api_key.get_secret_value() == rotated


@pytest.mark.parametrize(
    "webhook_secret",
    [
        "local-luna-public-demo-webhook-signing-secret-not-for-production",
        "local-" + "a" * MIN_PRODUCTION_SECRET_BYTES,
        "EXAMPLE-" + "b" * MIN_PRODUCTION_SECRET_BYTES,
        "test-" + "c" * MIN_PRODUCTION_SECRET_BYTES,
        "rotated-change-me-" + "d" * MIN_PRODUCTION_SECRET_BYTES,
        "e" * (MIN_PRODUCTION_SECRET_BYTES - 1),
    ],
)
def test_staging_consumer_rejects_public_or_weak_webhook_secrets(
    webhook_secret: str,
) -> None:
    with pytest.raises(ValidationError, match=r"webhook secret.*32 random bytes in staging"):
        Settings(
            app_env="staging",
            service_role="consumer",
            webhook_secret=SecretStr(webhook_secret),
            postgres_password=SecretStr("f1" * MIN_PRODUCTION_SECRET_BYTES),
            rabbitmq_password=SecretStr("f2" * MIN_PRODUCTION_SECRET_BYTES),
            _env_file=None,
        )


@pytest.mark.parametrize("whitespace", [" ", "\t", "\n", "\u00a0", "\u2003"])
@pytest.mark.parametrize("side", ["leading", "trailing"])
def test_staging_consumer_rejects_surrounding_whitespace_in_direct_secret(
    whitespace: str,
    side: str,
) -> None:
    rotated = "f" * MIN_PRODUCTION_SECRET_BYTES
    candidate = whitespace + rotated if side == "leading" else rotated + whitespace

    with pytest.raises(ValidationError, match=r"webhook secret.*staging"):
        Settings(
            app_env="staging",
            service_role="consumer",
            webhook_secret=SecretStr(candidate),
            postgres_password=SecretStr("f1" * MIN_PRODUCTION_SECRET_BYTES),
            rabbitmq_password=SecretStr("f2" * MIN_PRODUCTION_SECRET_BYTES),
            _env_file=None,
        )


@pytest.mark.parametrize("app_env", ["local", "test"])
@pytest.mark.parametrize("whitespace", ["", "\t", "\u00a0"])
def test_non_shared_profiles_preserve_the_public_demo_webhook_secret(
    app_env: str,
    whitespace: str,
) -> None:
    webhook_secret = whitespace + "local-luna-public-demo-webhook-signing-secret-not-for-production"
    settings = Settings(
        app_env=app_env,  # type: ignore[arg-type]
        service_role="consumer",
        webhook_secret=SecretStr(webhook_secret),
        allow_insecure_webhooks=True,
        _env_file=None,
    )

    assert settings.app_env == app_env
    assert settings.webhook_secret.get_secret_value() == webhook_secret


@pytest.mark.parametrize("variable", ["WEBHOOK_SIGNING_SECRET", "WEBHOOK_SECRET"])
def test_staging_policy_covers_both_webhook_secret_aliases(
    variable: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
    monkeypatch.setenv(
        variable,
        "local-luna-public-demo-webhook-signing-secret-not-for-production",
    )

    with pytest.raises(ValidationError, match=r"webhook secret.*staging"):
        Settings(
            app_env="staging",
            service_role="consumer",
            postgres_password=SecretStr("f1" * MIN_PRODUCTION_SECRET_BYTES),
            rabbitmq_password=SecretStr("f2" * MIN_PRODUCTION_SECRET_BYTES),
            _env_file=None,
        )


@pytest.mark.parametrize("whitespace", [" ", "\t", "\u00a0", "\u2003"])
@pytest.mark.parametrize("side", ["leading", "trailing"])
@pytest.mark.parametrize("variable", ["WEBHOOK_SIGNING_SECRET", "WEBHOOK_SECRET"])
def test_staging_secret_aliases_reject_surrounding_whitespace(
    whitespace: str,
    side: str,
    variable: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
    tracked = "local-luna-public-demo-webhook-signing-secret-not-for-production"
    candidate = whitespace + tracked if side == "leading" else tracked + whitespace
    monkeypatch.setenv(variable, candidate)

    with pytest.raises(ValidationError, match=r"webhook secret.*staging"):
        Settings(
            app_env="staging",
            service_role="consumer",
            postgres_password=SecretStr("f1" * MIN_PRODUCTION_SECRET_BYTES),
            rabbitmq_password=SecretStr("f2" * MIN_PRODUCTION_SECRET_BYTES),
            _env_file=None,
        )


@pytest.mark.parametrize("whitespace", [" ", "\t", "\n"])
@pytest.mark.parametrize("side", ["leading", "trailing"])
def test_staging_consumer_rejects_tracked_file_backed_webhook_secret(
    whitespace: str,
    side: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
    tracked = "local-luna-public-demo-webhook-signing-secret-not-for-production"
    candidate = whitespace + tracked if side == "leading" else tracked + whitespace
    (tmp_path / "webhook_secret").write_text(candidate, encoding="utf-8")

    with pytest.raises(ValidationError, match=r"webhook secret.*staging"):
        Settings(
            app_env="staging",
            service_role="consumer",
            _env_file=None,
            _secrets_dir=tmp_path,
        )


@pytest.mark.parametrize("boundary", ["\u00a0", "\u2003", "\ufeff"])
@pytest.mark.parametrize("side", ["leading", "trailing"])
@pytest.mark.parametrize("filename", ["webhook_signing_secret", "webhook_secret"])
def test_staging_consumer_rejects_utf8_decorated_tracked_file_secret(
    boundary: str,
    side: str,
    filename: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
    tracked = "local-luna-public-demo-webhook-signing-secret-not-for-production"
    candidate = boundary + tracked if side == "leading" else tracked + boundary
    (tmp_path / filename).write_bytes(candidate.encode("utf-8"))

    with pytest.raises(ValidationError, match=r"webhook secret.*staging"):
        Settings(
            app_env="staging",
            service_role="consumer",
            _env_file=None,
            _secrets_dir=tmp_path,
        )


def test_secret_files_reject_invalid_utf8(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
    tracked = "local-luna-public-demo-webhook-signing-secret-not-for-production"
    (tmp_path / "webhook_secret").write_bytes(b"\xff" + tracked.encode("utf-8"))

    with pytest.raises(SettingsError, match=r"error getting value.*webhook_secret"):
        Settings(
            app_env="staging",
            service_role="consumer",
            _env_file=None,
            _secrets_dir=tmp_path,
        )


@pytest.mark.parametrize("whitespace", [" ", "\t", "\n"])
@pytest.mark.parametrize("side", ["leading", "trailing"])
def test_file_backed_secret_uses_the_normalized_bytes_at_runtime(
    whitespace: str,
    side: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
    rotated = "f" * MIN_PRODUCTION_SECRET_BYTES
    candidate = whitespace + rotated if side == "leading" else rotated + whitespace
    (tmp_path / "webhook_secret").write_text(candidate, encoding="utf-8")

    settings = Settings(
        app_env="staging",
        service_role="consumer",
        _env_file=None,
        _secrets_dir=tmp_path,
    )

    assert settings.webhook_secret.get_secret_value() == rotated


@pytest.mark.parametrize("whitespace", ["\u00a0", "\u2003"])
@pytest.mark.parametrize("side", ["leading", "trailing"])
def test_utf8_file_backed_secret_uses_the_normalized_bytes_at_runtime(
    whitespace: str,
    side: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
    rotated = "f" * MIN_PRODUCTION_SECRET_BYTES
    candidate = whitespace + rotated if side == "leading" else rotated + whitespace
    (tmp_path / "webhook_secret").write_bytes(candidate.encode("utf-8"))

    settings = Settings(
        app_env="staging",
        service_role="consumer",
        _env_file=None,
        _secrets_dir=tmp_path,
    )

    assert settings.webhook_secret.get_secret_value() == rotated


def test_utf8_bom_is_removed_from_rotated_file_secret(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
    rotated = "f" * MIN_PRODUCTION_SECRET_BYTES
    (tmp_path / "webhook_secret").write_bytes(b"\xef\xbb\xbf" + rotated.encode("utf-8") + b"\n")

    settings = Settings(
        app_env="staging",
        service_role="consumer",
        _env_file=None,
        _secrets_dir=tmp_path,
    )

    assert settings.webhook_secret.get_secret_value() == rotated


def test_trailing_utf8_bom_is_rejected_from_rotated_file_secret(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
    rotated = "f" * MIN_PRODUCTION_SECRET_BYTES
    (tmp_path / "webhook_secret").write_bytes(rotated.encode("utf-8") + b"\xef\xbb\xbf")

    with pytest.raises(ValidationError, match=r"webhook secret.*staging"):
        Settings(
            app_env="staging",
            service_role="consumer",
            _env_file=None,
            _secrets_dir=tmp_path,
        )


def test_staging_accepts_rotated_consumer_secret_without_constraining_other_roles() -> None:
    rotated = SecretStr("f" * MIN_PRODUCTION_SECRET_BYTES)

    consumer = Settings(
        app_env="staging",
        service_role="consumer",
        webhook_secret=rotated,
        _env_file=None,
    )
    api = Settings(
        app_env="staging",
        service_role="api",
        api_key=SecretStr("a1" * MIN_PRODUCTION_SECRET_BYTES),
        _env_file=None,
    )
    migration = Settings(
        app_env="staging",
        service_role="migration",
        _env_file=None,
    )

    assert consumer.webhook_secret.get_secret_value() == rotated.get_secret_value()
    assert api.service_role == "api"
    assert migration.service_role == "migration"


def test_production_settings_require_explicit_safe_secrets() -> None:
    strong_api_key = "a1" * MIN_PRODUCTION_SECRET_BYTES
    strong_webhook_secret = "b2" * MIN_PRODUCTION_SECRET_BYTES
    strong_postgres_password = "c3" * MIN_PRODUCTION_SECRET_BYTES
    strong_rabbitmq_password = "d4" * MIN_PRODUCTION_SECRET_BYTES

    with pytest.raises(ValidationError, match="at least 32 random bytes"):
        Settings(app_env="production", _env_file=None)
    with pytest.raises(ValidationError, match="at least 32 random bytes"):
        Settings(
            app_env="production",
            api_key=SecretStr("local-api-key-change-me"),
            webhook_secret=SecretStr(strong_webhook_secret),
            _env_file=None,
        )
    with pytest.raises(ValidationError, match="at least 32 random bytes"):
        Settings(
            app_env="production",
            api_key=SecretStr(strong_api_key),
            webhook_secret=SecretStr("too-short"),
            _env_file=None,
        )
    with pytest.raises(ValidationError, match="insecure webhooks"):
        Settings(
            app_env="production",
            api_key=SecretStr(strong_api_key),
            webhook_secret=SecretStr(strong_webhook_secret),
            allow_insecure_webhooks=True,
            _env_file=None,
        )

    settings = Settings(
        app_env="production",
        api_key=SecretStr(strong_api_key),
        webhook_secret=SecretStr(strong_webhook_secret),
        postgres_password=SecretStr(strong_postgres_password),
        rabbitmq_password=SecretStr(strong_rabbitmq_password),
        _env_file=None,
    )
    assert settings.app_env == "production"


def test_production_service_roles_require_only_runtime_secrets() -> None:
    strong_api_key = "a1" * MIN_PRODUCTION_SECRET_BYTES
    strong_webhook_secret = "b2" * MIN_PRODUCTION_SECRET_BYTES
    strong_postgres_password = "c3" * MIN_PRODUCTION_SECRET_BYTES
    strong_rabbitmq_password = "d4" * MIN_PRODUCTION_SECRET_BYTES

    with pytest.raises(ValidationError, match="PostgreSQL password"):
        Settings(
            app_env="production",
            service_role="api",
            api_key=SecretStr(strong_api_key),
            postgres_password=SecretStr("payments"),
            _env_file=None,
        )
    with pytest.raises(ValidationError, match="RabbitMQ password"):
        Settings(
            app_env="production",
            service_role="consumer",
            webhook_secret=SecretStr(strong_webhook_secret),
            postgres_password=SecretStr(strong_postgres_password),
            rabbitmq_password=SecretStr("payments"),
            _env_file=None,
        )

    api_settings = Settings(
        app_env="production",
        service_role="api",
        api_key=SecretStr(strong_api_key),
        postgres_password=SecretStr(strong_postgres_password),
        _env_file=None,
    )
    consumer_settings = Settings(
        app_env="production",
        service_role="consumer",
        webhook_secret=SecretStr(strong_webhook_secret),
        postgres_password=SecretStr(strong_postgres_password),
        rabbitmq_password=SecretStr(strong_rabbitmq_password),
        _env_file=None,
    )

    assert api_settings.service_role == "api"
    assert consumer_settings.service_role == "consumer"


def test_production_validates_effective_dsn_credentials() -> None:
    strong_api_key = "a1" * MIN_PRODUCTION_SECRET_BYTES
    strong_webhook_secret = "b2" * MIN_PRODUCTION_SECRET_BYTES
    strong_postgres_password = "c3" * MIN_PRODUCTION_SECRET_BYTES
    strong_rabbitmq_password = "d4" * MIN_PRODUCTION_SECRET_BYTES

    settings = Settings(
        app_env="production",
        api_key=SecretStr(strong_api_key),
        webhook_secret=SecretStr(strong_webhook_secret),
        database_url=(
            f"postgresql+asyncpg://external:{strong_postgres_password}@db.example:5432/payments"
        ),
        rabbitmq_url=(f"amqps://external:{strong_rabbitmq_password}@mq.example:5671/payments"),
        _env_file=None,
    )
    assert settings.database_url.startswith("postgresql+asyncpg://external:")

    with pytest.raises(ValidationError, match="PostgreSQL password"):
        Settings(
            app_env="production",
            api_key=SecretStr(strong_api_key),
            webhook_secret=SecretStr(strong_webhook_secret),
            postgres_password=SecretStr(strong_postgres_password),
            rabbitmq_password=SecretStr(strong_rabbitmq_password),
            database_url="postgresql+asyncpg://external:weak@db.example/payments",
            _env_file=None,
        )
    with pytest.raises(ValidationError, match="RabbitMQ password"):
        Settings(
            app_env="production",
            api_key=SecretStr(strong_api_key),
            webhook_secret=SecretStr(strong_webhook_secret),
            postgres_password=SecretStr(strong_postgres_password),
            rabbitmq_password=SecretStr(strong_rabbitmq_password),
            rabbitmq_url="amqps://external:weak@mq.example/payments",
            _env_file=None,
        )


def test_webhook_secret_supports_legacy_environment_alias(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SIGNING_SECRET", raising=False)
    monkeypatch.setenv("WEBHOOK_SECRET", "legacy-webhook-secret")

    settings = Settings(_env_file=None)

    assert settings.webhook_secret.get_secret_value() == "legacy-webhook-secret"


def sample_payment() -> Payment:
    now = datetime.now(UTC)
    return Payment(
        id=uuid4(),
        amount=Decimal("12.30"),
        currency=Currency.RUB,
        description="API test",
        metadata_={"source": "unit"},
        status=PaymentStatus.PENDING,
        failure_code=None,
        idempotency_key="api-test",
        request_fingerprint="1" * 64,
        webhook_url="https://client.example/hook",
        webhook_event_id=uuid4(),
        webhook_status=WebhookStatus.PENDING,
        webhook_attempts=0,
        webhook_delivered_at=None,
        created_at=now,
        updated_at=now,
        processed_at=None,
    )


class StubPaymentService:
    def __init__(self, payment: Payment) -> None:
        self.payment = payment
        self.create_error: Exception | None = None
        self.get_error: Exception | None = None

    async def create_payment(self, *_: Any, **__: Any) -> CreatePaymentResult:
        if self.create_error is not None:
            raise self.create_error
        return CreatePaymentResult(payment=self.payment, replayed=False)

    async def get_payment(self, _: object) -> Payment:
        if self.get_error is not None:
            raise self.get_error
        return self.payment


class StubReadySession:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error

    async def execute(self, _: object) -> None:
        if self.error is not None:
            raise self.error


class RollbackTrackingSession:
    def __init__(self) -> None:
        self.rolled_back = False

    async def rollback(self) -> None:
        self.rolled_back = True


class SessionContext:
    def __init__(self, session: RollbackTrackingSession) -> None:
        self.session = session

    async def __aenter__(self) -> RollbackTrackingSession:
        return self.session

    async def __aexit__(self, *_: object) -> None:
        return None


def api_app(
    service: StubPaymentService,
    ready_session: StubReadySession | None = None,
    settings: Settings | None = None,
) -> FastAPI:
    app = FastAPI()
    resolved_settings = settings or Settings(
        api_key=SecretStr("unit-api-key"),
        webhook_secret=SecretStr("unit-webhook-secret"),
        allow_insecure_webhooks=True,
        _env_file=None,
    )
    app.state.container = SimpleNamespace(
        settings=resolved_settings,
    )
    app.add_middleware(
        RequestBodyLimitMiddleware,
        max_body_bytes=resolved_settings.max_request_body_bytes,
    )

    @app.middleware("http")
    async def request_id(
        request: Request,
        call_next: RequestResponseEndpoint,
    ) -> Response:
        request.state.request_id = "unit-request-id"
        return await call_next(request)

    async def payment_override() -> StubPaymentService:
        return service

    async def session_override() -> AsyncIterator[StubReadySession]:
        yield ready_session or StubReadySession()

    app.dependency_overrides[get_payment_service] = payment_override
    app.dependency_overrides[get_session] = session_override
    install_exception_handlers(app)
    app.include_router(health_router)
    app.include_router(payments_router)
    return app


@pytest.mark.asyncio
async def test_payment_routes_auth_create_get_and_location() -> None:
    payment = sample_payment()
    app = api_app(StubPaymentService(payment))
    transport = httpx.ASGITransport(app=app)
    headers = {"X-API-Key": "unit-api-key", "Idempotency-Key": "api-test"}
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        missing_auth = await client.get(f"/api/v1/payments/{payment.id}")
        invalid_auth = await client.get(
            f"/api/v1/payments/{payment.id}", headers={"X-API-Key": "wrong"}
        )
        created = await client.post(
            "/api/v1/payments",
            headers=headers,
            json={
                "amount": "12.30",
                "currency": "RUB",
                "description": "API test",
                "metadata": {"source": "unit"},
                "webhook_url": "https://client.example/hook",
            },
        )
        detail = await client.get(f"/api/v1/payments/{payment.id}", headers=headers)

    assert missing_auth.status_code == 401
    assert missing_auth.json()["error"]["code"] == "missing_api_key"
    assert missing_auth.json()["error"]["request_id"] == "unit-request-id"
    assert invalid_auth.status_code == 401
    assert invalid_auth.json()["error"]["code"] == "invalid_api_key"
    assert created.status_code == 202
    assert created.headers["location"] == f"/api/v1/payments/{payment.id}"
    assert created.json()["payment_id"] == str(payment.id)
    assert detail.status_code == 200
    assert detail.json()["amount"] == "12.30"
    assert detail.json()["metadata"] == {"source": "unit"}


@pytest.mark.asyncio
async def test_request_body_limit_precedes_auth_for_fixed_and_chunked_bodies() -> None:
    app = api_app(StubPaymentService(sample_payment()))
    limit = app.state.container.settings.max_request_body_bytes

    async def oversized_chunks() -> AsyncIterator[bytes]:
        yield b"{" + b"x" * (limit // 2)
        yield b"x" * (limit // 2 + 1) + b"}"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        fixed = await client.post(
            "/api/v1/payments",
            headers=[
                (b"content-type", b"application/json"),
                (b"x-request-id", b"\xe9"),
            ],
            content=b"x" * (limit + 1),
        )
        chunked = await client.post(
            "/api/v1/payments",
            headers={"Content-Type": "application/json"},
            content=oversized_chunks(),
        )

    for response in (fixed, chunked):
        assert response.status_code == 413
        assert response.json()["error"]["code"] == "request_too_large"
        assert response.headers["x-request-id"] == response.json()["error"]["request_id"]
        assert response.headers["x-request-id"].isascii()


@pytest.mark.asyncio
async def test_validation_not_found_and_database_errors_use_one_envelope() -> None:
    payment = sample_payment()
    service = StubPaymentService(payment)
    app = api_app(service)
    transport = httpx.ASGITransport(app=app)
    headers = {"X-API-Key": "unit-api-key"}
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        invalid = await client.post(
            "/api/v1/payments",
            headers=headers,
            json={"amount": "0", "currency": "GBP", "webhook_url": "not-a-url"},
        )
        service.get_error = PaymentNotFoundError()
        not_found = await client.get(f"/api/v1/payments/{uuid4()}", headers=headers)
        service.get_error = SQLAlchemyError("database down")
        unavailable = await client.get(f"/api/v1/payments/{uuid4()}", headers=headers)

    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "validation_error"
    assert invalid.json()["error"]["details"]
    assert not_found.status_code == 404
    assert not_found.json()["error"]["code"] == "payment_not_found"
    assert unavailable.status_code == 503
    assert unavailable.json()["error"]["code"] == "service_unavailable"


@pytest.mark.asyncio
async def test_outbox_capacity_rejection_is_retryable_and_exposes_remaining_budget() -> None:
    service = StubPaymentService(sample_payment())
    service.create_error = OutboxCapacityExceededError(
        retry_after_seconds=9,
        remaining_rows=0,
        remaining_bytes=321,
    )
    app = api_app(service)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        response = await client.post(
            "/api/v1/payments",
            headers={"X-API-Key": "unit-api-key", "Idempotency-Key": "capacity-full"},
            json={
                "amount": "12.30",
                "currency": "RUB",
                "webhook_url": "https://client.example/hook",
            },
        )

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "outbox_capacity_exhausted"
    assert response.headers["retry-after"] == "9"
    assert response.headers["x-outbox-remaining-rows"] == "0"
    assert response.headers["x-outbox-remaining-bytes"] == "321"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_fragment",
    [
        '"metadata":{"value":NaN}',
        '"metadata":{"value":Infinity}',
        '"metadata":{"value":"bad\\u0000text"}',
        '"description":"bad\\u0000text"',
    ],
)
async def test_api_rejects_values_postgresql_cannot_store(invalid_fragment: str) -> None:
    app = api_app(StubPaymentService(sample_payment()))
    body = (
        '{"amount":"12.30","currency":"RUB",'
        f"{invalid_fragment},"
        '"webhook_url":"https://client.example/hook"}'
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        response = await client.post(
            "/api/v1/payments",
            headers={
                "Content-Type": "application/json",
                "X-API-Key": "unit-api-key",
                "Idempotency-Key": "invalid-json-value",
            },
            content=body,
        )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_production_validator_rejects_private_webhook_before_persisting() -> None:
    payment = sample_payment()
    strong_api_key = "a1" * MIN_PRODUCTION_SECRET_BYTES
    settings = Settings(
        app_env="production",
        api_key=SecretStr(strong_api_key),
        webhook_secret=SecretStr("b2" * MIN_PRODUCTION_SECRET_BYTES),
        postgres_password=SecretStr("c3" * MIN_PRODUCTION_SECRET_BYTES),
        rabbitmq_password=SecretStr("d4" * MIN_PRODUCTION_SECRET_BYTES),
        _env_file=None,
    )
    with pytest.raises(InvalidWebhookURLError):
        await validate_payment_webhook("https://127.0.0.1/webhook", settings)
    # Hostname DNS is intentionally deferred to the retrying worker so a
    # transient resolver outage never blocks the asynchronous ingest path.
    await validate_payment_webhook("https://temporarily-unresolvable.invalid/webhook", settings)

    service = StubPaymentService(payment)
    service.create_error = InvalidWebhookURLError()
    app = api_app(
        service,
        settings=settings,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/v1/payments",
            headers={"X-API-Key": strong_api_key, "Idempotency-Key": "unsafe-webhook"},
            json={
                "amount": "12.30",
                "currency": "RUB",
                "webhook_url": "https://127.0.0.1/webhook",
            },
        )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_webhook_url"


@pytest.mark.asyncio
async def test_health_ready_checks_database_only() -> None:
    service = StubPaymentService(sample_payment())
    healthy_app = api_app(service)
    failing_app = api_app(service, StubReadySession(SQLAlchemyError("database down")))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=healthy_app), base_url="http://test"
    ) as client:
        live = await client.get("/health/live")
        ready = await client.get("/health/ready")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=failing_app), base_url="http://test"
    ) as client:
        unavailable = await client.get("/health/ready")

    assert live.status_code == 200
    assert ready.status_code == 200
    assert unavailable.status_code == 503
    assert unavailable.json()["error"]["code"] == "service_unavailable"


@pytest.mark.asyncio
async def test_session_dependency_translates_driver_dns_failure_to_service_unavailable() -> None:
    session = RollbackTrackingSession()
    container = SimpleNamespace(session_factory=lambda: SessionContext(session))
    dependency = get_session(container)  # type: ignore[arg-type]

    assert await anext(dependency) is session
    with pytest.raises(ServiceUnavailableError) as caught:
        await dependency.athrow(socket.gaierror(-5, "database hostname unavailable"))

    assert caught.value.code == "service_unavailable"
    assert session.rolled_back is True
