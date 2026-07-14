"""Validated application settings."""

import warnings
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal, cast
from urllib.parse import quote, unquote, urlsplit

from pydantic import AliasChoices, Field, SecretStr, field_validator, model_validator
from pydantic.fields import FieldInfo
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SecretsSettingsSource,
    SettingsConfigDict,
)
from pydantic_settings.utils import path_type_label

MIN_PRODUCTION_SECRET_BYTES = 32
CONTAINER_SECRETS_DIR = Path("/run/secrets")
REPOSITORY_DEMO_API_KEYS = frozenset(
    {
        "local-development-api-key",
        "local-luna-public-demo-api-key-not-for-production",
    }
)


def _secret_requires_rotation(secret: str) -> bool:
    """Return whether secret material is unsuitable for a shared deployment."""

    normalized = secret.casefold()
    return (
        secret != secret.strip()
        or "\ufeff" in secret
        or len(secret.encode("utf-8")) < MIN_PRODUCTION_SECRET_BYTES
        or "change-me" in normalized
        or normalized.startswith(("local-", "example-", "test-"))
    )


def _api_key_requires_rotation(secret: str) -> bool:
    """Reject source-known, ambiguous, or weak shared API credentials."""

    return (
        _secret_requires_rotation(secret)
        or secret in REPOSITORY_DEMO_API_KEYS
        or any(not 33 <= ord(character) <= 126 for character in secret)
    )


def _uri_host(host: str) -> str:
    """Wrap raw IPv6 literals while leaving DNS names and bracketed hosts intact."""

    if ":" in host and not host.startswith("["):
        return f"[{host}]"
    return host


def _build_database_url(settings: "Settings") -> str:
    username = quote(settings.postgres_user, safe="")
    password = quote(settings.postgres_password.get_secret_value(), safe="")
    database = quote(settings.postgres_db, safe="")
    host = _uri_host(settings.postgres_host)
    return f"postgresql+asyncpg://{username}:{password}@{host}:{settings.postgres_port}/{database}"


def _build_rabbitmq_url(settings: "Settings") -> str:
    username = quote(settings.rabbitmq_user, safe="")
    password = quote(settings.rabbitmq_password.get_secret_value(), safe="")
    host = _uri_host(settings.rabbitmq_host)
    if settings.rabbitmq_vhost == "/":
        vhost_path = "/"
    else:
        vhost_path = f"/{quote(settings.rabbitmq_vhost.lstrip('/'), safe='')}"
    return f"amqp://{username}:{password}@{host}:{settings.rabbitmq_port}{vhost_path}"


class Utf8SecretsSettingsSource(SecretsSettingsSource):
    """Load file-backed settings as deterministic, strict UTF-8 on every host."""

    def get_field_value(
        self,
        field: FieldInfo,
        field_name: str,
    ) -> tuple[Any, str, bool]:
        for field_key, env_name, value_is_complex in self._extract_field_info(
            field,
            field_name,
        ):
            for secrets_path in reversed(self.secrets_paths):
                path = self.find_case_path(secrets_path, env_name, self.case_sensitive)
                if path is None:
                    continue
                if path.is_file():
                    return (
                        path.read_text(encoding="utf-8-sig").strip(),
                        field_key,
                        value_is_complex,
                    )
                warnings.warn(
                    f'attempted to load secret file "{path}" but found a '
                    f"{path_type_label(path)} instead.",
                    stacklevel=4,
                )

        return None, field_key, value_is_complex


class Settings(BaseSettings):
    """Configuration shared by the API and worker processes."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        frozen=True,
        populate_by_name=True,
        secrets_dir=(CONTAINER_SECRETS_DIR if CONTAINER_SECRETS_DIR.is_dir() else None),
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        configured = cast(SecretsSettingsSource, file_secret_settings)
        utf8_file_secrets = Utf8SecretsSettingsSource(
            settings_cls,
            secrets_dir=configured.secrets_dir,
            case_sensitive=configured.case_sensitive,
            env_prefix=configured.env_prefix,
            env_prefix_target=configured.env_prefix_target,
            env_ignore_empty=configured.env_ignore_empty,
            env_parse_none_str=configured.env_parse_none_str,
            env_parse_enums=configured.env_parse_enums,
        )
        return init_settings, env_settings, dotenv_settings, utf8_file_secrets

    app_env: Literal["local", "test", "staging", "production"] = "local"
    service_role: Literal["all", "api", "consumer", "migration"] = "all"
    database_url: str = ""
    postgres_user: str = Field(default="payments", min_length=1)
    postgres_password: SecretStr = SecretStr("payments")
    postgres_host: str = Field(default="postgres", min_length=1)
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_db: str = Field(default="payments", min_length=1)

    api_key: SecretStr = SecretStr("local-development-api-key")
    rabbitmq_url: str = ""
    rabbitmq_user: str = Field(default="payments", min_length=1)
    rabbitmq_password: SecretStr = SecretStr("payments")
    rabbitmq_host: str = Field(default="rabbitmq", min_length=1)
    rabbitmq_port: int = Field(default=5672, ge=1, le=65535)
    rabbitmq_vhost: str = Field(default="/", min_length=1)

    webhook_secret: SecretStr = Field(
        default=SecretStr("local-development-webhook-secret"),
        validation_alias=AliasChoices("WEBHOOK_SIGNING_SECRET", "WEBHOOK_SECRET"),
    )

    outbox_batch_size: int = Field(default=50, ge=1, le=1000)
    outbox_poll_seconds: float = Field(default=0.5, gt=0, le=60)
    outbox_retention_hours: int = Field(default=168, ge=1, le=8760)
    outbox_cleanup_interval_seconds: float = Field(default=3600, gt=0, le=86400)
    outbox_cleanup_batch_size: int = Field(default=1000, ge=1, le=10000)
    outbox_max_pending_rows: int = Field(default=100000, ge=1, le=10000000)
    outbox_max_pending_bytes: int = Field(default=268435456, ge=1024, le=1099511627776)
    outbox_capacity_retry_after_seconds: int = Field(default=5, ge=1, le=3600)
    max_request_body_bytes: int = Field(default=65536, ge=1024, le=1048576)
    request_body_read_timeout_seconds: float = Field(default=10.0, gt=0, le=120)
    max_incomplete_body_requests: int = Field(default=100, ge=1, le=10000)
    max_attempts: int = Field(default=3, ge=3, le=3)
    webhook_connect_timeout_seconds: float = Field(default=2.0, gt=0, le=60)
    webhook_read_timeout_seconds: float = Field(default=8.0, gt=0, le=120)
    webhook_total_timeout_seconds: float = Field(default=8.0, gt=0, le=120)
    allow_insecure_webhooks: bool = False
    log_level: Literal["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"] = "INFO"

    otel_tracing_enabled: bool = False
    otel_exporter_otlp_traces_endpoint: str = ""
    otel_trace_sample_ratio: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        validation_alias=AliasChoices(
            "OTEL_TRACE_SAMPLE_RATIO",
            "OTEL_TRACES_SAMPLER_ARG",
        ),
    )
    otel_export_timeout_seconds: float = Field(default=3.0, gt=0, le=30)

    @field_validator("database_url")
    @classmethod
    def require_async_postgresql(cls, value: str) -> str:
        if not value:
            return value
        if not value.startswith("postgresql+asyncpg://"):
            raise ValueError("DATABASE_URL must use the installed asyncpg PostgreSQL driver")
        return value

    @field_validator("log_level", mode="before")
    @classmethod
    def normalize_log_level(cls, value: object) -> object:
        return value.upper() if isinstance(value, str) else value

    @field_validator("rabbitmq_url")
    @classmethod
    def require_amqp(cls, value: str) -> str:
        if value and not value.startswith(("amqp://", "amqps://")):
            raise ValueError("RABBITMQ_URL must use AMQP or AMQPS")
        return value

    @field_validator("otel_exporter_otlp_traces_endpoint")
    @classmethod
    def require_safe_otlp_endpoint(cls, value: str) -> str:
        if not value:
            return value
        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("OTLP traces endpoint must use HTTP or HTTPS")
        if parsed.username is not None or parsed.password is not None:
            raise ValueError("OTLP traces endpoint must not contain credentials")
        if parsed.query or parsed.fragment:
            raise ValueError("OTLP traces endpoint must not contain query or fragment")
        return value

    @field_validator(
        "api_key",
        "webhook_secret",
        "postgres_password",
        "rabbitmq_password",
    )
    @classmethod
    def require_non_empty_secret(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value():
            raise ValueError("secret must not be empty")
        return value

    @model_validator(mode="after")
    def build_connection_urls(self) -> "Settings":
        """Build encoded local DSNs unless an external deployment supplied one."""

        if not self.database_url:
            object.__setattr__(self, "database_url", _build_database_url(self))
        if not self.rabbitmq_url:
            object.__setattr__(self, "rabbitmq_url", _build_rabbitmq_url(self))
        return self

    @model_validator(mode="after")
    def validate_secret_policy(self) -> "Settings":
        api_key = self.api_key.get_secret_value()
        webhook_secret = self.webhook_secret.get_secret_value()
        if self.service_role == "all" and api_key == webhook_secret:
            raise ValueError("API_KEY and webhook secret must be different")
        if (
            self.app_env == "staging"
            and self.service_role in {"all", "api"}
            and _api_key_requires_rotation(api_key)
        ):
            raise ValueError(
                "API_KEY must be explicitly configured with at least "
                f"{MIN_PRODUCTION_SECRET_BYTES} random bytes encoded as printable ASCII "
                "in staging"
            )
        if (
            self.app_env == "staging"
            and self.service_role in {"all", "consumer"}
            and _secret_requires_rotation(webhook_secret)
        ):
            raise ValueError(
                "webhook secret must be explicitly configured with at least "
                f"{MIN_PRODUCTION_SECRET_BYTES} random bytes in staging"
            )
        if self.app_env == "production":
            if self.allow_insecure_webhooks:
                raise ValueError("insecure webhooks cannot be enabled in production")
            if self.service_role in {"all", "api"} and _api_key_requires_rotation(api_key):
                raise ValueError(
                    "API_KEY must be explicitly configured with at least "
                    f"{MIN_PRODUCTION_SECRET_BYTES} random bytes encoded as printable ASCII "
                    "in production"
                )
            required_secrets: list[tuple[str, str]] = []
            if self.service_role in {"all", "consumer"}:
                required_secrets.append(("webhook secret", webhook_secret))
            if self.service_role in {"all", "api", "consumer", "migration"}:
                required_secrets.append(
                    (
                        "PostgreSQL password",
                        unquote(urlsplit(self.database_url).password or ""),
                    )
                )
            if self.service_role in {"all", "consumer"}:
                required_secrets.append(
                    (
                        "RabbitMQ password",
                        unquote(urlsplit(self.rabbitmq_url).password or ""),
                    )
                )
            for name, secret in required_secrets:
                if _secret_requires_rotation(secret):
                    raise ValueError(
                        f"{name} must be explicitly configured with at least "
                        f"{MIN_PRODUCTION_SECRET_BYTES} random bytes in production"
                    )
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the immutable process configuration."""

    return Settings()
