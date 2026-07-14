"""FastAPI dependency providers."""

from collections.abc import AsyncIterator
from contextlib import suppress
from typing import Annotated, cast

from fastapi import Depends, Request
from fastapi.security import APIKeyHeader
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service.core.config import Settings
from payment_service.core.container import ApplicationContainer
from payment_service.core.security import verify_api_key
from payment_service.domain.errors import (
    InvalidWebhookURLError,
    ServiceUnavailableError,
)
from payment_service.services.payment_service import PaymentService
from payment_service.services.webhook_sender import (
    UnsafeWebhookURLError,
    validate_webhook_url_for_creation,
)

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def get_container(request: Request) -> ApplicationContainer:
    return cast(ApplicationContainer, request.app.state.container)


ContainerDep = Annotated[ApplicationContainer, Depends(get_container)]


def get_settings(container: ContainerDep) -> Settings:
    return container.settings


async def require_api_key(
    provided: Annotated[str | None, Depends(api_key_header)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> None:
    verify_api_key(provided, settings.api_key.get_secret_value())


async def get_session(container: ContainerDep) -> AsyncIterator[AsyncSession]:
    async with container.session_factory() as session:
        try:
            yield session
        except Exception as exc:
            # asyncpg can surface resolver/transport failures as bare OSError
            # instances before SQLAlchemy has a chance to wrap them. Translate
            # those failures at the database-session boundary so every API
            # route keeps the documented stable 503 envelope.
            with suppress(Exception):
                await session.rollback()
            if isinstance(exc, OSError):
                raise ServiceUnavailableError from exc
            raise


SessionDep = Annotated[AsyncSession, Depends(get_session)]
SettingsDep = Annotated[Settings, Depends(get_settings)]


async def validate_payment_webhook(url: str, settings: Settings) -> None:
    try:
        validate_webhook_url_for_creation(
            url,
            allow_insecure=settings.allow_insecure_webhooks,
        )
    except UnsafeWebhookURLError as exc:
        raise InvalidWebhookURLError from exc


def get_payment_service(session: SessionDep, settings: SettingsDep) -> PaymentService:
    async def validator(url: str) -> None:
        await validate_payment_webhook(url, settings)

    return PaymentService(
        session,
        webhook_validator=validator,
        max_pending_outbox_rows=settings.outbox_max_pending_rows,
        max_pending_outbox_bytes=settings.outbox_max_pending_bytes,
        capacity_retry_after_seconds=settings.outbox_capacity_retry_after_seconds,
    )


PaymentServiceDep = Annotated[PaymentService, Depends(get_payment_service)]
ApiKeyDep = Annotated[None, Depends(require_api_key)]
