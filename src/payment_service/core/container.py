"""Composition root for request-facing dependencies."""

from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from payment_service.core.config import Settings, get_settings
from payment_service.db.session import async_session_factory, engine


@dataclass(frozen=True, slots=True)
class ApplicationContainer:
    settings: Settings
    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]


def create_container(
    *,
    settings: Settings | None = None,
    database_engine: AsyncEngine | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> ApplicationContainer:
    """Build the application dependency graph with optional test overrides."""

    resolved_settings = settings or get_settings()
    resolved_engine = database_engine or engine
    resolved_factory = session_factory or async_session_factory
    return ApplicationContainer(
        settings=resolved_settings,
        engine=resolved_engine,
        session_factory=resolved_factory,
    )
