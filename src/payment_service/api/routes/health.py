"""Liveness and database readiness endpoints."""

from fastapi import APIRouter
from sqlalchemy import text

from payment_service.api.dependencies import SessionDep
from payment_service.schemas.health import HealthResponse

router = APIRouter(prefix="/health", tags=["health"])


@router.get("/live", response_model=HealthResponse)
async def live() -> HealthResponse:
    return HealthResponse()


@router.get("/ready", response_model=HealthResponse)
async def ready(session: SessionDep) -> HealthResponse:
    await session.execute(text("SELECT 1"))
    return HealthResponse()
