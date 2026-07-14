"""FastAPI application factory and default ASGI application."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from starlette.middleware.base import RequestResponseEndpoint

from payment_service.api.body_limit import RequestBodyLimitMiddleware
from payment_service.api.errors import install_exception_handlers
from payment_service.api.request_id import normalize_request_id
from payment_service.api.routes.health import router as health_router
from payment_service.api.routes.payments import router as payments_router
from payment_service.core.container import ApplicationContainer, create_container
from payment_service.observability import configure_tracing


def create_app(container: ApplicationContainer | None = None) -> FastAPI:
    resolved_container = container or create_container()
    if resolved_container.settings.service_role not in {"all", "api"}:
        raise RuntimeError("API runtime requires SERVICE_ROLE=api or SERVICE_ROLE=all")
    tracing = configure_tracing(resolved_container.settings)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await resolved_container.engine.dispose()
            await asyncio.to_thread(tracing.shutdown)

    app = FastAPI(
        title="Payment Processing Service",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.container = resolved_container
    app.state.tracing = tracing
    app.add_middleware(
        RequestBodyLimitMiddleware,
        max_body_bytes=resolved_container.settings.max_request_body_bytes,
        body_read_timeout_seconds=(resolved_container.settings.request_body_read_timeout_seconds),
        max_incomplete_body_requests=(resolved_container.settings.max_incomplete_body_requests),
    )

    @app.middleware("http")
    async def request_id_middleware(
        request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        request_id = normalize_request_id(request.headers.get("X-Request-ID"))
        request.state.request_id = request_id
        span = trace.get_current_span()
        if span.is_recording():
            span.set_attribute("app.request_id", request_id)
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response

    install_exception_handlers(app)
    app.include_router(health_router)
    app.include_router(payments_router)
    if tracing.provider is not None:
        SQLAlchemyInstrumentor().instrument(
            engine=resolved_container.engine.sync_engine,
            tracer_provider=tracing.provider,
        )
        FastAPIInstrumentor.instrument_app(
            app,
            tracer_provider=tracing.provider,
            excluded_urls=r".*/health/(live|ready)(?:\?.*)?$",
            exclude_spans=["receive", "send"],
        )
    return app


app = create_app()
