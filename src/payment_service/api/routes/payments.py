"""Payment HTTP endpoints."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, Request, Response, status
from opentelemetry import trace

from payment_service.api.dependencies import ApiKeyDep, PaymentServiceDep
from payment_service.db.models import Payment
from payment_service.schemas.errors import ErrorResponse
from payment_service.schemas.payments import (
    PaymentAccepted,
    PaymentCreate,
    PaymentDetail,
    WebhookState,
)

router = APIRouter(prefix="/api/v1/payments", tags=["payments"])


def _detail(payment: Payment) -> PaymentDetail:
    return PaymentDetail(
        id=payment.id,
        amount=payment.amount,
        currency=payment.currency,
        description=payment.description,
        metadata=payment.metadata_,
        status=payment.status,
        failure_code=payment.failure_code,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
        webhook=WebhookState(
            status=payment.webhook_status,
            attempts=payment.webhook_attempts,
            delivered_at=payment.webhook_delivered_at,
        ),
    )


@router.post(
    "",
    response_model=PaymentAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        401: {"model": ErrorResponse, "description": "Missing or invalid API key"},
        409: {"model": ErrorResponse, "description": "Idempotency conflict"},
        422: {"model": ErrorResponse, "description": "Invalid request or webhook target"},
        503: {"model": ErrorResponse, "description": "Database temporarily unavailable"},
    },
)
async def create_payment(
    payload: PaymentCreate,
    request: Request,
    response: Response,
    service: PaymentServiceDep,
    _api_key: ApiKeyDep,
    idempotency_key: Annotated[
        str,
        Header(alias="Idempotency-Key", min_length=1, max_length=255),
    ],
) -> PaymentAccepted:
    result = await service.create_payment(
        payload,
        idempotency_key=idempotency_key,
        request_id=request.state.request_id,
    )
    span = trace.get_current_span()
    if span.is_recording():
        span.set_attribute("payment.id", str(result.payment.id))
        span.set_attribute("payment.idempotency_replayed", result.replayed)
    response.headers["Location"] = f"/api/v1/payments/{result.payment.id}"
    if result.replayed:
        response.headers["Idempotency-Replayed"] = "true"
    if result.remaining_outbox_rows is not None:
        response.headers["X-Outbox-Remaining-Rows"] = str(result.remaining_outbox_rows)
    if result.remaining_outbox_bytes is not None:
        response.headers["X-Outbox-Remaining-Bytes"] = str(result.remaining_outbox_bytes)
    return PaymentAccepted(
        payment_id=result.payment.id,
        status=result.payment.status,
        created_at=result.payment.created_at,
    )


@router.get(
    "/{payment_id}",
    response_model=PaymentDetail,
    responses={
        401: {"model": ErrorResponse, "description": "Missing or invalid API key"},
        404: {"model": ErrorResponse, "description": "Payment not found"},
        422: {"model": ErrorResponse, "description": "Invalid payment UUID"},
        503: {"model": ErrorResponse, "description": "Database temporarily unavailable"},
    },
)
async def get_payment(
    payment_id: UUID,
    service: PaymentServiceDep,
    _api_key: ApiKeyDep,
) -> PaymentDetail:
    return _detail(await service.get_payment(payment_id))
