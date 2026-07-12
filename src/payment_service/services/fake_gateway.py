"""Deterministic asynchronous fake payment gateway."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from payment_service.domain.enums import PaymentStatus

Sleep = Callable[[float], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class GatewayResult:
    status: PaymentStatus
    failure_code: str | None = None

    @property
    def succeeded(self) -> bool:
        return self.status == PaymentStatus.SUCCEEDED


@dataclass(frozen=True, slots=True)
class GatewayProfile:
    delay_seconds: int
    result: GatewayResult


def gateway_profile(payment_id: Any) -> GatewayProfile:
    """Derive a reproducible 90/10 result and 2-5 second delay from an ID."""

    digest = hashlib.sha256(str(payment_id).encode("utf-8")).digest()
    bucket = int.from_bytes(digest[:8], byteorder="big") % 100
    delay_seconds = 2 + (digest[8] % 4)
    if bucket < 90:
        result = GatewayResult(PaymentStatus.SUCCEEDED)
    else:
        result = GatewayResult(
            PaymentStatus.FAILED,
            failure_code="gateway_declined",
        )
    return GatewayProfile(delay_seconds=delay_seconds, result=result)


class FakePaymentGateway:
    def __init__(self, *, sleep: Sleep = asyncio.sleep) -> None:
        self._sleep = sleep

    async def process(self, payment_id: Any) -> GatewayResult:
        profile = gateway_profile(payment_id)
        await self._sleep(profile.delay_seconds)
        return profile.result
