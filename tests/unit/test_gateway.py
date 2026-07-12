from uuid import UUID

import pytest

from payment_service.domain.enums import PaymentStatus
from payment_service.services.fake_gateway import FakePaymentGateway, gateway_profile


@pytest.mark.asyncio
async def test_gateway_is_deterministic_and_uses_async_delay() -> None:
    delays: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        delays.append(seconds)

    payment_id = UUID("2c48c6c4-47ae-4ad2-8fb4-c70cdb268e53")
    gateway = FakePaymentGateway(sleep=fake_sleep)

    first = await gateway.process(payment_id)
    second = await gateway.process(payment_id)
    profile = gateway_profile(payment_id)

    assert first == second == profile.result
    assert delays == [profile.delay_seconds, profile.delay_seconds]
    assert 2 <= profile.delay_seconds <= 5


def test_gateway_has_reproducible_success_and_business_decline_profiles() -> None:
    profiles = [gateway_profile(UUID(int=index)) for index in range(1, 1001)]
    succeeded = sum(profile.result.status == PaymentStatus.SUCCEEDED for profile in profiles)
    failed = [profile for profile in profiles if profile.result.status == PaymentStatus.FAILED]

    # SHA-256 bucket selection should stay close to the specified 90/10 split.
    assert 850 <= succeeded <= 950
    assert failed
    assert all(profile.result.failure_code == "gateway_declined" for profile in failed)
