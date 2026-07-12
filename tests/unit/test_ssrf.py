import asyncio
import socket

import pytest

from payment_service.services.webhook_sender import (
    UnsafeWebhookURLError,
    WebhookResolutionError,
    parse_webhook_url,
    validate_webhook_target,
    validate_webhook_url_for_creation,
)


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com/hook",
        "https://user:password@example.com/hook",
        "https://example.com/hook#fragment",
        "https://example.com:8443/hook",
        "file:///etc/passwd",
    ],
)
def test_production_url_syntax_is_strict(url: str) -> None:
    with pytest.raises(UnsafeWebhookURLError):
        parse_webhook_url(url)


@pytest.mark.parametrize(
    "url",
    [
        "https://127.0.0.1/webhook",
        "https://224.0.0.1/webhook",
        "https://[ff02::1]/webhook",
        "https://[fec0::1]/webhook",
    ],
)
def test_creation_preflight_rejects_non_unicast_literals_without_dns(url: str) -> None:
    with pytest.raises(UnsafeWebhookURLError, match="public unicast"):
        validate_webhook_url_for_creation(url)


def test_creation_preflight_accepts_a_hostname_without_resolving_it() -> None:
    assert validate_webhook_url_for_creation("https://client.example/webhook") is None


@pytest.mark.asyncio
async def test_every_resolved_address_must_be_public() -> None:
    async def resolver(_: str, __: int) -> tuple[str, ...]:
        return ("93.184.216.34", "127.0.0.1")

    with pytest.raises(UnsafeWebhookURLError, match="public unicast"):
        await validate_webhook_target(
            "https://example.com/hook",
            resolver=resolver,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "10.0.0.1",
        "169.254.169.254",
        "224.0.0.1",
        "::1",
        "fe80::1",
        "ff02::1",
        "fec0::1",
    ],
)
async def test_non_public_unicast_resolver_answers_are_blocked(
    address: str,
) -> None:
    async def resolver(_: str, __: int) -> tuple[str, ...]:
        return (address,)

    with pytest.raises(UnsafeWebhookURLError):
        await validate_webhook_target("https://internal.example/hook", resolver=resolver)


@pytest.mark.asyncio
async def test_local_test_override_explicitly_allows_http_and_loopback() -> None:
    async def resolver(_: str, __: int) -> tuple[str, ...]:
        return ("127.0.0.1",)

    addresses = await validate_webhook_target(
        "http://localhost:8080/hook",
        allow_insecure=True,
        resolver=resolver,
    )

    assert addresses == ("127.0.0.1",)


@pytest.mark.asyncio
async def test_dns_failure_is_a_retryable_resolution_error() -> None:
    async def resolver(_: str, __: int) -> tuple[str, ...]:
        raise socket.gaierror("temporary failure")

    with pytest.raises(WebhookResolutionError):
        await validate_webhook_target("https://example.com/hook", resolver=resolver)


@pytest.mark.asyncio
async def test_dns_resolution_has_a_hard_timeout() -> None:
    async def resolver(_: str, __: int) -> tuple[str, ...]:
        await asyncio.Event().wait()
        return ()

    with pytest.raises(WebhookResolutionError):
        await validate_webhook_target(
            "https://example.com/hook",
            resolver=resolver,
            resolution_timeout_seconds=0.01,
        )
