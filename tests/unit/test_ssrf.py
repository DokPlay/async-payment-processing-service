import asyncio
import socket
import threading

import pytest

from payment_service.services.webhook_sender import (
    _DNS_RESOLVER_MAX_WORKERS,
    UnsafeWebhookURLError,
    WebhookResolutionError,
    _default_resolver,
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


@pytest.mark.asyncio
async def test_default_resolver_saturation_is_bounded_and_isolated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = threading.Event()
    all_started = threading.Event()
    lock = threading.Lock()
    started = 0
    finished = 0

    def blocking_getaddrinfo(
        hostname: str,
        port: int,
        *,
        type: socket.SocketKind,
    ) -> list[tuple[object, ...]]:
        nonlocal started, finished
        assert hostname == "slow.example"
        assert port == 443
        assert type == socket.SOCK_STREAM
        with lock:
            started += 1
            if started == _DNS_RESOLVER_MAX_WORKERS:
                all_started.set()
        release.wait(timeout=3)
        with lock:
            finished += 1
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]

    monkeypatch.setattr(socket, "getaddrinfo", blocking_getaddrinfo)
    resolutions = [
        asyncio.create_task(
            validate_webhook_target(
                "https://slow.example/hook",
                resolution_timeout_seconds=0.02,
            )
        )
        for _ in range(_DNS_RESOLVER_MAX_WORKERS)
    ]

    try:
        deadline = asyncio.get_running_loop().time() + 1
        while not all_started.is_set():
            if asyncio.get_running_loop().time() >= deadline:
                raise AssertionError("bounded resolver workers did not start")
            await asyncio.sleep(0.005)

        results = await asyncio.gather(*resolutions, return_exceptions=True)
        assert all(isinstance(result, WebhookResolutionError) for result in results)
        with lock:
            assert (started, finished) == (_DNS_RESOLVER_MAX_WORKERS, 0)

        # Saturated DNS work cannot occupy or queue behind the shared executor.
        marker = await asyncio.wait_for(
            asyncio.to_thread(lambda: "default-executor-available"),
            timeout=0.5,
        )
        assert marker == "default-executor-available"

        # The pool has no backlog: another hostile hostname is rejected before
        # it can submit more blocking work.
        with pytest.raises(WebhookResolutionError, match="capacity unavailable"):
            await _default_resolver("other-slow.example", 443)
        with lock:
            assert started == _DNS_RESOLVER_MAX_WORKERS
    finally:
        release.set()
        await asyncio.gather(*resolutions, return_exceptions=True)
        deadline = asyncio.get_running_loop().time() + 1
        while True:
            with lock:
                if finished == _DNS_RESOLVER_MAX_WORKERS:
                    break
            if asyncio.get_running_loop().time() >= deadline:
                raise AssertionError("bounded resolver workers did not finish")
            await asyncio.sleep(0.005)

    def successful_getaddrinfo(
        hostname: str,
        port: int,
        *,
        type: socket.SocketKind,
    ) -> list[tuple[object, ...]]:
        assert hostname == "client.example"
        assert port == 443
        assert type == socket.SOCK_STREAM
        return [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port)),
        ]

    monkeypatch.setattr(socket, "getaddrinfo", successful_getaddrinfo)
    assert await _default_resolver("client.example", 443) == ("93.184.216.34",)
