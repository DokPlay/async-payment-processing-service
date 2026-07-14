from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from pydantic import ValidationError

from payment_service.api.body_limit import RequestBodyLimitMiddleware
from payment_service.core.config import Settings

Message = dict[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]


def http_scope(*, headers: list[tuple[bytes, bytes]] | None = None) -> Message:
    return {
        "type": "http",
        "asgi": {"version": "3.0"},
        "method": "POST",
        "path": "/api/v1/payments",
        "headers": headers or [],
        "state": {},
    }


def middleware(
    downstream: Callable[[Message, Receive, Send], Awaitable[None]],
    *,
    timeout: float = 0.05,
    capacity: int = 2,
    max_body_bytes: int = 64,
) -> RequestBodyLimitMiddleware:
    return RequestBodyLimitMiddleware(
        downstream,
        max_body_bytes=max_body_bytes,
        body_read_timeout_seconds=timeout,
        max_incomplete_body_requests=capacity,
    )


def recorder(messages: list[Message]) -> Send:
    async def send(message: Message) -> None:
        messages.append(message)

    return send


def response_status(messages: list[Message]) -> int:
    return next(
        message["status"] for message in messages if message["type"] == "http.response.start"
    )


def response_headers(messages: list[Message]) -> dict[bytes, bytes]:
    start = next(message for message in messages if message["type"] == "http.response.start")
    return dict(start["headers"])


def response_error_code(messages: list[Message]) -> str:
    body = next(message["body"] for message in messages if message["type"] == "http.response.body")
    return str(json.loads(body)["error"]["code"])


@pytest.mark.asyncio
async def test_stalled_body_hits_total_deadline_before_downstream() -> None:
    downstream_calls = 0
    receive_calls = 0
    blocker = asyncio.Event()
    sent: list[Message] = []

    async def downstream(_scope: Message, _receive: Receive, _send: Any) -> None:
        nonlocal downstream_calls
        downstream_calls += 1

    async def receive() -> Message:
        nonlocal receive_calls
        receive_calls += 1
        if receive_calls == 1:
            return {"type": "http.request", "body": b"x", "more_body": True}
        await blocker.wait()
        raise AssertionError("unreachable")

    app = middleware(downstream, timeout=0.02)
    await asyncio.wait_for(app(http_scope(), receive, recorder(sent)), timeout=1.0)

    assert downstream_calls == 0
    assert response_status(sent) == 408
    assert response_error_code(sent) == "request_timeout"
    assert response_headers(sent)[b"connection"] == b"close"


@pytest.mark.asyncio
async def test_trickle_chunks_cannot_reset_total_deadline() -> None:
    downstream_calls = 0
    receive_calls = 0
    sent: list[Message] = []

    async def downstream(_scope: Message, _receive: Receive, _send: Any) -> None:
        nonlocal downstream_calls
        downstream_calls += 1

    async def receive() -> Message:
        nonlocal receive_calls
        receive_calls += 1
        await asyncio.sleep(0)
        return {"type": "http.request", "body": b"x", "more_body": True}

    app = middleware(downstream, timeout=0.02, max_body_bytes=1_000_000)
    await asyncio.wait_for(app(http_scope(), receive, recorder(sent)), timeout=1.0)

    assert receive_calls >= 2
    assert downstream_calls == 0
    assert response_status(sent) == 408


@pytest.mark.asyncio
async def test_complete_body_is_replayed_once_before_deadline() -> None:
    received: list[Message] = []
    sent: list[Message] = []
    chunks = iter(
        [
            {"type": "http.request", "body": b'{"amount":', "more_body": True},
            {"type": "http.request", "body": b"1}", "more_body": False},
        ]
    )

    async def receive() -> Message:
        return next(chunks)

    async def downstream(_scope: Message, replay_receive: Receive, _send: Any) -> None:
        received.append(await replay_receive())

    app = middleware(downstream, timeout=0.5)
    await app(http_scope(), receive, recorder(sent))

    assert received == [{"type": "http.request", "body": b'{"amount":1}', "more_body": False}]
    assert sent == []


@pytest.mark.asyncio
async def test_incomplete_body_capacity_rejects_excess_and_releases_on_cancel() -> None:
    downstream_bodies: list[bytes] = []
    holding = asyncio.Event()
    blocker = asyncio.Event()
    first_calls = 0

    async def downstream(_scope: Message, replay_receive: Receive, _send: Any) -> None:
        message = await replay_receive()
        downstream_bodies.append(message.get("body", b""))

    async def first_receive() -> Message:
        nonlocal first_calls
        first_calls += 1
        if first_calls == 1:
            return {"type": "http.request", "body": b"x", "more_body": True}
        holding.set()
        await blocker.wait()
        raise AssertionError("unreachable")

    async def must_not_receive() -> Message:
        raise AssertionError("over-capacity request body must not be read")

    app = middleware(downstream, timeout=1.0, capacity=1)
    first = asyncio.create_task(app(http_scope(), first_receive, lambda _message: asyncio.sleep(0)))
    try:
        await asyncio.wait_for(holding.wait(), timeout=1.0)
        rejected: list[Message] = []
        await asyncio.wait_for(
            app(http_scope(), must_not_receive, recorder(rejected)),
            timeout=1.0,
        )

        assert response_status(rejected) == 503
        assert response_error_code(rejected) == "request_body_capacity_exceeded"
        assert response_headers(rejected)[b"retry-after"] == b"1"
    finally:
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)

    complete = iter([{"type": "http.request", "body": b"ok", "more_body": False}])

    async def complete_receive() -> Message:
        return next(complete)

    await app(http_scope(), complete_receive, lambda _message: asyncio.sleep(0))
    assert downstream_bodies == [b"ok"]


@pytest.mark.asyncio
async def test_declared_and_streamed_oversize_bodies_still_return_413() -> None:
    downstream_calls = 0

    async def downstream(_scope: Message, _receive: Receive, _send: Any) -> None:
        nonlocal downstream_calls
        downstream_calls += 1

    async def must_not_receive() -> Message:
        raise AssertionError("declared oversize body must not be read")

    app = middleware(downstream, max_body_bytes=4)
    declared_sent: list[Message] = []
    await app(
        http_scope(headers=[(b"content-length", b"5")]),
        must_not_receive,
        recorder(declared_sent),
    )

    streamed_chunks = iter(
        [
            {"type": "http.request", "body": b"123", "more_body": True},
            {"type": "http.request", "body": b"45", "more_body": False},
        ]
    )

    async def streamed_receive() -> Message:
        return next(streamed_chunks)

    streamed_sent: list[Message] = []
    await app(http_scope(), streamed_receive, recorder(streamed_sent))

    assert downstream_calls == 0
    assert response_status(declared_sent) == 413
    assert response_error_code(declared_sent) == "request_too_large"
    assert response_status(streamed_sent) == 413
    assert response_error_code(streamed_sent) == "request_too_large"


@pytest.mark.asyncio
async def test_disconnect_is_replayed_without_timeout_response() -> None:
    received: list[Message] = []
    sent: list[Message] = []

    async def receive() -> Message:
        return {"type": "http.disconnect"}

    async def downstream(_scope: Message, replay_receive: Receive, _send: Any) -> None:
        received.append(await replay_receive())

    app = middleware(downstream)
    await app(http_scope(), receive, recorder(sent))

    assert received == [{"type": "http.disconnect"}]
    assert sent == []


def test_request_body_resource_settings_are_bounded() -> None:
    settings = Settings(_env_file=None)

    assert settings.request_body_read_timeout_seconds == 10.0
    assert settings.max_incomplete_body_requests == 100
    with pytest.raises(ValidationError):
        Settings(_env_file=None, request_body_read_timeout_seconds=0)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, max_incomplete_body_requests=0)
