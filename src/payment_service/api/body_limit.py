"""Early ASGI request-body limit for fixed-length and streamed uploads."""

from __future__ import annotations

import asyncio
import json
from threading import Lock

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from payment_service.api.request_id import normalize_request_id


def _declared_content_length(scope: Scope) -> int | None:
    for raw_name, raw_value in scope.get("headers", ()):
        if raw_name.lower() != b"content-length":
            continue
        try:
            value = int(raw_value.decode("ascii"))
        except (UnicodeDecodeError, ValueError):
            return None
        return value if value >= 0 else None
    return None


async def _send_error(
    scope: Scope,
    send: Send,
    *,
    status: int,
    code: str,
    message: str,
    extra_headers: tuple[tuple[bytes, bytes], ...] = (),
) -> None:
    state = scope.get("state")
    request_id = state.get("request_id") if isinstance(state, dict) else None
    request_id = normalize_request_id(request_id)
    if isinstance(state, dict):
        state["request_id"] = request_id
    content = json.dumps(
        {
            "error": {
                "code": code,
                "message": message,
                "request_id": str(request_id),
            }
        },
        separators=(",", ":"),
    ).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(content)).encode("ascii")),
                (b"x-request-id", request_id.encode("ascii")),
                *extra_headers,
            ],
        }
    )
    await send({"type": "http.response.body", "body": content})


async def _send_too_large(scope: Scope, send: Send) -> None:
    await _send_error(
        scope,
        send,
        status=413,
        code="request_too_large",
        message="Request body exceeds the configured limit",
    )


async def _send_request_timeout(scope: Scope, send: Send) -> None:
    await _send_error(
        scope,
        send,
        status=408,
        code="request_timeout",
        message="Request body was not completed within the configured deadline",
        extra_headers=((b"connection", b"close"),),
    )


async def _send_at_capacity(scope: Scope, send: Send) -> None:
    await _send_error(
        scope,
        send,
        status=503,
        code="request_body_capacity_exceeded",
        message="Too many incomplete request bodies",
        extra_headers=((b"retry-after", b"1"), (b"connection", b"close")),
    )


class RequestBodyLimitMiddleware:
    """Bound request-body bytes, elapsed read time, and incomplete concurrency."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        max_body_bytes: int,
        body_read_timeout_seconds: float = 10.0,
        max_incomplete_body_requests: int = 100,
    ) -> None:
        if max_body_bytes < 1:
            raise ValueError("max_body_bytes must be positive")
        if body_read_timeout_seconds <= 0:
            raise ValueError("body_read_timeout_seconds must be positive")
        if max_incomplete_body_requests < 1:
            raise ValueError("max_incomplete_body_requests must be positive")
        self._app = app
        self._max_body_bytes = max_body_bytes
        self._body_read_timeout_seconds = body_read_timeout_seconds
        self._max_incomplete_body_requests = max_incomplete_body_requests
        self._active_body_reads = 0
        self._body_slot_lock = Lock()

    def _try_reserve_body_slot(self) -> bool:
        with self._body_slot_lock:
            if self._active_body_reads >= self._max_incomplete_body_requests:
                return False
            self._active_body_reads += 1
            return True

    def _release_body_slot(self) -> None:
        with self._body_slot_lock:
            self._active_body_reads -= 1

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        declared = _declared_content_length(scope)
        if declared is not None and declared > self._max_body_bytes:
            await _send_too_large(scope, send)
            return

        if not self._try_reserve_body_slot():
            await _send_at_capacity(scope, send)
            return

        buffered_body = bytearray()
        disconnected = False
        try:
            try:
                async with asyncio.timeout(self._body_read_timeout_seconds):
                    while True:
                        message = await receive()
                        if message["type"] == "http.request":
                            body = message.get("body", b"")
                            if len(buffered_body) + len(body) > self._max_body_bytes:
                                await _send_too_large(scope, send)
                                return
                            buffered_body.extend(body)
                            if not message.get("more_body", False):
                                break
                        elif message["type"] == "http.disconnect":
                            disconnected = True
                            break
            except TimeoutError:
                await _send_request_timeout(scope, send)
                return
        finally:
            self._release_body_slot()

        replayed = False

        async def replay_receive() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                if disconnected:
                    return {"type": "http.disconnect"}
                return {
                    "type": "http.request",
                    "body": bytes(buffered_body),
                    "more_body": False,
                }
            return await receive()

        await self._app(scope, replay_receive, send)


__all__ = ["RequestBodyLimitMiddleware"]
