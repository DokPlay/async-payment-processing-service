"""Early ASGI request-body limit for fixed-length and streamed uploads."""

from __future__ import annotations

import json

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


async def _send_too_large(scope: Scope, send: Send) -> None:
    state = scope.get("state")
    request_id = state.get("request_id") if isinstance(state, dict) else None
    request_id = normalize_request_id(request_id)
    if isinstance(state, dict):
        state["request_id"] = request_id
    content = json.dumps(
        {
            "error": {
                "code": "request_too_large",
                "message": "Request body exceeds the configured limit",
                "request_id": str(request_id),
            }
        },
        separators=(",", ":"),
    ).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": 413,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(content)).encode("ascii")),
                (b"x-request-id", request_id.encode("ascii")),
            ],
        }
    )
    await send({"type": "http.response.body", "body": content})


class RequestBodyLimitMiddleware:
    """Reject request bytes before JSON parsing, validation, or authentication."""

    def __init__(self, app: ASGIApp, *, max_body_bytes: int) -> None:
        if max_body_bytes < 1:
            raise ValueError("max_body_bytes must be positive")
        self._app = app
        self._max_body_bytes = max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        declared = _declared_content_length(scope)
        if declared is not None and declared > self._max_body_bytes:
            await _send_too_large(scope, send)
            return

        buffered_body = bytearray()
        disconnected = False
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
