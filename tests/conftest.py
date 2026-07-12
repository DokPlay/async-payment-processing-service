from __future__ import annotations

import os
import threading
from collections import deque
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx
import pytest
from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _environment_value(integration_name: str, app_name: str, default: str) -> str:
    if value := os.getenv(integration_name) or os.getenv(app_name):
        return value
    env_path = PROJECT_ROOT / ".env"
    if env_path.exists() and (value := dotenv_values(env_path).get(app_name)):
        return value
    return default


@dataclass(frozen=True, slots=True)
class RecordedWebhook:
    path: str
    headers: dict[str, str]
    body: bytes


class WebhookRecorder:
    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._events: list[RecordedWebhook] = []
        self._statuses: deque[int] = deque([204])
        self._fallback_status = 204
        recorder = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                with recorder._condition:
                    recorder._events.append(
                        RecordedWebhook(
                            path=self.path,
                            headers={key.lower(): value for key, value in self.headers.items()},
                            body=body,
                        )
                    )
                    status = (
                        recorder._statuses.popleft()
                        if recorder._statuses
                        else recorder._fallback_status
                    )
                    recorder._condition.notify_all()
                self.send_response(status)
                self.end_headers()

            def log_message(self, *_: object) -> None:
                return

        self._server = ThreadingHTTPServer(("0.0.0.0", 0), Handler)  # noqa: S104
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="integration-webhook-recorder",
            daemon=True,
        )
        self._thread.start()

    @property
    def events(self) -> tuple[RecordedWebhook, ...]:
        with self._condition:
            return tuple(self._events)

    def configure(self, *statuses: int) -> None:
        if not statuses or any(not 100 <= status <= 599 for status in statuses):
            raise ValueError("at least one valid HTTP status is required")
        with self._condition:
            self._statuses = deque(statuses)
            self._fallback_status = statuses[-1]

    def url(self, path: str = "/webhooks/payments") -> str:
        port = int(self._server.server_address[1])
        return f"http://host.docker.internal:{port}/{path.lstrip('/')}"

    def wait_for(self, count: int, timeout: float) -> bool:
        with self._condition:
            return self._condition.wait_for(lambda: len(self._events) >= count, timeout=timeout)

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


@pytest.fixture
def integration_base_url() -> str:
    return os.getenv("INTEGRATION_BASE_URL", "http://127.0.0.1:8000")


@pytest.fixture
def integration_api_key() -> str:
    return _environment_value(
        "INTEGRATION_API_KEY",
        "API_KEY",
        "local-api-key-change-me",
    )


@pytest.fixture
def integration_webhook_secret() -> str:
    return _environment_value(
        "INTEGRATION_WEBHOOK_SECRET",
        "WEBHOOK_SIGNING_SECRET",
        "local-webhook-secret-change-me-at-least-32-bytes",
    )


@pytest.fixture
def integration_postgres_user() -> str:
    return _environment_value("INTEGRATION_POSTGRES_USER", "POSTGRES_USER", "payments")


@pytest.fixture
def integration_postgres_database() -> str:
    return _environment_value("INTEGRATION_POSTGRES_DB", "POSTGRES_DB", "payments")


@pytest.fixture
def webhook_recorder() -> Iterator[WebhookRecorder]:
    recorder = WebhookRecorder()
    try:
        yield recorder
    finally:
        recorder.close()


@pytest.fixture
async def integration_client(
    integration_base_url: str,
    integration_api_key: str,
) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        base_url=integration_base_url,
        headers={"X-API-Key": integration_api_key},
        timeout=10,
    ) as client:
        yield client
