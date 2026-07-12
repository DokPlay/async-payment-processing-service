"""Small local-only webhook receiver used by the optional Compose demo profile."""

from __future__ import annotations

import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from urllib.parse import parse_qs, urlsplit

from payment_service.services.webhook_verifier import verify_webhook

MAX_BODY_BYTES = 1_048_576
MAX_TRACKED_EVENTS = 10_000
DEFAULT_SECRET_FILE = Path("/run/secrets/webhook_secret")
_delivery_counts: dict[str, int] = {}
_delivery_counts_lock = Lock()
_signing_secret = ""


def response_statuses(path: str) -> tuple[int, ...]:
    """Read the optional per-event demo response sequence from the URL query."""

    values = parse_qs(urlsplit(path).query).get("statuses", ["204"])
    try:
        statuses = tuple(int(value) for value in values[-1].split(","))
    except ValueError:
        return (400,)
    if not statuses or any(status < 200 or status > 599 for status in statuses):
        return (400,)
    return statuses


def next_delivery_status(event_id: str, statuses: tuple[int, ...]) -> tuple[int, int]:
    """Return the next response for one event while bounding demo-only in-memory state."""

    with _delivery_counts_lock:
        if event_id not in _delivery_counts and len(_delivery_counts) >= MAX_TRACKED_EVENTS:
            del _delivery_counts[next(iter(_delivery_counts))]
        delivery_number = _delivery_counts.get(event_id, 0) + 1
        _delivery_counts[event_id] = delivery_number
    response_status = statuses[min(delivery_number - 1, len(statuses) - 1)]
    return delivery_number, response_status


class DemoWebhookHandler(BaseHTTPRequestHandler):
    """Verify callbacks, print them, and return the configured demo HTTP status."""

    server_version = "LunaDemoWebhook/1.0"

    def do_GET(self) -> None:
        if self.path != "/health":
            self.send_error(HTTPStatus.NOT_FOUND)
            return

        payload = b'{"status":"ok"}\n'
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_POST(self) -> None:
        try:
            content_length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.send_error(HTTPStatus.BAD_REQUEST, "Invalid Content-Length")
            return

        if content_length < 0 or content_length > MAX_BODY_BYTES:
            self.send_error(HTTPStatus.REQUEST_ENTITY_TOO_LARGE)
            return

        body = self.rfile.read(content_length)
        event_id = self.headers.get("X-Webhook-Id", "")
        valid, verification_detail = verify_webhook(
            body=body,
            timestamp=self.headers.get("X-Webhook-Timestamp", ""),
            event_id=event_id,
            signature=self.headers.get("X-Webhook-Signature", ""),
            secret=_signing_secret,
        )
        if not valid:
            print(f"demo-webhook rejected callback: {verification_detail}", flush=True)
            self.send_error(HTTPStatus.UNAUTHORIZED, verification_detail)
            return

        statuses = response_statuses(self.path)
        delivery_number, response_status = next_delivery_status(event_id, statuses)

        try:
            decoded_body = json.dumps(
                json.loads(body),
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            )
        except (UnicodeDecodeError, json.JSONDecodeError):
            decoded_body = body.decode("utf-8", errors="replace")

        print("\n=== Luna Payments demo webhook ===", flush=True)
        print(f"path: {self.path}", flush=True)
        print(f"verification: {verification_detail}", flush=True)
        print(f"delivery_number: {delivery_number}", flush=True)
        print(f"response_status: {response_status}", flush=True)
        for header in (
            "X-Webhook-Id",
            "X-Webhook-Timestamp",
            "X-Webhook-Signature",
            "X-Payment-Id",
            "traceparent",
        ):
            if value := self.headers.get(header):
                print(f"{header}: {value}", flush=True)
        print(decoded_body, flush=True)

        self.send_response(response_status)
        self.end_headers()

    def log_message(self, format_: str, *args: object) -> None:
        print(f"demo-webhook: {format_ % args}", flush=True)


def main() -> None:
    """Start the local receiver on every container interface."""

    global _signing_secret
    secret_file = Path(os.environ.get("DEMO_WEBHOOK_SECRET_FILE", DEFAULT_SECRET_FILE))
    _signing_secret = secret_file.read_text(encoding="utf-8").strip()
    if not _signing_secret:
        raise RuntimeError(f"Demo webhook signing secret is empty: {secret_file}")

    port = int(os.environ.get("DEMO_WEBHOOK_PORT", "9000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), DemoWebhookHandler)  # noqa: S104
    print(f"Demo webhook receiver listening on http://0.0.0.0:{port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
