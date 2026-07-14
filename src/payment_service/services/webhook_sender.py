"""Stable signed webhook delivery with retry classification and SSRF checks."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import ipaddress
import json
import socket
from collections.abc import Awaitable, Callable, Iterable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from threading import BoundedSemaphore
from typing import Any
from urllib.parse import SplitResult, urlsplit, urlunsplit

import httpx
from opentelemetry import trace
from opentelemetry.trace import SpanKind, Status, StatusCode, Tracer

from payment_service.messaging.retry import is_retryable_http_status
from payment_service.observability import inject_trace_context

ResolverResult = Iterable[str]
Resolver = Callable[[str, int], Awaitable[ResolverResult]]
_DNS_RESOLVER_MAX_WORKERS = 4


class UnsafeWebhookURLError(ValueError):
    """The configured URL is not an allowed outbound target."""


class WebhookResolutionError(OSError):
    """The target could not be resolved for this delivery attempt."""


@dataclass(frozen=True, slots=True)
class WebhookRequest:
    body: bytes
    headers: dict[str, str]


@dataclass(frozen=True, slots=True)
class WebhookDeliveryResult:
    delivered: bool
    retryable: bool
    status_code: int | None = None
    error: str | None = None

    @property
    def permanent_failure(self) -> bool:
        return not self.delivered and not self.retryable


def _enum_value(value: Any) -> str:
    return str(getattr(value, "value", value))


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _rfc3339(value: datetime) -> str:
    return _utc(value).isoformat().replace("+00:00", "Z")


def _is_public_unicast(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Return whether an address is safe as a production Internet target."""

    return bool(
        address.is_global
        and not address.is_multicast
        and not address.is_unspecified
        and not address.is_reserved
        and not getattr(address, "is_site_local", False)
    )


def build_webhook_request(
    payment: Any,
    secret: str | bytes,
    *,
    timestamp: datetime | None = None,
) -> WebhookRequest:
    """Build canonical event bytes and their HMAC signature.

    `processed_at` fixes the logical event body. The signed delivery timestamp
    is fresh on each HTTP attempt so receivers can enforce a replay window;
    the event ID and body remain stable for receiver-side deduplication.
    """

    if payment.processed_at is None:
        raise ValueError("terminal payment must have processed_at")
    if payment.webhook_event_id is None:
        raise ValueError("payment must have a stable webhook_event_id")

    status = _enum_value(payment.status)
    event_id = str(payment.webhook_event_id)
    processed_at = _utc(payment.processed_at)
    payload = {
        "api_version": "v1",
        "created_at": _rfc3339(processed_at),
        "data": {
            "payment": {
                "amount": format(payment.amount, ".2f"),
                "currency": _enum_value(payment.currency),
                "id": str(payment.id),
                "processed_at": _rfc3339(processed_at),
                "status": status,
            },
        },
        "id": event_id,
        "type": f"payment.{status}",
    }
    body = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")

    signature_time = _utc(timestamp or datetime.now(UTC))
    timestamp_value = str(int(signature_time.timestamp()))
    signed_payload = b".".join(
        (timestamp_value.encode("ascii"), event_id.encode("ascii"), body),
    )
    secret_bytes = secret.encode("utf-8") if isinstance(secret, str) else secret
    signature = hmac.new(
        secret_bytes,
        signed_payload,
        hashlib.sha256,
    ).hexdigest()
    return WebhookRequest(
        body=body,
        headers={
            "Content-Type": "application/json",
            "X-Payment-Id": str(payment.id),
            "X-Webhook-Id": event_id,
            "X-Webhook-Signature": f"v1={signature}",
            "X-Webhook-Timestamp": timestamp_value,
        },
    )


def parse_webhook_url(
    url: str,
    *,
    allow_insecure: bool = False,
) -> tuple[SplitResult, str, int]:
    """Validate URL syntax and return its hostname and effective port."""

    try:
        parsed = urlsplit(url)
        port = parsed.port
    except (TypeError, ValueError) as exc:
        raise UnsafeWebhookURLError("malformed webhook URL") from exc

    if parsed.scheme not in {"http", "https"}:
        raise UnsafeWebhookURLError("webhook URL must use HTTP or HTTPS")
    if not allow_insecure and parsed.scheme != "https":
        raise UnsafeWebhookURLError("production webhooks must use HTTPS")
    if parsed.username is not None or parsed.password is not None:
        raise UnsafeWebhookURLError("webhook URL must not contain userinfo")
    if parsed.fragment:
        raise UnsafeWebhookURLError("webhook URL must not contain a fragment")
    if not parsed.hostname:
        raise UnsafeWebhookURLError("webhook URL must contain a hostname")
    if any(char.isspace() for char in url):
        raise UnsafeWebhookURLError("webhook URL must not contain whitespace")

    try:
        hostname = parsed.hostname.encode("idna").decode("ascii").rstrip(".")
    except UnicodeError as exc:
        raise UnsafeWebhookURLError("invalid webhook hostname") from exc
    if not hostname:
        raise UnsafeWebhookURLError("webhook URL must contain a hostname")

    effective_port = port or (443 if parsed.scheme == "https" else 80)
    if not allow_insecure and effective_port != 443:
        raise UnsafeWebhookURLError("production webhook port must be 443")
    return parsed, hostname, effective_port


def validate_webhook_url_for_creation(
    url: str,
    *,
    allow_insecure: bool = False,
) -> None:
    """Perform a pure URL preflight suitable for request validation.

    This catches unsafe schemes, authority syntax, ports, and literal private
    addresses without performing I/O. Hostnames must still be resolved and
    pinned immediately before delivery because DNS answers can change after a
    payment is created.
    """

    _, hostname, _ = parse_webhook_url(url, allow_insecure=allow_insecure)
    try:
        literal_address = ipaddress.ip_address(hostname.split("%", 1)[0])
    except ValueError:
        return
    if not allow_insecure and not _is_public_unicast(literal_address):
        raise UnsafeWebhookURLError("webhook target is not a public unicast address")


def _resolve_hostname(hostname: str, port: int) -> tuple[str, ...]:
    records = socket.getaddrinfo(
        hostname,
        port,
        type=socket.SOCK_STREAM,
    )
    # Preserve resolver/OS preference order and remove duplicates.
    return tuple(dict.fromkeys(str(record[4][0]) for record in records))


class _BoundedResolverPool:
    """Isolate blocking DNS work and refuse backlog beyond worker capacity."""

    def __init__(self, max_workers: int) -> None:
        self._capacity = BoundedSemaphore(max_workers)
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="webhook-dns",
        )

    async def resolve(self, hostname: str, port: int) -> tuple[str, ...]:
        if not self._capacity.acquire(blocking=False):
            raise WebhookResolutionError("webhook resolver capacity unavailable")

        try:
            worker = self._executor.submit(_resolve_hostname, hostname, port)
        except RuntimeError as exc:
            self._capacity.release()
            raise WebhookResolutionError("webhook resolver unavailable") from exc

        worker.add_done_callback(self._release_capacity)
        try:
            # The waiter may time out, but the worker keeps its admission slot
            # until the blocking resolver call itself has actually finished.
            return await asyncio.shield(asyncio.wrap_future(worker))
        except socket.gaierror as exc:
            raise WebhookResolutionError("webhook hostname resolution failed") from exc

    def _release_capacity(self, _: Future[tuple[str, ...]]) -> None:
        self._capacity.release()


_DNS_RESOLVER_POOL = _BoundedResolverPool(_DNS_RESOLVER_MAX_WORKERS)


async def _default_resolver(hostname: str, port: int) -> tuple[str, ...]:
    return await _DNS_RESOLVER_POOL.resolve(hostname, port)


async def validate_webhook_target(
    url: str,
    *,
    allow_insecure: bool = False,
    resolver: Resolver = _default_resolver,
    resolution_timeout_seconds: float = 2.0,
) -> tuple[str, ...]:
    """Resolve every A/AAAA result and reject non-public production targets."""

    validate_webhook_url_for_creation(url, allow_insecure=allow_insecure)
    _, hostname, port = parse_webhook_url(url, allow_insecure=allow_insecure)
    try:
        async with asyncio.timeout(resolution_timeout_seconds):
            resolved = await resolver(hostname, port)
        addresses = tuple(dict.fromkeys(resolved))
    except UnsafeWebhookURLError:
        raise
    except (OSError, socket.gaierror) as exc:
        raise WebhookResolutionError("webhook hostname resolution failed") from exc

    if not addresses:
        raise WebhookResolutionError("webhook hostname has no A/AAAA records")

    normalized_addresses: list[str] = []
    for raw_address in addresses:
        try:
            address = ipaddress.ip_address(raw_address.split("%", 1)[0])
        except ValueError as exc:
            raise WebhookResolutionError("resolver returned an invalid address") from exc
        if not allow_insecure and not _is_public_unicast(address):
            raise UnsafeWebhookURLError(
                "webhook hostname does not resolve exclusively to public unicast addresses",
            )
        normalized = str(address)
        if normalized not in normalized_addresses:
            normalized_addresses.append(normalized)
    return tuple(normalized_addresses)


def _format_authority(host: str, port: int, scheme: str) -> str:
    host_part = f"[{host}]" if ":" in host else host
    default_port = 443 if scheme == "https" else 80
    return host_part if port == default_port else f"{host_part}:{port}"


def _build_pinned_url(parsed: SplitResult, address: str, port: int) -> str:
    """Replace only the authority host with a previously approved IP address."""

    path = parsed.path or "/"
    return urlunsplit(
        (
            parsed.scheme,
            _format_authority(address, port, parsed.scheme),
            path,
            parsed.query,
            "",
        ),
    )


class WebhookSender:
    """Reusable async webhook client.

    Redirects and environment proxies are disabled. The response body is never
    buffered: only the status code participates in delivery classification.
    """

    def __init__(
        self,
        *,
        secret: str | bytes,
        allow_insecure: bool = False,
        connect_timeout_seconds: float = 2.0,
        read_timeout_seconds: float = 7.0,
        total_timeout_seconds: float = 10.0,
        client: httpx.AsyncClient | None = None,
        resolver: Resolver = _default_resolver,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        tracer: Tracer | None = None,
    ) -> None:
        self._secret = secret
        self._allow_insecure = allow_insecure
        self._resolver = resolver
        self._resolution_timeout_seconds = connect_timeout_seconds
        self._total_timeout_seconds = total_timeout_seconds
        self._clock = clock
        self._tracer = tracer or trace.get_tracer(__name__)
        self._owns_client = client is None
        timeout = httpx.Timeout(
            total_timeout_seconds,
            connect=connect_timeout_seconds,
            read=read_timeout_seconds,
            write=read_timeout_seconds,
            pool=connect_timeout_seconds,
        )
        self._client = client or httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=False,
            trust_env=False,
            http2=False,
            limits=httpx.Limits(max_keepalive_connections=0),
        )

    async def __aenter__(self) -> WebhookSender:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def send(self, payment: Any) -> WebhookDeliveryResult:
        try:
            async with asyncio.timeout(self._total_timeout_seconds):
                return await self._send_with_deadline(payment)
        except UnsafeWebhookURLError as exc:
            return WebhookDeliveryResult(
                delivered=False,
                retryable=False,
                error=str(exc),
            )
        except WebhookResolutionError as exc:
            return WebhookDeliveryResult(
                delivered=False,
                retryable=True,
                error=str(exc),
            )
        except TimeoutError:
            return WebhookDeliveryResult(
                delivered=False,
                retryable=True,
                error="WebhookTotalTimeout",
            )

    async def _send_with_deadline(self, payment: Any) -> WebhookDeliveryResult:
        """Try every approved DNS answer inside the caller's total deadline."""

        parsed, hostname, port = parse_webhook_url(
            payment.webhook_url,
            allow_insecure=self._allow_insecure,
        )
        addresses = await validate_webhook_target(
            payment.webhook_url,
            allow_insecure=self._allow_insecure,
            resolver=self._resolver,
            resolution_timeout_seconds=self._resolution_timeout_seconds,
        )

        webhook = build_webhook_request(
            payment,
            self._secret,
            timestamp=self._clock(),
        )
        # Manual instrumentation is deliberate: generic HTTP client
        # instrumentation may record url.full, including merchant-controlled
        # query values. Only low-risk, bounded attributes are emitted here.
        with self._tracer.start_as_current_span(
            "POST webhook",
            kind=SpanKind.CLIENT,
            attributes={
                "http.request.method": "POST",
                "server.address": hostname,
                "server.port": port,
                "url.scheme": parsed.scheme,
            },
        ) as span:
            outbound_headers = dict(webhook.headers)
            inject_trace_context(outbound_headers)
            last_transport_error: str | None = None
            for address_index, address in enumerate(addresses):
                pinned_url = _build_pinned_url(parsed, address, port)
                request = self._client.build_request(
                    "POST",
                    pinned_url,
                    content=webhook.body,
                    headers=outbound_headers,
                )
                request.headers["Host"] = _format_authority(hostname, port, parsed.scheme)
                # httpcore connects to the approved IP from ``pinned_url`` but
                # performs TLS with the original hostname, preserving SNI and
                # certificate validation without another DNS lookup.
                request.extensions["sni_hostname"] = hostname
                try:
                    response = await self._client.send(
                        request,
                        stream=True,
                        follow_redirects=False,
                    )
                    try:
                        status_code = response.status_code
                    finally:
                        await response.aclose()
                except (httpx.TimeoutException, httpx.TransportError) as exc:
                    last_transport_error = type(exc).__name__
                    span.add_event(
                        "webhook.address_failed",
                        attributes={
                            "server.address_index": address_index,
                            "error.type": last_transport_error,
                        },
                    )
                    continue

                span.set_attribute("http.response.status_code", status_code)
                if not 200 <= status_code <= 299:
                    span.set_attribute("error.type", str(status_code))
                    span.set_status(Status(StatusCode.ERROR, f"HTTP {status_code}"))

                if 200 <= status_code <= 299:
                    return WebhookDeliveryResult(
                        delivered=True,
                        retryable=False,
                        status_code=status_code,
                    )
                return WebhookDeliveryResult(
                    delivered=False,
                    retryable=is_retryable_http_status(status_code),
                    status_code=status_code,
                    error=f"webhook returned HTTP {status_code}",
                )

            error_type = last_transport_error or "WebhookTransportError"
            span.set_attribute("error.type", error_type)
            span.set_status(Status(StatusCode.ERROR, error_type))
            return WebhookDeliveryResult(
                delivered=False,
                retryable=True,
                error=error_type,
            )
