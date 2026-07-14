from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import shutil
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

pytestmark = pytest.mark.integration
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def payment_payload(webhook_url: str, amount: str = "1250.50") -> dict[str, object]:
    return {
        "amount": amount,
        "currency": "RUB",
        "description": "Compose integration test",
        "metadata": {"suite": "integration"},
        "webhook_url": webhook_url,
    }


def compose(
    *arguments: str,
    stdin: str | None = None,
    timeout_seconds: float = 30,
) -> str:
    docker = shutil.which("docker")
    if docker is None:
        pytest.skip("Docker CLI is unavailable")
    result = subprocess.run(  # noqa: S603
        [docker, "compose", *arguments],
        cwd=PROJECT_ROOT,
        check=True,
        capture_output=True,
        input=stdin,
        text=True,
        timeout=timeout_seconds,
    )
    return result.stdout.strip()


def database_scalar(
    query: str,
    *,
    postgres_user: str,
    postgres_database: str,
    **variables: str,
) -> str:
    variable_arguments = [
        argument for name, value in variables.items() for argument in ("-v", f"{name}={value}")
    ]
    return compose(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        postgres_user,
        "-d",
        postgres_database,
        *variable_arguments,
        "-At",
        "-f",
        "-",
        stdin=query,
    ).splitlines()[-1]


def dlq_count() -> int:
    output = compose(
        "exec",
        "-T",
        "rabbitmq",
        "rabbitmqctl",
        "list_queues",
        "--quiet",
        "name",
        "messages_ready",
    )
    for line in output.splitlines():
        name, count = line.split()
        if name == "payments.dlq":
            return int(count)
    raise AssertionError("payments.dlq was not declared")


def rabbitmq_json(*arguments: str) -> Any:
    output = compose(
        "exec",
        "-T",
        "rabbitmq",
        "rabbitmqctl",
        *arguments,
        "--quiet",
        "--formatter",
        "json",
    )
    return json.loads(output)


def _typed_rabbit_arguments(
    values: list[list[Any]] | dict[str, Any],
) -> dict[str, Any]:
    if isinstance(values, dict):
        return values
    result: dict[str, Any] = {}
    for item in values:
        if len(item) == 3:
            name, _, value = item
        elif len(item) == 2:
            name, value = item
        else:
            raise AssertionError(f"unexpected RabbitMQ argument tuple: {item!r}")
        result[str(name)] = value
    return result


def _rabbit_policy_definition(value: Any) -> dict[str, Any]:
    # RabbitMQ 4.1 emits policy definitions as JSON strings while some CLI
    # versions return an object. Normalize both documented output shapes so the
    # integration assertion checks policy semantics, not formatter trivia.
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, dict):
        raise AssertionError(f"unexpected RabbitMQ policy definition: {value!r}")
    return {str(name): setting for name, setting in value.items()}


async def await_dlq_count(expected: int, timeout_seconds: float = 10) -> int:
    deadline = time.monotonic() + timeout_seconds
    current = 0
    while time.monotonic() < deadline:
        current = await asyncio.to_thread(dlq_count)
        if current >= expected:
            return current
        await asyncio.sleep(0.25)
    raise AssertionError(f"DLQ count did not reach {expected}; current count is {current}")


async def await_payment(
    client: httpx.AsyncClient,
    payment_id: str,
    *,
    webhook_status: str | None = None,
    timeout_seconds: float = 40,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    detail: dict[str, Any] = {}
    while time.monotonic() < deadline:
        response = await client.get(f"/api/v1/payments/{payment_id}")
        assert response.status_code == 200, response.text
        detail = response.json()
        terminal = detail["status"] in {"succeeded", "failed"}
        webhook_done = webhook_status is None or detail["webhook"]["status"] == webhook_status
        if terminal and webhook_done:
            return detail
        await asyncio.sleep(0.4)
    raise AssertionError(f"payment did not reach expected state: {detail}")


async def create_payment(
    client: httpx.AsyncClient,
    webhook_url: str,
    *,
    amount: str = "1250.50",
    key: str | None = None,
    traceparent: str | None = None,
) -> tuple[str, str]:
    idempotency_key = key or f"integration-{uuid.uuid4()}"
    headers = {"Idempotency-Key": idempotency_key}
    if traceparent is not None:
        headers["traceparent"] = traceparent
    response = await client.post(
        "/api/v1/payments",
        headers=headers,
        json=payment_payload(webhook_url, amount),
    )
    assert response.status_code == 202, response.text
    return str(response.json()["payment_id"]), idempotency_key


async def test_health_endpoints_do_not_require_auth(integration_base_url: str) -> None:
    async with httpx.AsyncClient(base_url=integration_base_url, timeout=5) as client:
        live = await client.get("/health/live")
        ready = await client.get("/health/ready")

    assert live.status_code == 200
    assert ready.status_code == 200


def test_rabbitmq_policies_own_ttl_and_dead_letter_configuration() -> None:
    policies = {item["name"]: item for item in rabbitmq_json("list_policies")}
    assert set(policies) >= {
        "payments-main-dlx",
        "payments-retry-1",
        "payments-retry-2",
        "payments-dlq-capacity",
    }
    main_definition = _rabbit_policy_definition(policies["payments-main-dlx"]["definition"])
    retry_one_definition = _rabbit_policy_definition(policies["payments-retry-1"]["definition"])
    retry_two_definition = _rabbit_policy_definition(policies["payments-retry-2"]["definition"])
    dlq_definition = _rabbit_policy_definition(policies["payments-dlq-capacity"]["definition"])
    for policy_name in (
        "payments-main-dlx",
        "payments-retry-1",
        "payments-retry-2",
        "payments-dlq-capacity",
    ):
        assert policies[policy_name]["apply-to"] == "quorum_queues"
    assert main_definition["dead-letter-exchange"] == "payments.dlx"
    assert main_definition["dead-letter-routing-key"] == "payments.dead"
    assert main_definition["dead-letter-strategy"] == "at-least-once"
    assert main_definition["overflow"] == "reject-publish"
    assert isinstance(main_definition["delivery-limit"], int)
    assert main_definition["delivery-limit"] > 3
    assert isinstance(main_definition["max-length-bytes"], int)
    assert main_definition["max-length-bytes"] > 0
    assert isinstance(retry_one_definition["message-ttl"], int)
    assert retry_one_definition["message-ttl"] > 0
    assert retry_two_definition["message-ttl"] == retry_one_definition["message-ttl"] * 2
    for retry_definition in (retry_one_definition, retry_two_definition):
        assert retry_definition["dead-letter-strategy"] == "at-least-once"
        assert retry_definition["overflow"] == "reject-publish"
        assert retry_definition["max-length-bytes"] == main_definition["max-length-bytes"]
    assert dlq_definition["overflow"] == "reject-publish"
    assert isinstance(dlq_definition["max-length-bytes"], int)
    assert dlq_definition["max-length-bytes"] > 0

    queues = {
        item["name"]: item
        for item in rabbitmq_json(
            "list_queues",
            "name",
            "arguments",
            "effective_policy_definition",
            "consumers",
            "type",
        )
    }
    for name in ("payments.new", "payments.retry.1", "payments.retry.2", "payments.dlq"):
        assert queues[name]["type"] == "quorum"
        assert _typed_rabbit_arguments(queues[name]["arguments"]) == {"x-queue-type": "quorum"}
    expected_effective = {
        "payments.new": main_definition,
        "payments.retry.1": retry_one_definition,
        "payments.retry.2": retry_two_definition,
        "payments.dlq": dlq_definition,
    }
    for queue_name, expected_definition in expected_effective.items():
        assert (
            _typed_rabbit_arguments(queues[queue_name]["effective_policy_definition"])
            == expected_definition
        )
    assert queues["payments.new"]["consumers"] == 1

    feature_flags = {
        item["name"]: item["state"] for item in rabbitmq_json("list_feature_flags", "name", "state")
    }
    assert feature_flags["stream_queue"] == "enabled"


async def test_api_key_is_required_before_any_database_write(
    integration_base_url: str,
    integration_postgres_database: str,
    integration_postgres_user: str,
) -> None:
    key = f"unauthorized-{uuid.uuid4()}"
    async with httpx.AsyncClient(base_url=integration_base_url, timeout=5) as client:
        response = await client.post(
            "/api/v1/payments",
            headers={"Idempotency-Key": key},
            json=payment_payload("https://client.example/webhook"),
        )
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "missing_api_key"
    assert (
        database_scalar(
            "SELECT count(*) FROM payments WHERE idempotency_key=:'key';",
            postgres_database=integration_postgres_database,
            postgres_user=integration_postgres_user,
            key=key,
        )
        == "0"
    )


async def test_oversized_body_is_rejected_before_authentication(
    integration_base_url: str,
) -> None:
    async with httpx.AsyncClient(base_url=integration_base_url, timeout=5) as client:
        response = await client.post(
            "/api/v1/payments",
            headers={"Content-Type": "application/json"},
            # Settings caps this knob at 1 MiB, so the probe remains valid
            # even when a deployment overrides the 64 KiB default.
            content=b"x" * (1024 * 1024 + 1),
        )

    assert response.status_code == 413
    assert response.json()["error"]["code"] == "request_too_large"


async def test_create_replay_conflict_get_and_signed_webhook(
    integration_client: httpx.AsyncClient,
    integration_webhook_secret: str,
    webhook_recorder: Any,
) -> None:
    webhook_recorder.configure(204)
    key = f"integration-{uuid.uuid4()}"
    payload = payment_payload(webhook_recorder.url())
    headers = {"Idempotency-Key": key}

    created = await integration_client.post("/api/v1/payments", headers=headers, json=payload)
    assert created.status_code == 202, created.text
    payment_id = created.json()["payment_id"]
    assert created.json()["status"] == "pending"
    assert created.headers["location"] == f"/api/v1/payments/{payment_id}"

    replay = await integration_client.post("/api/v1/payments", headers=headers, json=payload)
    assert replay.status_code == 202, replay.text
    assert replay.json()["payment_id"] == payment_id
    assert replay.headers["idempotency-replayed"] == "true"

    conflict = await integration_client.post(
        "/api/v1/payments",
        headers=headers,
        json=payment_payload(webhook_recorder.url(), "1250.51"),
    )
    assert conflict.status_code == 409, conflict.text
    assert conflict.json()["error"]["code"] == "idempotency_conflict"

    detail = await await_payment(
        integration_client,
        payment_id,
        webhook_status="delivered",
    )
    assert detail["processed_at"] is not None
    assert detail["webhook"]["attempts"] == 1
    assert webhook_recorder.wait_for(1, timeout=2)

    event = webhook_recorder.events[0]
    event_id = event.headers["x-webhook-id"]
    timestamp = event.headers["x-webhook-timestamp"]
    signed = b".".join((timestamp.encode(), event_id.encode(), event.body))
    expected = (
        "v1="
        + hmac.new(
            integration_webhook_secret.encode(),
            signed,
            hashlib.sha256,
        ).hexdigest()
    )
    assert hmac.compare_digest(expected, event.headers["x-webhook-signature"])
    assert json.loads(event.body)["id"] == event_id


async def test_twenty_concurrent_replays_create_one_payment_and_outbox(
    integration_client: httpx.AsyncClient,
    integration_postgres_database: str,
    integration_postgres_user: str,
    webhook_recorder: Any,
) -> None:
    key = f"concurrent-{uuid.uuid4()}"
    payload = payment_payload(webhook_recorder.url("webhooks/concurrent"), "77.77")
    responses = await asyncio.gather(
        *[
            integration_client.post(
                "/api/v1/payments",
                headers={"Idempotency-Key": key},
                json=payload,
            )
            for _ in range(20)
        ]
    )
    assert {response.status_code for response in responses} == {202}
    payment_ids = {response.json()["payment_id"] for response in responses}
    assert len(payment_ids) == 1
    assert (
        database_scalar(
            "SELECT count(*) || '|' || "
            "(SELECT count(*) FROM outbox o JOIN payments p ON p.id=o.aggregate_id "
            "WHERE p.idempotency_key=:'key') FROM payments "
            "WHERE idempotency_key=:'key';",
            postgres_database=integration_postgres_database,
            postgres_user=integration_postgres_user,
            key=key,
        )
        == "1|1"
    )
    await await_payment(
        integration_client,
        payment_ids.pop(),
        webhook_status="delivered",
    )


async def test_retry_500_500_204_reuses_event_and_body(
    integration_client: httpx.AsyncClient,
    integration_postgres_database: str,
    integration_postgres_user: str,
    webhook_recorder: Any,
) -> None:
    webhook_recorder.configure(500, 500, 204)
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    incoming_traceparent = f"00-{trace_id}-00f067aa0ba902b7-01"
    payment_id, _ = await create_payment(
        integration_client,
        webhook_recorder.url("webhooks/retry-success"),
        amount="88.88",
        traceparent=incoming_traceparent,
    )
    detail = await await_payment(
        integration_client,
        payment_id,
        webhook_status="delivered",
    )
    assert detail["webhook"]["attempts"] == 3
    assert webhook_recorder.wait_for(3, timeout=2)
    events = webhook_recorder.events
    assert len({event.headers["x-webhook-id"] for event in events}) == 1
    assert len({event.body for event in events}) == 1
    traceparents = [event.headers["traceparent"] for event in events]
    assert {value.split("-")[1] for value in traceparents} == {trace_id}
    assert len({value.split("-")[2] for value in traceparents}) == 3
    persisted_traceparent = database_scalar(
        "SELECT o.headers->>'traceparent' FROM outbox o WHERE o.aggregate_id=:'payment_id';",
        postgres_database=integration_postgres_database,
        postgres_user=integration_postgres_user,
        payment_id=payment_id,
    )
    assert persisted_traceparent.split("-")[1] == trace_id


async def test_three_retryable_failures_reach_dlq(
    integration_client: httpx.AsyncClient,
    webhook_recorder: Any,
) -> None:
    baseline = dlq_count()
    webhook_recorder.configure(500, 500, 500)
    payment_id, _ = await create_payment(
        integration_client,
        webhook_recorder.url("webhooks/retry-exhausted"),
        amount="66.66",
    )
    detail = await await_payment(
        integration_client,
        payment_id,
        webhook_status="exhausted",
    )
    assert detail["webhook"]["attempts"] == 3
    assert await await_dlq_count(baseline + 1) >= baseline + 1


@pytest.mark.chaos
async def test_rabbitmq_outage_keeps_post_available_and_outbox_recovers(
    integration_client: httpx.AsyncClient,
    integration_postgres_database: str,
    integration_postgres_user: str,
    webhook_recorder: Any,
) -> None:
    key = f"broker-outage-{uuid.uuid4()}"
    compose("stop", "rabbitmq")
    try:
        payment_id, _ = await create_payment(
            integration_client,
            webhook_recorder.url("webhooks/broker-recovery"),
            amount="42.42",
            key=key,
        )
        assert (
            database_scalar(
                "SELECT p.status || '|' || (o.published_at IS NULL)::text "
                "FROM payments p JOIN outbox o ON o.aggregate_id=p.id "
                "WHERE p.idempotency_key=:'key';",
                postgres_database=integration_postgres_database,
                postgres_user=integration_postgres_user,
                key=key,
            )
            == "pending|true"
        )
    finally:
        compose(
            "up",
            "-d",
            "--no-build",
            "--wait",
            "rabbitmq",
            timeout_seconds=120,
        )

    detail = await await_payment(
        integration_client,
        payment_id,
        webhook_status="delivered",
        timeout_seconds=60,
    )
    assert detail["status"] in {"succeeded", "failed"}
    assert (
        database_scalar(
            "SELECT (published_at IS NOT NULL)::text FROM outbox WHERE aggregate_id=:'payment_id';",
            postgres_database=integration_postgres_database,
            postgres_user=integration_postgres_user,
            payment_id=payment_id,
        )
        == "true"
    )


@pytest.mark.chaos
async def test_postgres_outage_returns_stable_503_and_recovers(
    integration_client: httpx.AsyncClient,
    webhook_recorder: Any,
) -> None:
    compose("stop", "postgres", timeout_seconds=60)
    try:
        live = await integration_client.get("/health/live")
        ready = await integration_client.get("/health/ready")
        unavailable_get = await integration_client.get(f"/api/v1/payments/{uuid.uuid4()}")
        unavailable_post = await integration_client.post(
            "/api/v1/payments",
            headers={"Idempotency-Key": f"database-outage-{uuid.uuid4()}"},
            json=payment_payload(webhook_recorder.url("webhooks/database-outage")),
        )

        assert live.status_code == 200
        for response in (ready, unavailable_get, unavailable_post):
            assert response.status_code == 503, response.text
            assert response.json()["error"]["code"] == "service_unavailable"
            assert response.headers["x-request-id"] == response.json()["error"]["request_id"]
    finally:
        compose(
            "up",
            "-d",
            "--no-build",
            "--wait",
            "postgres",
            timeout_seconds=120,
        )

    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        recovered = await integration_client.get("/health/ready")
        if recovered.status_code == 200:
            break
        await asyncio.sleep(0.5)
    assert recovered.status_code == 200, recovered.text
