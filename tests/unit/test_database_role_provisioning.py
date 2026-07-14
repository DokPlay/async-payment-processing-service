from pathlib import Path

import pytest
from scripts.provision_database_roles import runtime_roles, validate_role_names


def test_runtime_roles_have_only_required_table_privileges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("POSTGRES_API_USER", "test_api")
    monkeypatch.setenv("POSTGRES_CONSUMER_USER", "test_consumer")

    api, consumer = runtime_roles()

    assert (api.name, api.password_file, api.table_privileges, api.column_privileges) == (
        "test_api",
        Path("/run/secrets/postgres_api_password"),
        (
            ("payments", ("SELECT", "INSERT")),
            ("outbox", ("INSERT",)),
            ("outbox_capacity", ("SELECT",)),
        ),
        (
            (
                "outbox_capacity",
                "UPDATE",
                ("pending_rows", "pending_bytes", "updated_at"),
            ),
        ),
    )
    assert (
        consumer.name,
        consumer.password_file,
        consumer.table_privileges,
        consumer.column_privileges,
    ) == (
        "test_consumer",
        Path("/run/secrets/postgres_consumer_password"),
        (
            ("payments", ("SELECT",)),
            ("outbox", ("SELECT", "DELETE")),
            ("outbox_capacity", ("SELECT",)),
        ),
        (
            (
                "payments",
                "UPDATE",
                (
                    "status",
                    "failure_code",
                    "processed_at",
                    "updated_at",
                    "webhook_attempts",
                    "webhook_last_status",
                    "webhook_last_error",
                    "webhook_status",
                    "webhook_delivered_at",
                ),
            ),
            (
                "outbox",
                "UPDATE",
                (
                    "headers",
                    "published_at",
                    "attempts",
                    "next_attempt_at",
                    "last_error",
                ),
            ),
            (
                "outbox_capacity",
                "UPDATE",
                ("pending_rows", "pending_bytes", "updated_at"),
            ),
        ),
    )


@pytest.mark.parametrize(
    ("owner", "api", "consumer"),
    [
        ("owner", "owner", "consumer"),
        ("owner", "runtime", "runtime"),
        ("owner", "api", "owner"),
    ],
)
def test_runtime_roles_must_be_distinct_from_owner(
    monkeypatch: pytest.MonkeyPatch,
    owner: str,
    api: str,
    consumer: str,
) -> None:
    monkeypatch.setenv("POSTGRES_API_USER", api)
    monkeypatch.setenv("POSTGRES_CONSUMER_USER", consumer)

    with pytest.raises(ValueError, match="must be distinct"):
        validate_role_names(owner, runtime_roles())
