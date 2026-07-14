"""Provision least-privilege PostgreSQL roles for long-lived workloads."""

from __future__ import annotations

import argparse
import asyncio
import os
from dataclasses import dataclass
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from payment_service.core.config import get_settings


@dataclass(frozen=True, slots=True)
class RuntimeRole:
    name: str
    password_file: Path
    table_privileges: tuple[tuple[str, tuple[str, ...]], ...]
    column_privileges: tuple[tuple[str, str, tuple[str, ...]], ...]


def runtime_roles() -> tuple[RuntimeRole, RuntimeRole]:
    """Return the two workload identities and their exact table privileges."""

    return (
        RuntimeRole(
            name=os.environ.get("POSTGRES_API_USER", "payments_api"),
            password_file=Path("/run/secrets/postgres_api_password"),
            table_privileges=(
                ("payments", ("SELECT", "INSERT")),
                ("outbox", ("INSERT",)),
                ("outbox_capacity", ("SELECT",)),
            ),
            column_privileges=(
                (
                    "outbox_capacity",
                    "UPDATE",
                    ("pending_rows", "pending_bytes", "updated_at"),
                ),
            ),
        ),
        RuntimeRole(
            name=os.environ.get("POSTGRES_CONSUMER_USER", "payments_consumer"),
            password_file=Path("/run/secrets/postgres_consumer_password"),
            table_privileges=(
                ("payments", ("SELECT",)),
                ("outbox", ("SELECT", "DELETE")),
                ("outbox_capacity", ("SELECT",)),
            ),
            column_privileges=(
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
        ),
    )


def validate_role_names(owner: str, roles: tuple[RuntimeRole, ...]) -> None:
    names = [role.name for role in roles]
    if any(not name or "\x00" in name for name in names):
        raise ValueError("runtime database role names must be non-empty PostgreSQL identifiers")
    if len(set(names)) != len(names) or owner in names:
        raise ValueError("owner, API, and consumer database role names must be distinct")


def read_password(path: Path) -> str:
    password = path.read_text(encoding="utf-8").strip()
    if not password or "\x00" in password:
        raise ValueError(f"database password secret is empty or invalid: {path}")
    return password


async def quote_identifier(connection: asyncpg.Connection, value: str) -> str:
    return str(await connection.fetchval("SELECT format('%I', $1::text)", value))


async def quote_literal(connection: asyncpg.Connection, value: str) -> str:
    return str(await connection.fetchval("SELECT format('%L', $1::text)", value))


async def prepare_role(
    connection: asyncpg.Connection,
    role: RuntimeRole,
) -> None:
    quoted_role = await quote_identifier(connection, role.name)
    quoted_password = await quote_literal(connection, read_password(role.password_file))
    exists = bool(
        await connection.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = $1)",
            role.name,
        )
    )
    action = "ALTER" if exists else "CREATE"
    await connection.execute(
        f"{action} ROLE {quoted_role} WITH LOGIN PASSWORD {quoted_password} "
        "NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS"
    )

    role_oid = int(
        await connection.fetchval(
            "SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $1",
            role.name,
        )
    )
    owns_objects = bool(
        await connection.fetchval(
            """
            SELECT
                EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datdba = $1)
                OR EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspowner = $1)
                OR EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE relowner = $1)
                OR EXISTS (SELECT 1 FROM pg_catalog.pg_proc WHERE proowner = $1)
                OR EXISTS (
                    SELECT 1
                    FROM pg_catalog.pg_shdepend
                    WHERE refobjid = $1 AND deptype = 'o'
                )
            """,
            role_oid,
        )
    )
    if owns_objects:
        raise RuntimeError(
            f"refusing to use runtime role {role.name!r} because it owns database objects"
        )

    memberships = await connection.fetch(
        """
        SELECT parent.rolname
        FROM pg_catalog.pg_auth_members AS membership
        JOIN pg_catalog.pg_roles AS parent ON parent.oid = membership.roleid
        WHERE membership.member = $1
        """,
        role_oid,
    )
    for membership in memberships:
        quoted_parent = await quote_identifier(connection, str(membership["rolname"]))
        await connection.execute(f"REVOKE {quoted_parent} FROM {quoted_role}")


async def grant_role(
    connection: asyncpg.Connection,
    database: str,
    role: RuntimeRole,
) -> None:
    quoted_database = await quote_identifier(connection, database)
    quoted_role = await quote_identifier(connection, role.name)

    await connection.execute(
        f"REVOKE ALL PRIVILEGES ON DATABASE {quoted_database} FROM {quoted_role}"
    )
    await connection.execute(f"REVOKE TEMPORARY ON DATABASE {quoted_database} FROM PUBLIC")
    await connection.execute(f"GRANT CONNECT ON DATABASE {quoted_database} TO {quoted_role}")
    await connection.execute(f"REVOKE ALL PRIVILEGES ON SCHEMA public FROM {quoted_role}")
    await connection.execute(f"GRANT USAGE ON SCHEMA public TO {quoted_role}")
    await connection.execute(
        f"REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {quoted_role}"
    )
    await connection.execute(
        f"REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public FROM {quoted_role}"
    )
    await connection.execute(
        f"REVOKE ALL PRIVILEGES ON ALL FUNCTIONS IN SCHEMA public FROM {quoted_role}"
    )
    await connection.execute("REVOKE ALL PRIVILEGES ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC")
    await connection.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON TABLES FROM {quoted_role}"
    )
    await connection.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON SEQUENCES FROM {quoted_role}"
    )
    await connection.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE EXECUTE ON FUNCTIONS FROM {quoted_role}"
    )
    await connection.execute("ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC")

    for table, privileges in role.table_privileges:
        quoted_table = await quote_identifier(connection, table)
        privilege_list = ", ".join(privileges)
        await connection.execute(
            f"GRANT {privilege_list} ON TABLE public.{quoted_table} TO {quoted_role}"
        )

    for table, privilege, columns in role.column_privileges:
        quoted_table = await quote_identifier(connection, table)
        quoted_columns = ", ".join(
            [await quote_identifier(connection, column) for column in columns]
        )
        await connection.execute(
            f"GRANT {privilege} ({quoted_columns}) ON TABLE public.{quoted_table} TO {quoted_role}"
        )


async def provision(phase: str) -> None:
    settings = get_settings()
    roles = runtime_roles()
    dsn = settings.database_url.replace("postgresql+asyncpg://", "postgresql://", 1)
    connection = await asyncpg.connect(dsn=dsn)
    try:
        owner = str(await connection.fetchval("SELECT current_user"))
        database = str(await connection.fetchval("SELECT current_database()"))
        validate_role_names(owner, roles)
        if phase == "prepare":
            for role in roles:
                await prepare_role(connection, role)
        else:
            for role in roles:
                await grant_role(connection, database, role)
    finally:
        await connection.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("prepare", "grant"))
    args = parser.parse_args()
    asyncio.run(provision(args.phase))


if __name__ == "__main__":
    main()
