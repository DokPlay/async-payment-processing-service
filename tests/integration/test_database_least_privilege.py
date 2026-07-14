from __future__ import annotations

import shutil
import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def compose(*arguments: str, stdin: str | None = None) -> str:
    docker = shutil.which("docker")
    if docker is None:
        pytest.skip("Docker CLI is unavailable")
    result = subprocess.run(  # noqa: S603
        [docker, "compose", *arguments],
        cwd=PROJECT_ROOT,
        check=False,
        capture_output=True,
        input=stdin,
        text=True,
        timeout=30,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"docker compose {' '.join(arguments)} failed ({result.returncode})\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}",
        )
    return result.stdout.strip()


RUNTIME_ROLE_PROBE = r'''
import asyncio

import asyncpg

from payment_service.core.config import get_settings


TABLE_PRIVILEGES = {
    "api": {
        "payments": {"SELECT", "INSERT"},
        "outbox": {"INSERT"},
        "outbox_capacity": {"SELECT"},
    },
    "consumer": {
        "payments": {"SELECT"},
        "outbox": {"SELECT", "DELETE"},
        "outbox_capacity": {"SELECT"},
    },
}
UPDATE_COLUMNS = {
    "api": {
        "payments": set(),
        "outbox": set(),
        "outbox_capacity": {"pending_rows", "pending_bytes", "updated_at"},
    },
    "consumer": {
        "payments": {
            "status",
            "failure_code",
            "processed_at",
            "updated_at",
            "webhook_attempts",
            "webhook_last_status",
            "webhook_last_error",
            "webhook_status",
            "webhook_delivered_at",
        },
        "outbox": {
            "headers",
            "published_at",
            "attempts",
            "next_attempt_at",
            "last_error",
        },
        "outbox_capacity": {"pending_rows", "pending_bytes", "updated_at"},
    },
}


async def denied_in_rolled_back_transaction(
    connection: asyncpg.Connection,
    statement: str,
) -> None:
    transaction = connection.transaction()
    await transaction.start()
    try:
        try:
            await connection.execute(statement)
        except asyncpg.InsufficientPrivilegeError:
            return
        raise AssertionError(f"runtime role unexpectedly executed: {statement}")
    finally:
        await transaction.rollback()


async def main() -> None:
    settings = get_settings()
    assert settings.service_role in {"api", "consumer"}
    dsn = settings.database_url.replace("postgresql+asyncpg://", "postgresql://", 1)
    connection = await asyncpg.connect(dsn=dsn)
    try:
        attributes = await connection.fetchrow(
            """
            SELECT rolname, rolsuper, rolcreaterole, rolcreatedb,
                   rolinherit, rolreplication, rolbypassrls
            FROM pg_catalog.pg_roles
            WHERE rolname = current_user
            """
        )
        assert attributes is not None
        assert attributes["rolname"] == settings.postgres_user
        assert not any(
            attributes[name]
            for name in (
                "rolsuper",
                "rolcreaterole",
                "rolcreatedb",
                "rolinherit",
                "rolreplication",
                "rolbypassrls",
            )
        )

        role_oid = await connection.fetchval(
            "SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user"
        )
        memberships = await connection.fetchval(
            "SELECT count(*) FROM pg_catalog.pg_auth_members WHERE member = $1",
            role_oid,
        )
        owned_objects = await connection.fetchval(
            """
            SELECT
                (SELECT count(*) FROM pg_catalog.pg_database WHERE datdba = $1)
                + (SELECT count(*) FROM pg_catalog.pg_namespace WHERE nspowner = $1)
                + (SELECT count(*) FROM pg_catalog.pg_class WHERE relowner = $1)
                + (SELECT count(*) FROM pg_catalog.pg_proc WHERE proowner = $1)
            """,
            role_oid,
        )
        assert memberships == 0
        assert owned_objects == 0
        assert await connection.fetchval(
            "SELECT has_database_privilege(current_user, current_database(), 'CONNECT')"
        )
        assert not await connection.fetchval(
            "SELECT has_database_privilege(current_user, current_database(), 'TEMPORARY')"
        )
        assert await connection.fetchval(
            "SELECT has_schema_privilege(current_user, 'public', 'USAGE')"
        )
        assert not await connection.fetchval(
            "SELECT has_schema_privilege(current_user, 'public', 'CREATE')"
        )
        assert not await connection.fetchval(
            "SELECT has_function_privilege(current_user, "
            "'public.runtime_default_acl_probe()', 'EXECUTE')"
        )
        await denied_in_rolled_back_transaction(
            connection,
            "SELECT public.runtime_default_acl_probe()",
        )

        expected_tables = TABLE_PRIVILEGES[settings.service_role]
        expected_columns = UPDATE_COLUMNS[settings.service_role]
        for table in ("payments", "outbox", "outbox_capacity"):
            for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"):
                actual = await connection.fetchval(
                    "SELECT has_table_privilege(current_user, $1, $2)",
                    f"public.{table}",
                    privilege,
                )
                assert actual is (privilege in expected_tables[table]), (
                    table,
                    privilege,
                    actual,
                )
            columns = await connection.fetch(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = $1
                """,
                table,
            )
            for row in columns:
                column = row["column_name"]
                actual = await connection.fetchval(
                    "SELECT has_column_privilege(current_user, $1, $2, 'UPDATE')",
                    f"public.{table}",
                    column,
                )
                assert actual is (column in expected_columns[table]), (
                    table,
                    column,
                    actual,
                )

        await denied_in_rolled_back_transaction(connection, "CREATE ROLE privilege_probe")
        owner = await connection.fetchval(
            """
            SELECT pg_catalog.pg_get_userbyid(datdba)
            FROM pg_catalog.pg_database
            WHERE datname = current_database()
            """
        )
        quoted_owner = await connection.fetchval("SELECT format('%I', $1::text)", owner)
        await denied_in_rolled_back_transaction(connection, f"SET ROLE {quoted_owner}")
        await denied_in_rolled_back_transaction(
            connection,
            "ALTER TABLE public.payments ADD COLUMN privilege_probe integer",
        )

        if settings.service_role == "api":
            await connection.execute(
                "UPDATE public.outbox_capacity SET updated_at = updated_at WHERE false"
            )
            await denied_in_rolled_back_transaction(
                connection,
                "UPDATE public.outbox_capacity SET id = id WHERE false",
            )
        else:
            await connection.execute(
                "UPDATE public.payments SET webhook_status = webhook_status WHERE false"
            )
            await connection.execute(
                "UPDATE public.outbox SET headers = headers WHERE false"
            )
            await connection.execute(
                "UPDATE public.outbox_capacity SET pending_rows = pending_rows WHERE false"
            )
            await denied_in_rolled_back_transaction(
                connection,
                "UPDATE public.payments SET amount = amount WHERE false",
            )
            await denied_in_rolled_back_transaction(
                connection,
                "UPDATE public.outbox SET payload = payload WHERE false",
            )
    finally:
        await connection.close()


asyncio.run(main())
'''

OWNER_FUNCTION_PROBE = r"""
import asyncio

import asyncpg

from payment_service.core.config import get_settings


async def main() -> None:
    settings = get_settings()
    dsn = settings.database_url.replace("postgresql+asyncpg://", "postgresql://", 1)
    connection = await asyncpg.connect(dsn=dsn)
    try:
        await connection.execute("DROP FUNCTION IF EXISTS public.runtime_default_acl_probe()")
        await connection.execute(
            "CREATE FUNCTION public.runtime_default_acl_probe() RETURNS integer "
            "LANGUAGE sql AS 'SELECT 1'"
        )
    finally:
        await connection.close()


asyncio.run(main())
"""

OWNER_FUNCTION_CLEANUP = r"""
import asyncio

import asyncpg

from payment_service.core.config import get_settings


async def main() -> None:
    settings = get_settings()
    dsn = settings.database_url.replace("postgresql+asyncpg://", "postgresql://", 1)
    connection = await asyncpg.connect(dsn=dsn)
    try:
        await connection.execute("DROP FUNCTION IF EXISTS public.runtime_default_acl_probe()")
    finally:
        await connection.close()


asyncio.run(main())
"""


@pytest.fixture(scope="module")
def owner_created_function() -> Iterator[None]:
    compose(
        "run",
        "--rm",
        "--no-deps",
        "--entrypoint",
        "python",
        "migration",
        "-",
        stdin=OWNER_FUNCTION_PROBE,
    )
    try:
        yield
    finally:
        compose(
            "run",
            "--rm",
            "--no-deps",
            "--entrypoint",
            "python",
            "migration",
            "-",
            stdin=OWNER_FUNCTION_CLEANUP,
        )


@pytest.mark.parametrize("service", ["api", "consumer"])
def test_database_runtime_role_is_non_owner_and_least_privilege(
    service: str,
    owner_created_function: None,
) -> None:
    compose("exec", "-T", service, "python", "-", stdin=RUNTIME_ROLE_PROBE)
