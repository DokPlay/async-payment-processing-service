from __future__ import annotations

import asyncio
import os
import sys

import aio_pika
import asyncpg

from payment_service.core.config import get_settings


async def check_dependencies() -> None:
    settings = get_settings()
    database_url = settings.database_url.replace(
        "postgresql+asyncpg://",
        "postgresql://",
        1,
    )
    connection = await asyncpg.connect(database_url, timeout=3)
    try:
        await connection.fetchval("SELECT 1")
    finally:
        await connection.close()

    rabbit = await aio_pika.connect(settings.rabbitmq_url, timeout=3)
    await rabbit.close()


def main() -> int:
    try:
        os.kill(1, 0)
        asyncio.run(check_dependencies())
    except Exception:  # healthcheck must translate every failure into a status code
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
