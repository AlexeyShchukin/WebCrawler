"""Prepare disposable Content roles in the S10 acceptance database only."""

import asyncio
import os
import subprocess

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from crawler_content.bootstrap import bootstrap
from crawler_content.migration_settings import database_url_from_environment


async def prepare() -> None:
    engine = create_async_engine(database_url_from_environment())
    try:
        async with engine.begin() as connection:
            await bootstrap(connection)
            for role, name in (("content_runtime", "E2E_RUNTIME_PASSWORD"),
                               ("content_migrator", "E2E_MIGRATOR_PASSWORD")):
                statement = await connection.scalar(text("SELECT format('ALTER ROLE %I PASSWORD %L', CAST(:role AS text), CAST(:password AS text))"),
                                                    {"role": role, "password": os.environ[name]})
                await connection.exec_driver_sql(statement)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    subprocess.run(["alembic", "upgrade", "0002_outbox_retry_schedule"], check=True)
    asyncio.run(prepare())
