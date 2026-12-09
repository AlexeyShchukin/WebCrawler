"""Alembic environment for Content's async PostgreSQL database."""

import asyncio
from logging.config import fileConfig

from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

from alembic import context
from crawler_content.migration_settings import (
    database_url_for_alembic_config,
    database_url_from_environment,
)
from crawler_content.models import Base

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

config.set_main_option("sqlalchemy.url", database_url_for_alembic_config(database_url_from_environment()))

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """Run migrations without a database connection."""
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    """Configure and execute migrations with a synchronous connection adapter."""
    context.configure(connection=connection, target_metadata=target_metadata)

    with context.begin_transaction():
        if connection.exec_driver_sql("SELECT session_user").scalar_one() == "content_migrator":
            connection.exec_driver_sql("SET ROLE content_owner")
        context.run_migrations()


async def run_async_migrations() -> None:
    """Create the async engine required by asyncpg and execute migrations."""
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


def run_migrations_online() -> None:
    """Run migrations through an async SQLAlchemy engine."""
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()

