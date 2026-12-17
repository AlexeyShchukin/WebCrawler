"""Prepare Content ownership and roles before the projection migration."""

import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from crawler_content.migration_settings import database_url_from_environment


async def bootstrap(connection: AsyncConnection) -> None:
    """Prepare a Content database already migrated to revision 0002."""
    version = await connection.scalar(text("SELECT version_num FROM public.alembic_version"))
    if version != "0002_outbox_retry_schedule":
        raise RuntimeError("Content bootstrap requires Alembic revision 0002")
    await connection.execute(text("""
        DO $$
        DECLARE name text;
        BEGIN
            FOREACH name IN ARRAY ARRAY['content_owner', 'content_projection_bump',
                                        'content_runtime', 'content_migrator'] LOOP
                IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = name) THEN
                    EXECUTE format('CREATE ROLE %I %s NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION',
                        name, CASE WHEN name IN ('content_runtime', 'content_migrator')
                                   THEN 'LOGIN' ELSE 'NOLOGIN' END);
                END IF;
                IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = name AND
                    (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls OR
                     rolcanlogin IS DISTINCT FROM (name IN ('content_runtime', 'content_migrator')))) THEN
                    RAISE EXCEPTION 'Invalid Content role: %', name;
                END IF;
            END LOOP;
            IF EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid=m.member
                       WHERE r.rolname='content_runtime') THEN
                RAISE EXCEPTION 'Content runtime role must not have role memberships';
            END IF;
        END
        $$
    """))
    await connection.execute(text("GRANT content_owner TO content_migrator WITH INHERIT FALSE, SET TRUE"))
    await connection.execute(text("GRANT content_projection_bump TO content_owner WITH INHERIT FALSE, SET TRUE"))
    await connection.execute(text("ALTER SCHEMA public OWNER TO content_owner"))
    await connection.execute(text("GRANT USAGE, CREATE ON SCHEMA public TO content_projection_bump"))
    for table in ("pages", "keywords", "page_keywords", "processed_events", "outbox_events", "alembic_version"):
        await connection.execute(text(f"ALTER TABLE public.{table} OWNER TO content_owner"))


async def _run() -> None:
    engine = create_async_engine(database_url_from_environment())
    try:
        async with engine.begin() as connection:
            await bootstrap(connection)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(_run())
