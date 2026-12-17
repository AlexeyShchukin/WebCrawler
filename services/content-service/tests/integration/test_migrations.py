"""Content migrations and constraints against a disposable PostgreSQL database."""
import asyncio
import os
import sys
from datetime import UTC, datetime
from uuid import uuid4

import pytest
import pytest_asyncio
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import insert, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from alembic import command
from crawler_content.bootstrap import bootstrap
from crawler_content.database import create_session_factory, database_healthcheck
from crawler_content.models import Base, Keyword, Page, ProcessedEvent

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def engine(isolated_database):
    db = create_async_engine(isolated_database, pool_size=2, max_overflow=1, pool_timeout=3)
    try:
        yield db
    finally:
        await db.dispose()


async def test_migration_round_trip_and_metadata(engine):
    assert ScriptDirectory.from_config(Config("alembic.ini")).get_heads() == ["0003_search_projection_version"]
    await database_healthcheck(engine)
    async with engine.connect() as connection:
        assert await connection.scalar(text("SELECT current_database()")) != "frontier_db"
        assert await connection.scalar(text("SELECT version_num FROM alembic_version")) == "0003_search_projection_version"
        differences = await connection.run_sync(
            lambda sync: compare_metadata(MigrationContext.configure(sync, opts={"compare_server_default": True}), Base.metadata)
        )
        assert differences == []
    await asyncio.to_thread(command.downgrade, Config("alembic.ini"), "base")
    async with engine.connect() as connection:
        assert await connection.scalar(text("SELECT to_regclass('public.pages')")) is None
    await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "0002_outbox_retry_schedule")
    async with engine.begin() as connection:
        await bootstrap(connection)
    await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")
    async with engine.connect() as connection:
        assert await connection.scalar(text("SELECT to_regclass('public.pages')")) is not None


async def test_unique_constraints_and_rollback(engine):
    factory = create_session_factory(engine)
    now = datetime.now(UTC)
    url_id, crawl_id, event_id = uuid4(), uuid4(), uuid4()
    page = {"id": uuid4(), "url_id": url_id, "crawl_id": crawl_id, "fetch_attempt": 1,
            "source_event_id": event_id, "url": "https://example.test/", "http_status": 200,
            "content_type": "text/html", "content_ref": "test", "fetched_at": now,
            "processing_state": "indexing_pending", "title": "", "text": "", "extracted_links": []}
    async with factory() as session, session.begin():
        await session.execute(insert(Page).values(**page))
        await session.execute(insert(Keyword).values(id=uuid4(), normalized_term="example"))
        await session.execute(insert(ProcessedEvent).values(id=uuid4(), consumer_name="content", event_id=event_id, received_event={}))
    for statement in (
        insert(Page).values(**{**page, "id": uuid4()}),
        insert(Keyword).values(id=uuid4(), normalized_term="example"),
        insert(ProcessedEvent).values(id=uuid4(), consumer_name="content", event_id=event_id, received_event={}),
    ):
        with pytest.raises(IntegrityError):
            async with factory() as session, session.begin():
                await session.execute(statement)
    async with factory() as session:
        session.add(Keyword(id=uuid4(), normalized_term="rolledback"))
        await session.flush()
        await session.rollback()
    async with factory() as session:
        assert await session.scalar(select(Keyword.id).where(Keyword.normalized_term == "rolledback")) is None
    assert engine.pool.size() == 2 and engine.pool._max_overflow == 1


async def test_outbox_retry_migration_preserves_existing_pending_event(engine):
    event_id = uuid4()
    await asyncio.to_thread(command.downgrade, Config("alembic.ini"), "0001_content_initial_schema")
    try:
        async with engine.begin() as connection:
            await connection.execute(text(
                "INSERT INTO outbox_events (event_id, exchange_name, routing_key, payload, created_at, publish_attempts) "
                "VALUES (:event_id, 'crawler.topic', 'page.processed', '{}'::jsonb, now(), 0)"
            ), {"event_id": event_id})
        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")
        async with engine.connect() as connection:
            row = (await connection.execute(text(
                "SELECT published_at, next_attempt_at, failed_at, publish_attempts "
                "FROM outbox_events WHERE event_id = :event_id"
            ), {"event_id": event_id})).one()
            assert tuple(row) == (None, None, None, 0)
    finally:
        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")


@pytest.mark.parametrize("state", ["failed", "indexing_pending", "indexed"])
async def test_projection_version_backfills_existing_attempt(engine, state):
    page_id = uuid4()
    await asyncio.to_thread(command.downgrade, Config("alembic.ini"), "0002_outbox_retry_schedule")
    try:
        async with engine.begin() as connection:
            await connection.execute(text("""
                INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                    url, http_status, content_type, content_ref, fetched_at,
                    processing_state, error_category, error_detail, title_truncated,
                    text_truncated, links_truncated, created_at, updated_at,
                    title, text, extracted_links, indexed_at)
                VALUES (:id, :url_id, :crawl_id, 7, :event_id, 'https://example.test/',
                    200, 'text/html', 'object', now(), CAST(:state AS text),
                    CASE WHEN CAST(:state AS text) = 'failed' THEN 'internal' END,
                    CASE WHEN CAST(:state AS text) = 'failed' THEN 'failed' END,
                    false, false, false, now(), now(), '', '', '[]'::jsonb,
                    CASE WHEN CAST(:state AS text) = 'indexed' THEN now() END)
            """), {"id": page_id, "url_id": uuid4(), "crawl_id": uuid4(), "event_id": uuid4(), "state": state})
        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")
        async with engine.connect() as connection:
            version = await connection.scalar(text(
                "SELECT projection_version FROM pages WHERE id = :id"
            ), {"id": page_id})
            assert version == 7
    finally:
        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")


async def test_page_projection_version_is_managed(engine):
    page_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(text("""
            INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                url, http_status, content_type, content_ref, fetched_at,
                processing_state, error_category, error_detail, title_truncated,
                text_truncated, links_truncated, created_at, updated_at)
            VALUES (:id, :url_id, :crawl_id, 7, :event_id, 'https://example.test/',
                200, 'text/html', 'object', now(), 'failed', 'internal', 'failed',
                false, false, false, now(), now())
        """), {"id": page_id, "url_id": uuid4(), "crawl_id": uuid4(), "event_id": uuid4()})
        assert await connection.scalar(text(
            "SELECT projection_version FROM pages WHERE id = :id"
        ), {"id": page_id}) == 7
        assert await connection.scalar(text(
            "UPDATE pages SET title = 'updated' WHERE id = :id RETURNING projection_version"
        ), {"id": page_id}) == 8


async def test_ac9_page_identity_and_generation_guards(engine):
    page_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(text("""
            INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                url, http_status, content_type, content_ref, fetched_at, processing_state,
                error_category, error_detail, title_truncated, text_truncated, links_truncated,
                created_at, updated_at)
            VALUES (:id, :url_id, :crawl_id, 3, :event_id, 'https://example.test/',
                200, 'text/html', 'object', now(), 'failed', 'internal', 'failed',
                false, false, false, now(), now())
        """), {"id": page_id, "url_id": uuid4(), "crawl_id": uuid4(), "event_id": uuid4()})

    mutations = (
        "id = :replacement", "url_id = :replacement", "crawl_id = :replacement",
        "source_event_id = :replacement", "url = 'https://changed.test/'",
        "http_status = 201", "content_type = 'application/xhtml+xml'",
        "content_ref = 'changed'", "fetched_at = fetched_at + interval '1 second'",
        "fetch_attempt = 2",
    )
    for mutation in mutations:
        with pytest.raises(DBAPIError, match="identity or attempt changed|fetch metadata changed"):
            async with engine.begin() as connection:
                await connection.execute(text(f"UPDATE pages SET {mutation} WHERE id = :id"),
                                         {"id": page_id, "replacement": uuid4()})
    async with engine.begin() as connection:
        assert await connection.scalar(text(
            "UPDATE pages SET title = 'corrected' WHERE id = :id RETURNING projection_version"
        ), {"id": page_id}) == 4
        assert await connection.scalar(text(
            "UPDATE pages SET title = title WHERE id = :id RETURNING projection_version"
        ), {"id": page_id}) == 4
    async with engine.connect() as connection:
        transaction = await connection.begin()
        assert await connection.scalar(text(
            "UPDATE pages SET text = 'rollback' WHERE id = :id RETURNING projection_version"
        ), {"id": page_id}) == 5
        await transaction.rollback()
    async with engine.begin() as connection:
        assert (await connection.execute(text(
            "SELECT projection_version, text FROM pages WHERE id = :id"
        ), {"id": page_id})).one() == (4, None)
        assert await connection.scalar(text(
            "UPDATE pages SET fetch_attempt = 9, url = 'https://new.test/' "
            "WHERE id = :id RETURNING projection_version"
        ), {"id": page_id}) == 9


async def test_ac9_keyword_order_and_rollback_at_same_attempt(engine):
    page_id, alpha_id, beta_id, event_id = uuid4(), uuid4(), uuid4(), uuid4()
    async with engine.begin() as connection:
        await connection.execute(text("""
            INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                url, http_status, content_type, content_ref, fetched_at, processing_state,
                error_category, error_detail, title_truncated, text_truncated, links_truncated,
                created_at, updated_at)
            VALUES (:id, :url_id, :crawl_id, 3, :event_id, 'https://example.test/',
                200, 'text/html', 'object', now(), 'failed', 'internal', 'failed',
                false, false, false, now(), now())
        """), {"id": page_id, "url_id": uuid4(), "crawl_id": uuid4(), "event_id": event_id})
        await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"), [
            {"id": alpha_id, "term": str(alpha_id)}, {"id": beta_id, "term": str(beta_id)},
        ])
        await connection.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE"), {"id": page_id})
        await connection.execute(text("""
            INSERT INTO page_keywords VALUES (:page, :alpha, 0.8), (:page, :beta, 0.2)
        """), {"page": page_id, "alpha": alpha_id, "beta": beta_id})

    async def snapshot(connection):
        page = (await connection.execute(text("""
            SELECT fetch_attempt, source_event_id, projection_version FROM pages WHERE id=:id
        """), {"id": page_id})).one()
        words = (await connection.execute(text("""
            SELECT keyword_id FROM page_keywords WHERE page_id=:id ORDER BY score DESC, keyword_id
        """), {"id": page_id})).scalars().all()
        return tuple(page), words

    async with engine.begin() as connection:
        assert await snapshot(connection) == ((3, event_id, 4), [alpha_id, beta_id])
        await connection.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE"), {"id": page_id})
        await connection.execute(text("""
            UPDATE page_keywords SET score=0.1 WHERE page_id=:page AND keyword_id=:keyword
        """), {"page": page_id, "keyword": alpha_id})
        assert await snapshot(connection) == ((3, event_id, 5), [beta_id, alpha_id])
        await connection.execute(text("UPDATE page_keywords SET score=score WHERE page_id=:page"), {"page": page_id})
        assert await snapshot(connection) == ((3, event_id, 5), [beta_id, alpha_id])
    async with engine.connect() as connection:
        transaction = await connection.begin()
        await connection.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE"), {"id": page_id})
        await connection.execute(text("""
            UPDATE page_keywords SET score=0.9 WHERE page_id=:page AND keyword_id=:keyword
        """), {"page": page_id, "keyword": alpha_id})
        assert await snapshot(connection) == ((3, event_id, 6), [alpha_id, beta_id])
        await transaction.rollback()
    async with engine.connect() as connection:
        assert await snapshot(connection) == ((3, event_id, 5), [beta_id, alpha_id])


async def test_keyword_dictionary_identity_is_immutable(engine):
    keyword_id, replacement_id = uuid4(), uuid4()
    async with engine.begin() as connection:
        await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"),
                                 {"id": keyword_id, "term": str(keyword_id)})
    for statement in (
        "UPDATE keywords SET id=:replacement WHERE id=:id",
        "UPDATE keywords SET normalized_term='different' WHERE id=:id",
    ):
        with pytest.raises(DBAPIError, match="keyword identity is immutable"):
            async with engine.begin() as connection:
                await connection.execute(text(statement), {"id": keyword_id, "replacement": replacement_id})
    async with engine.begin() as connection:
        await connection.execute(text("UPDATE keywords SET normalized_term=normalized_term WHERE id=:id"),
                                 {"id": keyword_id})
        row = (await connection.execute(text("SELECT id, normalized_term FROM keywords WHERE id=:id"),
                                        {"id": keyword_id})).one()
        assert tuple(row) == (keyword_id, str(keyword_id))


async def test_replace_keywords_identical_input_does_not_increment_version(engine):
    page_id, first, second = uuid4(), uuid4(), uuid4()
    async with engine.begin() as connection:
        await connection.execute(text("""
            INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                url, http_status, content_type, content_ref, fetched_at, processing_state,
                error_category, error_detail, title_truncated, text_truncated, links_truncated,
                created_at, updated_at)
            VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                'text/html', 'object', now(), 'failed', 'internal', 'failed',
                false, false, false, now(), now())
        """), {"id": page_id, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
        await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"), [
            {"id": first, "term": str(first)}, {"id": second, "term": str(second)},
        ])
        replace = text("""
            SELECT replace_page_keywords(:page, CAST(:keywords AS uuid[]), CAST(:scores AS double precision[]))
        """)
        await connection.execute(replace, {"page": page_id, "keywords": [first, second], "scores": [0.7, 0.3]})
        version = await connection.scalar(text("SELECT projection_version FROM pages WHERE id=:id"), {"id": page_id})
        await connection.execute(replace, {"page": page_id, "keywords": [second, first], "scores": [0.3, 0.7]})
        assert await connection.scalar(text("SELECT projection_version FROM pages WHERE id=:id"), {"id": page_id}) == version
        with pytest.raises(IntegrityError):
            async with connection.begin_nested():
                await connection.execute(replace, {"page": page_id, "keywords": [first, first], "scores": [0.7, 0.7]})
        assert await connection.scalar(text("SELECT projection_version FROM pages WHERE id=:id"), {"id": page_id}) == version
        await connection.execute(replace, {"page": page_id, "keywords": [], "scores": []})
        cleared = await connection.scalar(text("SELECT projection_version FROM pages WHERE id=:id"), {"id": page_id})
        await connection.execute(replace, {"page": page_id, "keywords": [], "scores": []})
        assert await connection.scalar(text("SELECT projection_version FROM pages WHERE id=:id"), {"id": page_id}) == cleared


async def test_keyword_statement_triggers_are_installed(engine):
    async with engine.connect() as connection:
        names = (await connection.execute(text("""
            SELECT tgname FROM pg_trigger
            WHERE tgrelid = 'page_keywords'::regclass AND NOT tgisinternal
        """))).scalars().all()
        assert {"page_keywords_version_insert", "page_keywords_version_update",
                "page_keywords_version_delete"}.issubset(names)


async def test_privileged_functions_are_not_executable_by_public(engine):
    async with engine.connect() as connection:
        exposed = await connection.scalar(text("""
            SELECT count(*) FROM pg_proc p
            CROSS JOIN LATERAL aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
            WHERE p.oid IN (
                'page_keywords_bump()'::regprocedure,
                'replace_page_keywords(uuid,uuid[],double precision[])'::regprocedure,
                'move_page_keywords(uuid,uuid,uuid[])'::regprocedure
            ) AND a.grantee = 0 AND a.privilege_type = 'EXECUTE'
        """))
        assert exposed == 0


async def test_definer_owners_search_path_and_runtime_privileges(engine):
    async with engine.connect() as connection:
        rows = (await connection.execute(text("""
            SELECT p.proname, pg_get_userbyid(p.proowner), p.prosecdef, p.proconfig,
                   has_function_privilege('content_runtime', p.oid, 'EXECUTE')
            FROM pg_proc p
            WHERE p.oid IN (
                'page_keywords_bump()'::regprocedure,
                'replace_page_keywords(uuid,uuid[],double precision[])'::regprocedure,
                'move_page_keywords(uuid,uuid,uuid[])'::regprocedure
            )
        """))).all()
        actual = {name: (owner, definer, config, executable)
                  for name, owner, definer, config, executable in rows}
        path = ["search_path=pg_catalog, public, pg_temp"]
        assert actual == {
            "page_keywords_bump": ("content_projection_bump", True, path, False),
            "replace_page_keywords": ("content_owner", True, path, True),
            "move_page_keywords": ("content_owner", True, path, True),
        }
        assert not await connection.scalar(text(
            "SELECT has_schema_privilege('content_runtime', 'public', 'CREATE')"
        ))
        assert not await connection.scalar(text("""
            SELECT EXISTS (
                SELECT 1 FROM pg_namespace n,
                    LATERAL aclexplode(coalesce(n.nspacl, acldefault('n', n.nspowner))) a
                WHERE n.nspname='public' AND a.grantee=0 AND a.privilege_type='CREATE'
            )
        """))
        assert await connection.scalar(text("""
            SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE n.nspname='public' AND p.prosecdef
              AND p.proowner=(SELECT oid FROM pg_roles WHERE rolname='content_projection_bump')
        """)) == 1


async def test_bootstrap_then_migrate_with_separate_login(isolated_database):
    base = make_url(isolated_database)
    assert base.host == "127.0.0.1" and base.port == 55439
    name = "content_bootstrap_test_" + uuid4().hex
    admin = create_async_engine(base.set(database="postgres"), isolation_level="AUTOCOMMIT")
    database = base.set(database=name)
    async with admin.connect() as connection:
        await connection.execute(text(f'CREATE DATABASE "{name}"'))
    try:
        async def run(*args, url):
            env = os.environ.copy()
            env["DATABASE_URL"] = url.render_as_string(hide_password=False)
            process = await asyncio.create_subprocess_exec(sys.executable, *args, env=env)
            assert await asyncio.wait_for(process.wait(), 30) == 0

        await run("-m", "alembic", "upgrade", "0002_outbox_retry_schedule", url=database)
        await run("-m", "crawler_content.bootstrap", url=database)
        async with admin.connect() as connection:
            await connection.execute(text("ALTER ROLE content_migrator LOGIN PASSWORD 'migrator-test-only'"))
        migration_url = database.set(username="content_migrator", password="migrator-test-only")
        migration = create_async_engine(migration_url)
        try:
            async with migration.begin() as connection:
                assert (await connection.execute(text("SELECT session_user, current_user"))).one() == (
                    "content_migrator", "content_migrator")
                assert not await connection.scalar(text(
                    "SELECT rolsuper FROM pg_roles WHERE rolname = session_user"
                ))
                await connection.execute(text("SET ROLE content_owner"))
                assert (await connection.execute(text("SELECT session_user, current_user"))).one() == (
                    "content_migrator", "content_owner")
                owners = (await connection.execute(text("""
                    SELECT pg_get_userbyid(c.relowner) FROM pg_class c
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname='public' AND c.relname IN
                        ('pages', 'keywords', 'page_keywords', 'processed_events', 'outbox_events', 'alembic_version')
                """))).scalars().all()
                assert owners == ["content_owner"] * 6
            await run("-m", "alembic", "upgrade", "head", url=migration_url)
            async with migration.connect() as connection:
                await connection.execute(text("SET ROLE content_owner"))
                assert await connection.scalar(text("SELECT version_num FROM alembic_version")) == (
                    "0003_search_projection_version")
                assert await connection.scalar(text(
                    "SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE oid='page_keywords_bump()'::regprocedure"
                )) == "content_projection_bump"
                assert await connection.scalar(text(
                    "SELECT pg_get_userbyid(proowner) FROM pg_proc "
                    "WHERE oid='pages_projection_version_guard()'::regprocedure"
                )) == "content_owner"
                owners = (await connection.execute(text("""
                    SELECT pg_get_userbyid(c.relowner) FROM pg_class c
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname='public' AND c.relname IN
                        ('pages', 'keywords', 'page_keywords', 'processed_events', 'outbox_events', 'alembic_version')
                """))).scalars().all()
                assert owners == ["content_owner"] * 6
                for signature in ("reject_page_keywords_truncate()",
                                  "replace_page_keywords(uuid,uuid[],double precision[])",
                                  "move_page_keywords(uuid,uuid,uuid[])"):
                    assert await connection.scalar(text(
                        "SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE oid=CAST(:signature AS regprocedure)"
                    ), {"signature": signature}) == "content_owner"
        finally:
            await migration.dispose()
    finally:
        async with admin.connect() as connection:
            await connection.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
            await connection.execute(text("ALTER ROLE content_migrator PASSWORD NULL"))
        await admin.dispose()


async def test_ac7_migrator_upgrade_preserves_existing_data(isolated_database):
    base = make_url(isolated_database)
    assert base.host == "127.0.0.1" and base.port == 55439
    name = "content_upgrade_test_" + uuid4().hex
    database = base.set(database=name)
    admin = create_async_engine(base.set(database="postgres"), isolation_level="AUTOCOMMIT")
    test_db = create_async_engine(database)
    async with admin.connect() as connection:
        await connection.execute(text(f'CREATE DATABASE "{name}"'))
    try:
        async def run_alembic(url, revision):
            env = os.environ.copy()
            env["DATABASE_URL"] = url.render_as_string(hide_password=False)
            process = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "alembic", "upgrade", revision, env=env,
            )
            assert await asyncio.wait_for(process.wait(), 30) == 0

        await run_alembic(database, "0002_outbox_retry_schedule")
        pages = [
            {"id": uuid4(), "url_id": uuid4(), "crawl_id": uuid4(), "event_id": uuid4(),
             "state": state, "attempt": attempt}
            for state, attempt in (("failed", 1), ("indexing_pending", 7), ("indexed", 42))
        ]
        ledger_id, outbox_id = uuid4(), uuid4()
        async with test_db.begin() as connection:
            for page in pages:
                await connection.execute(text("""
                    INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                        url, http_status, content_type, content_ref, fetched_at, processing_state,
                        error_category, error_detail, title_truncated, text_truncated, links_truncated,
                        created_at, updated_at, title, text, extracted_links, indexed_at)
                    VALUES (:id, :url_id, :crawl_id, :attempt, :event_id, 'https://example.test/',
                        200, 'text/html', 'object', now(), CAST(:state AS text),
                        CASE WHEN CAST(:state AS text) = 'failed' THEN 'internal' END,
                        CASE WHEN CAST(:state AS text) = 'failed' THEN 'failed' END,
                        false, false, false, now(), now(), 'title', 'text', '[]'::jsonb,
                        CASE WHEN CAST(:state AS text) = 'indexed' THEN now() END)
                """), page)
            await connection.execute(text("""
                INSERT INTO processed_events (id, consumer_name, event_id, processed_at, received_event)
                VALUES (:id, 'content', :event_id, now(), '{}'::jsonb)
            """), {"id": ledger_id, "event_id": pages[0]["event_id"]})
            await connection.execute(text("""
                INSERT INTO outbox_events (event_id, exchange_name, routing_key, payload, created_at, publish_attempts)
                VALUES (:id, 'crawler.topic', 'page.processed', '{}'::jsonb, now(), 0)
            """), {"id": outbox_id})
            page_snapshot = (await connection.execute(text("SELECT * FROM pages ORDER BY id"))).all()
            ledger_snapshot = (await connection.execute(text("SELECT * FROM processed_events"))).all()
            outbox_snapshot = (await connection.execute(text("SELECT * FROM outbox_events"))).all()
            await bootstrap(connection)
        async with admin.connect() as connection:
            await connection.execute(text("ALTER ROLE content_migrator LOGIN PASSWORD 'migrator-test-only'"))
        migration_url = database.set(username="content_migrator", password="migrator-test-only")
        migrator = create_async_engine(migration_url)
        try:
            async with migrator.begin() as connection:
                assert (await connection.execute(text("SELECT session_user, current_user"))).one() == (
                    "content_migrator", "content_migrator")
                assert not await connection.scalar(text("SELECT rolsuper FROM pg_roles WHERE rolname = current_user"))
                await connection.execute(text("SET ROLE content_owner"))
                assert (await connection.execute(text("SELECT session_user, current_user"))).one() == (
                    "content_migrator", "content_owner")
            await run_alembic(migration_url, "head")
        finally:
            await migrator.dispose()
        await test_db.dispose()
        async with test_db.connect() as connection:
            assert await connection.scalar(text("SELECT version_num FROM alembic_version")) == (
                "0003_search_projection_version")
            # Compare all pre-existing columns, while checking the new version separately.
            upgraded = (await connection.execute(text("SELECT * FROM pages ORDER BY id"))).mappings().all()
            assert [tuple(row[key] for key in page_snapshot[0]._mapping) for row in upgraded] == page_snapshot
            assert {row["id"]: row["projection_version"] for row in upgraded} == {
                page["id"]: page["attempt"] for page in pages
            }
            assert (await connection.execute(text("SELECT * FROM processed_events"))).all() == ledger_snapshot
            assert (await connection.execute(text("SELECT * FROM outbox_events"))).all() == outbox_snapshot
    finally:
        await test_db.dispose()
        async with admin.connect() as connection:
            await connection.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
            await connection.execute(text("ALTER ROLE content_migrator PASSWORD NULL"))
        await admin.dispose()


async def test_upgrade_revokes_existing_keyword_column_grants(isolated_database, engine):
    url = make_url(isolated_database)
    assert url.host == "127.0.0.1" and url.port == 55439
    assert url.database.startswith("content_test_")
    await asyncio.to_thread(command.downgrade, Config("alembic.ini"), "0002_outbox_retry_schedule")
    runtime = create_async_engine(url.set(username="content_runtime", password="runtime-test-only"))
    try:
        async with engine.begin() as connection:
            await connection.execute(text("ALTER ROLE content_runtime LOGIN PASSWORD 'runtime-test-only'"))
            await connection.execute(text(
                "GRANT INSERT (page_id, keyword_id, score), UPDATE (page_id, keyword_id, score) "
                "ON page_keywords TO content_runtime, PUBLIC"
            ))
            grants = (await connection.execute(text("""
                SELECT a.attname, acl.grantee, acl.privilege_type
                FROM pg_attribute a, LATERAL aclexplode(a.attacl) acl
                WHERE a.attrelid = 'public.page_keywords'::regclass
                  AND acl.grantee IN (0, (SELECT oid FROM pg_roles WHERE rolname = 'content_runtime'))
                  AND acl.privilege_type IN ('INSERT', 'UPDATE')
            """))).all()
            runtime_oid = await connection.scalar(text("SELECT oid FROM pg_roles WHERE rolname = 'content_runtime'"))
            assert set(grants) == {
                (column, grantee, privilege)
                for column in ("page_id", "keyword_id", "score")
                for grantee in (0, runtime_oid)
                for privilege in ("INSERT", "UPDATE")
            }
        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")
        async with engine.connect() as connection:
            for column in ("page_id", "keyword_id", "score"):
                for privilege in ("INSERT", "UPDATE"):
                    assert not await connection.scalar(text(
                        "SELECT has_column_privilege('content_runtime', 'public.page_keywords', :column, :privilege)"
                    ), {"column": column, "privilege": privilege})
            assert not await connection.scalar(text("""
                SELECT EXISTS (
                    SELECT 1 FROM pg_attribute a, LATERAL aclexplode(a.attacl) acl
                    WHERE a.attrelid = 'public.page_keywords'::regclass
                      AND acl.grantee = 0 AND acl.privilege_type IN ('INSERT', 'UPDATE')
                )
            """))
        async with runtime.connect() as connection:
            assert await connection.scalar(text("SELECT session_user")) == "content_runtime"
            assert not await connection.scalar(text("SELECT rolsuper FROM pg_roles WHERE rolname = current_user"))
        for statement in (
            ("INSERT INTO page_keywords (page_id, keyword_id, score) "
             "SELECT NULL::uuid, NULL::uuid, 0.5 WHERE false"),
            "UPDATE page_keywords SET score = score WHERE false",
        ):
            with pytest.raises(DBAPIError, match="permission denied"):
                async with runtime.begin() as connection:
                    await connection.execute(text(statement))
    finally:
        await runtime.dispose()
        async with engine.begin() as connection:
            await connection.execute(text(
                "REVOKE INSERT (page_id, keyword_id, score), UPDATE (page_id, keyword_id, score) "
                "ON page_keywords FROM content_runtime, PUBLIC"
            ))
            await connection.execute(text("ALTER ROLE content_runtime PASSWORD NULL"))
        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")


async def test_runtime_permissions_with_real_connection(isolated_database):
    url = make_url(isolated_database)
    assert url.host == "127.0.0.1" and url.port == 55439
    assert url.database.startswith("content_test_")
    admin = create_async_engine(isolated_database)
    async with admin.begin() as connection:
        await connection.execute(text("ALTER ROLE content_runtime LOGIN PASSWORD 'runtime-test-only'"))
    runtime = create_async_engine(url.set(username="content_runtime", password="runtime-test-only"))
    page_id, keyword_id = uuid4(), uuid4()
    try:
        async with runtime.begin() as connection:
            assert await connection.scalar(text("SELECT current_user")) == "content_runtime"
            assert not await connection.scalar(text("SELECT rolsuper FROM pg_roles WHERE rolname = current_user"))
            await connection.execute(text("""
                INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                    url, http_status, content_type, content_ref, fetched_at, processing_state,
                    error_category, error_detail, title_truncated, text_truncated, links_truncated,
                    created_at, updated_at)
                VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                    'text/html', 'object', now(), 'failed', 'internal', 'failed',
                    false, false, false, now(), now())
            """), {"id": page_id, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
            await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"),
                                     {"id": keyword_id, "term": str(keyword_id)})
            await connection.execute(text(
                "SELECT begin_keyword_maintenance(CAST(:pages AS uuid[]))"
            ), {"pages": [page_id]})
            await connection.execute(text("""
                SELECT replace_page_keywords(:page, CAST(:keywords AS uuid[]),
                                             CAST(:scores AS double precision[]))
            """), {"page": page_id, "keywords": [keyword_id], "scores": [0.5]})
            assert await connection.scalar(text("SELECT projection_version FROM pages WHERE id=:id"),
                                           {"id": page_id}) == 2
        forbidden = [
            "UPDATE pages SET projection_version=projection_version+1",
            "UPDATE pages SET projection_version=123, title='changed'",
            "INSERT INTO pages (projection_version) VALUES (1)",
            "INSERT INTO page_keywords SELECT page_id, keyword_id, score FROM page_keywords",
            "UPDATE page_keywords SET score=score",
            "DELETE FROM page_keywords",
            "SET ROLE content_owner",
            "SET ROLE content_projection_bump",
            "SET ROLE content_migrator",
            "SELECT * FROM keyword_maintenance_scopes",
            "DELETE FROM keyword_maintenance_scopes",
        ]
        for statement in forbidden:
            with pytest.raises(DBAPIError, match="permission denied"):
                async with runtime.begin() as connection:
                    await connection.execute(text(statement))
        async with admin.begin() as connection:
            await connection.execute(text("GRANT UPDATE (projection_version) ON pages TO content_runtime"))
            await connection.execute(text("GRANT UPDATE (title) ON pages TO content_projection_bump"))
        try:
            for statement in (
                "UPDATE pages SET projection_version=projection_version+1 WHERE id=:id",
                "UPDATE pages SET projection_version=projection_version+1, title='changed' WHERE id=:id",
            ):
                with pytest.raises(DBAPIError, match="projection_version is database managed"):
                    async with runtime.begin() as connection:
                        await connection.execute(text(statement), {"id": page_id})
            for statement in (
                "UPDATE pages SET projection_version=projection_version+2 WHERE id=:id",
                "UPDATE pages SET projection_version=projection_version-1 WHERE id=:id",
                "UPDATE pages SET projection_version=projection_version+1, title='changed' WHERE id=:id",
            ):
                with pytest.raises(DBAPIError, match="projection_version is database managed"):
                    async with admin.begin() as connection:
                        await connection.execute(text("SET LOCAL ROLE content_projection_bump"))
                        await connection.execute(text(statement), {"id": page_id})
        finally:
            async with admin.begin() as connection:
                await connection.execute(text("REVOKE UPDATE (projection_version) ON pages FROM content_runtime"))
                await connection.execute(text("REVOKE UPDATE (title) ON pages FROM content_projection_bump"))
        async with runtime.connect() as connection:
            row = (await connection.execute(text(
                "SELECT projection_version, title FROM pages WHERE id=:id"
            ), {"id": page_id})).one()
            assert tuple(row) == (2, None)
        async with admin.connect() as connection:
            owners = (await connection.execute(text("""
                SELECT c.relname, pg_get_userbyid(c.relowner) FROM pg_class c
                JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='public' AND c.relname IN
                    ('pages', 'keywords', 'page_keywords', 'processed_events', 'outbox_events', 'alembic_version')
            """))).all()
            assert len(owners) == 6
            assert all(owner == "content_owner" for _, owner in owners)
    finally:
        await runtime.dispose()
        async with admin.begin() as connection:
            await connection.execute(text("ALTER ROLE content_runtime PASSWORD NULL"))
        await admin.dispose()


async def test_page_keywords_reject_truncate(engine):
    for statement in ("TRUNCATE page_keywords", "TRUNCATE keywords CASCADE"):
        async with engine.connect() as connection:
            with pytest.raises(DBAPIError, match="TRUNCATE page_keywords is not permitted"):
                async with connection.begin():
                    await connection.execute(text(statement))


async def test_truncate_preserves_pages_and_versioned_removal(isolated_database):
    url = make_url(isolated_database)
    assert url.host == "127.0.0.1" and url.port == 55439
    admin = create_async_engine(isolated_database)
    async with admin.begin() as connection:
        await connection.execute(text("ALTER ROLE content_runtime PASSWORD 'runtime-test-only'"))
        await connection.execute(text("GRANT TRUNCATE ON keywords, page_keywords TO content_projection_bump"))
    runtime = create_async_engine(url.set(username="content_runtime", password="runtime-test-only"))
    pages = [uuid4(), uuid4()]
    words = [uuid4(), uuid4()]
    try:
        async with runtime.begin() as connection:
            for page, word in zip(pages, words, strict=True):
                await connection.execute(text("""
                    INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                        url, http_status, content_type, content_ref, fetched_at, processing_state,
                        error_category, error_detail, title_truncated, text_truncated, links_truncated,
                        created_at, updated_at)
                    VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                        'text/html', 'object', now(), 'failed', 'internal', 'failed',
                        false, false, false, now(), now())
                """), {"id": page, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
                await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"),
                                         {"id": word, "term": str(word)})
                await connection.execute(text("""
                    SELECT replace_page_keywords(:page, CAST(:words AS uuid[]), CAST(:scores AS double precision[]))
                """), {"page": page, "words": [word], "scores": [0.5]})

        async def snapshot():
            async with runtime.connect() as connection:
                versions = dict((await connection.execute(text(
                    "SELECT id, projection_version FROM pages WHERE id = ANY(CAST(:ids AS uuid[]))"
                ), {"ids": pages})).all())
                links = (await connection.execute(text(
                    "SELECT page_id, keyword_id FROM page_keywords WHERE page_id = ANY(CAST(:ids AS uuid[]))"
                ), {"ids": pages})).all()
                return versions, set(links)

        before = await snapshot()
        assert before == ({page: 2 for page in pages}, set(zip(pages, words, strict=True)))
        with pytest.raises(DBAPIError, match="permission denied"):
            async with runtime.begin() as connection:
                await connection.execute(text("TRUNCATE page_keywords"))
        with pytest.raises(DBAPIError, match="TRUNCATE page_keywords is not permitted"):
            async with admin.begin() as connection:
                await connection.execute(text("SET LOCAL ROLE content_projection_bump"))
                await connection.execute(text("TRUNCATE keywords CASCADE"))
        assert await snapshot() == before

        async with runtime.connect() as connection:
            transaction = await connection.begin()
            for page in pages:
                await connection.execute(text(
                    "SELECT replace_page_keywords(:page, ARRAY[]::uuid[], ARRAY[]::double precision[])"
                ), {"page": page})
            await transaction.rollback()
        assert await snapshot() == before
        async with runtime.begin() as connection:
            for page in pages:
                await connection.execute(text(
                    "SELECT replace_page_keywords(:page, ARRAY[]::uuid[], ARRAY[]::double precision[])"
                ), {"page": page})
        assert await snapshot() == ({page: 3 for page in pages}, set())
    finally:
        await runtime.dispose()
        async with admin.begin() as connection:
            await connection.execute(text("REVOKE TRUNCATE ON keywords, page_keywords FROM content_projection_bump"))
            await connection.execute(text("ALTER ROLE content_runtime PASSWORD NULL"))
        await admin.dispose()


async def test_keyword_bulk_version_changes(engine):
    page_id, destination, first, second = uuid4(), uuid4(), uuid4(), uuid4()
    async with engine.connect() as connection:
        transaction = await connection.begin()
        try:
            await connection.execute(text("""
                INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                    url, http_status, content_type, content_ref, fetched_at, processing_state,
                    error_category, error_detail, title_truncated, text_truncated, links_truncated,
                    created_at, updated_at)
                VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                    'text/html', 'object', now(), 'failed', 'internal', 'failed',
                    false, false, false, now(), now())
            """), {"id": page_id, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
            await connection.execute(text("""
                INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                    url, http_status, content_type, content_ref, fetched_at, processing_state,
                    error_category, error_detail, title_truncated, text_truncated, links_truncated,
                    created_at, updated_at)
                VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                    'text/html', 'object', now(), 'failed', 'internal', 'failed',
                    false, false, false, now(), now())
            """), {"id": destination, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
            await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"), [
                {"id": first, "term": str(first)}, {"id": second, "term": str(second)},
            ])
            await connection.execute(text(
                "INSERT INTO page_keywords VALUES (:page, :first, 0.5), (:page, :second, 0.5)"
            ), {"page": page_id, "first": first, "second": second})
            version = await connection.scalar(text("SELECT projection_version FROM pages WHERE id=:id"), {"id": page_id})
            assert version == 2
            assert await connection.scalar(text(
                "UPDATE pages SET title='corrected' WHERE id=:id RETURNING projection_version"
            ), {"id": page_id}) == 3
            with pytest.raises(DBAPIError, match="keyword membership changed"):
                async with connection.begin_nested():
                    await connection.execute(text(
                        "SELECT move_page_keywords(:source, :destination, CAST(:keywords AS uuid[]))"
                    ), {"source": page_id, "destination": destination, "keywords": [second, uuid4()]})
            assert await connection.scalar(text(
                "SELECT count(*) FROM page_keywords WHERE page_id=:id"
            ), {"id": page_id}) == 2
            assert await connection.scalar(text(
                "SELECT projection_version FROM pages WHERE id=:id"
            ), {"id": page_id}) == 3
            assert await connection.scalar(text(
                "SELECT projection_version FROM pages WHERE id=:id"
            ), {"id": destination}) == 1
            await connection.execute(text(
                "SELECT move_page_keywords(:source, :destination, CAST(:keywords AS uuid[]))"
            ), {"source": page_id, "destination": destination, "keywords": [second]})
            moved = await connection.scalar(text(
                "SELECT page_id FROM page_keywords WHERE keyword_id=:id"
            ), {"id": second})
            assert moved == destination
            assert await connection.scalar(text(
                "SELECT projection_version FROM pages WHERE id=:id"
            ), {"id": destination}) == 2
            await connection.execute(text("UPDATE page_keywords SET score = 0.8 WHERE page_id=:id"), {"id": page_id})
            await connection.execute(text("DELETE FROM page_keywords WHERE page_id=:id"), {"id": page_id})
            version = await connection.scalar(text("SELECT projection_version FROM pages WHERE id=:id"), {"id": page_id})
            assert version == 6
            await connection.execute(text("ALTER TABLE pages DISABLE TRIGGER pages_projection_version_guard"))
            await connection.execute(text(
                "UPDATE pages SET projection_version=9223372036854775807 WHERE id=:id"
            ), {"id": page_id})
            await connection.execute(text("ALTER TABLE pages ENABLE TRIGGER pages_projection_version_guard"))
            with pytest.raises(Exception, match="out of range"):
                async with connection.begin_nested():
                    await connection.execute(text("UPDATE pages SET title='overflow' WHERE id=:id"), {"id": page_id})
        finally:
            await transaction.rollback()
