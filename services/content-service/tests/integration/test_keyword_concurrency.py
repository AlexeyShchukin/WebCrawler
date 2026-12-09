"""Concurrent keyword changes against an isolated PostgreSQL cluster."""

import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_content.application.persistence import ContentPersistence
from crawler_content.models import Page

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_maintenance_context_prelocks_before_orm_and_rolls_back(isolated_database):
    url = make_url(isolated_database)
    assert url.host == "127.0.0.1" and url.port == 55439
    admin = create_async_engine(isolated_database)
    pages = sorted([uuid4(), uuid4(), uuid4()])
    async with admin.begin() as connection:
        await connection.execute(text("ALTER ROLE content_runtime LOGIN PASSWORD 'runtime-test-only'"))
        for page in pages:
            await connection.execute(text("""
                INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                    url, http_status, content_type, content_ref, fetched_at, processing_state,
                    error_category, error_detail, title_truncated, text_truncated, links_truncated,
                    created_at, updated_at, title)
                VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                    'text/html', 'object', now(), 'failed', 'internal', 'failed',
                    false, false, false, now(), now(), 'original')
            """), {"id": page, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
            keyword = uuid4()
            await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"),
                                     {"id": keyword, "term": str(keyword)})
            await connection.execute(text("INSERT INTO page_keywords VALUES (:page, :keyword, 0.5)"),
                                     {"page": page, "keyword": keyword})
    runtime = create_async_engine(
        url.set(username="content_runtime", password="runtime-test-only"),
        connect_args={"server_settings": {"application_name": "content_pv2_maintenance_test"}},
    )
    statements = []

    def record(_connection, _cursor, statement, parameters, _context, _executemany):
        normalized = " ".join(statement.upper().split())
        if "BEGIN_KEYWORD_MAINTENANCE" in normalized or normalized.startswith("UPDATE PAGES "):
            statements.append((normalized, parameters))

    sqlalchemy_event.listen(runtime.sync_engine, "before_cursor_execute", record)
    persistence = ContentPersistence(async_sessionmaker(runtime, expire_on_commit=False))
    barrier = asyncio.Barrier(3)

    async def worker(should_commit):
        await barrier.wait()
        try:
            async with persistence.maintenance(list(reversed(pages))) as session:
                for page_id in (list(reversed(pages)) if should_commit else pages):
                    page = await session.get(Page, page_id)
                    page.title = "committed" if should_commit else "rolled back"
                    await session.flush()
                    await session.execute(text("""
                        SELECT public.replace_page_keywords(
                            :page, ARRAY[]::uuid[], ARRAY[]::double precision[])
                    """), {"page": page_id})
                if not should_commit:
                    raise ValueError("rollback test")
        except ValueError as error:
            if should_commit or str(error) != "rollback test":
                raise

    workers = None
    try:
        assert callable(getattr(persistence, "maintenance", None))
        async with admin.connect() as blocker:
            transaction = await blocker.begin()
            await blocker.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE"), {"id": pages[1]})
            workers = asyncio.gather(worker(True), worker(False))
            try:
                await asyncio.wait_for(barrier.wait(), 10)
                async with admin.connect() as observer:
                    async def wait_for_workers():
                        while True:
                            count = await observer.scalar(text("""
                                SELECT count(*) FROM pg_stat_activity
                                WHERE application_name = 'content_pv2_maintenance_test'
                                  AND wait_event_type = 'Lock' AND cardinality(pg_blocking_pids(pid)) > 0
                            """))
                            if count == 2:
                                return
                            await asyncio.sleep(0.01)
                    await asyncio.wait_for(wait_for_workers(), 10)
                    with pytest.raises(DBAPIError, match="could not obtain lock"):
                        async with observer.begin_nested():
                            await observer.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE NOWAIT"),
                                                   {"id": pages[0]})
                    await observer.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE NOWAIT"),
                                           {"id": pages[2]})
                    await observer.rollback()
                assert len(statements) == 2
                assert all("BEGIN_KEYWORD_MAINTENANCE" in statement for statement, _ in statements)
                assert all(list(parameters[0]) == pages for _, parameters in statements)
            finally:
                await transaction.rollback()
            await asyncio.wait_for(workers, 10)
        async with admin.connect() as connection:
            rows = (await connection.execute(text("""
                SELECT id, title, projection_version FROM pages
                WHERE id=ANY(CAST(:ids AS uuid[])) ORDER BY id
            """), {"ids": pages})).all()
            assert rows == [(page, "committed", 4) for page in pages]
            assert await connection.scalar(text(
                "SELECT count(*) FROM page_keywords WHERE page_id=ANY(CAST(:ids AS uuid[]))"
            ), {"ids": pages}) == 0
    finally:
        if workers is not None and not workers.done():
            workers.cancel()
            await asyncio.gather(workers, return_exceptions=True)
        sqlalchemy_event.remove(runtime.sync_engine, "before_cursor_execute", record)
        await runtime.dispose()
        async with admin.begin() as connection:
            await connection.execute(text("ALTER ROLE content_runtime PASSWORD NULL"))
        await admin.dispose()


@pytest.mark.parametrize("bulk", [False, True], ids=["single", "overlapping-bulk"])
async def test_opposing_moves_serialize(isolated_database, bulk):
    engine = create_async_engine(isolated_database)
    left, right, first, second = [uuid4() for _ in range(4)]
    extra_left, extra_right = uuid4(), uuid4()
    left_keywords = [first, extra_left] if bulk else [first]
    right_keywords = [second, extra_right] if bulk else [second]
    try:
        async with engine.begin() as connection:
            for page in (left, right):
                await connection.execute(text("""
                    INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                        url, http_status, content_type, content_ref, fetched_at, processing_state,
                        error_category, error_detail, title_truncated, text_truncated, links_truncated,
                        created_at, updated_at)
                    VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                        'text/html', 'object', now(), 'failed', 'internal', 'failed',
                        false, false, false, now(), now())
                """), {"id": page, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
            for keyword in left_keywords + right_keywords:
                await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"),
                                         {"id": keyword, "term": str(keyword)})
            for page, keywords in ((left, left_keywords), (right, right_keywords)):
                for keyword in keywords:
                    await connection.execute(text("INSERT INTO page_keywords VALUES (:page, :keyword, 0.5)"),
                                             {"page": page, "keyword": keyword})

        barrier = asyncio.Barrier(3)
        worker_pids = []

        async def move(source, destination, keywords):
            async with engine.begin() as connection:
                worker_pids.append(await connection.scalar(text("SELECT pg_backend_pid()")))
                await barrier.wait()
                await connection.execute(text(
                    "SELECT move_page_keywords(:source, :destination, CAST(:keywords AS uuid[]))"
                ), {"source": source, "destination": destination, "keywords": keywords})

        async with engine.connect() as blocker:
            transaction = await blocker.begin()
            blocker_pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
            await blocker.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE"),
                                  {"id": min(left, right)})
            workers = asyncio.gather(move(left, right, left_keywords), move(right, left, right_keywords))
            try:
                await asyncio.wait_for(barrier.wait(), 10)

                async def wait_for_blocked_workers():
                    async with engine.connect() as observer:
                        while True:
                            count = await observer.scalar(text("""
                                SELECT count(*) FROM pg_stat_activity
                                WHERE pid = ANY(CAST(:pids AS integer[]))
                                  AND wait_event_type = 'Lock'
                                  AND cardinality(pg_blocking_pids(pid)) > 0
                            """), {"pids": worker_pids})
                            if count == 2:
                                blocked = await observer.scalar(text("""
                                    SELECT count(*) FROM pg_stat_activity
                                    WHERE pid = ANY(CAST(:pids AS integer[]))
                                      AND :blocker = ANY(pg_blocking_pids(pid))
                                """), {"pids": worker_pids, "blocker": blocker_pid})
                                assert blocked >= 1
                                return
                            await asyncio.sleep(0.01)

                await asyncio.wait_for(wait_for_blocked_workers(), 10)
            finally:
                await transaction.rollback()
            await asyncio.wait_for(workers, 10)
        async with engine.connect() as connection:
            rows = dict((await connection.execute(text(
                "SELECT keyword_id, page_id FROM page_keywords WHERE keyword_id = ANY(CAST(:ids AS uuid[]))"
            ), {"ids": left_keywords + right_keywords})).all())
            assert rows == {**dict.fromkeys(left_keywords, right), **dict.fromkeys(right_keywords, left)}

        async def replace(keyword):
            async with engine.begin() as connection:
                await connection.execute(text(
                    "SELECT replace_page_keywords(:page, CAST(:keywords AS uuid[]), "
                    "CAST(:scores AS double precision[]))"
                ), {"page": left, "keywords": [keyword], "scores": [0.7]})

        await asyncio.wait_for(asyncio.gather(replace(second), replace(second)), 10)
        async with engine.connect() as connection:
            rows = (await connection.execute(text(
                "SELECT keyword_id FROM page_keywords WHERE page_id=:page"
            ), {"page": left})).scalars().all()
            assert rows == [second]
    finally:
        await engine.dispose()


async def test_move_rechecks_membership_after_parent_lock(isolated_database):
    engine = create_async_engine(isolated_database)
    source, destination = sorted([uuid4(), uuid4()])
    keyword = uuid4()
    try:
        async with engine.begin() as connection:
            for page in (source, destination):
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
                                     {"id": keyword, "term": str(keyword)})
            await connection.execute(text("INSERT INTO page_keywords VALUES (:page, :keyword, 0.5)"),
                                     {"page": source, "keyword": keyword})

        ready = asyncio.Event()
        mover_pid = None

        async def move():
            nonlocal mover_pid
            async with engine.begin() as connection:
                mover_pid = await connection.scalar(text("SELECT pg_backend_pid()"))
                ready.set()
                await connection.execute(text(
                    "SELECT move_page_keywords(:source, :destination, CAST(:ids AS uuid[]))"
                ), {"source": source, "destination": destination, "ids": [keyword]})

        async with engine.connect() as blocker:
            transaction = await blocker.begin()
            blocker_pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
            await blocker.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE"), {"id": source})
            task = asyncio.create_task(move())
            try:
                await asyncio.wait_for(ready.wait(), 10)
                async with engine.connect() as observer:
                    async def wait_for_lock():
                        while not await observer.scalar(text(
                            "SELECT :blocker = ANY(pg_blocking_pids(:mover))"
                        ), {"blocker": blocker_pid, "mover": mover_pid}):
                            await asyncio.sleep(0.01)
                    await asyncio.wait_for(wait_for_lock(), 10)
                    await observer.execute(text("""
                        SELECT page_id FROM page_keywords
                        WHERE page_id=:page AND keyword_id=:keyword FOR UPDATE NOWAIT
                    """), {"page": source, "keyword": keyword})
                    await observer.rollback()
                await blocker.execute(text("""
                    SELECT replace_page_keywords(:page, ARRAY[]::uuid[], ARRAY[]::double precision[])
                """), {"page": source})
                await transaction.commit()
                with pytest.raises(DBAPIError, match="keyword membership changed"):
                    await asyncio.wait_for(task, 10)
            finally:
                if transaction.is_active:
                    await transaction.rollback()
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        async with engine.connect() as connection:
            versions = dict((await connection.execute(text("""
                SELECT id, projection_version FROM pages WHERE id=ANY(CAST(:ids AS uuid[]))
            """), {"ids": [source, destination]})).all())
            assert versions == {source: 3, destination: 1}
            assert await connection.scalar(text(
                "SELECT count(*) FROM page_keywords WHERE keyword_id=:id"
            ), {"id": keyword}) == 0
    finally:
        await engine.dispose()


async def test_maintenance_scope_overlap_and_rollback(isolated_database):
    engine = create_async_engine(isolated_database)
    first_destination, source, second_destination = sorted([uuid4(), uuid4(), uuid4()])
    first, second = uuid4(), uuid4()
    pages = [source, first_destination, second_destination]
    try:
        async with engine.begin() as connection:
            for page in pages:
                await connection.execute(text("""
                    INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                        url, http_status, content_type, content_ref, fetched_at, processing_state,
                        error_category, error_detail, title_truncated, text_truncated, links_truncated,
                        created_at, updated_at)
                    VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                        'text/html', 'object', now(), 'failed', 'internal', 'failed',
                        false, false, false, now(), now())
                """), {"id": page, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
            for word in (first, second):
                await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"),
                                         {"id": word, "term": str(word)})
            await connection.execute(text("""
                INSERT INTO page_keywords VALUES (:page, :first, 0.5), (:page, :second, 0.5)
            """), {"page": source, "first": first, "second": second})

        scope_sql = text("SELECT begin_keyword_maintenance(CAST(:pages AS uuid[]))")
        move_sql = text("SELECT move_page_keywords(:source, :dest, CAST(:words AS uuid[]))")
        async with engine.connect() as connection:
            transaction = await connection.begin()
            await connection.execute(scope_sql, {"pages": [first_destination, source]})
            await connection.execute(scope_sql, {"pages": [source]})
            with pytest.raises(DBAPIError, match="maintenance scope cannot be expanded"):
                async with connection.begin_nested():
                    await connection.execute(scope_sql, {"pages": pages})
            with pytest.raises(DBAPIError, match="maintenance scope cannot be expanded"):
                async with connection.begin_nested():
                    await connection.execute(text("""
                        SELECT replace_page_keywords(:page, ARRAY[]::uuid[], ARRAY[]::double precision[])
                    """), {"page": second_destination})
            with pytest.raises(DBAPIError, match="maintenance scope cannot be expanded"):
                async with connection.begin_nested():
                    await connection.execute(move_sql, {
                        "source": source, "dest": second_destination, "words": [second],
                    })
            with pytest.raises(DBAPIError, match="maintenance scope cannot be expanded"):
                async with connection.begin_nested():
                    await connection.execute(text(
                        "UPDATE pages SET title='outside' WHERE id=:page"
                    ), {"page": second_destination})
            await transaction.rollback()

        barrier = asyncio.Barrier(3)
        worker_pids = []

        async def change(destination, word, should_commit):
            async with engine.connect() as connection:
                transaction = await connection.begin()
                try:
                    worker_pids.append(await connection.scalar(text("SELECT pg_backend_pid()")))
                    await barrier.wait()
                    await connection.execute(scope_sql, {"pages": [destination, source]})
                    await connection.execute(move_sql, {"source": source, "dest": destination, "words": [word]})
                    if should_commit:
                        await transaction.commit()
                    else:
                        await transaction.rollback()
                finally:
                    if transaction.is_active:
                        await transaction.rollback()

        async with engine.connect() as blocker:
            transaction = await blocker.begin()
            blocker_pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
            await blocker.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE"), {"id": source})
            workers = asyncio.gather(change(first_destination, first, True),
                                     change(second_destination, second, False))
            try:
                await asyncio.wait_for(barrier.wait(), 10)
                async with engine.connect() as observer:
                    async def wait_for_locks():
                        while True:
                            count = await observer.scalar(text("""
                                SELECT count(*) FROM pg_stat_activity
                                WHERE pid=ANY(CAST(:pids AS integer[])) AND wait_event_type='Lock'
                                  AND cardinality(pg_blocking_pids(pid)) > 0
                            """), {"pids": worker_pids})
                            if count == 2:
                                assert await observer.scalar(text("""
                                    SELECT count(*) FROM pg_stat_activity
                                    WHERE pid=ANY(CAST(:pids AS integer[]))
                                      AND :blocker=ANY(pg_blocking_pids(pid))
                                """), {"pids": worker_pids, "blocker": blocker_pid}) >= 1
                                return
                            await asyncio.sleep(0.01)
                    await asyncio.wait_for(wait_for_locks(), 10)
                    await observer.execute(text("""
                        SELECT keyword_id FROM page_keywords WHERE page_id=:page FOR UPDATE NOWAIT
                    """), {"page": source})
                    await observer.rollback()
            finally:
                await transaction.rollback()
            await asyncio.wait_for(workers, 10)
        async with engine.connect() as connection:
            versions = dict((await connection.execute(text("""
                SELECT id, projection_version FROM pages WHERE id=ANY(CAST(:pages AS uuid[]))
            """), {"pages": pages})).all())
            links = dict((await connection.execute(text("""
                SELECT keyword_id, page_id FROM page_keywords WHERE keyword_id=ANY(CAST(:words AS uuid[]))
            """), {"words": [first, second]})).all())
            assert versions == {source: 3, first_destination: 2, second_destination: 1}
            assert links == {first: first_destination, second: source}
        async with engine.begin() as connection:
            await connection.execute(scope_sql, {"pages": [second_destination]})
    finally:
        await engine.dispose()


async def test_maintenance_scope_locks_all_pages_in_uuid_order(isolated_database):
    engine = create_async_engine(isolated_database)
    pages = sorted([uuid4(), uuid4(), uuid4()])
    task = None
    try:
        async with engine.begin() as connection:
            for page in pages:
                await connection.execute(text("""
                    INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                        url, http_status, content_type, content_ref, fetched_at, processing_state,
                        error_category, error_detail, title_truncated, text_truncated, links_truncated,
                        created_at, updated_at)
                    VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                        'text/html', 'object', now(), 'failed', 'internal', 'failed',
                        false, false, false, now(), now())
                """), {"id": page, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
        ready = asyncio.Event()
        worker_pid = None

        async def lock_scope():
            nonlocal worker_pid
            async with engine.begin() as connection:
                worker_pid = await connection.scalar(text("SELECT pg_backend_pid()"))
                ready.set()
                await connection.execute(text(
                    "SELECT begin_keyword_maintenance(CAST(:pages AS uuid[]))"
                ), {"pages": list(reversed(pages))})

        async with engine.connect() as blocker:
            transaction = await blocker.begin()
            blocker_pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
            await blocker.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE"), {"id": pages[1]})
            task = asyncio.create_task(lock_scope())
            try:
                await asyncio.wait_for(ready.wait(), 10)
                async with engine.connect() as observer:
                    async def wait_for_lock():
                        while not await observer.scalar(text(
                            "SELECT :blocker = ANY(pg_blocking_pids(:worker))"
                        ), {"blocker": blocker_pid, "worker": worker_pid}):
                            await asyncio.sleep(0.01)
                    await asyncio.wait_for(wait_for_lock(), 10)
                    with pytest.raises(DBAPIError, match="could not obtain lock"):
                        async with observer.begin_nested():
                            await observer.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE NOWAIT"),
                                                   {"id": pages[0]})
                    await observer.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE NOWAIT"),
                                           {"id": pages[2]})
                    await observer.rollback()
            finally:
                await transaction.rollback()
            await asyncio.wait_for(task, 10)
    finally:
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await engine.dispose()


@pytest.mark.parametrize("commit_page", [True, False], ids=["commit", "rollback"])
async def test_page_and_keyword_snapshots_serialize(isolated_database, commit_page):
    engine = create_async_engine(isolated_database)
    page_id, alpha_id, beta_id = uuid4(), uuid4(), uuid4()
    task = None
    try:
        async with engine.begin() as connection:
            await connection.execute(text("""
                INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                    url, http_status, content_type, content_ref, fetched_at, processing_state,
                    error_category, error_detail, title, title_truncated, text_truncated,
                    links_truncated, created_at, updated_at)
                VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                    'text/html', 'object', now(), 'failed', 'internal', 'failed', 'before',
                    false, false, false, now(), now())
            """), {"id": page_id, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
            for keyword in (alpha_id, beta_id):
                await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"),
                                         {"id": keyword, "term": str(keyword)})
            await connection.execute(text("""
                INSERT INTO page_keywords VALUES (:page, :alpha, 0.8), (:page, :beta, 0.2)
            """), {"page": page_id, "alpha": alpha_id, "beta": beta_id})

        async def snapshot(connection):
            page = (await connection.execute(text("""
                SELECT title, projection_version FROM pages WHERE id=:id FOR UPDATE
            """), {"id": page_id})).one()
            words = (await connection.execute(text("""
                SELECT keyword_id, score FROM page_keywords
                WHERE page_id=:id ORDER BY score DESC, keyword_id
            """), {"id": page_id})).all()
            return tuple(page), [tuple(word) for word in words]

        ready = asyncio.Event()
        editor_pid = None

        async def edit_keywords():
            nonlocal editor_pid
            async with engine.begin() as connection:
                editor_pid = await connection.scalar(text("SELECT pg_backend_pid()"))
                ready.set()
                await connection.execute(text("""
                    SELECT replace_page_keywords(:page, CAST(:ids AS uuid[]), CAST(:scores AS double precision[]))
                """), {"page": page_id, "ids": [alpha_id, beta_id], "scores": [0.1, 0.9]})
                return await snapshot(connection)

        async with engine.connect() as blocker:
            transaction = await blocker.begin()
            blocker_pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
            try:
                await blocker.execute(text("UPDATE pages SET title='after' WHERE id=:id"), {"id": page_id})
                assert await snapshot(blocker) == (("after", 3), [(alpha_id, 0.8), (beta_id, 0.2)])
                task = asyncio.create_task(edit_keywords())
                await asyncio.wait_for(ready.wait(), 10)
                async with engine.connect() as observer:
                    async def wait_for_lock():
                        while not await observer.scalar(text(
                            "SELECT :blocker = ANY(pg_blocking_pids(:editor))"
                        ), {"blocker": blocker_pid, "editor": editor_pid}):
                            await asyncio.sleep(0.01)
                    await asyncio.wait_for(wait_for_lock(), 10)
                    await observer.execute(text("""
                        SELECT keyword_id FROM page_keywords WHERE page_id=:id FOR UPDATE NOWAIT
                    """), {"id": page_id})
                    await observer.rollback()
                if commit_page:
                    await transaction.commit()
                else:
                    await transaction.rollback()
                expected = (("after", 5) if commit_page else ("before", 4),
                            [(beta_id, 0.9), (alpha_id, 0.1)])
                assert await asyncio.wait_for(task, 10) == expected
            finally:
                if transaction.is_active:
                    await transaction.rollback()
        async with engine.begin() as connection:
            assert await snapshot(connection) == expected
    finally:
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await engine.dispose()


@pytest.mark.parametrize("commit_first", [True, False], ids=["commit", "rollback"])
async def test_concurrent_keyword_snapshots_serialize(isolated_database, commit_first):
    engine = create_async_engine(isolated_database)
    page_id, alpha_id, beta_id = uuid4(), uuid4(), uuid4()
    task = None
    try:
        async with engine.begin() as connection:
            await connection.execute(text("""
                INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                    url, http_status, content_type, content_ref, fetched_at, processing_state,
                    error_category, error_detail, title, title_truncated, text_truncated,
                    links_truncated, created_at, updated_at)
                VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                    'text/html', 'object', now(), 'failed', 'internal', 'failed', 'title',
                    false, false, false, now(), now())
            """), {"id": page_id, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
            for keyword in (alpha_id, beta_id):
                await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"),
                                         {"id": keyword, "term": str(keyword)})
            await connection.execute(text("""
                INSERT INTO page_keywords VALUES (:page, :alpha, 0.8), (:page, :beta, 0.2)
            """), {"page": page_id, "alpha": alpha_id, "beta": beta_id})

        async def snapshot(connection, *, lock=True):
            suffix = " FOR UPDATE" if lock else ""
            page = (await connection.execute(text(
                "SELECT title, projection_version FROM pages WHERE id=:id" + suffix
            ), {"id": page_id})).one()
            words = (await connection.execute(text("""
                SELECT keyword_id, score FROM page_keywords
                WHERE page_id=:id ORDER BY score DESC, keyword_id
            """), {"id": page_id})).all()
            return tuple(page), [tuple(word) for word in words]

        ready = asyncio.Event()
        editor_pid = None

        async def edit_keywords():
            nonlocal editor_pid
            async with engine.begin() as connection:
                editor_pid = await connection.scalar(text("SELECT pg_backend_pid()"))
                ready.set()
                await connection.execute(text("""
                    SELECT replace_page_keywords(:page, CAST(:ids AS uuid[]), CAST(:scores AS double precision[]))
                """), {"page": page_id, "ids": [alpha_id, beta_id], "scores": [0.3, 0.9]})
                return await snapshot(connection)

        async with engine.connect() as blocker:
            transaction = await blocker.begin()
            blocker_pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
            try:
                await blocker.execute(text("SELECT id FROM pages WHERE id=:id FOR UPDATE"), {"id": page_id})
                await blocker.execute(text("""
                    UPDATE page_keywords SET score=0.1 WHERE page_id=:page AND keyword_id=:keyword
                """), {"page": page_id, "keyword": alpha_id})
                assert await snapshot(blocker) == (("title", 3), [(beta_id, 0.2), (alpha_id, 0.1)])
                task = asyncio.create_task(edit_keywords())
                await asyncio.wait_for(ready.wait(), 10)
                async with engine.connect() as observer:
                    async def wait_for_lock():
                        while not await observer.scalar(text(
                            "SELECT :blocker = ANY(pg_blocking_pids(:editor))"
                        ), {"blocker": blocker_pid, "editor": editor_pid}):
                            await asyncio.sleep(0.01)
                    await asyncio.wait_for(wait_for_lock(), 10)
                    assert await snapshot(observer, lock=False) == (
                        ("title", 2), [(alpha_id, 0.8), (beta_id, 0.2)])
                    await observer.execute(text("""
                        SELECT keyword_id FROM page_keywords
                        WHERE page_id=:page AND keyword_id=:keyword FOR UPDATE NOWAIT
                    """), {"page": page_id, "keyword": beta_id})
                    await observer.rollback()
                if commit_first:
                    await transaction.commit()
                else:
                    await transaction.rollback()
                expected = (("title", 5 if commit_first else 4), [(beta_id, 0.9), (alpha_id, 0.3)])
                assert await asyncio.wait_for(task, 10) == expected
            finally:
                if transaction.is_active:
                    await transaction.rollback()
        async with engine.begin() as connection:
            assert await snapshot(connection) == expected
    finally:
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await engine.dispose()


async def test_deadlock_victim_retries_whole_transaction(isolated_database):
    engine = create_async_engine(isolated_database)
    page_id, keyword_id = uuid4(), uuid4()
    events = {"parent_first": uuid4(), "child_first": uuid4()}
    barrier = asyncio.Barrier(3)
    tasks = []
    try:
        async with engine.begin() as connection:
            await connection.execute(text("""
                INSERT INTO pages (id, url_id, crawl_id, fetch_attempt, source_event_id,
                    url, http_status, content_type, content_ref, fetched_at, processing_state,
                    error_category, error_detail, title, title_truncated, text_truncated,
                    links_truncated, created_at, updated_at)
                VALUES (:id, :url, :crawl, 1, :event, 'https://example.test/', 200,
                    'text/html', 'object', now(), 'failed', 'internal', 'failed', 'before',
                    false, false, false, now(), now())
            """), {"id": page_id, "url": uuid4(), "crawl": uuid4(), "event": uuid4()})
            await connection.execute(text("INSERT INTO keywords VALUES (:id, :term)"),
                                     {"id": keyword_id, "term": str(keyword_id)})
            await connection.execute(text("INSERT INTO page_keywords VALUES (:page, :keyword, 0.5)"),
                                     {"page": page_id, "keyword": keyword_id})

        async def record_marker(connection, actor):
            await connection.execute(text("""
                INSERT INTO processed_events (id, consumer_name, event_id, processed_at, received_event)
                VALUES (:id, 'deadlock-test', :event, now(), '{}'::jsonb)
            """), {"id": uuid4(), "event": events[actor]})

        async def attempt(actor):
            async with engine.begin() as connection:
                if actor == "parent_first":
                    await connection.execute(text("SELECT id FROM pages WHERE id=:page FOR UPDATE"),
                                             {"page": page_id})
                else:
                    await connection.execute(text("""
                        SELECT page_id FROM page_keywords
                        WHERE page_id=:page AND keyword_id=:keyword FOR UPDATE
                    """), {"page": page_id, "keyword": keyword_id})
                await record_marker(connection, actor)
                await barrier.wait()
                if actor == "parent_first":
                    await connection.execute(text("""
                        UPDATE page_keywords SET score=0.7 WHERE page_id=:page AND keyword_id=:keyword
                    """), {"page": page_id, "keyword": keyword_id})
                else:
                    await connection.execute(text("UPDATE pages SET title='after' WHERE id=:page"),
                                             {"page": page_id})

        actors = ["parent_first", "child_first"]
        tasks = [asyncio.create_task(attempt(actor)) for actor in actors]
        await asyncio.wait_for(barrier.wait(), 10)
        outcomes = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 10)
        errors = [(actor, result) for actor, result in zip(actors, outcomes, strict=True)
                  if isinstance(result, BaseException)]
        assert len(errors) == 1
        victim, error = errors[0]
        assert isinstance(error, DBAPIError)
        assert getattr(error.orig, "sqlstate", None) == "40P01"
        winner = next(actor for actor in actors if actor != victim)
        async with engine.connect() as connection:
            markers = set((await connection.execute(text("""
                SELECT event_id FROM processed_events WHERE event_id=ANY(CAST(:events AS uuid[]))
            """), {"events": list(events.values())})).scalars())
            assert markers == {events[winner]}
            page = (await connection.execute(text("""
                SELECT p.title, p.projection_version, k.score FROM pages p
                JOIN page_keywords k ON k.page_id=p.id WHERE p.id=:page AND k.keyword_id=:keyword
            """), {"page": page_id, "keyword": keyword_id})).one()
            assert tuple(page) == (("after", 3, 0.5) if winner == "child_first" else ("before", 3, 0.7))

        async with engine.begin() as connection:
            owner = await connection.scalar(text("""
                SELECT page_id FROM page_keywords WHERE keyword_id=:keyword
            """), {"keyword": keyword_id})
            assert owner == page_id
            await connection.execute(text("SELECT begin_keyword_maintenance(CAST(:pages AS uuid[]))"),
                                     {"pages": [owner]})
            assert await connection.scalar(text("""
                SELECT page_id FROM page_keywords WHERE keyword_id=:keyword AND page_id=:page
            """), {"keyword": keyword_id, "page": owner}) == owner
            await record_marker(connection, victim)
            if victim == "parent_first":
                await connection.execute(text("""
                    SELECT replace_page_keywords(:page, CAST(:ids AS uuid[]), CAST(:scores AS double precision[]))
                """), {"page": page_id, "ids": [keyword_id], "scores": [0.7]})
            else:
                await connection.execute(text("UPDATE pages SET title='after' WHERE id=:page"), {"page": page_id})
        async with engine.connect() as connection:
            assert await connection.scalar(text("""
                SELECT count(*) FROM processed_events WHERE event_id=ANY(CAST(:events AS uuid[]))
            """), {"events": list(events.values())}) == 2
            page = (await connection.execute(text("""
                SELECT p.title, p.projection_version, k.score FROM pages p
                JOIN page_keywords k ON k.page_id=p.id WHERE p.id=:page AND k.keyword_id=:keyword
            """), {"page": page_id, "keyword": keyword_id})).one()
            expected_version = 5 if victim == "parent_first" else 4
            assert tuple(page) == ("after", expected_version, 0.7)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await engine.dispose()
