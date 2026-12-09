"""Rebuild indexed pages into a dedicated Elasticsearch index."""

import os
from uuid import uuid4

import pytest
import pytest_asyncio
from crawler_contracts import PageFetchedEvent
from elasticsearch import AsyncElasticsearch
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.types import ExtractedPage, KeywordScore
from crawler_content.search.rebuild import RebuildError, _run, rebuild, validate_rebuild

from . import test_broker_delivery, test_storage

storage_bucket = test_storage.storage_bucket
broker_channel = test_broker_delivery.broker_channel

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]














async def test_rebuild_paginates_and_can_repeat(rebuild_sessions, monkeypatch):
    sessions = rebuild_sessions
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(sessions)
        pages = []
        for index in range(3):
            event = PageFetchedEvent(crawl_id=uuid4(), url_id=uuid4(), fetch_attempt=1,
                                     final_url=f"https://example.test/{index}", http_status=200,
                                     content_type="text/html", content_ref="object")
            extracted = ExtractedPage(title="title", text="some searchable text", canonical_url=None,
                                      links=(), title_truncated=False, text_truncated=False,
                                      links_truncated=False)
            page = await persistence.prepare(event, extracted, (KeywordScore("searchable", 0.5),))
            if index < 2:
                await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
                pages.append(page)
        for _ in range(2):
            assert await rebuild(sessions, client, target, "nonexistent-active", 1) == 2
        for page in pages:
            result = await client.get(index=target, id=str(page.page_id))
            assert result["_version"] == page.projection_version
            assert result["_source"]["text"] == "some searchable text"
            assert result["_source"]["keywords"] == ["searchable"]
        assert await validate_rebuild(sessions, client, target, pages[0].page_id, "searchable",
                                      "some searchable text") == 2
        monkeypatch.setenv("DATABASE_URL", sessions.kw["bind"].url.render_as_string(hide_password=False))
        monkeypatch.setenv("ELASTICSEARCH_URL", os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL",
                                                             "http://127.0.0.1:9200"))
        monkeypatch.setenv("ELASTICSEARCH_INDEX", "nonexistent-active")
        result = await _run(target, 1, pages[0].page_id, "searchable", "some searchable text")
        assert result == 2
        with pytest.raises(RebuildError, match="query"):
            await validate_rebuild(sessions, client, target, pages[0].page_id, "searchable", "absent phrase")
        await client.index(index=target, id=str(pages[0].page_id), document={"title": "wrong"})
        with pytest.raises(RebuildError, match="document"):
            await validate_rebuild(sessions, client, target, pages[0].page_id, "searchable",
                                   "some searchable text")
        await client.index(index=target, id=str(uuid4()), document={"title": "extra"})
        with pytest.raises(RebuildError, match="count"):
            await validate_rebuild(sessions, client, target, pages[0].page_id, "searchable",
                                   "some searchable text")
        with pytest.raises(ValueError):
            await rebuild(sessions, client, target, target, 1)
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


async def test_existing_unowned_target_rejected(isolated_database):
    engine = create_async_engine(isolated_database)
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        await client.indices.create(index=target)
        with pytest.raises(RebuildError):
            await rebuild(async_sessionmaker(engine), client, target, "nonexistent-active")
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()
        await engine.dispose()

async def test_target_under_active_alias_is_rejected(isolated_database):
    engine = create_async_engine(isolated_database)
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    alias = "content-alias-" + uuid4().hex
    try:
        await client.indices.create(index=target, aliases={alias: {}})
        with pytest.raises(RebuildError):
            await rebuild(async_sessionmaker(engine), client, target, alias)
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()
        await engine.dispose()










# Each rebuild fixture uses a database migrated independently from the shared database.
@pytest_asyncio.fixture
async def rebuild_sessions(isolated_database):
    import asyncio
    import sys

    from sqlalchemy import text
    from sqlalchemy.engine import make_url

    name = "rebuild_test_" + uuid4().hex
    base = make_url(isolated_database)
    admin = create_async_engine(base.set(database="postgres"), isolation_level="AUTOCOMMIT")
    async with admin.connect() as connection:
        await connection.execute(text(f'CREATE DATABASE "{name}"'))
    test_url = base.set(database=name).render_as_string(hide_password=False)
    engine = create_async_engine(test_url)
    try:
        env = os.environ.copy()
        env["DATABASE_URL"] = test_url
        for args in (("-m", "alembic", "upgrade", "0002_outbox_retry_schedule"),
                     ("-m", "crawler_content.bootstrap"),
                     ("-m", "alembic", "upgrade", "head")):
            process = await asyncio.create_subprocess_exec(sys.executable, *args, env=env)
            if await process.wait() != 0:
                raise RuntimeError("Failed to migrate rebuild test database")
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()
        async with admin.connect() as connection:
            await connection.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
        await admin.dispose()


async def snapshot_tables(sessions):
    from sqlalchemy import select

    from crawler_content.models import (
        Keyword,
        OutboxEvent,
        Page,
        PageKeyword,
        ProcessedEvent,
    )

    result = {}
    async with sessions() as session:
        for model in (Page, Keyword, PageKeyword, ProcessedEvent, OutboxEvent):
            rows = (await session.execute(select(model.__table__))).mappings().all()
            result[model.__tablename__] = sorted((dict(row) for row in rows), key=repr)
    return result






async def test_empty_rebuild_in_isolated_database(rebuild_sessions):
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        before = await snapshot_tables(rebuild_sessions)
        assert await rebuild(rebuild_sessions, client, target, "nonexistent-active") == 0
        assert await validate_rebuild(rebuild_sessions, client, target) == 0
        assert await snapshot_tables(rebuild_sessions) == before
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


async def test_partial_bulk_failure_can_repeat_without_database_changes(rebuild_sessions):
    from crawler_content.application.persistence import ContentPersistence

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    persistence = ContentPersistence(rebuild_sessions)
    try:
        pages = []
        for _ in range(2):
            page = await persistence.prepare(page_event(), extracted(), ())
            await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
            pages.append(page)
        before = await snapshot_tables(rebuild_sessions)

        class PartialFailure:
            indices = client.indices

            async def bulk(self, *, index, operations):
                result = await client.bulk(index=index, operations=operations[:2])
                return {"items": [result["items"][0],
                                  {"index": {"_id": operations[2]["index"]["_id"], "status": 400}}]}

        with pytest.raises(RebuildError, match="item"):
            await rebuild(rebuild_sessions, PartialFailure(), target, "nonexistent-active", 2)
        assert await snapshot_tables(rebuild_sessions) == before
        assert await rebuild(rebuild_sessions, client, target, "nonexistent-active", 2) == 2
        for page in pages:
            document = await client.get(index=target, id=str(page.page_id))
            assert document["_version"] == page.projection_version
            assert document["_source"]["text"] == page.text
        assert await snapshot_tables(rebuild_sessions) == before
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


async def test_rebuild_after_snapshot_and_original_index_loss(
        rebuild_sessions, storage_bucket, broker_channel, monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    import aio_pika
    from sqlalchemy import select

    from crawler_content.application.persistence import ContentPersistence
    from crawler_content.application.processing import (
        ContentProcessor,
        ProcessingResult,
    )
    from crawler_content.messaging.consumer import consumer_callback
    from crawler_content.models import OutboxEvent, Page
    from crawler_content.schemas import SearchQuery
    from crawler_content.search.client import SearchClient
    from crawler_content.search.projection import SearchProjection
    from crawler_content.storage import ObjectStorage

    from .test_persistence import extracted, page_event
    from .test_processing_recovery import extract, settings

    s3, bucket, _, _, _ = storage_bucket
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    original = "content-test-" + uuid4().hex
    target = "content-test-" + uuid4().hex
    persistence = ContentPersistence(rebuild_sessions)
    try:
        search = SearchClient(client, original)
        await search.ensure_index()
        events = [page_event().model_copy(update={"content_ref": uuid4().hex}) for _ in range(2)]
        async with ObjectStorage(settings(storage_bucket)) as storage:
            processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), extract, 50)
            for event in events:
                await s3.put_object(Bucket=bucket, Key=event.content_ref,
                                    Body=b"<title>Rebuild example</title><p>rarephrase sample text</p>")
                assert await processor.process(event) == ProcessingResult.COMPLETED
            pending_event = page_event()
            pending = await persistence.prepare(pending_event, extracted(), (KeywordScore("pending", 0.5),))
            await client.indices.refresh(index=original)
            queries = [SearchQuery(q="rarephrase"), SearchQuery(q='"rarephrase sample"')]
            original_results = [await search.search(query) for query in queries]
            queue = await broker_channel.declare_queue(exclusive=True, auto_delete=False)
            async def previous_consumer(message):
                raise AssertionError("Consumer should be stopped during rebuild")
            tag = await queue.consume(previous_consumer)
            await queue.cancel(tag)
            await broker_channel.default_exchange.publish(
                aio_pika.Message(pending_event.model_dump_json().encode(), message_id=str(pending_event.event_id)),
                routing_key=queue.name,
            )
            before = await snapshot_tables(rebuild_sessions)
            for event in events:
                await s3.delete_object(Bucket=bucket, Key=event.content_ref)
            await client.indices.delete(index=original)
            read = AsyncMock(side_effect=AssertionError("Unexpected object read"))
            connect = AsyncMock(side_effect=AssertionError("Unexpected broker connection"))
            monkeypatch.setattr(storage, "read", read)
            monkeypatch.setattr(aio_pika, "connect_robust", connect)
            assert await rebuild(rebuild_sessions, client, target, original, 1) == 2
            await client.indices.refresh(index=target)
            rebuilt_search = SearchClient(client, target)
            for query, expected in zip(queries, original_results, strict=True):
                actual = await rebuilt_search.search(query)
                assert [(x.page_id, x.title, x.url) for x in actual.items] == [
                    (x.page_id, x.title, x.url) for x in expected.items]
                assert actual.total == expected.total == 2
            for event in events:
                page = await persistence.load(event)
                doc = (await client.get(index=target, id=str(page.page_id)))["_source"]
                assert doc["text"] == page.text
                assert doc["keywords"] == [keyword.term for keyword in page.keywords]
            assert not (await client.exists(index=target, id=str(pending.page_id)))
            assert await snapshot_tables(rebuild_sessions) == before
            read.assert_not_awaited()
            connect.assert_not_awaited()
            restarted = ContentProcessor(persistence, storage, SearchProjection(persistence, rebuilt_search), extract, 50)
            completed = asyncio.Event()
            callback = consumer_callback(restarted, concurrency=1, requeue_delay=0)
            async def receive(message):
                await callback(message)
                completed.set()
            tag = await queue.consume(receive)
            await asyncio.wait_for(completed.wait(), timeout=10)
            await queue.cancel(tag)
            assert await queue.get(timeout=1, fail=False) is None
            read.assert_not_awaited()
            async with rebuild_sessions() as session:
                page = await session.get(Page, pending.page_id)
                assert page.processing_state == "indexed"
                outbox = (await session.scalars(select(OutboxEvent).where(
                    OutboxEvent.payload["url_id"].astext == str(pending_event.url_id)))).all()
                assert sorted(item.routing_key for item in outbox) == ["links.extracted", "page.processed"]
            assert await client.exists(index=target, id=str(pending.page_id))
    finally:
        for index in (original, target):
            await client.options(ignore_status=404).indices.delete(index=index)
        await client.close()




async def test_rebuild_updates_changed_content_at_same_fetch_attempt(rebuild_sessions):
    from sqlalchemy import update

    from crawler_content.models import Page

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(rebuild_sessions)
        page = await persistence.prepare(page_event(), extracted(), ())
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        assert await rebuild(rebuild_sessions, client, target, "nonexistent-active") == 1
        original = (await client.get(index=target, id=str(page.page_id)))["_source"]
        async with rebuild_sessions.begin() as session:
            await session.execute(update(Page).where(Page.id == page.page_id).values(title="changed"))
        assert await rebuild(rebuild_sessions, client, target, "nonexistent-active") == 1
        updated = await client.get(index=target, id=str(page.page_id))
        assert updated["_source"]["title"] == "changed"
        assert updated["_source"] != original
        assert updated["_version"] > page.projection_version
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()
