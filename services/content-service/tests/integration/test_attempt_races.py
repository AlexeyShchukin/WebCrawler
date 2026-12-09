"""Race concurrent processors and delayed generation writes."""
import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy import func, select

from crawler_content.application.persistence import ContentPersistence
from crawler_content.application.processing import ContentProcessor, ProcessingResult
from crawler_content.models import OutboxEvent, Page, ProcessedEvent
from crawler_content.search.client import SearchClient
from crawler_content.search.projection import SearchProjection
from crawler_content.storage import ObjectNotFoundError, ObjectStorage

from . import test_processing_recovery
from .test_persistence import page_event
from .test_processing_recovery import extract, settings

sessions = test_processing_recovery.sessions
isolated_search_index = test_processing_recovery.isolated_search_index
storage_bucket = test_processing_recovery.storage_bucket

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_observed_extraction_error_resumes_snapshot_prepared_after_error(sessions, isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    event = page_event()
    persistence = ContentPersistence(sessions)
    both_reading = asyncio.Barrier(3)
    error_observed, allow_failure = asyncio.Event(), asyncio.Event()
    prepared, release_projection = asyncio.Event(), asyncio.Event()

    async def good_read(_key):
        await both_reading.wait()
        await asyncio.wait_for(error_observed.wait(), 10)
        return b"<title>Title</title><p>prepared content</p>"

    async def failed_read(_key):
        await both_reading.wait()
        raise ObjectNotFoundError("missing")

    class PausedFailureProcessor(ContentProcessor):
        async def _failure(self, failed_event, error):
            assert isinstance(error, ObjectNotFoundError)
            error_observed.set()
            await asyncio.wait_for(allow_failure.wait(), 10)
            return await super()._failure(failed_event, error)

    projection = SearchProjection(persistence, search)

    class PausedProjection:
        async def upsert(self, page):
            prepared.set()
            await asyncio.wait_for(release_projection.wait(), 10)
            return await projection.upsert(page)

    good_storage, failed_storage = AsyncMock(), AsyncMock()
    good_storage.read.side_effect = good_read
    failed_storage.read.side_effect = failed_read
    good = ContentProcessor(persistence, good_storage, PausedProjection(), extract, 50)
    failed = PausedFailureProcessor(persistence, failed_storage, projection, extract, 50)
    tasks = [asyncio.create_task(good.process(event)), asyncio.create_task(failed.process(event))]
    try:
        await asyncio.wait_for(both_reading.wait(), 10)
        await asyncio.wait_for(error_observed.wait(), 10)
        await asyncio.wait_for(prepared.wait(), 10)
        snapshot = await persistence.load(event)
        assert snapshot.state == "indexing_pending" and "prepared content" in snapshot.text
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
                ProcessedEvent.event_id == event.event_id)) == 1
            assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
                OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0

        allow_failure.set()
        assert await asyncio.wait_for(tasks[1], 10) == ProcessingResult.COMPLETED
        release_projection.set()
        assert await asyncio.wait_for(tasks[0], 10) == ProcessingResult.COMPLETED
        good_storage.read.assert_awaited_once()
        failed_storage.read.assert_awaited_once()
        async with sessions() as session:
            page = await session.scalar(select(Page).where(Page.url_id == event.url_id))
            ledger = await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
                ProcessedEvent.event_id == event.event_id))
            routes = (await session.scalars(select(OutboxEvent.routing_key).where(
                OutboxEvent.payload["url_id"].astext == str(event.url_id)))).all()
            assert page.processing_state == "indexed" and page.text == snapshot.text
            assert page.projection_version == snapshot.projection_version
            assert ledger == 1
            assert sorted(routes) == ["links.extracted", "page.processed"]
            document = await client.get(index=index, id=str(page.id))
            assert document["_version"] == page.projection_version
    finally:
        allow_failure.set()
        release_projection.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("first", ["prepare", "failure"])
async def test_extraction_failure_races_prepared_snapshot(sessions, isolated_search_index, first):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    event = page_event()
    persistence = ContentPersistence(sessions)
    both_reading = asyncio.Barrier(3)
    allow_good, allow_failure = asyncio.Event(), asyncio.Event()
    prepared, release_projection = asyncio.Event(), asyncio.Event()
    failure_read = AsyncMock()
    good_read = AsyncMock()

    async def good_storage(_key):
        await both_reading.wait()
        await asyncio.wait_for(allow_good.wait(), 10)
        await good_read()
        return b"<title>Title</title><p>prepared content</p>"

    async def failed_storage(_key):
        await both_reading.wait()
        await asyncio.wait_for(allow_failure.wait(), 10)
        await failure_read()
        raise ObjectNotFoundError("missing")

    projection = SearchProjection(persistence, search)

    class PausedProjection:
        async def upsert(self, page):
            prepared.set()
            await asyncio.wait_for(release_projection.wait(), 10)
            return await projection.upsert(page)

    good = ContentProcessor(persistence, type("Storage", (), {"read": staticmethod(good_storage)})(),
                            PausedProjection(), extract, 50)
    failed = ContentProcessor(persistence, type("Storage", (), {"read": staticmethod(failed_storage)})(),
                              projection, extract, 50)
    tasks = [asyncio.create_task(good.process(event)), asyncio.create_task(failed.process(event))]
    try:
        await asyncio.wait_for(both_reading.wait(), 10)
        if first == "prepare":
            allow_good.set()
            await asyncio.wait_for(prepared.wait(), 10)
            snapshot = await persistence.load(event)
            assert snapshot.state == "indexing_pending" and "prepared content" in snapshot.text
            allow_failure.set()
            assert await asyncio.wait_for(tasks[1], 10) == ProcessingResult.COMPLETED
            release_projection.set()
            assert await asyncio.wait_for(tasks[0], 10) == ProcessingResult.COMPLETED
        else:
            allow_failure.set()
            assert await asyncio.wait_for(tasks[1], 10) == ProcessingResult.FINAL_FAILED
            allow_good.set()
            assert await asyncio.wait_for(tasks[0], 10) == ProcessingResult.FINAL_FAILED
        assert good_read.await_count == 1 and failure_read.await_count == 1
        async with sessions() as session:
            page = await session.scalar(select(Page).where(Page.url_id == event.url_id))
            ledger = await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
                ProcessedEvent.event_id == event.event_id))
            routes = (await session.scalars(select(OutboxEvent.routing_key).where(
                OutboxEvent.payload["url_id"].astext == str(event.url_id)))).all()
            assert ledger == 1
            if first == "prepare":
                assert page.processing_state == "indexed" and "prepared content" in page.text
                assert page.projection_version == snapshot.projection_version
                assert sorted(routes) == ["links.extracted", "page.processed"]
                doc = await client.get(index=index, id=str(page.id))
                assert doc["_version"] == page.projection_version
            else:
                assert page.processing_state == "failed" and page.text is None
                assert routes == ["page.failed"]
                assert not await client.exists(index=index, id=str(page.id))
    finally:
        allow_good.set()
        allow_failure.set()
        release_projection.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_extraction_failure_processor_rolls_back_failed_outbox(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    storage = AsyncMock()
    storage.read.side_effect = ObjectNotFoundError("missing")
    projection = AsyncMock()
    processor = ContentProcessor(persistence, storage, projection, AsyncMock(), 50)
    engine = sessions.kw["bind"].sync_engine

    def reject_outbox(_conn, _cursor, statement, _parameters, _context, _executemany):
        if statement.upper().startswith("INSERT INTO OUTBOX_EVENTS"):
            raise RuntimeError("injected outbox failure")

    sqlalchemy_event.listen(engine, "before_cursor_execute", reject_outbox)
    try:
        with pytest.raises(RuntimeError, match="injected outbox failure"):
            await processor.process(event)
    finally:
        sqlalchemy_event.remove(engine, "before_cursor_execute", reject_outbox)
    async with sessions() as session:
        assert await session.scalar(select(Page.id).where(Page.url_id == event.url_id)) is None
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == event.event_id)) is None
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
    projection.upsert.assert_not_awaited()


async def test_concurrent_processors_finalize_once(sessions, isolated_search_index, storage_bucket):
    s3, bucket, _, _, _ = storage_bucket
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    item = page_event().model_copy(update={'content_ref': uuid4().hex})
    await s3.put_object(Bucket=bucket, Key=item.content_ref, Body=b'<p>shared</p>')
    persistence = ContentPersistence(sessions)
    async with ObjectStorage(settings(storage_bucket)) as storage:
        processors = [ContentProcessor(persistence, storage, SearchProjection(persistence, search), extract, 50)
                      for _ in range(2)]
        results = await asyncio.gather(*(processor.process(item) for processor in processors))
        assert results == [ProcessingResult.COMPLETED, ProcessingResult.COMPLETED]
    async with sessions() as session:
        outputs = (await session.scalars(select(OutboxEvent).where(
            OutboxEvent.payload['url_id'].astext == str(item.url_id)))).all()
        assert sorted(x.routing_key for x in outputs) == ['links.extracted', 'page.processed']


async def test_delayed_old_attempt_never_finalizes_over_new(sessions, isolated_search_index, storage_bucket, monkeypatch):
    s3, bucket, _, _, _ = storage_bucket
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    old = page_event().model_copy(update={'content_ref': uuid4().hex})
    new = old.model_copy(update={'event_id': uuid4(), 'fetch_attempt': 2, 'content_ref': uuid4().hex})
    await s3.put_object(Bucket=bucket, Key=old.content_ref, Body=b'<p>old text</p>')
    await s3.put_object(Bucket=bucket, Key=new.content_ref, Body=b'<p>new text</p>')
    waiting, release = asyncio.Event(), asyncio.Event()
    original = search.index_document
    async def delayed(page_id, attempt, document):
        if not waiting.is_set():
            waiting.set()
            await release.wait()
        await original(page_id, attempt, document)
    monkeypatch.setattr(search, 'index_document', delayed)
    persistence = ContentPersistence(sessions)
    async with ObjectStorage(settings(storage_bucket)) as storage:
        processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), extract, 50)
        task = asyncio.create_task(processor.process(old))
        try:
            await asyncio.wait_for(waiting.wait(), 10)
            assert await processor.process(new) == ProcessingResult.COMPLETED
        finally:
            release.set()
        assert await asyncio.wait_for(task, 10) == ProcessingResult.IGNORED
        page = await persistence.load(new)
        doc = await client.get(index=index, id=str(page.page_id))
        assert doc['_version'] == page.projection_version
        assert doc['_source']['text'] == 'new text'
    async with sessions() as session:
        outputs = (await session.scalars(select(OutboxEvent).where(
            OutboxEvent.payload['url_id'].astext == str(old.url_id)))).all()
        assert len(outputs) == 2
        assert all(x.payload['fetch_attempt'] == 2 for x in outputs)


async def test_superseded_before_projection_is_ignored_while_new_attempt_pending(sessions, monkeypatch):
    from unittest.mock import AsyncMock

    from .test_persistence import extracted

    old = page_event()
    new = old.model_copy(update={'event_id': uuid4(), 'fetch_attempt': 2, 'content_ref': 'new'})
    persistence = ContentPersistence(sessions)
    old_page = await persistence.prepare(old, extracted(), ())
    original = persistence.load_page

    async def supersede_before_read(page_id):
        await persistence.prepare(new, extracted(), ())
        return await original(page_id)

    monkeypatch.setattr(persistence, 'load_page', supersede_before_read)
    search = AsyncMock()
    processor = ContentProcessor(persistence, AsyncMock(), SearchProjection(persistence, search), AsyncMock(), 50)
    assert await processor.process(old) == ProcessingResult.IGNORED
    latest = await persistence.load(new)
    assert (latest.page_id, latest.fetch_attempt, latest.state) == (old_page.page_id, 2, 'indexing_pending')
    search.index_document.assert_not_awaited()
    async with sessions() as session:
        outputs = (await session.scalars(select(OutboxEvent).where(
            OutboxEvent.payload['url_id'].astext == str(old.url_id)))).all()
        assert outputs == []
