"""Race concurrent processors and delayed generation writes."""
import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import select

from crawler_content.application.persistence import ContentPersistence
from crawler_content.application.processing import ContentProcessor, ProcessingResult
from crawler_content.models import OutboxEvent
from crawler_content.search.client import SearchClient
from crawler_content.search.projection import SearchProjection
from crawler_content.storage import ObjectStorage

from . import test_processing_recovery
from .test_persistence import page_event
from .test_processing_recovery import extract, settings

sessions = test_processing_recovery.sessions
isolated_search_index = test_processing_recovery.isolated_search_index
storage_bucket = test_processing_recovery.storage_bucket

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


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
        if attempt == 1:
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
        assert doc['_version'] == 2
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
