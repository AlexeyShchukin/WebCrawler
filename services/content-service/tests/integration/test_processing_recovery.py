"""Recover the A -> Elasticsearch -> B workflow across failures."""
import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import event as sql_event
from sqlalchemy import select

from crawler_content.application.persistence import ContentPersistence
from crawler_content.application.processing import ContentProcessor, ProcessingResult
from crawler_content.domain.extraction import extract_html
from crawler_content.domain.types import ExtractionLimits
from crawler_content.models import OutboxEvent, Page, ProcessedEvent
from crawler_content.search.client import SearchClient
from crawler_content.search.projection import SearchProjection
from crawler_content.settings import ContentSettings
from crawler_content.storage import ObjectStorage

from . import test_persistence, test_search_client, test_storage
from .test_persistence import page_event

sessions = test_persistence.sessions
isolated_search_index = test_search_client.isolated_search_index
storage_bucket = test_storage.storage_bucket
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def extract(body, content_type, url):
    return await asyncio.to_thread(extract_html, body, url, content_type, ExtractionLimits())


def settings(bucket):
    _, name, endpoint, access, secret = bucket
    return ContentSettings(database_url='postgresql+asyncpg://unused:unused@localhost/content_db',
                           rabbitmq_url='amqp://localhost/', elasticsearch_url='http://localhost:9200',
                           object_storage_endpoint=endpoint, object_storage_access_key=access,
                           object_storage_secret_key=secret, object_storage_bucket=name)


@pytest.mark.parametrize('boundary', ['before_a', 'after_a', 'after_es', 'during_b', 'after_b'])
async def test_recovery_at_each_boundary(sessions, isolated_search_index, storage_bucket, monkeypatch, boundary):
    s3, bucket, _, _, _ = storage_bucket
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    item = page_event().model_copy(update={'content_ref': uuid4().hex})
    await s3.put_object(Bucket=bucket, Key=item.content_ref, Body=b'<title>Title</title><p>Recovery text</p>')
    async with ObjectStorage(settings(storage_bucket)) as storage:
        projection = SearchProjection(persistence, search)
        processor = ContentProcessor(persistence, storage, projection, extract, 50)
        if boundary == 'before_a':
            original = storage.read
            async def fail_once(*args):
                monkeypatch.setattr(storage, 'read', original)
                raise TimeoutError('before A')
            monkeypatch.setattr(storage, 'read', fail_once)
        elif boundary == 'after_a':
            original = projection.upsert
            async def fail_once(*args):
                monkeypatch.setattr(projection, 'upsert', original)
                raise TimeoutError('after A')
            monkeypatch.setattr(projection, 'upsert', fail_once)
        elif boundary == 'after_es':
            original = search.index_document
            async def fail_once(*args):
                await original(*args)
                monkeypatch.setattr(search, 'index_document', original)
                raise TimeoutError('after ES')
            monkeypatch.setattr(search, 'index_document', fail_once)
        elif boundary == 'during_b':
            engine = sessions.kw['bind'].sync_engine
            fired = False
            def fail_insert(conn, cursor, statement, parameters, context, executemany):
                nonlocal fired
                if not fired and statement.lstrip().upper().startswith('INSERT INTO OUTBOX_EVENTS'):
                    fired = True
                    raise TimeoutError('during B')
            sql_event.listen(engine, 'before_cursor_execute', fail_insert)
        if boundary != 'after_b':
            with pytest.raises(TimeoutError):
                await processor.process(item)
        else:
            assert await processor.process(item) == ProcessingResult.COMPLETED
        if boundary == 'during_b':
            sql_event.remove(engine, 'before_cursor_execute', fail_insert)
        if boundary != 'before_a':
            await s3.delete_object(Bucket=bucket, Key=item.content_ref)
        assert await processor.process(item) == ProcessingResult.COMPLETED
        assert await processor.process(item) == ProcessingResult.COMPLETED
        async with sessions() as session:
            page = await session.scalar(select(Page).where(Page.url_id == item.url_id))
            outputs = (await session.scalars(select(OutboxEvent).where(
                OutboxEvent.payload['url_id'].astext == str(item.url_id)))).all()
            assert page.processing_state == 'indexed'
            assert sorted(x.routing_key for x in outputs) == ['links.extracted', 'page.processed']
            document = await client.get(index=index, id=str(page.id))
            assert document['_version'] == page.projection_version
            assert document['_source']['text'] == 'Recovery text'


async def test_missing_object_fails_once_and_cannot_later_succeed(sessions, isolated_search_index, storage_bucket):
    s3, bucket, _, _, _ = storage_bucket
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    item = page_event().model_copy(update={'content_ref': uuid4().hex})
    async with ObjectStorage(settings(storage_bucket)) as storage:
        processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), extract, 50)
        assert await processor.process(item) == ProcessingResult.FINAL_FAILED
        await s3.put_object(Bucket=bucket, Key=item.content_ref, Body=b'<p>later</p>')
        assert await processor.process(item) == ProcessingResult.FINAL_FAILED
        async with sessions() as session:
            outputs = (await session.scalars(select(OutboxEvent).where(
                OutboxEvent.payload['url_id'].astext == str(item.url_id)))).all()
            assert [x.routing_key for x in outputs] == ['page.failed']


async def test_invalid_charset_declaration_completes_through_isolated_extraction(
        sessions, isolated_search_index, storage_bucket):
    from crawler_content.domain.isolated_extraction import extract_isolated

    s3, bucket, _, _, _ = storage_bucket
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    item = page_event().model_copy(update={'content_ref': uuid4().hex})
    await s3.put_object(Bucket=bucket, Key=item.content_ref, Body=b'<meta charset="idna"><p>Hello</p>')

    async def isolated(body, content_type, url):
        return await extract_isolated(body, url, content_type, ExtractionLimits())

    async with ObjectStorage(settings(storage_bucket)) as storage:
        processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), isolated, 50)
        assert await processor.process(item) == ProcessingResult.COMPLETED
        assert await processor.process(item) == ProcessingResult.COMPLETED
    async with sessions() as session:
        page = await session.scalar(select(Page).where(Page.url_id == item.url_id))
        outputs = (await session.scalars(select(OutboxEvent).where(
            OutboxEvent.payload['url_id'].astext == str(item.url_id)))).all()
        assert page.processing_state == 'indexed' and page.text == 'Hello'
        assert sorted(event.routing_key for event in outputs) == ['links.extracted', 'page.processed']


async def test_duplicate_and_stale_inputs_have_ledger_entries(sessions):
    persistence = ContentPersistence(sessions)
    item = page_event()
    from .test_persistence import extracted
    await persistence.prepare(item, extracted(), ())
    duplicate = item.model_copy(update={'event_id': uuid4()})
    assert (await persistence.claim_existing(duplicate))[0]
    newer = item.model_copy(update={'event_id': uuid4(), 'fetch_attempt': 2})
    await persistence.prepare(newer, extracted(), ())
    stale = item.model_copy(update={'event_id': uuid4()})
    assert await persistence.claim_existing(stale) == (True, None)
    async with sessions() as session:
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == duplicate.event_id))
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == stale.event_id))


