"""Atomic indexed-state and outbox completion against PostgreSQL."""

import asyncio
import json
from uuid import uuid4

import pytest
from crawler_contracts import LinksExtractedEvent, PageProcessedEvent
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from crawler_content.application.persistence import (
    ContentPersistence,
    ExistingGenerationError,
)
from crawler_content.models import OutboxEvent, Page

from . import test_persistence
from .test_persistence import extracted, page_event

sessions = test_persistence.sessions
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def outbox_rows(sessions, crawl_id):
    async with sessions() as session:
        return list(await session.scalars(select(OutboxEvent).where(OutboxEvent.payload["crawl_id"].astext == str(crawl_id))))


async def test_complete_requires_sent_projection_version(sessions):
    event = page_event()
    service = ContentPersistence(sessions)
    page = await service.prepare(event, extracted(), ())
    with pytest.raises(TypeError):
        await service.complete(page.page_id, event.fetch_attempt)
    assert (await service.load(event)).state == "indexing_pending"
    assert await outbox_rows(sessions, event.crawl_id) == []


async def test_complete_atomically_emits_contract_events_and_is_idempotent(sessions):
    event = page_event()
    service = ContentPersistence(sessions)
    page = await service.prepare(event, extracted(), ())
    await service.complete(page.page_id, event.fetch_attempt, projection_version=page.projection_version)
    rows = await outbox_rows(sessions, event.crawl_id)
    assert {row.routing_key for row in rows} == {"links.extracted", "page.processed"}
    assert all(row.exchange_name == "crawler.topic" and row.published_at is None for row in rows)
    links = LinksExtractedEvent.from_message_json(json.dumps(next(row.payload for row in rows if row.routing_key == "links.extracted")))
    processed = PageProcessedEvent.from_message_json(json.dumps(next(row.payload for row in rows if row.routing_key == "page.processed")))
    assert (links.crawl_id, links.url_id, links.fetch_attempt) == (event.crawl_id, event.url_id, event.fetch_attempt)
    assert tuple(map(str, links.links)) == extracted().links
    assert (processed.page_id, processed.crawl_id, processed.url_id, processed.fetch_attempt) == (
        page.page_id, event.crawl_id, event.url_id, event.fetch_attempt)
    assert {str(row.event_id) for row in rows} == {str(links.event_id), str(processed.event_id)}
    assert (await service.load_page(page.page_id)).state == "indexed"
    ids = {row.event_id for row in rows}
    await service.complete(page.page_id, event.fetch_attempt, projection_version=page.projection_version)
    assert {row.event_id for row in await outbox_rows(sessions, event.crawl_id)} == ids


async def test_empty_links_are_still_emitted(sessions):
    from dataclasses import replace

    event = page_event()
    service = ContentPersistence(sessions)
    page = await service.prepare(event, replace(extracted(), links=()), ())
    await service.complete(page.page_id, 1, projection_version=page.projection_version)
    rows = await outbox_rows(sessions, event.crawl_id)
    assert next(row.payload for row in rows if row.routing_key == "links.extracted")["links"] == []


async def test_stale_completion_cannot_finalize_newer_generation(sessions):
    old = page_event()
    service = ContentPersistence(sessions)
    page = await service.prepare(old, extracted(), ())
    newer = old.model_copy(update={"event_id": uuid4(), "fetch_attempt": 2, "content_ref": "new"})
    await service.prepare(newer, extracted(), ())
    await service.complete(page.page_id, 1, projection_version=page.projection_version)
    assert (await service.load_page(page.page_id)).state == "indexing_pending"
    assert await outbox_rows(sessions, old.crawl_id) == []
    with pytest.raises(ExistingGenerationError):
        await service.complete(page.page_id, 3, projection_version=page.projection_version)


async def test_failed_generation_does_not_produce_success(sessions):
    event = page_event()
    service = ContentPersistence(sessions)
    page = await service.prepare(event, extracted(), ())
    async with sessions() as session, session.begin():
        row = await session.get(Page, page.page_id)
        row.processing_state = "failed"
        row.error_category, row.error_detail = "indexing", "failed"
    await service.complete(page.page_id, 1, projection_version=page.projection_version)
    assert (await service.load_page(page.page_id)).state == "failed"
    assert await outbox_rows(sessions, event.crawl_id) == []


async def test_concurrent_completions_create_one_event_pair(sessions):
    event = page_event()
    service = ContentPersistence(sessions)
    page = await service.prepare(event, extracted(), ())
    await asyncio.wait_for(asyncio.gather(*(service.complete(page.page_id, 1, projection_version=page.projection_version) for _ in range(8))), 10)
    assert len(await outbox_rows(sessions, event.crawl_id)) == 2


async def test_outbox_failure_rolls_back_indexed_transition(sessions):
    event = page_event()
    service = ContentPersistence(sessions)
    page = await service.prepare(event, extracted(), ())
    engine = sessions.kw["bind"].sync_engine

    def fail_insert(_conn, _cursor, statement, _parameters, _context, _executemany):
        if statement.upper().startswith("INSERT INTO OUTBOX_EVENTS"):
            raise RuntimeError("injected outbox failure")

    sqlalchemy_event.listen(engine, "before_cursor_execute", fail_insert)
    try:
        with pytest.raises(RuntimeError, match="injected outbox failure"):
            await service.complete(page.page_id, 1, projection_version=page.projection_version)
    finally:
        sqlalchemy_event.remove(engine, "before_cursor_execute", fail_insert)
    assert (await service.load_page(page.page_id)).state == "indexing_pending"
    assert await outbox_rows(sessions, event.crawl_id) == []
    await service.complete(page.page_id, 1, projection_version=page.projection_version)
    assert len(await outbox_rows(sessions, event.crawl_id)) == 2


async def test_duplicate_event_ids_rollback_state_and_both_outbox_rows(sessions, monkeypatch):
    from crawler_content.application import persistence

    event = page_event()
    service = ContentPersistence(sessions)
    page = await service.prepare(event, extracted(), ())
    repeated_id = uuid4()
    monkeypatch.setattr(persistence, "LinksExtractedEvent", lambda **kwargs: LinksExtractedEvent(event_id=repeated_id, **kwargs))
    monkeypatch.setattr(persistence, "PageProcessedEvent", lambda **kwargs: PageProcessedEvent(event_id=repeated_id, **kwargs))
    with pytest.raises(IntegrityError):
        await service.complete(page.page_id, 1, projection_version=page.projection_version)
    assert (await service.load_page(page.page_id)).state == "indexing_pending"
    assert await outbox_rows(sessions, event.crawl_id) == []


async def test_missing_page_cannot_be_completed(sessions):
    with pytest.raises(ExistingGenerationError):
        await ContentPersistence(sessions).complete(uuid4(), 1, projection_version=1)


async def test_oversized_link_event_rolls_back_completion(sessions):
    event = page_event()
    service = ContentPersistence(sessions)
    page = await service.prepare(event, extracted(), ())
    async with sessions() as session, session.begin():
        row = await session.get(Page, page.page_id)
        row.extracted_links = ["https://example.test/" + "x" * 1048576]
    with pytest.raises(ValueError, match="payload"):
        await service.complete(page.page_id, 1, projection_version=page.projection_version)
    assert (await service.load_page(page.page_id)).state == "indexing_pending"
    assert await outbox_rows(sessions, event.crawl_id) == []
