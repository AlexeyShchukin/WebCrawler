"""Durable final Content failures and success/failure races."""

import asyncio
import json
from dataclasses import replace
from uuid import uuid4

import pytest
from crawler_contracts import FailureCategory, FailureStage, PageFailedEvent
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy import func, select

from crawler_content.application.persistence import (
    ContentPersistence,
    ExistingGenerationError,
)
from crawler_content.domain.types import KeywordScore
from crawler_content.models import OutboxEvent, Page, ProcessedEvent

from . import test_persistence
from .test_persistence import extracted, page_event

sessions = test_persistence.sessions
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def events(sessions, crawl_id):
    async with sessions() as session:
        return list(await session.scalars(select(OutboxEvent).where(OutboxEvent.payload["crawl_id"].astext == str(crawl_id))))


async def test_failure_before_extraction_is_atomic_and_idempotent(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    await persistence.fail(event, FailureCategory.INTERNAL, "Object missing")
    await persistence.fail(event, FailureCategory.INTERNAL, "Object missing")
    page = await persistence.load(event)
    assert (page.state, page.title, page.text, page.content_ref) == ("failed", None, None, event.content_ref)
    rows = await events(sessions, event.crawl_id)
    assert len(rows) == 1 and rows[0].routing_key == "page.failed"
    failure = PageFailedEvent.from_message_json(json.dumps(rows[0].payload))
    assert (failure.stage, failure.category, failure.url_id, failure.fetch_attempt) == (
        FailureStage.CONTENT, FailureCategory.INTERNAL, event.url_id, event.fetch_attempt)
    assert failure.event_id == rows[0].event_id
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id == event.event_id)) == 1


async def test_index_failure_retains_saved_content_and_prevents_success(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    page = await persistence.prepare(event, extracted(), (KeywordScore("term", 1.0),))
    await persistence.fail(event, FailureCategory.INDEXING, "Index rejected document")
    await persistence.complete(page.page_id, event.fetch_attempt)
    failed = await persistence.load(event)
    assert (failed.state, failed.text, failed.links, failed.keywords) == (
        "failed", page.text, page.links, page.keywords)
    assert [row.routing_key for row in await events(sessions, event.crawl_id)] == ["page.failed"]


async def test_success_cannot_be_replaced_by_failure(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    page = await persistence.prepare(event, extracted(), ())
    await persistence.complete(page.page_id, 1)
    await persistence.fail(event, FailureCategory.PARSING, "late failure")
    assert (await persistence.load(event)).state == "indexed"
    assert {row.routing_key for row in await events(sessions, event.crawl_id)} == {"links.extracted", "page.processed"}


async def test_stale_failure_is_recorded_without_changing_new_generation(sessions):
    old = page_event()
    newer = old.model_copy(update={"event_id": uuid4(), "fetch_attempt": 2, "content_ref": "new"})
    stale = old.model_copy(update={"event_id": uuid4()})
    persistence = ContentPersistence(sessions)
    await persistence.prepare(old, extracted(), ())
    current = await persistence.prepare(newer, replace(extracted(), text="new text"), ())
    await persistence.fail(stale, FailureCategory.INTERNAL, "missing")
    assert await persistence.load(newer) == current
    assert await events(sessions, old.crawl_id) == []
    async with sessions() as session:
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == stale.event_id)) is not None


async def test_failure_outbox_error_rolls_back_page_and_ledger(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    engine = sessions.kw["bind"].sync_engine

    def fail_insert(_conn, _cursor, statement, _parameters, _context, _executemany):
        if statement.upper().startswith("INSERT INTO OUTBOX_EVENTS"):
            raise RuntimeError("injected")

    sqlalchemy_event.listen(engine, "before_cursor_execute", fail_insert)
    try:
        with pytest.raises(RuntimeError, match="injected"):
            await persistence.fail(event, FailureCategory.PARSING, "failed")
    finally:
        sqlalchemy_event.remove(engine, "before_cursor_execute", fail_insert)
    async with sessions() as session:
        assert await session.scalar(select(Page.id).where(Page.url_id == event.url_id)) is None
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == event.event_id)) is None
    assert await events(sessions, event.crawl_id) == []


async def test_fail_and_complete_race_has_one_terminal_outcome(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    page = await persistence.prepare(event, extracted(), ())
    await asyncio.wait_for(asyncio.gather(
        persistence.fail(event, FailureCategory.INDEXING, "failed"), persistence.complete(page.page_id, 1)), 10)
    status = (await persistence.load(event)).state
    routes = {row.routing_key for row in await events(sessions, event.crawl_id)}
    assert (status, routes) in [("failed", {"page.failed"}), ("indexed", {"links.extracted", "page.processed"})]


async def test_conflicting_event_does_not_create_failure(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    await persistence.prepare(event, extracted(), ())
    conflicting = event.model_copy(update={"event_id": uuid4(), "content_ref": "different"})
    with pytest.raises(ExistingGenerationError):
        await persistence.fail(conflicting, FailureCategory.INTERNAL, "failed")
    assert await events(sessions, event.crawl_id) == []


async def test_new_attempt_can_fail_before_extraction_without_old_content(sessions):
    old = page_event()
    newer = old.model_copy(update={"event_id": uuid4(), "fetch_attempt": 2, "content_ref": "missing"})
    persistence = ContentPersistence(sessions)
    first = await persistence.prepare(old, extracted(), (KeywordScore("oldterm", 1.0),))
    await persistence.fail(newer, FailureCategory.INTERNAL, "Object missing")
    failed = await persistence.load(newer)
    assert (failed.page_id, failed.fetch_attempt, failed.state) == (first.page_id, 2, "failed")
    assert (failed.title, failed.text, failed.links, failed.keywords) == (None, None, (), ())
    rows = await events(sessions, old.crawl_id)
    assert len(rows) == 1 and rows[0].payload["fetch_attempt"] == 2


async def test_concurrent_duplicate_failures_create_one_event(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    await asyncio.wait_for(asyncio.gather(*(
        persistence.fail(event, FailureCategory.INTERNAL, "missing") for _ in range(8)
    )), 10)
    assert len(await events(sessions, event.crawl_id)) == 1


async def test_failure_details_are_bounded_and_redact_urls_and_credentials(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    await persistence.fail(event, FailureCategory.INTERNAL,
                           "token=supersecret at https://example.test/private?token=secret " + "x" * 1200)
    rows = await events(sessions, event.crawl_id)
    detail = rows[0].payload["detail"]
    assert len(detail) == 1000
    assert "supersecret" not in detail and "example.test" not in detail and "[redacted]" in detail


async def test_same_event_id_with_altered_failure_source_is_rejected(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    await persistence.fail(event, FailureCategory.INTERNAL, "missing")
    with pytest.raises(ExistingGenerationError):
        await persistence.fail(event.model_copy(update={"content_ref": "altered"}), FailureCategory.INTERNAL, "missing")
    assert len(await events(sessions, event.crawl_id)) == 1
