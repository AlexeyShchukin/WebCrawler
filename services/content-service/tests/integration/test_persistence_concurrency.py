"""Concurrent persistence and recovery on isolated PostgreSQL and MinIO."""

import asyncio
from dataclasses import replace
from uuid import uuid4

import pytest
from crawler_contracts import FailureCategory
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError

from crawler_content.application.persistence import (
    ContentPersistence,
    ExistingGenerationError,
)
from crawler_content.domain.extraction import extract_html
from crawler_content.domain.keywords import score_keywords
from crawler_content.domain.types import ExtractionLimits, KeywordScore
from crawler_content.models import (
    Keyword,
    OutboxEvent,
    Page,
    PageKeyword,
    ProcessedEvent,
)
from crawler_content.settings import ContentSettings
from crawler_content.storage import ObjectNotFoundError, ObjectStorage

from . import test_persistence, test_storage
from .test_persistence import extracted, page_event

sessions = test_persistence.sessions
storage_bucket = test_storage.storage_bucket

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.mark.parametrize("different_event_ids", [False, True])
async def test_parallel_duplicate_events_converge(sessions, different_event_ids):
    event = page_event()
    events = [event.model_copy(update={"event_id": uuid4()}) if different_event_ids else event for _ in range(8)]
    persistence = ContentPersistence(sessions)
    scores = (KeywordScore("parallelalpha", 0.6), KeywordScore("parallelbeta", 0.4))
    results = await asyncio.wait_for(asyncio.gather(*(persistence.prepare(item, extracted(), scores) for item in events)), 10)
    assert all(item == results[0] for item in results)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Page).where(Page.url_id == event.url_id)) == 1
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id.in_([item.event_id for item in events]))) == (8 if different_event_ids else 1)
        assert await session.scalar(select(func.count()).select_from(PageKeyword).where(
            PageKeyword.page_id == results[0].page_id)) == 2
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["crawl_id"].astext == str(event.crawl_id))) == 0


async def test_colliding_url_identity_only_one_crawl_succeeds(sessions):
    first = page_event()
    other = first.model_copy(update={"event_id": uuid4(), "crawl_id": uuid4()})
    service = ContentPersistence(sessions)
    results = await asyncio.wait_for(asyncio.gather(
        service.prepare(first, extracted(), ()), service.prepare(other, extracted(), ()), return_exceptions=True), 10)
    assert sum(isinstance(result, ExistingGenerationError) for result in results) == 1
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Page).where(Page.url_id == first.url_id)) == 1
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id.in_([first.event_id, other.event_id]))) == 1


async def test_reused_event_id_on_distinct_urls_rolls_back_one_page(sessions):
    first = page_event()
    other = page_event().model_copy(update={"event_id": first.event_id})
    service = ContentPersistence(sessions)
    results = await asyncio.wait_for(asyncio.gather(
        service.prepare(first, extracted(), ()), service.prepare(other, extracted(), ()), return_exceptions=True), 10)
    assert sum(isinstance(result, ExistingGenerationError) for result in results) == 1
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Page).where(
            Page.url_id.in_([first.url_id, other.url_id]))) == 1
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id == first.event_id)) == 1


async def test_competing_attempts_recheck_after_waiting_for_page_lock(sessions):
    old = page_event()
    second = old.model_copy(update={"event_id": uuid4(), "fetch_attempt": 2, "content_ref": "second"})
    third = old.model_copy(update={"event_id": uuid4(), "fetch_attempt": 3, "content_ref": "third"})
    service = ContentPersistence(sessions)
    first = await service.prepare(old, extracted(), (KeywordScore("firstterm", 1.0),))
    async with sessions() as blocker, blocker.begin():
        await blocker.scalar(select(Page).where(Page.id == first.page_id).with_for_update())
        tasks = [asyncio.create_task(service.prepare(item, replace(extracted(), text=item.content_ref),
                                                     (KeywordScore("attempt" + str(item.fetch_attempt), 1.0),)))
                 for item in (second, third)]
        try:
            for _ in range(200):
                async with sessions() as observer:
                    count = await observer.scalar(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
                        "AND wait_event_type='Lock' AND pid <> pg_backend_pid()"
                    ))
                if count >= 2:
                    break
                await asyncio.sleep(0.01)
            else:
                pytest.fail("Both competing transactions did not block on the page row")
        finally:
            await blocker.commit()
        await asyncio.wait_for(asyncio.gather(*tasks), 10)
    latest = await service.load(third)
    assert (latest.page_id, latest.fetch_attempt, latest.text) == (first.page_id, 3, "third")
    assert latest.keywords == (KeywordScore("attempt3", 1.0),)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id.in_([second.event_id, third.event_id]))) == 2


async def test_prepare_locks_parent_before_touching_keyword_link(sessions, monkeypatch):
    from crawler_content.application import persistence as module

    service = ContentPersistence(sessions)
    old = page_event()
    newer = old.model_copy(update={"event_id": uuid4(), "fetch_attempt": 2, "content_ref": "new/key"})
    source = await service.prepare(old, extracted(), (KeywordScore("ac3original", 0.6),))
    destination = await service.prepare(page_event(), extracted(), ())
    async with sessions() as session:
        keyword_id = await session.scalar(select(Keyword.id).where(Keyword.normalized_term == "ac3original"))

    ready, release, editor_ready = asyncio.Event(), asyncio.Event(), asyncio.Event()
    prepare_pid = editor_pid = None
    original_lookup = module._get_keyword_ids

    async def pause_before_keyword_mutation(session, terms):
        nonlocal prepare_pid
        result = await original_lookup(session, terms)
        prepare_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        ready.set()
        await asyncio.wait_for(release.wait(), 10)
        return result

    monkeypatch.setattr(module, "_get_keyword_ids", pause_before_keyword_mutation)

    async def move_old_link():
        nonlocal editor_pid
        async with sessions() as session, session.begin():
            editor_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            editor_ready.set()
            await session.execute(text("""
                SELECT public.move_page_keywords(:source, :destination, CAST(:keywords AS uuid[]))
            """), {"source": source.page_id, "destination": destination.page_id, "keywords": [keyword_id]})

    prepare_task = asyncio.create_task(service.prepare(
        newer, replace(extracted(), text="new"), (KeywordScore("ac3replacement", 0.8),),
    ))
    editor_task = None
    try:
        await asyncio.wait_for(ready.wait(), 10)
        editor_task = asyncio.create_task(move_old_link())
        await asyncio.wait_for(editor_ready.wait(), 10)
        async with sessions() as observer:
            async def wait_for_parent_lock():
                while not await observer.scalar(text(
                    "SELECT :prepare = ANY(pg_blocking_pids(:editor))"
                ), {"prepare": prepare_pid, "editor": editor_pid}):
                    await asyncio.sleep(0.01)
            await asyncio.wait_for(wait_for_parent_lock(), 10)
            row = (await observer.execute(text("""
                SELECT page_id, keyword_id FROM page_keywords
                WHERE page_id=:page AND keyword_id=:keyword FOR UPDATE NOWAIT
            """), {"page": source.page_id, "keyword": keyword_id})).one()
            assert row == (source.page_id, keyword_id)
            await observer.rollback()
        release.set()
        prepared = await asyncio.wait_for(prepare_task, 10)
        with pytest.raises(DBAPIError, match="keyword membership changed"):
            await asyncio.wait_for(editor_task, 10)
        assert prepared.projection_version == 5
        assert prepared.keywords == (KeywordScore("ac3replacement", 0.8),)
        assert await service.load(newer) == prepared
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(PageKeyword).where(
                PageKeyword.page_id == destination.page_id)) == 0
    finally:
        release.set()
        for task in (prepare_task, editor_task):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(*(task for task in (prepare_task, editor_task) if task is not None),
                             return_exceptions=True)


async def test_concurrent_keyword_upserts_do_not_deadlock(sessions):
    service = ContentPersistence(sessions)
    first, second = page_event(), page_event()
    keywords = (KeywordScore("concurrentzulu", 0.5), KeywordScore("concurrentalpha", 0.5))
    pages = await asyncio.wait_for(asyncio.gather(
        service.prepare(first, extracted(), keywords), service.prepare(second, extracted(), keywords[::-1])), 10)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Keyword).where(
            Keyword.normalized_term.in_([item.term for item in keywords]))) == 2
        assert await session.scalar(select(func.count()).select_from(PageKeyword).where(
            PageKeyword.page_id.in_([page.page_id for page in pages]))) == 4


async def test_concurrent_keyword_upserts_across_batches_keep_lock_order(sessions, monkeypatch):
    from crawler_content.application import persistence

    monkeypatch.setattr(persistence, "_KEYWORD_BATCH_SIZE", 2)
    service = ContentPersistence(sessions)
    first, second = page_event(), page_event()
    keywords = tuple(KeywordScore(f"multibatch{number}", 0.2) for number in range(5))
    pages = await asyncio.wait_for(asyncio.gather(
        service.prepare(first, extracted(), keywords), service.prepare(second, extracted(), keywords[::-1])), 10)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Keyword).where(
            Keyword.normalized_term.in_([item.term for item in keywords]))) == 5
        assert await session.scalar(select(func.count()).select_from(PageKeyword).where(
            PageKeyword.page_id.in_([page.page_id for page in pages]))) == 10


async def test_failed_transaction_leaves_no_partial_state(sessions):
    event = page_event()
    with pytest.raises(IntegrityError):
        await ContentPersistence(sessions).prepare(event, extracted(),
                                                   (KeywordScore("zzbroken" + uuid4().hex, 0.0),))
    async with sessions() as session:
        assert await session.scalar(select(Page.id).where(Page.url_id == event.url_id)) is None
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == event.event_id)) is None


async def test_committed_pending_page_resumes_after_raw_object_deletion(sessions, storage_bucket):
    client, bucket, endpoint, access, secret = storage_bucket
    key = "snapshots/" + uuid4().hex + ".html"
    body = b'<title>Example</title><p>hello world</p><a href="/next">next</a>'
    await client.put_object(Bucket=bucket, Key=key, Body=body)
    settings = ContentSettings(
        database_url="postgresql+asyncpg://unused:unused@localhost/content_db", rabbitmq_url="amqp://localhost/",
        elasticsearch_url="http://localhost:9200", object_storage_endpoint=endpoint,
        object_storage_access_key=access, object_storage_secret_key=secret, object_storage_bucket=bucket,
    )
    event = page_event().model_copy(update={"content_ref": key})
    async with ObjectStorage(settings) as storage:
        raw = await storage.read(key)
        parsed = extract_html(raw, str(event.final_url), event.content_type, ExtractionLimits())
        service = ContentPersistence(sessions)
        prepared = await service.prepare(event, parsed, score_keywords(parsed.title, parsed.text, 50))
        await client.delete_object(Bucket=bucket, Key=key)
        with pytest.raises(ObjectNotFoundError):
            await storage.read(key)
        resumed = await service.load(event)
    assert resumed == prepared
    assert resumed.state == "indexing_pending"
    assert resumed.links == ("https://example.test/next",)

@pytest.mark.parametrize("newer_fails", [True, False])
async def test_prepare_and_fail_competing_generations_keep_newest(sessions, newer_fails):
    first = page_event()
    old = first.model_copy(update={"event_id": uuid4(), "fetch_attempt": 2, "content_ref": "old"})
    new = first.model_copy(update={"event_id": uuid4(), "fetch_attempt": 3, "content_ref": "new"})
    persistence = ContentPersistence(sessions)
    initial = await persistence.prepare(first, extracted(), (KeywordScore("initial", 1.0),))

    async def prepare(item):
        return await persistence.prepare(item, replace(extracted(), text=item.content_ref),
                                         (KeywordScore(item.content_ref, 1.0),))

    async def fail(item):
        await persistence.fail(item, FailureCategory.INTERNAL, "Object missing")

    async with sessions() as blocker, blocker.begin():
        await blocker.scalar(select(Page).where(Page.id == initial.page_id).with_for_update())
        tasks = [asyncio.create_task(prepare(old) if newer_fails else fail(old)),
                 asyncio.create_task(fail(new) if newer_fails else prepare(new))]
        try:
            for _ in range(200):
                async with sessions() as observer:
                    count = await observer.scalar(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
                        "AND wait_event_type='Lock' AND pid <> pg_backend_pid()"
                    ))
                if count >= 2:
                    break
                await asyncio.sleep(0.01)
            else:
                pytest.fail("Both competing transactions did not block on the page row")
        finally:
            await blocker.commit()
        await asyncio.wait_for(asyncio.gather(*tasks), 10)

    latest = await persistence.load(new)
    assert (latest.page_id, latest.fetch_attempt, latest.content_ref) == (initial.page_id, 3, "new")
    if newer_fails:
        assert (latest.state, latest.text, latest.keywords) == ("failed", None, ())
    else:
        assert (latest.state, latest.text, latest.keywords) == (
            "indexing_pending", "new", (KeywordScore("new", 1.0),))
    async with sessions() as session:
        markers = await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id.in_([old.event_id, new.event_id])))
        assert markers == 2
        failures = (await session.scalars(select(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(first.url_id)))).all()
        assert all(row.routing_key == "page.failed" for row in failures)
        assert all(row.payload["fetch_attempt"] == (3 if newer_fails else 2) for row in failures)
        if newer_fails:
            assert len(failures) == 1
