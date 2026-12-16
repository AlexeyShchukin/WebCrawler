"""Committed PostgreSQL projections against Elasticsearch 8.17."""

import asyncio
from dataclasses import replace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from crawler_contracts import FailureCategory
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch import ApiError, ConflictError
from sqlalchemy import func, select

from crawler_content.application.persistence import ContentPersistence
from crawler_content.application.processing import ContentProcessor, ProcessingResult
from crawler_content.domain.types import KeywordScore, ProjectionToken
from crawler_content.failures import (
    FailureDisposition,
    ProjectionSuperseded,
    classify_failure,
)
from crawler_content.models import OutboxEvent, Page, ProcessedEvent
from crawler_content.search.client import (
    IncompatibleMappingError,
    InvalidIndexResponseError,
    SearchClient,
    SearchDocumentRejected,
)
from crawler_content.search.projection import ProjectionStateError, SearchProjection

from . import test_persistence, test_search_client
from .test_persistence import extracted, page_event

sessions = test_persistence.sessions
isolated_search_index = test_search_client.isolated_search_index
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_replaced_index_blocks_managed_projection_until_verified_recovery(sessions, isolated_search_index):
    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    original_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), ())
    managed = SearchClient(client, index, expected_uuid=original_uuid)
    await client.indices.delete(index=index)
    await SearchClient(client, index).ensure_index()
    replacement_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    assert replacement_uuid != original_uuid
    with pytest.raises(IncompatibleMappingError):
        await SearchProjection(persistence, managed).upsert(page)
    assert not await client.exists(index=index, id=str(page.page_id))
    assert (await persistence.load(event)).state == "indexing_pending"
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id == event.event_id)) == 1
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
    token = await SearchProjection(persistence, SearchClient(client, index, expected_uuid=replacement_uuid)).upsert(page)
    assert await persistence.complete(token.page_id, token.fetch_attempt,
                                      projection_version=token.projection_version) == "indexed"
    async with sessions() as session:
        routes = (await session.scalars(select(OutboxEvent.routing_key).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id)))).all()
        assert sorted(routes) == ["links.extracted", "page.processed"]


async def test_index_replacement_after_write_blocks_settlement(sessions, isolated_search_index, monkeypatch):
    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    original_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), ())
    managed = SearchClient(client, index, expected_uuid=original_uuid)
    written, release = asyncio.Event(), asyncio.Event()
    original_index = client.index

    async def hold_response(*args, **kwargs):
        response = await original_index(*args, **kwargs)
        written.set()
        await asyncio.wait_for(release.wait(), 10)
        return response

    monkeypatch.setattr(client, "index", hold_response)
    task = asyncio.create_task(SearchProjection(persistence, managed).upsert(page))
    try:
        await asyncio.wait_for(written.wait(), 10)
        await client.indices.delete(index=index)
        await SearchClient(client, index).ensure_index()
        release.set()
        with pytest.raises(IncompatibleMappingError):
            await asyncio.wait_for(task, 10)
        assert (await persistence.load(event)).state == "indexing_pending"
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
                OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
    finally:
        release.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_projection_writes_database_version_with_strict_external(sessions, isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), (KeywordScore("versiontest", 1.0),))
    assert page.projection_version > page.fetch_attempt
    await SearchProjection(persistence, search).upsert(page)
    document = await client.get(index=index, id=str(page.page_id))
    assert document["_version"] == page.projection_version
    with pytest.raises(ConflictError):
        await search.index_document(page.page_id, page.projection_version, document["_source"])


@pytest.mark.parametrize("field,mutation", [
    ("_id", "missing"), ("_id", "wrong"), ("_version", "missing"), ("_version", "wrong"),
    ("_index", "missing"), ("_index", "wrong"), ("result", "missing"), ("result", "noop"),
])
async def test_invalid_index_receipt_does_not_finalize_page(
    sessions, isolated_search_index, monkeypatch, field, mutation,
):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), (KeywordScore("receiptcheck", 1.0),))
    original = client.index

    async def malformed_receipt(**kwargs):
        response = await original(**kwargs)
        receipt = dict(response.body)
        if mutation == "missing":
            del receipt[field]
        else:
            receipt[field] = page.projection_version + 1 if field == "_version" else mutation
        return receipt

    monkeypatch.setattr(client, "index", malformed_receipt)
    processor = ContentProcessor(persistence, AsyncMock(), SearchProjection(persistence, search), AsyncMock(), 50)
    with pytest.raises(InvalidIndexResponseError):
        await processor.process(event)
    assert (await persistence.load(event)).state == "indexing_pending"
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0


@pytest.mark.parametrize("condition", ["missing", "regressed_indexed", "regressed_failed"])
async def test_projection_integrity_errors_are_not_hidden_by_terminal_state(
    sessions, isolated_search_index, monkeypatch, condition,
):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), (KeywordScore("integritycheck", 1.0),))
    assert page.projection_version > 1
    committed = None if condition == "missing" else replace(page, projection_version=page.projection_version - 1)
    monkeypatch.setattr(persistence, "load_page", AsyncMock(return_value=committed))
    state = "failed" if condition == "regressed_failed" else "indexed"
    monkeypatch.setattr(persistence, "load", AsyncMock(return_value=replace(page, state=state)))
    processor = ContentProcessor(persistence, AsyncMock(), SearchProjection(persistence, search), AsyncMock(), 50)
    with pytest.raises(ProjectionStateError):
        await processor.process(event)
    persistence.load.assert_not_awaited()
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0


@pytest.mark.parametrize("terminal", ["indexed", "failed"])
async def test_matching_terminal_state_after_claim_is_idempotent(sessions, isolated_search_index, monkeypatch, terminal):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), (KeywordScore("terminalrace", 1.0),))
    original_load = persistence.load_page

    async def finish_before_load(page_id):
        token = ProjectionToken(page.page_id, page.fetch_attempt, page.projection_version)
        if terminal == "indexed":
            await persistence.complete(page_id, token.fetch_attempt, projection_version=token.projection_version)
        else:
            await persistence.fail_indexing(token, FailureCategory.INDEXING, "rejected")
        return await original_load(page_id)

    monkeypatch.setattr(persistence, "load_page", finish_before_load)
    processor = ContentProcessor(persistence, AsyncMock(), SearchProjection(persistence, search), AsyncMock(), 50)
    expected = ProcessingResult.COMPLETED if terminal == "indexed" else ProcessingResult.FINAL_FAILED
    assert await processor.process(event) == expected
    assert not await client.exists(index=index, id=str(page.page_id))


async def test_delayed_old_write_same_attempt_retries_without_stale_settlement(
    sessions, isolated_search_index, monkeypatch,
):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    original_page = await persistence.prepare(event, extracted(), (KeywordScore("oldrace", 1.0),))
    original_index = search.index_document
    waiting, release = asyncio.Event(), asyncio.Event()

    async def delayed(page_id, version, document):
        if version == original_page.projection_version:
            waiting.set()
            await asyncio.wait_for(release.wait(), 10)
        await original_index(page_id, version, document)

    monkeypatch.setattr(search, "index_document", delayed)
    projection = SearchProjection(persistence, search)
    processor = ContentProcessor(persistence, AsyncMock(), projection, AsyncMock(), 50)
    old_task = asyncio.create_task(processor.process(event))
    try:
        await asyncio.wait_for(waiting.wait(), 10)
        async with persistence.maintenance([original_page.page_id]) as session:
            page = await session.get(Page, original_page.page_id)
            page.title = "new projection"
        newer = await persistence.load(event)
        assert newer.projection_version > original_page.projection_version
        assert (await projection.upsert(newer)).projection_version == newer.projection_version
        release.set()
        with pytest.raises(ProjectionSuperseded) as caught:
            await asyncio.wait_for(old_task, 10)
        assert caught.value.token.projection_version == original_page.projection_version
        assert (await persistence.load(event)).state == "indexing_pending"
        document = await client.get(index=index, id=str(original_page.page_id))
        assert (document["_version"], document["_source"]["title"]) == (newer.projection_version, "new projection")
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
                OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
        assert await processor.process(event) == ProcessingResult.COMPLETED
        async with sessions() as session:
            routes = (await session.scalars(select(OutboxEvent.routing_key).where(
                OutboxEvent.payload["url_id"].astext == str(event.url_id)))).all()
            assert sorted(routes) == ["links.extracted", "page.processed"]
    finally:
        release.set()
        if not old_task.done():
            old_task.cancel()
        await asyncio.gather(old_task, return_exceptions=True)


@pytest.mark.parametrize("rejected", [False, True])
async def test_same_attempt_changed_after_send_never_settles_old_version(
    sessions, isolated_search_index, monkeypatch, rejected,
):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), (KeywordScore("tokenrace", 1.0),))
    waiting, release = asyncio.Event(), asyncio.Event()
    original = search.index_document
    sent = []

    async def delayed(page_id, version, document):
        sent.append(version)
        if not rejected:
            await original(page_id, version, document)
        waiting.set()
        await asyncio.wait_for(release.wait(), 10)
        if rejected:
            meta = ApiResponseMeta(400, "1.1", HttpHeaders(), 0.0, NodeConfig("http", "localhost", 9200))
            error = ApiError("rejected", meta, {"error": {"type": "document_parsing_exception"}})
            raise SearchDocumentRejected(classify_failure(error)) from error

    monkeypatch.setattr(search, "index_document", delayed)
    processor = ContentProcessor(persistence, AsyncMock(), SearchProjection(persistence, search), AsyncMock(), 50)
    task = asyncio.create_task(processor.process(event))
    try:
        await asyncio.wait_for(waiting.wait(), 10)
        async with persistence.maintenance([page.page_id]) as session:
            row = await session.get(Page, page.page_id)
            row.title = "new projection"
        release.set()
        with pytest.raises(ProjectionSuperseded) as caught:
            await asyncio.wait_for(task, 10)
        assert caught.value.token.projection_version == page.projection_version
        assert caught.value.token.fetch_attempt == page.fetch_attempt
        assert caught.value.token.page_id == page.page_id
        latest = await persistence.load(event)
        assert sent == [page.projection_version]
        assert latest.projection_version > sent[0] and latest.state == "indexing_pending"
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
                OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
        monkeypatch.setattr(search, "index_document", original)
        assert await processor.process(event) == ProcessingResult.COMPLETED
        async with sessions() as session:
            routes = (await session.scalars(select(OutboxEvent.routing_key).where(
                OutboxEvent.payload["url_id"].astext == str(event.url_id)))).all()
            assert sorted(routes) == ["links.extracted", "page.processed"]
    finally:
        release.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_document_rejection_settles_reloaded_sent_version(sessions, isolated_search_index, monkeypatch):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    initial = await persistence.prepare(event, extracted(), (KeywordScore("reloadversion", 1.0),))
    original_load = persistence.load_page
    sent = []

    async def change_before_reload(page_id):
        async with persistence.maintenance([page_id]) as session:
            page = await session.get(Page, page_id)
            page.title = "reloaded title"
        monkeypatch.setattr(persistence, "load_page", original_load)
        return await original_load(page_id)

    async def reject(page_id, version, document):
        sent.append((page_id, version, document["title"]))
        meta = ApiResponseMeta(400, "1.1", HttpHeaders(), 0.0, NodeConfig("http", "localhost", 9200))
        error = ApiError("private", meta, {"error": {"type": "document_parsing_exception"}})
        raise SearchDocumentRejected(classify_failure(error)) from error

    monkeypatch.setattr(persistence, "load_page", change_before_reload)
    monkeypatch.setattr(search, "index_document", reject)
    processor = ContentProcessor(persistence, AsyncMock(), SearchProjection(persistence, search), AsyncMock(), 50)
    assert await processor.process(event) == ProcessingResult.FINAL_FAILED
    failed = await persistence.load(event)
    assert sent == [(initial.page_id, initial.projection_version + 1, "reloaded title")]
    assert (failed.state, failed.projection_version) == ("failed", sent[0][1])
    async with sessions() as session:
        routes = (await session.scalars(select(OutboxEvent.routing_key).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id)))).all()
        assert routes == ["page.failed"]


async def test_committed_projection_and_lost_response_retry(sessions, isolated_search_index, monkeypatch):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), (KeywordScore("searchword", 1.0),))
    original = search.index_document
    calls = []

    async def lost_once(page_id, attempt, document):
        calls.append((page_id, attempt, document))
        await original(page_id, attempt, document)
        if len(calls) == 1:
            raise TimeoutError("response lost after Elasticsearch accepted the write")

    monkeypatch.setattr(search, "index_document", lost_once)
    projection = SearchProjection(persistence, search)
    with pytest.raises(TimeoutError):
        await projection.upsert(replace(page, text="uncommitted"))
    await projection.upsert(page)
    assert calls[0] == calls[1]
    document = await client.get(index=index, id=str(page.page_id))
    assert document["_version"] == page.projection_version
    assert document["_source"] == {
        "page_id": str(page.page_id), "crawl_id": str(page.crawl_id), "url": str(event.final_url),
        "title": "Title", "text": "Text body", "keywords": ["searchword"],
    }
    await client.indices.refresh(index=index)
    hits = await client.search(index=index, query={"match": {"text": "body"}})
    assert hits["hits"]["total"]["value"] == 1


async def test_delayed_old_write_cannot_replace_newer_generation(sessions, isolated_search_index, monkeypatch):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    old = await persistence.prepare(event, extracted(), (KeywordScore("old", 1.0),))
    original = search.index_document
    waiting = asyncio.Event()
    resume = asyncio.Event()

    async def delayed(page_id, attempt, document):
        if attempt == old.projection_version:
            waiting.set()
            await resume.wait()
        await original(page_id, attempt, document)

    monkeypatch.setattr(search, "index_document", delayed)
    projection = SearchProjection(persistence, search)
    old_task = asyncio.create_task(projection.upsert(old))
    try:
        await asyncio.wait_for(waiting.wait(), 5)
        newer_event = event.model_copy(update={"event_id": uuid4(), "fetch_attempt": 2, "content_ref": "new"})
        newer = await persistence.prepare(newer_event, replace(extracted(), text="new content"),
                                          (KeywordScore("new", 1.0),))
        await projection.upsert(newer)
    finally:
        resume.set()
        await asyncio.wait_for(old_task, 5)
    document = await client.get(index=index, id=str(old.page_id))
    assert document["_version"] == newer.projection_version
    assert document["_source"]["text"] == "new content"
    assert document["_source"]["keywords"] == ["new"]


async def test_version_conflict_without_database_supersession_propagates(sessions, isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    page = await persistence.prepare(page_event(), extracted(), ())
    await client.index(index=index, id=str(page.page_id), version=5, version_type="external_gte", document={
        "page_id": str(page.page_id), "crawl_id": str(page.crawl_id), "url": page.url,
        "title": "newer", "text": "newer", "keywords": [],
    })
    with pytest.raises(ConflictError):
        await SearchProjection(persistence, search).upsert(page)


@pytest.mark.parametrize("conflict_kind", ["es_ahead", "non_version"])
async def test_unexplained_conflict_never_settles_or_emits_failure(
    sessions, isolated_search_index, monkeypatch, conflict_kind,
):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), (KeywordScore("conflictguard", 1.0),))
    original_get = AsyncMock(wraps=search.get_document)
    monkeypatch.setattr(search, "get_document", original_get)
    if conflict_kind == "es_ahead":
        ahead_document = {"page_id": str(page.page_id), "crawl_id": str(page.crawl_id), "url": page.url,
                          "title": "ahead", "text": "ahead", "keywords": []}
        await client.index(index=index, id=str(page.page_id), version=page.projection_version + 5,
                           version_type="external", document=ahead_document)
    else:
        meta = ApiResponseMeta(409, "1.1", HttpHeaders(), 0.0, NodeConfig("http", "localhost", 9200))
        conflict = ApiError("conflict", meta, {"error": {"type": "other_conflict"}})
        monkeypatch.setattr(search, "index_document", AsyncMock(side_effect=conflict))

    storage = AsyncMock()
    processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), AsyncMock(), 50)
    with pytest.raises(ApiError) as caught:
        await asyncio.wait_for(processor.process(event), 10)
    assert classify_failure(caught.value).disposition == FailureDisposition.OPERATOR
    assert await persistence.load(event) == page
    assert (await persistence.load(event)).state == "indexing_pending"
    storage.read.assert_not_awaited()
    assert original_get.await_count == (1 if conflict_kind == "es_ahead" else 0)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id == event.event_id)) == 1
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
    if conflict_kind == "es_ahead":
        stored = await client.get(index=index, id=str(page.page_id))
        assert stored["_version"] == page.projection_version + 5
        assert stored["_source"] == ahead_document


async def test_same_version_different_source_never_settles(sessions, isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), (KeywordScore("divergent", 1.0),))
    different = {"page_id": str(page.page_id), "crawl_id": str(page.crawl_id), "url": page.url,
                 "title": "different title", "text": page.text, "keywords": ["divergent"]}
    await client.index(index=index, id=str(page.page_id), version=page.projection_version,
                       version_type="external", document=different)
    storage = AsyncMock()
    processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), AsyncMock(), 50)

    with pytest.raises(InvalidIndexResponseError) as caught:
        await asyncio.wait_for(processor.process(event), 10)
    assert classify_failure(caught.value).disposition == FailureDisposition.OPERATOR
    assert await persistence.load(event) == page
    assert (await persistence.load(event)).state == "indexing_pending"
    storage.read.assert_not_awaited()
    stored = await client.get(index=index, id=str(page.page_id))
    assert (stored["_version"], stored["_source"]) == (page.projection_version, different)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id == event.event_id)) == 1
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0


@pytest.mark.parametrize("corruption", [
    "missing_document", "missing_index", "wrong_index", "missing_id", "wrong_id",
    "missing_version", "invalid_version", "missing_source", "invalid_source",
])
async def test_conflict_with_missing_or_malformed_document_never_settles(
    sessions, isolated_search_index, monkeypatch, corruption,
):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    page = await persistence.prepare(event, extracted(), (KeywordScore("malformed", 1.0),))
    document = {"page_id": str(page.page_id), "crawl_id": str(page.crawl_id), "url": page.url,
                "title": page.title, "text": page.text, "keywords": ["malformed"]}
    await client.index(index=index, id=str(page.page_id), version=page.projection_version,
                       version_type="external", document=document)
    original_get = client.get
    reads = []

    async def damaged_get(**kwargs):
        reads.append(kwargs)
        if corruption == "missing_document":
            await client.delete(index=index, id=str(page.page_id))
            return await original_get(**kwargs)
        response = await original_get(**kwargs)
        result = dict(response.body)
        if corruption.startswith("missing_"):
            del result["_" + corruption.removeprefix("missing_")]
        elif corruption == "wrong_index":
            result["_index"] = "wrong-index"
        elif corruption == "wrong_id":
            result["_id"] = str(uuid4())
        elif corruption == "invalid_version":
            result["_version"] = str(page.projection_version)
        else:
            result["_source"] = None
        return result

    monkeypatch.setattr(client, "get", damaged_get)
    storage = AsyncMock()
    processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), AsyncMock(), 50)
    with pytest.raises((ApiError, InvalidIndexResponseError)) as caught:
        await asyncio.wait_for(processor.process(event), 10)
    assert classify_failure(caught.value).disposition == FailureDisposition.OPERATOR
    assert reads == [{"index": index, "id": str(page.page_id), "realtime": True}]
    assert await persistence.load(event) == page
    assert (await persistence.load(event)).state == "indexing_pending"
    storage.read.assert_not_awaited()
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id == event.event_id)) == 1
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
    if corruption != "missing_document":
        stored = await original_get(index=index, id=str(page.page_id), realtime=True)
        assert (stored["_version"], stored["_source"]) == (page.projection_version, document)
