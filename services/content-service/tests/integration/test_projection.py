"""Committed PostgreSQL projections against Elasticsearch 8.17."""

import asyncio
from dataclasses import replace
from uuid import uuid4

import pytest
from elasticsearch import ConflictError

from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.types import KeywordScore
from crawler_content.search.client import SearchClient
from crawler_content.search.projection import SearchProjection

from . import test_persistence, test_search_client
from .test_persistence import extracted, page_event

sessions = test_persistence.sessions
isolated_search_index = test_search_client.isolated_search_index
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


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
    assert document["_version"] == event.fetch_attempt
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
        if attempt == 1:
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
    assert document["_version"] == 2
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
