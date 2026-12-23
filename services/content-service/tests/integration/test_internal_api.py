"""Page detail API against an isolated Content PostgreSQL database."""
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from crawler_contracts import FailureCategory
from elastic_transport import ConnectionError as ElasticConnectionError

from crawler_content.app import create_app
from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.types import KeywordScore

from . import test_persistence, test_search_client
from .test_persistence import extracted, page_event

sessions = test_persistence.sessions
isolated_search_index = test_search_client.isolated_search_index
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_indexed_page_details_order_keywords_and_do_not_require_elasticsearch(sessions):
    persistence = ContentPersistence(sessions)
    event = page_event()
    saved = await persistence.prepare(event, extracted(), (
        KeywordScore("zeta", 0.2), KeywordScore("beta", 0.4), KeywordScore("alpha", 0.4),
    ))
    await persistence.complete(saved.page_id, event.fetch_attempt, projection_version=saved.projection_version)
    search = SimpleNamespace(search=AsyncMock(side_effect=ElasticConnectionError("sensitive-url")))
    app = create_app(session_factory=sessions, search_client=search)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/internal/pages/{saved.page_id}")
        assert response.status_code == 200
        data = response.json()
        assert data["page_id"] == str(saved.page_id) and data["crawl_id"] == str(event.crawl_id)
        assert data["title"] == "Title" and data["canonical_url"] == extracted().canonical_url
        assert [item["term"] for item in data["keywords"]] == ["alpha", "beta", "zeta"]
        assert not {"text", "content_ref", "error_detail", "html"} & data.keys()
        assert (await client.get("/internal/search", params={"q": "word"})).status_code == 503
        search.search.assert_awaited_once()


async def test_oversized_normalized_canonical_does_not_break_indexed_page(sessions, isolated_search_index):
    from crawler_content.application.processing import (
        ContentProcessor,
        ProcessingResult,
    )
    from crawler_content.domain.isolated_extraction import extract_isolated
    from crawler_content.domain.types import ExtractionLimits
    from crawler_content.search.client import SearchClient
    from crawler_content.search.projection import SearchProjection

    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    html = ('<link rel="canonical" href="/' + 'é' * 3000 + '"><p>searchable text</p>').encode()
    storage = SimpleNamespace(read=AsyncMock(return_value=html))

    async def extract(body, content_type, url):
        return await extract_isolated(body, url, content_type, ExtractionLimits())

    processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), extract, 50)
    assert await processor.process(event) == ProcessingResult.COMPLETED
    page = await persistence.load(event)
    assert page.canonical_url is None
    app = create_app(session_factory=sessions)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        response = await http.get(f"/internal/pages/{page.page_id}")
    assert response.status_code == 200
    assert response.json()["canonical_url"] is None
    assert response.json()["url"] == str(event.final_url)


@pytest.mark.parametrize("length", [16384, 16385])
async def test_existing_canonical_length_does_not_modify_database(sessions, length):
    from dataclasses import replace

    from sqlalchemy import select

    from crawler_content.models import Page

    event = page_event()
    canonical = "https://example.test/" + "a" * (length - len("https://example.test/"))
    persistence = ContentPersistence(sessions)
    page = await persistence.prepare(event, replace(extracted(), canonical_url=canonical), ())
    await persistence.complete(page.page_id, event.fetch_attempt, projection_version=page.projection_version)
    app = create_app(session_factory=sessions)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                                 base_url="http://test") as client:
        response = await client.get(f"/internal/pages/{page.page_id}")
    assert response.status_code == 200
    assert response.json()["canonical_url"] == (canonical if length == 16384 else None)
    async with sessions() as session:
        assert await session.scalar(select(Page.canonical_url).where(Page.id == page.page_id)) == canonical


async def test_pending_failed_and_missing_pages_return_404(sessions):
    persistence = ContentPersistence(sessions)
    pending_event, failed_event = page_event(), page_event()
    pending = await persistence.prepare(pending_event, extracted(), ())
    await persistence.fail(failed_event, FailureCategory.INTERNAL, "Missing")
    failed = await persistence.load(failed_event)
    app = create_app(session_factory=sessions)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        for page_id in (pending.page_id, failed.page_id, uuid4()):
            assert (await client.get(f"/internal/pages/{page_id}")).status_code == 404

async def test_real_search_and_page_http_contract(sessions, isolated_search_index):
    from dataclasses import replace

    from crawler_content.search.client import SearchClient
    from crawler_content.search.projection import SearchProjection

    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    projection = SearchProjection(persistence, search)
    crawl_id, other_crawl = uuid4(), uuid4()
    records = []
    for crawl, title, text in (
        (crawl_id, "same", "alpha beta"),
        (crawl_id, "same", "alpha beta"),
        (crawl_id, "reverse", "beta alpha"),
        (other_crawl, "same", "alpha beta"),
        (crawl_id, "<script>alert(1)</script>", "dangerterm"),
    ):
        event = page_event().model_copy(update={"crawl_id": crawl})
        content = replace(extracted(), title=title, text=text)
        saved = await persistence.prepare(event, content, (KeywordScore("searchable", 0.5),))
        await projection.upsert(saved)
        await persistence.complete(saved.page_id, event.fetch_attempt, projection_version=saved.projection_version)
        records.append((saved.page_id, event))
    await client.indices.refresh(index=index)
    app = create_app(session_factory=sessions, search_client=search)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        params = {"q": '"alpha beta"', "crawl_id": str(crawl_id), "limit": 1}
        first = await http.get("/internal/search", params=params)
        second = await http.get("/internal/search", params={**params, "offset": 1})
        assert first.status_code == second.status_code == 200
        assert first.json()["total"] == second.json()["total"] == 2
        expected = sorted(str(records[i][0]) for i in (0, 1))
        assert [first.json()["items"][0]["page_id"], second.json()["items"][0]["page_id"]] == expected
        words = await http.get("/internal/search", params={"q": "alpha beta", "crawl_id": str(crawl_id)})
        assert words.status_code == 200 and words.json()["total"] == 3
        assert (await http.get("/internal/search", params={"q": "unmatchedterm"})).json()["items"] == []
        malicious = await http.get("/internal/search", params={"q": "dangerterm"})
        assert malicious.status_code == 200
        item = malicious.json()["items"][0]
        assert item["title"] == "<script>alert(1)</script>"
        assert item["highlights"] == ["<em>dangerterm</em>"]
        assert set(item) == {"page_id", "crawl_id", "url", "title", "score", "highlights"}
        detail = await http.get(f"/internal/pages/{records[0][0]}")
        assert detail.status_code == 200 and detail.json()["keywords"] == [{"term": "searchable", "score": 0.5}]
        assert (await http.get("/internal/search", params={"q": '""'})).status_code == 422
        assert (await http.get("/internal/search", params={"q": "x", "limit": 101})).status_code == 422
        assert (await http.get("/internal/search", params={"q": "x", "offset": 9981})).status_code == 422
        assert (await http.get("/internal/search", params={"q": "x", "crawl_id": "bad"})).status_code == 422
        assert (await http.get("/internal/search", params={"q": "x", "query": "raw-dsl"})).status_code == 422


async def test_page_details_survive_actual_elasticsearch_outage(sessions):
    from elasticsearch import AsyncElasticsearch

    from crawler_content.search.client import SearchClient

    persistence = ContentPersistence(sessions)
    event = page_event()
    saved = await persistence.prepare(event, extracted(), ())
    await persistence.complete(saved.page_id, event.fetch_attempt, projection_version=saved.projection_version)
    transport = AsyncElasticsearch("http://127.0.0.1:1", request_timeout=0.2, max_retries=0)
    try:
        app = create_app(session_factory=sessions, search_client=SearchClient(transport, "unavailable"))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            assert (await http.get(f"/internal/pages/{saved.page_id}")).status_code == 200
            response = await http.get("/internal/search", params={"q": "word"})
            assert response.status_code == 503 and "127.0.0.1" not in response.text
    finally:
        await transport.close()


async def test_search_survives_actual_postgresql_outage(isolated_search_index):
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from crawler_content.search.client import SearchClient

    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    engine = create_async_engine("postgresql+asyncpg://user:secret@127.0.0.1:1/content_test", connect_args={"timeout": 0.2})
    try:
        app = create_app(session_factory=async_sessionmaker(engine), search_client=search)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            assert (await http.get("/internal/search", params={"q": "term"})).status_code == 200
            response = await http.get(f"/internal/pages/{uuid4()}")
            assert response.status_code == 503
            assert "secret" not in response.text and "127.0.0.1" not in response.text
    finally:
        await engine.dispose()

async def test_corrupt_elasticsearch_source_returns_sanitized_500(isolated_search_index):
    from crawler_content.search.client import SearchClient

    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    page_id = uuid4()
    await client.index(index=index, id=str(page_id), document={
        "page_id": str(page_id), "crawl_id": str(uuid4()), "url": "https://secret.example/",
        "text": "corruptsearchterm", "keywords": [],
    }, refresh=True)
    app = create_app(search_client=search)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        response = await http.get("/internal/search", params={"q": "corruptsearchterm"})
    assert response.status_code == 500
    assert response.json() == {"detail": "Search unavailable"}
    assert "secret" not in response.text and "title" not in response.text


async def test_missing_search_index_returns_sanitized_503(isolated_search_index):
    from crawler_content.search.client import SearchClient

    client, _ = isolated_search_index
    app = create_app(search_client=SearchClient(client, "content-missing-" + uuid4().hex))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        response = await http.get("/internal/search", params={"q": "word"})
    assert response.status_code == 503
    assert response.json() == {"detail": "Search unavailable"}

