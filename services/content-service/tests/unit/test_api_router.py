"""HTTP contract and backend isolation for the internal Content API."""
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from elastic_transport import ConnectionError as ElasticConnectionError
from sqlalchemy.exc import OperationalError

from crawler_content.app import create_app
from crawler_content.schemas import PageResponse, SearchResponse


def page(page_id):
    return PageResponse(page_id=page_id, crawl_id=uuid4(), url="https://example.test/", canonical_url=None,
                        title="Title", http_status=200, content_type="text/html", fetched_at=datetime.now(UTC),
                        indexed_at=datetime.now(UTC), keywords=[])


@asynccontextmanager
async def client(search=None, session=None):
    @asynccontextmanager
    async def sessions():
        yield session or object()
    app = create_app(session_factory=sessions, search_client=search)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        yield http


@pytest.mark.asyncio
async def test_page_details_and_search_are_independent(monkeypatch):
    page_id = uuid4()
    query = SimpleNamespace(get_page=AsyncMock(return_value=page(page_id)))
    monkeypatch.setattr("crawler_content.api.router.ContentQueries", lambda session: query)
    search = SimpleNamespace(search=AsyncMock(side_effect=ElasticConnectionError("secret hostname")))
    async with client(search=search) as http:
        result = await http.get(f"/internal/pages/{page_id}")
        assert result.status_code == 200 and result.json()["page_id"] == str(page_id)
        assert "content_ref" not in result.json() and "text" not in result.json()
        search_result = await http.get("/internal/search", params={"q": "words"})
        assert search_result.status_code == 503 and "secret" not in search_result.text


@pytest.mark.asyncio
async def test_page_missing_database_unavailable_and_invalid_uuid(monkeypatch):
    query = SimpleNamespace(get_page=AsyncMock(return_value=None))
    monkeypatch.setattr("crawler_content.api.router.ContentQueries", lambda session: query)
    async with client() as http:
        assert (await http.get(f"/internal/pages/{uuid4()}")).status_code == 404
        assert (await http.get("/internal/pages/not-a-uuid")).status_code == 422
        query.get_page.side_effect = OperationalError("statement", {}, Exception("secret credentials"))
        response = await http.get(f"/internal/pages/{uuid4()}")
        assert response.status_code == 503 and "secret" not in response.text


@pytest.mark.asyncio
@pytest.mark.parametrize("params", [
    {}, {"q": " "}, {"q": '""'}, {"q": "x", "limit": 101}, {"q": "x", "offset": 9990},
    {"q": "x", "crawl_id": "bad"}, {"q": "x", "dsl": "{}"},
])
async def test_invalid_search_query_returns_422(params):
    search = SimpleNamespace(search=AsyncMock())
    async with client(search=search) as http:
        assert (await http.get("/internal/search", params=params)).status_code == 422
    search.search.assert_not_awaited()


@pytest.mark.asyncio
async def test_search_returns_response_without_database_access():
    search = SimpleNamespace(search=AsyncMock(return_value=SearchResponse(items=[], total=0, limit=20, offset=0)))
    app = create_app(search_client=search)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        result = await http.get("/internal/search", params={"q": "  words  "})
        assert result.status_code == 200 and result.json()["total"] == 0
        assert search.search.await_args.args[0].q == "words"

@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["_source", "page_id", "crawl_id", "url", "title"])
async def test_missing_search_document_fields_returns_sanitized_500(missing):
    from crawler_content.search.client import SearchClient

    hit = {"_score": 1.0, "_source": {"page_id": str(uuid4()), "crawl_id": str(uuid4()),
                                      "url": "https://secret.example/", "title": "private"}}
    if missing == "_source":
        del hit["_source"]
    else:
        del hit["_source"][missing]
    transport = AsyncMock()
    transport.search.return_value = {"timed_out": False, "_shards": {"total": 1, "successful": 1, "failed": 0},
                                     "hits": {"total": {"value": 1, "relation": "eq"}, "hits": [hit]}}
    async with client(search=SearchClient(transport, "private-index")) as http:
        result = await http.get("/internal/search", params={"q": "word"})
    assert result.status_code == 500
    assert result.json() == {"detail": "Search unavailable"}
    assert "secret" not in result.text and "private" not in result.text and missing not in result.text


@pytest.mark.asyncio
@pytest.mark.parametrize("status,expected", [(400, 500), (404, 503), (408, 503), (429, 503), (500, 503),
                                            (502, 503), (503, 503), (504, 503)])
async def test_search_backend_api_errors_are_sanitized(status, expected):
    from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
    from elasticsearch import ApiError

    error = ApiError("private", ApiResponseMeta(status, "1.1", HttpHeaders(), 0.0,
                                               NodeConfig("http", "localhost", 9200)), {"error": "secret"})
    async with client(search=SimpleNamespace(search=AsyncMock(side_effect=error))) as http:
        response = await http.get("/internal/search", params={"q": "word"})
    assert response.status_code == expected and response.json() == {"detail": "Search unavailable"}


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["timeout", "failed", "partial", "inexact", "null_source", "invalid_uuid",
                                  "invalid_score", "missing_hits", "list_source", "missing_relation"])
async def test_search_rejects_incomplete_or_corrupt_responses(case):
    from crawler_content.search.client import SearchClient

    hit = {"_score": 1.0, "_source": {"page_id": str(uuid4()), "crawl_id": str(uuid4()),
                                      "url": "https://secret.example/", "title": "private"}}
    payload = {"timed_out": False, "_shards": {"total": 1, "successful": 1, "failed": 0},
               "hits": {"total": {"value": 1, "relation": "eq"}, "hits": [hit]}}
    if case == "timeout": payload["timed_out"] = True
    if case == "failed": payload["_shards"]["failed"] = 1
    if case == "partial": payload["_shards"]["successful"] = 0
    if case == "inexact": payload["hits"]["total"]["relation"] = "gte"
    if case == "null_source": hit["_source"] = None
    if case == "list_source": hit["_source"] = []
    if case == "invalid_uuid": hit["_source"]["page_id"] = "invalid"
    if case == "invalid_score": hit["_score"] = float("nan")
    if case == "missing_hits": del payload["hits"]
    if case == "missing_relation": del payload["hits"]["total"]["relation"]
    transport = AsyncMock()
    transport.search.return_value = payload
    async with client(search=SearchClient(transport, "private-index")) as http:
        response = await http.get("/internal/search", params={"q": "word"})
    assert response.status_code == (503 if case in {"timeout", "failed", "partial", "inexact"} else 500)
    assert response.json() == {"detail": "Search unavailable"}


@pytest.mark.asyncio
async def test_page_query_database_error_is_handled_by_yield_dependency(monkeypatch):
    observed = []
    database_error = OperationalError("private SQL", {}, Exception("secret"))
    query = SimpleNamespace(get_page=AsyncMock(side_effect=database_error))
    monkeypatch.setattr("crawler_content.api.router.ContentQueries", lambda session: query)

    @asynccontextmanager
    async def sessions():
        try:
            yield object()
        except OperationalError as error:
            observed.append(error)
            raise

    app = create_app(session_factory=sessions)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        result = await http.get(f"/internal/pages/{uuid4()}")
    assert observed == [database_error]
    assert result.status_code == 503
    assert result.json() == {"detail": "Page storage unavailable"}
    assert "private" not in result.text and "secret" not in result.text
