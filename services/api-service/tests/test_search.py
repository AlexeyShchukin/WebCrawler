import json
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from conftest import mock_json_response
from fastapi.testclient import TestClient

from crawler_api.app import app


@pytest.fixture
def content(monkeypatch):
    monkeypatch.setenv("CONTENT_INTERNAL_URL", "http://content:8000")
    session = MagicMock()
    session.close = AsyncMock()
    response = mock_json_response(status=200)
    response.json = AsyncMock(return_value={
        "items": [{"page_id": "27f7b568-a357-44d2-a7fc-b4144bdf379e",
                   "crawl_id": "39f7b568-a357-44d2-a7fc-b4144bdf379e",
                   "url": "https://example.com/", "title": "Example", "score": 1.0,
                   "highlights": ["an <em>example</em>"]}],
        "total": 1, "limit": 20, "offset": 0,
    })
    session.get.return_value.__aenter__ = AsyncMock(return_value=response)
    session.get.return_value.__aexit__ = AsyncMock(return_value=None)
    with patch("aiohttp.ClientSession", return_value=session):
        yield session, response


def test_search_is_public_and_returns_content_results(content, monkeypatch):
    monkeypatch.delenv("ADMIN_API_KEY", raising=False)
    session, upstream = content
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example"})
    assert response.status_code == 200
    assert response.json() == upstream.json.return_value
    session.get.assert_called_once_with("http://content:8000/internal/search", params={"q": "example", "limit": 20, "offset": 0}, allow_redirects=False)


@pytest.mark.parametrize("field,value", [
    ("total", False), ("total", "1"), ("total", 1.0),
    ("limit", "20"), ("limit", True), ("offset", "0"), ("offset", False),
])
def test_search_rejects_non_integer_metadata(content, field, value):
    _, upstream = content
    upstream.json.return_value[field] = value
    with TestClient(app) as client:
        response = client.get("/search?q=example")
    assert response.status_code == 502
    assert response.json() == {"detail": "Content unavailable"}


@pytest.mark.parametrize("level", ["response", "item"])
def test_search_rejects_unknown_fields(content, level):
    _, upstream = content
    body = upstream.json.return_value
    (body if level == "response" else body["items"][0])["unexpected"] = "private"
    with TestClient(app) as client:
        response = client.get("/search?q=example")
    assert response.status_code == 502
    assert "private" not in response.text


@pytest.mark.parametrize("score", ["1.0", True, False, None])
def test_search_rejects_non_numeric_scores(content, score):
    _, upstream = content
    upstream.json.return_value["items"][0]["score"] = score
    with TestClient(app) as client:
        assert client.get("/search?q=example").status_code == 502


@pytest.mark.parametrize("score", [1, 1.5])
def test_search_accepts_integer_and_float_scores(content, score):
    _, upstream = content
    upstream.json.return_value["items"][0]["score"] = score
    with TestClient(app) as client:
        response = client.get("/search?q=example")
    assert response.status_code == 200
    assert response.json()["items"][0]["score"] == score


@pytest.mark.parametrize("limit,offset", [(1, 0), (100, 9900), (1, 9999)])
def test_pagination_boundaries_are_forwarded(content, limit, offset):
    session, upstream = content
    upstream.json.return_value.update(limit=limit, offset=offset)
    if offset:
        upstream.json.return_value.update(total=0, items=[])
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example", "limit": limit, "offset": offset})
    assert response.status_code == 200
    assert session.get.call_args.kwargs["params"] == {"q": "example", "limit": limit, "offset": offset}


def test_search_forwards_crawl_filter(content):
    session, _ = content
    crawl_id = "39f7b568-a357-44d2-a7fc-b4144bdf379e"
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example", "crawl_id": crawl_id})
    assert response.status_code == 200
    assert session.get.call_args.kwargs["params"] == {
        "q": "example", "limit": 20, "offset": 0, "crawl_id": crawl_id,
    }


def test_search_rejects_invalid_crawl_filter(content):
    session, _ = content
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example", "crawl_id": "invalid"})
    assert response.status_code == 422
    session.get.assert_not_called()


def test_search_rejects_result_from_other_crawl(content):
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example", "crawl_id": "27f7b568-a357-44d2-a7fc-b4144bdf379e"})
    assert response.status_code == 502


@pytest.mark.parametrize("total,offset,has_item,expected", [
    (1, 9999, False, 200), (10000, 9999, True, 200),
    (1, 9999, True, 502), (10000, 9999, False, 502),
])
def test_search_result_count_matches_total(content, total, offset, has_item, expected):
    _, upstream = content
    payload = upstream.json.return_value
    payload.update(total=total, limit=1, offset=offset)
    if not has_item:
        payload["items"] = []
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example", "limit": 1, "offset": offset})
    assert response.status_code == expected


@pytest.mark.parametrize("limit,offset", [(0, 0), (101, 0), (20, -1), (2, 9999), (1, 10000)])
def test_invalid_pagination_is_rejected(content, limit, offset):
    session, _ = content
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example", "limit": limit, "offset": offset})
    assert response.status_code == 422
    session.get.assert_not_called()


def test_too_many_items_are_rejected(content):
    _, upstream = content
    upstream.json.return_value["limit"] = 1
    upstream.json.return_value["items"] *= 2
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example", "limit": 1})
    assert response.status_code == 502


@pytest.mark.parametrize("returned_limit,returned_offset,expected", [(1, 5, 200), (2, 5, 502), (1, 6, 502)])
def test_page_metadata(content, returned_limit, returned_offset, expected):
    _, upstream = content
    upstream.json.return_value.update(items=[], total=0, limit=returned_limit, offset=returned_offset)
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example", "limit": 1, "offset": 5})
    assert response.status_code == expected


@pytest.mark.parametrize("highlights,expected", [
    (None, 200), (["x" * 500] * 3, 200), (["x"] * 4, 502),
    (["x" * 501], 502), ("invalid", 502), ([1], 502),
])
def test_highlight_contract(content, highlights, expected):
    _, upstream = content
    upstream.json.return_value["items"][0]["highlights"] = highlights
    with TestClient(app) as client:
        response = client.get("/search?q=example")
    assert response.status_code == expected
    if expected == 200:
        assert response.json()["items"][0]["highlights"] == highlights


@pytest.mark.parametrize("query", ["", "   ", "x" * 501, '"   "'])
def test_invalid_query_is_rejected(content, query):
    session, _ = content
    with TestClient(app) as client:
        response = client.get("/search", params={"q": query})
    assert response.status_code == 422
    session.get.assert_not_called()


@pytest.mark.parametrize("status,expected", [(302, 502), (422, 502), (500, 502), (503, 503)])
def test_bad_upstream_status_is_sanitized(content, status, expected):
    _, upstream = content
    upstream.status = status
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example"})
    assert response.status_code == expected
    assert response.json() == {"detail": "Content unavailable"}


def test_invalid_upstream_response_is_rejected(content):
    _, upstream = content
    upstream.json.return_value = {"items": "invalid"}
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example"})
    assert response.status_code == 502


@pytest.mark.parametrize("error", [json.JSONDecodeError("invalid", "x", 0), aiohttp.ContentTypeError(None, ())])
def test_invalid_upstream_json_is_rejected(content, error):
    _, upstream = content
    upstream.json.side_effect = error
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example"})
    assert response.status_code == 502


def test_content_timeout_is_sanitized(content):
    session, _ = content
    session.get.side_effect = TimeoutError("private detail")
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example"})
    assert response.status_code == 504
    assert "private detail" not in response.text


def test_missing_content_configuration(content, monkeypatch):
    session, _ = content
    monkeypatch.delenv("CONTENT_INTERNAL_URL")
    with TestClient(app) as client:
        response = client.get("/search", params={"q": "example"})
    assert response.status_code == 503
    session.get.assert_not_called()
