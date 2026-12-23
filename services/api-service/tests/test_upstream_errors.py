import json
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app

ID = "27f7b568-a357-44d2-a7fc-b4144bdf379e"
ROUTES = ["create", "status", "search", "page"]


def request_route(client, route):
    if route == "create":
        return client.post("/crawls", headers={"X-API-Key": "test-key"},
                           json={"start_urls": ["https://example.com/"]})
    if route == "status":
        return client.get(f"/crawls/{ID}")
    if route == "search":
        return client.get("/search", params={"q": "example"})
    return client.get(f"/pages/{ID}")


@pytest.fixture
def upstream(monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    monkeypatch.setenv("FRONTIER_INTERNAL_URL", "http://frontier:8000")
    monkeypatch.setenv("CONTENT_INTERNAL_URL", "http://content:8000")
    session = MagicMock()
    session.close = AsyncMock()
    response = MagicMock(status=200)
    response.json = AsyncMock(return_value={})
    for method in (session.get, session.post):
        method.return_value.__aenter__ = AsyncMock(return_value=response)
        method.return_value.__aexit__ = AsyncMock(return_value=None)
    with patch("aiohttp.ClientSession", return_value=session):
        yield session, response


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("error,expected", [
    (TimeoutError("private timeout"), 504),
    (aiohttp.SocketTimeoutError("private timeout"), 504),
    (aiohttp.ClientConnectionError("private host"), 502),
])
def test_transport_errors(upstream, route, error, expected):
    session, _ = upstream
    method = session.post if route == "create" else session.get
    method.side_effect = error
    with TestClient(app) as client:
        response = request_route(client, route)
    assert response.status_code == expected
    assert "private" not in response.text
    method.assert_called_once()


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("status,expected", [(503, 503), (500, 502), (302, 502)])
def test_upstream_http_status(upstream, route, status, expected):
    _, response = upstream
    response.status = status
    with TestClient(app) as client:
        result = request_route(client, route)
    assert result.status_code == expected


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("error", [json.JSONDecodeError("invalid", "x", 0), aiohttp.ContentTypeError(None, ())])
def test_invalid_response_encoding(upstream, route, error):
    _, response = upstream
    response.status = 201 if route == "create" else 200
    response.json.side_effect = error
    with TestClient(app) as client:
        result = request_route(client, route)
    assert result.status_code == 502


def test_frontier_rejected_crawl_remains_422(upstream):
    _, response = upstream
    response.status = 422
    with TestClient(app) as client:
        result = request_route(client, "create")
    assert result.status_code == 422
