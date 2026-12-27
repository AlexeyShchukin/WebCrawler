from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from conftest import mock_json_response
from fastapi.testclient import TestClient
from starlette.requests import Request

from crawler_api.app import app

LIMIT = 5 * 1024 * 1024


@pytest.mark.parametrize("size,expected", [(LIMIT, 201), (LIMIT + 1, 413)])
def test_body_size_boundary(monkeypatch, size, expected):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    monkeypatch.setenv("FRONTIER_INTERNAL_URL", "http://frontier")
    prefix = b'{"start_urls":["https://example.com/"]}'
    body = prefix + b" " * (size - len(prefix))
    session = MagicMock()
    session.close = AsyncMock()
    response = mock_json_response(status=201)
    response.json = AsyncMock(return_value={"crawl_id": "27f7b568-a357-44d2-a7fc-b4144bdf379e"})
    session.post.return_value.__aenter__ = AsyncMock(return_value=response)
    session.post.return_value.__aexit__ = AsyncMock(return_value=None)
    with patch("aiohttp.ClientSession", return_value=session), TestClient(app) as client:
        result = client.post("/crawls", content=body, headers={"X-API-Key": "test-key", "Content-Type": "application/json"})
    assert result.status_code == expected
    assert session.post.call_count == (expected == 201)


@pytest.mark.parametrize("body,content_type,expected", [
    (b"\xff", "application/json", 400),
    (b"{", "application/json", 422),
    (b"\xff", "text/plain", 400),
    (b'{"start_urls":["https://example.test/secret\\ud800"]}', "application/json", 422),
    (b'{"start_urls":[1e400]}', "application/json", 422),
])
def test_invalid_body_is_safe(monkeypatch, body, content_type, expected):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.post("/crawls", content=body, headers={"X-API-Key": "test-key", "Content-Type": content_type})
    assert response.status_code == expected
    assert "secret" not in response.text


def test_authentication_precedes_json_parsing(monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    async def forbidden_stream(self):
        raise AssertionError("body read before authentication")
        yield b""

    monkeypatch.setattr(Request, "stream", forbidden_stream)
    with TestClient(app) as client:
        response = client.post("/crawls", content=b"{", headers={"Content-Type": "application/json"})
    assert response.status_code == 401


@pytest.mark.parametrize("declared", [None, "10"])
def test_stream_limit_uses_actual_bytes(monkeypatch, declared):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    reads = []

    async def chunks(self):
        for chunk in (b" " * LIMIT, b"x", b"should not be read"):
            reads.append(len(chunk))
            yield chunk

    monkeypatch.setattr(Request, "stream", chunks)
    headers = {"X-API-Key": "test-key", "Content-Type": "application/json"}
    if declared is not None:
        headers["Content-Length"] = declared
    with TestClient(app) as client:
        response = client.post("/crawls", headers=headers)
    assert response.status_code == 413
    assert reads == [LIMIT, 1]


def test_openapi_documents_request_and_errors():
    schema = app.openapi()
    operation = schema["paths"]["/crawls"]["post"]
    assert {"400", "413", "422"} <= operation["responses"].keys()
    assert operation["requestBody"]["content"]["application/json"]["schema"]["$ref"] == (
        "#/components/schemas/CreateCrawlRequest"
    )
    assert schema["components"]["schemas"]["CreateCrawlRequest"]["properties"]["start_urls"]


def test_configured_body_limit_and_recovery(monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    monkeypatch.setenv("API_MAX_CRAWL_BODY_BYTES", "50")
    monkeypatch.delenv("FRONTIER_INTERNAL_URL", raising=False)
    with TestClient(app) as client:
        assert client.post("/crawls", content=b" " * 51, headers={"X-API-Key": "test-key"}).status_code == 413
        response = client.post("/crawls", json={"start_urls": ["https://example.com/"]},
                               headers={"X-API-Key": "test-key"})
        assert response.status_code == 503


@pytest.mark.parametrize("value", ["0", str(LIMIT + 1), "invalid"])
def test_invalid_body_limit_fails_startup(monkeypatch, value):
    monkeypatch.setenv("API_MAX_CRAWL_BODY_BYTES", value)
    with pytest.raises(RuntimeError, match="Invalid API limit configuration"), TestClient(app):
        pass
