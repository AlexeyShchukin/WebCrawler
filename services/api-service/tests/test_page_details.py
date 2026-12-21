import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app

PAGE_ID = "27f7b568-a357-44d2-a7fc-b4144bdf379e"


@pytest.fixture
def content(monkeypatch):
    monkeypatch.setenv("CONTENT_INTERNAL_URL", "http://content:8000")
    session = MagicMock()
    session.close = AsyncMock()
    response = MagicMock(status=200)
    response.json = AsyncMock(return_value={
        "page_id": PAGE_ID, "crawl_id": "39f7b568-a357-44d2-a7fc-b4144bdf379e",
        "url": "https://example.com/", "canonical_url": None, "title": "Example",
        "http_status": 200, "content_type": "text/html",
        "fetched_at": "2026-12-20T12:00:00Z", "indexed_at": "2026-12-20T12:01:00Z",
        "keywords": [{"term": "example", "score": 0.75}],
    })
    session.get.return_value.__aenter__ = AsyncMock(return_value=response)
    session.get.return_value.__aexit__ = AsyncMock(return_value=None)
    with patch("aiohttp.ClientSession", return_value=session):
        yield session, response


def test_page_details_are_public_and_forwarded(content, monkeypatch):
    monkeypatch.delenv("ADMIN_API_KEY", raising=False)
    session, upstream = content
    with TestClient(app) as client:
        response = client.get(f"/pages/{PAGE_ID}")
    assert response.status_code == 200
    assert response.json() == upstream.json.return_value
    session.get.assert_called_once_with(f"http://content:8000/internal/pages/{PAGE_ID}", allow_redirects=False)


def test_invalid_page_id_is_rejected(content):
    session, _ = content
    with TestClient(app) as client:
        response = client.get("/pages/invalid")
    assert response.status_code == 422
    session.get.assert_not_called()


@pytest.mark.parametrize("status,expected", [(404, 404), (302, 502), (500, 502), (503, 502)])
def test_content_status_mapping(content, status, expected):
    _, upstream = content
    upstream.status = status
    with TestClient(app) as client:
        response = client.get(f"/pages/{PAGE_ID}")
    assert response.status_code == expected


@pytest.mark.parametrize("field,value", [
    ("page_id", "39f7b568-a357-44d2-a7fc-b4144bdf379e"),
    ("keywords", [{"term": "example", "score": "NaN"}]),
    ("fetched_at", "2026-12-20T12:00:00"),
    ("indexed_at", "2026-12-20T12:00:00+01:00"),
    ("indexed_at", "invalid"),
    ("http_status", 99),
])
def test_invalid_page_details_return_502(content, field, value):
    _, upstream = content
    upstream.json.return_value[field] = value
    with TestClient(app) as client:
        response = client.get(f"/pages/{PAGE_ID}")
    assert response.status_code == 502


@pytest.mark.parametrize("error", [json.JSONDecodeError("invalid", "x", 0), aiohttp.ContentTypeError(None, ())])
def test_invalid_json_returns_502(content, error):
    _, upstream = content
    upstream.json.side_effect = error
    with TestClient(app) as client:
        response = client.get(f"/pages/{PAGE_ID}")
    assert response.status_code == 502


def test_timeout_is_sanitized(content):
    session, _ = content
    session.get.side_effect = TimeoutError("private detail")
    with TestClient(app) as client:
        response = client.get(f"/pages/{PAGE_ID}")
    assert response.status_code == 502
    assert "private detail" not in response.text


def test_missing_configuration_returns_503(content, monkeypatch):
    session, _ = content
    monkeypatch.delenv("CONTENT_INTERNAL_URL")
    with TestClient(app) as client:
        response = client.get(f"/pages/{PAGE_ID}")
    assert response.status_code == 503
    session.get.assert_not_called()


@pytest.mark.parametrize("length,expected", [(16384, 200), (16385, 502)])
def test_canonical_url_length(content, length, expected):
    _, upstream = content
    upstream.json.return_value["canonical_url"] = "x" * length
    with TestClient(app) as client:
        response = client.get(f"/pages/{PAGE_ID}")
    assert response.status_code == expected
    if expected == 200:
        assert response.json()["canonical_url"] == "x" * length


def test_missing_canonical_url_is_rejected(content):
    _, upstream = content
    del upstream.json.return_value["canonical_url"]
    with TestClient(app) as client:
        response = client.get(f"/pages/{PAGE_ID}")
    assert response.status_code == 502


@pytest.mark.parametrize("content_type,expected", [(None, 502), ("text/plain", 502), ("application/json", 200)])
def test_actual_content_type_handling(monkeypatch, content_type, expected):
    class ContentHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({
                "page_id": PAGE_ID, "crawl_id": "39f7b568-a357-44d2-a7fc-b4144bdf379e",
                "url": "https://example.com/", "canonical_url": None, "title": "Example",
                "http_status": 200, "content_type": "text/html",
                "fetched_at": "2026-12-20T12:00:00Z", "indexed_at": "2026-12-20T12:01:00Z",
                "keywords": [],
            }).encode()
            self.send_response(200)
            if content_type is not None:
                self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), ContentHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("CONTENT_INTERNAL_URL", f"http://127.0.0.1:{server.server_port}")
    try:
        with TestClient(app) as client:
            response = client.get(f"/pages/{PAGE_ID}")
        assert response.status_code == expected
        if expected == 200:
            assert response.json()["page_id"] == PAGE_ID
        else:
            assert response.json() == {"detail": "Content unavailable"}
    finally:
        server.shutdown()
        thread.join()
        server.server_close()
