import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    monkeypatch.setenv("FRONTIER_INTERNAL_URL", "http://frontier:8000")


@pytest.fixture
def session():
    mock = MagicMock()
    mock.close = AsyncMock()
    with patch("aiohttp.ClientSession", return_value=mock):
        yield mock


@pytest.mark.parametrize("key", [None, "", "wrong"])
def test_creation_requires_key(configured, session, key, caplog):
    headers = {} if key is None else {"X-API-Key": key}
    with TestClient(app) as client:
        response = client.post("/crawls", headers=headers, json={"start_urls": ["https://example.com"]})
    assert response.status_code == 401
    session.post.assert_not_called()
    assert "test-key" not in caplog.text
    assert "wrong" not in caplog.text


def test_create_forwards_to_frontier_and_reuses_session(configured, session, caplog):
    upstream = MagicMock(status=201)
    upstream.json = AsyncMock(return_value={"crawl_id": "27f7b568-a357-44d2-a7fc-b4144bdf379e"})
    session.post.return_value.__aenter__ = AsyncMock(return_value=upstream)
    session.post.return_value.__aexit__ = AsyncMock(return_value=None)
    with TestClient(app) as client:
        for _ in range(2):
            response = client.post("/crawls", headers={"X-API-Key": "test-key"}, json={"start_urls": ["https://example.com"]})
            assert response.status_code == 201
            assert response.json() == {"crawl_id": "27f7b568-a357-44d2-a7fc-b4144bdf379e"}
        assert session.post.call_count == 2
    session.close.assert_awaited_once()
    assert session.post.call_args.args[0] == "http://frontier:8000/internal/crawls"
    assert session.post.call_args.kwargs["json"] == {"seed_urls": ["https://example.com/"]}
    assert "test-key" not in repr(session.post.call_args)
    assert "test-key" not in caplog.text


@pytest.mark.parametrize("configured_key", [None, "", "   "])
def test_missing_configuration_fails_closed(monkeypatch, session, configured_key):
    if configured_key is None:
        monkeypatch.delenv("ADMIN_API_KEY", raising=False)
    else:
        monkeypatch.setenv("ADMIN_API_KEY", configured_key)
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "anything"}, json={"start_urls": ["https://example.com"]})
    assert response.status_code == 503
    session.post.assert_not_called()


@pytest.mark.parametrize("urls", [[], ["not-a-url"], ["ftp://example.com"]])
def test_invalid_urls_are_rejected(configured, session, urls):
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"}, json={"start_urls": urls})
    assert response.status_code == 422
    session.post.assert_not_called()


def test_frontier_connection_error_is_sanitized(configured, session):
    session.post.side_effect = TimeoutError("secret detail")
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"}, json={"start_urls": ["https://example.com"]})
    assert response.status_code == 502
    assert response.json() == {"detail": "Frontier unavailable"}


@pytest.mark.parametrize("error", [json.JSONDecodeError("bad", "x", 0), aiohttp.ContentTypeError(None, (), message="bad type")])
def test_invalid_frontier_response_is_sanitized(configured, session, error):
    upstream = MagicMock(status=201)
    upstream.json = AsyncMock(side_effect=error)
    session.post.return_value.__aenter__ = AsyncMock(return_value=upstream)
    session.post.return_value.__aexit__ = AsyncMock(return_value=None)
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"}, json={"start_urls": ["https://example.com"]})
    assert response.status_code == 502
    assert response.json() == {"detail": "Frontier unavailable"}


@pytest.mark.parametrize("content_type, status", [("text/plain", 502), ("application/json", 201)])
def test_real_frontier_content_type(monkeypatch, content_type, status):
    class FrontierHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            body = b'{"crawl_id":"27f7b568-a357-44d2-a7fc-b4144bdf379e"}'
            self.send_response(201)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), FrontierHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    monkeypatch.setenv("FRONTIER_INTERNAL_URL", f"http://127.0.0.1:{server.server_port}")
    try:
        with TestClient(app) as client:
            response = client.post(
                "/crawls", headers={"X-API-Key": "test-key"},
                json={"start_urls": ["https://example.com"]},
            )
        assert response.status_code == status
        if status == 502:
            assert response.json() == {"detail": "Frontier unavailable"}
        else:
            assert response.json() == {"crawl_id": "27f7b568-a357-44d2-a7fc-b4144bdf379e"}
    finally:
        server.shutdown()
        thread.join()
        server.server_close()
