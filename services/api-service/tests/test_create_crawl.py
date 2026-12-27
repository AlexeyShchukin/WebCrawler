import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from conftest import mock_json_response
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
    assert response.headers["WWW-Authenticate"] == 'ApiKey realm="crawler"'
    session.post.assert_not_called()
    assert "test-key" not in caplog.text
    assert "wrong" not in caplog.text


def test_create_forwards_to_frontier_and_reuses_session(configured, session, caplog, monkeypatch):
    monkeypatch.setenv("API_INTERNAL_SECRET", "api-internal-test")
    upstream = mock_json_response(status=201)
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
    assert session.post.call_args.kwargs["json"] == {"seed_urls": ["https://example.com"]}
    assert session.post.call_args.kwargs["headers"] == {"X-Internal-Secret": "api-internal-test"}
    assert "test-key" not in repr(session.post.call_args)
    assert "test-key" not in caplog.text
    assert "api-internal-test" not in caplog.text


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


@pytest.mark.parametrize("urls", [[], ["not-a-url"], ["ftp://example.com"],
    ["https://example.com/a b"], ["https://example.com/a\\b"],
    ["https://user:pass@example.com/"], ["https://example.com/\n"]])
def test_invalid_urls_are_rejected(configured, session, urls):
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"}, json={"start_urls": urls})
    assert response.status_code == 422
    session.post.assert_not_called()


@pytest.mark.parametrize("url", [
    "https:example.com/path", "https:/example.com/a", "https:///example.com/a",
    "https://example.com/\x7f", "https://example.com/\x80",
    "https://user:pass@example.com/", "https://example.com:99999/",
    "https://example.com/a b", "https://example.com/a\\b",
])
def test_invalid_original_urls_reject_entire_request(configured, session, url):
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"},
                               json={"start_urls": ["https://example.com/", url]})
    assert response.status_code == 422
    session.post.assert_not_called()


@pytest.mark.parametrize("count,status", [(100, 201), (101, 422)])
def test_seed_count_limit(configured, session, count, status):
    upstream = mock_json_response(status=201)
    upstream.json = AsyncMock(return_value={"crawl_id": "27f7b568-a357-44d2-a7fc-b4144bdf379e"})
    session.post.return_value.__aenter__ = AsyncMock(return_value=upstream)
    session.post.return_value.__aexit__ = AsyncMock(return_value=None)
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"},
                               json={"start_urls": ["https://example.com/"] * count})
    assert response.status_code == status
    assert session.post.call_count == (1 if status == 201 else 0)


@pytest.mark.parametrize("length,status", [(2084, 201), (4096, 201), (4097, 422)])
def test_seed_length_limit(configured, session, length, status):
    upstream = mock_json_response(status=201)
    upstream.json = AsyncMock(return_value={"crawl_id": "27f7b568-a357-44d2-a7fc-b4144bdf379e"})
    session.post.return_value.__aenter__ = AsyncMock(return_value=upstream)
    session.post.return_value.__aexit__ = AsyncMock(return_value=None)
    prefix = "https://example.com/"
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"},
                               json={"start_urls": [prefix + "a" * (length - len(prefix))]})
    assert response.status_code == status
    assert session.post.call_count == (1 if status == 201 else 0)


def test_configured_limits_are_enforced(configured, session, monkeypatch):
    monkeypatch.setenv("API_MAX_START_URLS", "2")
    monkeypatch.setenv("MAX_URL_LENGTH", "30")
    with TestClient(app) as client:
        for urls in [["https://example.com/"] * 3, ["https://example.com/" + "x" * 11]]:
            assert client.post("/crawls", headers={"X-API-Key": "test-key"},
                               json={"start_urls": urls}).status_code == 422
    session.post.assert_not_called()


def test_one_invalid_url_rejects_entire_batch(configured, session):
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"},
                               json={"start_urls": ["https://example.com/", "https://example.com/a b"]})
    assert response.status_code == 422
    session.post.assert_not_called()


@pytest.mark.parametrize("name,value", [("API_MAX_START_URLS", "0"), ("MAX_URL_LENGTH", "16385"),
                                        ("MAX_URL_LENGTH", "not-a-number")])
def test_invalid_limit_configuration_fails_startup(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(RuntimeError, match="Invalid API limit configuration"), TestClient(app):
        pass


@pytest.mark.parametrize("url", ["https://example.com/" + "a" * 2064,
                                 "https://example.com/путь?b=2&a=1#fragment",
                                 "https://BÜCHER.test/café?b=2&a=1#fragment",
                                 "https://[::1]:8080/path"])
def test_original_valid_url_is_forwarded_without_normalization(configured, session, url):
    upstream = mock_json_response(status=201)
    upstream.json = AsyncMock(return_value={"crawl_id": "27f7b568-a357-44d2-a7fc-b4144bdf379e"})
    session.post.return_value.__aenter__ = AsyncMock(return_value=upstream)
    session.post.return_value.__aexit__ = AsyncMock(return_value=None)
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"}, json={"start_urls": [url]})
    assert response.status_code == 201
    assert session.post.call_args.kwargs["json"] == {"seed_urls": [url]}


def test_frontier_connection_error_is_sanitized(configured, session):
    session.post.side_effect = TimeoutError("secret detail")
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"}, json={"start_urls": ["https://example.com"]})
    assert response.status_code == 504
    assert response.json() == {"detail": "Frontier unavailable"}
    session.post.assert_called_once()


def test_missing_internal_secret_fails_closed(configured, session, monkeypatch):
    monkeypatch.delenv("API_INTERNAL_SECRET")
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"},
                               json={"start_urls": ["https://example.com/"]})
    assert response.status_code == 503
    session.post.assert_not_called()


def test_internal_and_public_secrets_must_differ(configured, session, monkeypatch):
    monkeypatch.setenv("API_INTERNAL_SECRET", "test-key")
    with TestClient(app) as client:
        response = client.post("/crawls", headers={"X-API-Key": "test-key"},
                               json={"start_urls": ["https://example.com/"]})
    assert response.status_code == 503
    session.post.assert_not_called()


@pytest.mark.parametrize("error", [json.JSONDecodeError("bad", "x", 0), aiohttp.ContentTypeError(None, (), message="bad type")])
def test_invalid_frontier_response_is_sanitized(configured, session, error):
    upstream = mock_json_response(status=201)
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
