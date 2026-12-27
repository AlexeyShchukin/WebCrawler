import asyncio
import gzip
import json
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app
from crawler_api.upstream import read_json

ID = "27f7b568-a357-44d2-a7fc-b4144bdf379e"
LIMITS = {"create": 64 * 1024, "status": 64 * 1024, "search": 16 * 1024 * 1024, "page": 4 * 1024 * 1024}


@pytest.mark.parametrize("route", LIMITS)
@pytest.mark.parametrize("delta,expected", [(-1, True), (0, True), (1, False)])
@pytest.mark.parametrize("encoding", ["identity", "gzip"])
def test_real_response_limits_after_decompression(monkeypatch, route, delta, expected, encoding):
    payloads = {
        "create": {"crawl_id": ID},
        "status": {"crawl_id": ID, "state": "running", "url_counts": {
            "queued": 1, "fetching": 0, "downloaded": 0, "fetched": 0, "failed": 0, "skipped": 0}},
        "search": {"items": [], "total": 0, "limit": 20, "offset": 0},
        "page": {"page_id": ID, "crawl_id": ID, "url": "https://example.test/", "canonical_url": None,
                 "title": "Example", "http_status": 200, "content_type": "text/html",
                 "fetched_at": "2026-01-01T00:00:00Z", "indexed_at": "2026-01-01T00:00:00Z", "keywords": []},
    }
    prefix = json.dumps(payloads[route]).encode()
    body = prefix + b" " * (LIMITS[route] + delta - len(prefix))
    encoded = gzip.compress(body) if encoding == "gzip" else body

    class Handler(BaseHTTPRequestHandler):
        def respond(self):
            if self.command == "POST":
                self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(201 if route == "create" else 200)
            self.send_header("Content-Type", "application/json")
            if encoding == "gzip":
                self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            try:
                self.wfile.write(encoded)
            except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
                pass

        do_GET = respond
        do_POST = respond

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    monkeypatch.setenv("FRONTIER_INTERNAL_URL", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setenv("CONTENT_INTERNAL_URL", f"http://127.0.0.1:{server.server_port}")
    try:
        with TestClient(app) as client:
            if route == "create":
                response = client.post("/crawls", headers={"X-API-Key": "test-key"},
                                       json={"start_urls": ["https://example.com/"]})
            else:
                path = {"status": f"/crawls/{ID}", "search": "/search?q=example", "page": f"/pages/{ID}"}[route]
                response = client.get(path)
        assert response.status_code == ((201 if route == "create" else 200) if expected else 502)
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def test_stream_stops_before_reading_after_limit():
    reads = []

    async def chunks(size):
        for chunk in (b" " * 8, b" ", b"not consumed"):
            reads.append(len(chunk))
            yield chunk

    response = SimpleNamespace(content_type="application/json", headers={},
                               content=SimpleNamespace(iter_chunked=chunks), close=MagicMock())
    with pytest.raises(ValueError, match="exceeds limit"):
        asyncio.run(read_json(response, max_bytes=8))
    assert reads == [8, 1]
    response.close.assert_called_once()


def test_gzip_bomb_is_stopped_before_reading_more_compressed_data():
    compressed = gzip.compress(b" " * (20 * 1024 * 1024))
    reads = []

    async def chunks(size):
        for chunk in (compressed, b"not consumed"):
            reads.append(len(chunk))
            yield chunk

    response = SimpleNamespace(content_type="application/json", headers={"Content-Encoding": "gzip"},
                               content=SimpleNamespace(iter_chunked=chunks), close=MagicMock())
    with pytest.raises(ValueError, match="exceeds limit"):
        asyncio.run(read_json(response, max_bytes=1024))
    assert reads == [len(compressed)]
    response.close.assert_called_once()


def test_configured_search_response_limit_and_session_recovery(monkeypatch):
    from unittest.mock import AsyncMock, patch

    from conftest import mock_json_response

    monkeypatch.setenv("API_CONTENT_SEARCH_MAX_RESPONSE_BYTES", "64")
    monkeypatch.setenv("CONTENT_INTERNAL_URL", "http://content")
    session = MagicMock()
    session.close = AsyncMock()
    upstream = mock_json_response(status=200)
    upstream.json.return_value = {"items": [], "total": 0, "limit": 20, "offset": 0, "padding": "x" * 50}
    session.get.return_value.__aenter__ = AsyncMock(return_value=upstream)
    session.get.return_value.__aexit__ = AsyncMock(return_value=None)
    with patch("aiohttp.ClientSession", return_value=session), TestClient(app) as client:
        assert client.get("/search?q=example").status_code == 502
        upstream.json.return_value = {"items": [], "total": 0, "limit": 20, "offset": 0}
        assert client.get("/search?q=example").status_code == 200
    assert session.get.call_count == 2
    session.close.assert_awaited_once()


@pytest.mark.parametrize("name", [
    "API_FRONTIER_CREATE_MAX_RESPONSE_BYTES", "API_FRONTIER_STATUS_MAX_RESPONSE_BYTES",
    "API_CONTENT_SEARCH_MAX_RESPONSE_BYTES", "API_CONTENT_PAGE_MAX_RESPONSE_BYTES",
])
@pytest.mark.parametrize("value", ["0", "invalid"])
def test_invalid_response_limits_fail_startup(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(RuntimeError, match="Invalid API limit configuration"), TestClient(app):
        pass


@pytest.mark.parametrize("mode,expected", [
    ("no-length", 200), ("chunked", 200), ("invalid-length", 502),
    ("truncated-length", 502), ("short-length", 502), ("bad-gzip", 502),
    ("gzip-multiple", 200), ("truncated-gzip", 502), ("invalid-json", 502),
    ("nonfinite", 502), ("unsupported-encoding", 502), ("deflate", 200), ("raw-deflate", 200),
])
def test_http_response_framing_and_encoding(monkeypatch, mode, expected):
    valid = b'{"items":[],"total":0,"limit":20,"offset":0}'
    data = valid
    if mode == "bad-gzip":
        data = b"not-gzip"
    elif mode == "truncated-gzip":
        data = gzip.compress(valid)[:-3]
    elif mode == "gzip-multiple":
        data = gzip.compress(valid[:10]) + gzip.compress(valid[10:])
    elif mode == "deflate":
        data = zlib.compress(valid)
    elif mode == "raw-deflate":
        compressor = zlib.compressobj(wbits=-zlib.MAX_WBITS)
        data = compressor.compress(valid) + compressor.flush()
    elif mode == "invalid-json":
        data = b"{"
    elif mode == "nonfinite":
        data = b'{"items":[],"total":NaN,"limit":20,"offset":0}'

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            if mode in {"bad-gzip", "truncated-gzip", "gzip-multiple"}:
                self.send_header("Content-Encoding", "gzip")
            if mode in {"deflate", "raw-deflate"}:
                self.send_header("Content-Encoding", "deflate")
            if mode == "unsupported-encoding":
                self.send_header("Content-Encoding", "unknown")
            if mode == "invalid-length":
                self.send_header("Content-Length", "invalid")
            elif mode == "truncated-length":
                self.send_header("Content-Length", str(len(data) + 10))
            elif mode == "short-length":
                self.send_header("Content-Length", "1")
            elif mode == "chunked":
                self.send_header("Transfer-Encoding", "chunked")
            elif mode != "no-length":
                self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if mode == "chunked":
                self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n0\r\n\r\n")
            else:
                self.wfile.write(data)
            self.close_connection = True

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("CONTENT_INTERNAL_URL", f"http://127.0.0.1:{server.server_port}")
    try:
        with TestClient(app) as client:
            response = client.get("/search?q=example")
        assert response.status_code == expected
    finally:
        server.shutdown()
        thread.join()
        server.server_close()
