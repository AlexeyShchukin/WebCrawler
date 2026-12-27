import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app

ID = "27f7b568-a357-44d2-a7fc-b4144bdf379e"


@pytest.mark.parametrize("route", ["create", "status", "search", "page"])
@pytest.mark.parametrize("content_type,valid", [
    ("application/json", True), ("application/json; charset=utf-8", True),
    (None, False), ("text/plain", False), ("application/jsonp", False),
    ("application/json-seq", False),
])
def test_real_upstream_content_type(monkeypatch, route, content_type, valid):
    class Handler(BaseHTTPRequestHandler):
        def respond(self):
            if self.command == "POST":
                self.rfile.read(int(self.headers["Content-Length"]))
            bodies = {
                "create": {"crawl_id": ID},
                "status": {"crawl_id": ID, "state": "running", "url_counts": {
                    "queued": 1, "fetching": 0, "downloaded": 0, "fetched": 0, "failed": 0, "skipped": 0}},
                "search": {"items": [], "total": 0, "limit": 20, "offset": 0},
                "page": {"page_id": ID, "crawl_id": ID, "url": "https://example.com/", "canonical_url": None,
                         "title": "Example", "http_status": 200, "content_type": "text/html",
                         "fetched_at": "2026-01-01T00:00:00Z", "indexed_at": "2026-01-01T00:00:00Z", "keywords": []},
            }
            body = json.dumps(bodies[route]).encode()
            self.send_response(201 if route == "create" else 200)
            if content_type is not None:
                self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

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
        expected = (201 if route == "create" else 200) if valid else 502
        assert response.status_code == expected
    finally:
        server.shutdown()
        thread.join()
        server.server_close()
