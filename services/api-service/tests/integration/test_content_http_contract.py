"""Exercise API against Content's real HTTP serialization with injected storage."""

import os
import socket
import subprocess
import time
from pathlib import Path
from textwrap import dedent
from urllib.error import URLError
from urllib.request import urlopen

import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app

PAGE_ID = "27f7b568-a357-44d2-a7fc-b4144bdf379e"
CRAWL_ID = "39f7b568-a357-44d2-a7fc-b4144bdf379e"


def test_real_content_http_models_are_accepted_by_api(monkeypatch):
    content_dir = Path(__file__).resolve().parents[3] / "content-service"
    python = content_dir / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if not python.is_file():
        pytest.skip("Content development environment is required")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    script = dedent('''
        import sys
        from contextlib import asynccontextmanager
        from datetime import UTC, datetime
        from uuid import UUID
        import uvicorn
        from crawler_content.app import create_app
        from crawler_content.application.queries import ContentQueries
        from crawler_content.schemas import KeywordItem, PageResponse, SearchItem, SearchResponse

        page_id = UUID(sys.argv[2])
        crawl_id = UUID(sys.argv[3])

        class FakeSearch:
            async def search(self, query):
                return SearchResponse(items=[SearchItem(page_id=page_id, crawl_id=crawl_id,
                    url="https://example.test/", title="Example", score=1.5,
                    highlights=["<em>example</em>"])], total=1, limit=query.limit, offset=query.offset)

        class FakeSession:
            async def connection(self):
                return None

        @asynccontextmanager
        async def session_factory():
            yield FakeSession()

        async def get_page(self, identifier):
            if identifier != page_id:
                return None
            stamp = datetime(2026, 12, 20, 12, 0, 0, 123456, tzinfo=UTC)
            return PageResponse(page_id=page_id, crawl_id=crawl_id, url="https://example.test/",
                canonical_url=None, title="Example", http_status=200, content_type="text/html",
                fetched_at=stamp, indexed_at=stamp, keywords=[KeywordItem(term="example", score=0.75)])

        ContentQueries.get_page = get_page
        app = create_app(session_factory=session_factory, search_client=FakeSearch())
        uvicorn.run(app, host="127.0.0.1", port=int(sys.argv[1]), log_level="warning", access_log=False)
    ''')
    flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    process = subprocess.Popen([str(python), "-B", "-c", script, str(port), PAGE_ID, CRAWL_ID],
                               cwd=content_dir, creationflags=flags)
    base = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if process.poll() is not None:
                pytest.fail("Content server exited during startup")
            try:
                with urlopen(base + "/openapi.json", timeout=1):
                    break
            except URLError:
                time.sleep(0.1)
        else:
            pytest.fail("Content server did not start")
        monkeypatch.setenv("CONTENT_INTERNAL_URL", base)
        with TestClient(app) as client:
            search = client.get("/search", params={"q": "example", "crawl_id": CRAWL_ID})
            page = client.get(f"/pages/{PAGE_ID}")
        assert search.status_code == 200
        assert search.json()["items"][0]["highlights"] == ["<em>example</em>"]
        assert page.status_code == 200
        assert page.json()["canonical_url"] is None
        assert page.json()["fetched_at"] == "2026-12-20T12:00:00.123456Z"
        assert page.json()["keywords"] == [{"term": "example", "score": 0.75}]
    finally:
        process.terminate()
        process.wait(timeout=10)
