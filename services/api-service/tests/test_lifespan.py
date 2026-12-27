from unittest.mock import AsyncMock, MagicMock, patch

from conftest import mock_json_response
from fastapi.testclient import TestClient

from crawler_api.app import app

CRAWL_ID = "27f7b568-a357-44d2-a7fc-b4144bdf379e"


def test_session_is_shared_and_closed_after_upstream_error(monkeypatch):
    monkeypatch.setenv("FRONTIER_INTERNAL_URL", "http://frontier:8000")
    monkeypatch.setenv("CONTENT_INTERNAL_URL", "http://content:8000")
    session = MagicMock()
    session.close = AsyncMock()
    upstream = mock_json_response(status=200)
    upstream.json = AsyncMock(return_value={
        "crawl_id": CRAWL_ID, "state": "running",
        "url_counts": {"queued": 1, "fetching": 0, "downloaded": 0, "fetched": 0, "failed": 0, "skipped": 0},
    })
    context = session.get.return_value
    context.__aenter__ = AsyncMock(return_value=upstream)
    context.__aexit__ = AsyncMock(return_value=None)
    with patch("aiohttp.ClientSession", return_value=session) as factory:
        with TestClient(app) as client:
            assert client.get(f"/crawls/{CRAWL_ID}").status_code == 200
            upstream.json.return_value = {"items": [], "total": 0, "limit": 20, "offset": 0}
            assert client.get("/search", params={"q": "example"}).status_code == 200
            session.get.side_effect = TimeoutError("upstream failure")
            assert client.get("/search", params={"q": "example"}).status_code == 504
            factory.assert_called_once()
            assert session.get.call_count == 3
            session.close.assert_not_awaited()
        session.close.assert_awaited_once()
