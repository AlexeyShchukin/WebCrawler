"""Deadlines cancel stalled Content HTTP operations."""
import asyncio
from types import SimpleNamespace

import httpx
import pytest

from crawler_content.app import create_app


@pytest.mark.asyncio
async def test_search_deadline_cancels_operation_and_accepts_later_requests(monkeypatch):
    monkeypatch.setattr("crawler_content.api.router._INTERNAL_OPERATION_TIMEOUT_SECONDS", 0.05, raising=False)
    cancelled = asyncio.Event()

    async def stalled(query):
        try:
            await asyncio.sleep(10)
        finally:
            cancelled.set()

    app = create_app(search_client=SimpleNamespace(search=stalled))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await asyncio.wait_for(client.get("/internal/search", params={"q": "word"}), timeout=1)
        assert response.status_code == 503
        assert cancelled.is_set()
        assert (await client.get("/openapi.json")).status_code == 200


@pytest.mark.asyncio
async def test_elasticsearch_timeout_cancels_search_and_returns_503(monkeypatch):
    from crawler_content.search.client import SearchClient

    monkeypatch.setattr("crawler_content.search.client._SEARCH_TIMEOUT_SECONDS", 0.05)
    cancelled = asyncio.Event()

    async def stalled(**kwargs):
        assert kwargs["timeout"] == "7s"
        try:
            await asyncio.sleep(10)
        finally:
            cancelled.set()

    app = create_app(search_client=SearchClient(SimpleNamespace(search=stalled), "pages"))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await asyncio.wait_for(client.get("/internal/search", params={"q": "word"}), timeout=1)
    assert response.status_code == 503
    assert cancelled.is_set()
