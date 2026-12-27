"""The crawl HTTP budget cancels the underlying operation."""
import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest

from crawler_frontier.app import create_app
from crawler_frontier.application.crawl_service import CrawlService
from crawler_frontier.database import get_session
from crawler_frontier.domain.policy import FrontierPolicy


@pytest.mark.asyncio
async def test_crawl_deadline_cancels_operation_and_accepts_later_requests(monkeypatch):
    monkeypatch.setenv("API_INTERNAL_SECRET", "test-api-secret")
    monkeypatch.setenv("FETCHER_INTERNAL_SECRET", "test-fetcher-secret")
    monkeypatch.setattr("crawler_frontier.api.router._INTERNAL_OPERATION_TIMEOUT_SECONDS", 0.05, raising=False)
    app = create_app()
    app.state.frontier_policy = FrontierPolicy()
    app.dependency_overrides[get_session] = lambda: object()
    cancelled = asyncio.Event()

    async def stalled(*args, **kwargs):
        try:
            await asyncio.sleep(10)
        finally:
            cancelled.set()

    monkeypatch.setattr(CrawlService, "create_crawl", AsyncMock(side_effect=stalled))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await asyncio.wait_for(client.post(
            "/internal/crawls", headers={"X-Internal-Secret": "test-api-secret"},
            json={"seed_urls": ["https://example.test/"]}), timeout=1)
        assert response.status_code == 503
        assert cancelled.is_set()
        assert (await client.get("/openapi.json")).status_code == 200
