"""Deadlines, cancellation and transaction cleanup against PostgreSQL."""
import time

import httpx
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_frontier.app import create_app
from crawler_frontier.application.crawl_service import CrawlService
from crawler_frontier.domain.policy import FrontierPolicy
from crawler_frontier.models import Crawl

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
HEADERS = {"X-Internal-Secret": "frontier-api-test-only"}
PAYLOAD = {"seed_urls": ["https://example.test/"]}


@pytest.fixture(autouse=True)
def secrets(monkeypatch):
    monkeypatch.setenv("API_INTERNAL_SECRET", "frontier-api-test-only")
    monkeypatch.setenv("FETCHER_INTERNAL_SECRET", "frontier-fetcher-test-only")


async def test_busy_pool_returns_503_and_recovers(isolated_database, monkeypatch):
    engine = create_async_engine(isolated_database, pool_size=1, max_overflow=0, pool_timeout=30)
    app = create_app()
    app.state.session_factory = async_sessionmaker(engine, expire_on_commit=False)
    app.state.frontier_policy = FrontierPolicy()
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            async with engine.connect():
                started = time.monotonic()
                response = await client.post("/internal/crawls", headers=HEADERS, json=PAYLOAD)
                assert response.status_code == 503
                assert 1.8 <= time.monotonic() - started < 4
            assert (await client.post("/internal/crawls", headers=HEADERS, json=PAYLOAD)).status_code == 201
    finally:
        await engine.dispose()


async def test_slow_transaction_rolls_back_before_timeout_response(session_factory, monkeypatch):
    original = CrawlService.create_crawl

    async def stalled(self, *args, **kwargs):
        async with self._session.begin():
            self._session.add(Crawl(seed_urls=["https://example.test/"], allowed_hosts=["example.test"]))
            await self._session.flush()
            await self._session.execute(text("SELECT pg_sleep(30)"))

    monkeypatch.setattr(CrawlService, "create_crawl", stalled)
    app = create_app()
    app.state.session_factory = session_factory
    app.state.frontier_policy = FrontierPolicy()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        started = time.monotonic()
        response = await client.post("/internal/crawls", headers=HEADERS, json=PAYLOAD)
        assert response.status_code == 503
        assert 7.5 <= time.monotonic() - started < 10
        async with session_factory() as session:
            assert await session.scalar(select(func.count()).select_from(Crawl)) == 0
        monkeypatch.setattr(CrawlService, "create_crawl", original)
        assert (await client.post("/internal/crawls", headers=HEADERS, json=PAYLOAD)).status_code == 201


async def test_response_delay_after_commit_has_unknown_client_outcome(session_factory, monkeypatch):
    import asyncio

    monkeypatch.setattr("crawler_frontier.api.router._INTERNAL_OPERATION_TIMEOUT_SECONDS", 0.2)
    original = CrawlService.create_crawl

    async def commit_then_delay(self, *args, **kwargs):
        await original(self, *args, **kwargs)
        await asyncio.sleep(30)

    monkeypatch.setattr(CrawlService, "create_crawl", commit_then_delay)
    app = create_app()
    app.state.session_factory = session_factory
    app.state.frontier_policy = FrontierPolicy()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/internal/crawls", headers=HEADERS, json=PAYLOAD)
        assert response.status_code == 503
    async with session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(Crawl)) == 1
