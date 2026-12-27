"""Content deadlines against an isolated PostgreSQL pool."""
import time
from uuid import uuid4

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_content.app import create_app

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_busy_pool_returns_503_and_recovers(isolated_database, monkeypatch):
    engine = create_async_engine(isolated_database, pool_size=1, max_overflow=0, pool_timeout=30)
    app = create_app(session_factory=async_sessionmaker(engine, expire_on_commit=False))
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            async with engine.connect():
                started = time.monotonic()
                response = await client.get(f"/internal/pages/{uuid4()}")
                assert response.status_code == 503
                assert 1.8 <= time.monotonic() - started < 4
            assert (await client.get(f"/internal/pages/{uuid4()}")).status_code == 404
    finally:
        await engine.dispose()
