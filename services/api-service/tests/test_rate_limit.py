from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app
from crawler_api.settings import ApiLimits


def test_redis_failure_returns_503_without_calling_upstream(monkeypatch):
    from crawler_api import app as api_app

    class FailedLimiter:
        def __init__(self, redis):
            pass

        async def check(self, client, bucket, limit):
            raise TimeoutError("sensitive diagnostics")

    monkeypatch.setattr(api_app, "RedisRateLimiter", FailedLimiter)
    session = MagicMock(close=AsyncMock())
    with patch("aiohttp.ClientSession", return_value=session), TestClient(app) as client:
        response = client.get("/search?q=word")
        assert response.status_code == 503
        assert "sensitive" not in response.text
        session.get.assert_not_called()
        assert client.get("/health").status_code == 200


@pytest.mark.parametrize("bucket,limit", [("create", 10), ("search", 60), ("read", 120)])
def test_default_limits(bucket, limit, monkeypatch):
    for name in ("API_RATE_CREATE_PER_MINUTE", "API_RATE_SEARCH_PER_MINUTE", "API_RATE_READ_PER_MINUTE"):
        monkeypatch.delenv(name, raising=False)
    assert getattr(ApiLimits.from_environment(), f"rate_{bucket}_per_minute") == limit


@pytest.mark.parametrize("name,value", [("API_RATE_SEARCH_PER_MINUTE", "0"),
                                        ("API_RATE_CREATE_PER_MINUTE", "invalid")])
def test_invalid_rate_configuration_fails_startup(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(RuntimeError, match="Invalid API limit configuration"), TestClient(app):
        pass


@pytest.mark.parametrize("route,method", [
    ("/crawls", "post"), ("/search?q=word", "get"),
    ("/crawls/27f7b568-a357-44d2-a7fc-b4144bdf379e", "get"),
    ("/pages/27f7b568-a357-44d2-a7fc-b4144bdf379e", "get"),
])
def test_endpoint_limit_blocks_upstream_and_ignores_forwarded_header(monkeypatch, route, method):
    for name in ("API_RATE_CREATE_PER_MINUTE", "API_RATE_SEARCH_PER_MINUTE", "API_RATE_READ_PER_MINUTE"):
        monkeypatch.setenv(name, "1")
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    monkeypatch.setenv("FRONTIER_INTERNAL_URL", "http://frontier:8000")
    monkeypatch.setenv("CONTENT_INTERNAL_URL", "http://content:8000")
    session = MagicMock()
    session.close = AsyncMock()
    session.get.side_effect = session.post.side_effect = aiohttp.ClientConnectionError("test")
    with patch("aiohttp.ClientSession", return_value=session), TestClient(app) as client:
        kwargs = {"headers": {"X-API-Key": "test-key", "X-Forwarded-For": "1.1.1.1"}}
        if method == "post":
            kwargs["json"] = {"start_urls": ["https://example.com/"]}
        assert getattr(client, method)(route, **kwargs).status_code == 502
        kwargs["headers"]["X-Forwarded-For"] = "2.2.2.2"
        result = getattr(client, method)(route, **kwargs)
        assert result.status_code == 429
        assert int(result.headers["retry-after"]) > 0
        assert client.get("/health").status_code == 200
    assert session.get.call_count + session.post.call_count == 1


def test_page_and_crawl_reads_share_budget(monkeypatch):
    monkeypatch.setenv("API_RATE_READ_PER_MINUTE", "2")
    monkeypatch.delenv("FRONTIER_INTERNAL_URL", raising=False)
    monkeypatch.delenv("CONTENT_INTERNAL_URL", raising=False)
    identifier = "27f7b568-a357-44d2-a7fc-b4144bdf379e"
    with TestClient(app) as client:
        assert client.get(f"/pages/{identifier}").status_code == 503
        assert client.get(f"/crawls/{identifier}").status_code == 503
        response = client.get(f"/pages/{identifier}")
        assert response.status_code == 429
        assert int(response.headers["retry-after"]) > 0
        assert client.get("/health").status_code == 200


def test_different_client_addresses_have_independent_budgets(monkeypatch):
    monkeypatch.setenv("API_RATE_SEARCH_PER_MINUTE", "1")
    monkeypatch.delenv("CONTENT_INTERNAL_URL", raising=False)
    with TestClient(app, client=("192.0.2.1", 1)) as client:
        assert client.get("/search?q=x").status_code == 503
        assert client.get("/search?q=x").status_code == 429
        client._transport.client = ("192.0.2.2", 2)
        assert client.get("/search?q=x").status_code == 503
