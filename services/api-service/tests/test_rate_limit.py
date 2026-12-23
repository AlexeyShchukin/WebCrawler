from concurrent.futures import ThreadPoolExecutor
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app
from crawler_api.rate_limit import RateLimiter


def test_window_counts_clients_and_expires():
    now = [100.0]
    limiter = RateLimiter(max_entries=10, clock=lambda: now[0])
    assert limiter.check("a", "search", 2) is None
    assert limiter.check("a", "search", 2) is None
    assert limiter.check("a", "search", 2) == 60
    assert limiter.check("b", "search", 2) is None
    assert limiter.check("a", "create", 2) is None
    now[0] += 60
    assert limiter.check("a", "search", 2) is None


def test_capacity_fails_closed_until_entries_expire():
    now = [0.0]
    limiter = RateLimiter(max_entries=1, clock=lambda: now[0])
    assert limiter.check("a", "search", 2) is None
    assert limiter.check("b", "search", 2) == 60
    assert limiter.check("a", "search", 2) is None
    now[0] = 60
    assert limiter.check("b", "search", 2) is None


def test_concurrent_requests_cannot_exceed_limit():
    limiter = RateLimiter(max_entries=10, clock=lambda: 0.0)
    with ThreadPoolExecutor(max_workers=20) as executor:
        results = list(executor.map(lambda _: limiter.check("a", "search", 10), range(100)))
    assert results.count(None) == 10
    assert results.count(60) == 90


@pytest.mark.parametrize("bucket,limit", [("create", 10), ("search", 60), ("read", 120)])
def test_default_limits(bucket, limit):
    limiter = RateLimiter(clock=lambda: 0.0)
    assert all(limiter.check("a", bucket, limit) is None for _ in range(limit))
    assert limiter.check("a", bucket, limit) == 60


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
    session.get.side_effect = session.post.side_effect = ConnectionError("test")
    with patch("aiohttp.ClientSession", return_value=session), TestClient(app, raise_server_exceptions=False) as client:
        kwargs = {"headers": {"X-API-Key": "test-key", "X-Forwarded-For": "1.1.1.1"}}
        if method == "post":
            kwargs["json"] = {"start_urls": ["https://example.com/"]}
        getattr(client, method)(route, **kwargs)
        kwargs["headers"]["X-Forwarded-For"] = "2.2.2.2"
        result = getattr(client, method)(route, **kwargs)
        assert result.status_code == 429
        assert int(result.headers["retry-after"]) > 0
        assert client.get("/health").status_code == 200
    assert session.get.call_count + session.post.call_count == 1


def test_different_client_addresses_have_independent_budgets(monkeypatch):
    monkeypatch.setenv("API_RATE_SEARCH_PER_MINUTE", "1")
    monkeypatch.delenv("CONTENT_INTERNAL_URL", raising=False)
    with TestClient(app, client=("192.0.2.1", 1)) as client:
        assert client.get("/search?q=x").status_code == 503
        assert client.get("/search?q=x").status_code == 429
        client._transport.client = ("192.0.2.2", 2)
        assert client.get("/search?q=x").status_code == 503
