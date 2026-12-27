"""Authorization checks for Frontier internal HTTP routes."""

from unittest.mock import AsyncMock

import httpx
import pytest

from crawler_frontier.app import create_app
from crawler_frontier.database import get_session

API_KEY = "api-test-only"
FETCHER_KEY = "fetcher-test-only"
ID = "27f7b568-a357-44d2-a7fc-b4144bdf379e"


@pytest.mark.asyncio
@pytest.mark.parametrize("method,path,role", [
    ("POST", "/internal/crawls", "api"),
    ("GET", f"/internal/crawls/{ID}", "api"),
    ("POST", "/internal/fetch-leases/claim", "fetcher"),
    ("POST", "/internal/fetch-leases/renew", "fetcher"),
    ("POST", "/internal/fetch-leases/submit", "fetcher"),
])
@pytest.mark.parametrize("key,expected_role", [
    (None, None), ("", None), ("incorrect-test-only", None),
    (API_KEY, "api"), (FETCHER_KEY, "fetcher"),
])
async def test_internal_roles_before_database(monkeypatch, method, path, role, key, expected_role):
    monkeypatch.setenv("API_INTERNAL_SECRET", API_KEY)
    monkeypatch.setenv("FETCHER_INTERNAL_SECRET", FETCHER_KEY)
    app = create_app()
    database = AsyncMock()
    app.dependency_overrides[get_session] = database
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://frontier") as client:
        headers = {} if key is None else {"X-Internal-Secret": key}
        result = await client.request(method, path, headers=headers, json={} if method == "POST" else None)
    if expected_role is None:
        assert result.status_code == 401
    elif expected_role != role:
        assert result.status_code == 403
    else:
        assert result.status_code not in (401, 403)
        return
    database.assert_not_called()
    assert API_KEY not in result.text and FETCHER_KEY not in result.text


@pytest.mark.asyncio
@pytest.mark.parametrize("api,fetcher", [("", FETCHER_KEY), (API_KEY, ""), ("same", "same")])
async def test_invalid_configuration_fails_closed(monkeypatch, api, fetcher):
    monkeypatch.setenv("API_INTERNAL_SECRET", api)
    monkeypatch.setenv("FETCHER_INTERNAL_SECRET", fetcher)
    app = create_app()
    database = AsyncMock()
    app.dependency_overrides[get_session] = database
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://frontier") as client:
        response = await client.get(f"/internal/crawls/{ID}", headers={"X-Internal-Secret": api})
    assert response.status_code == 503
    database.assert_not_called()
    assert api not in response.text if api else True
    assert fetcher not in response.text if fetcher else True
