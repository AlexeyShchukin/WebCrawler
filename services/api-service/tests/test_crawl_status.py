import json
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from conftest import mock_json_response
from fastapi.testclient import TestClient

from crawler_api.app import app

CRAWL_ID = "27f7b568-a357-44d2-a7fc-b4144bdf379e"
COUNTS = {"queued": 2, "fetching": 0, "downloaded": 0, "fetched": 0, "failed": 0, "skipped": 0}


@pytest.fixture
def upstream(monkeypatch):
    monkeypatch.setenv("FRONTIER_INTERNAL_URL", "http://frontier:8000")
    session = MagicMock()
    session.close = AsyncMock()
    response = mock_json_response(status=200)
    response.json = AsyncMock(return_value={
        "crawl_id": CRAWL_ID, "state": "running", "url_counts": COUNTS.copy(),
    })
    session.get.return_value.__aenter__ = AsyncMock(return_value=response)
    session.get.return_value.__aexit__ = AsyncMock(return_value=None)
    with patch("aiohttp.ClientSession", return_value=session):
        yield session, response


def test_status_is_public_and_forwards_frontier_response(upstream):
    session, _ = upstream
    with TestClient(app) as client:
        response = client.get(f"/crawls/{CRAWL_ID}")
    assert response.status_code == 200
    assert response.json() == {"crawl_id": CRAWL_ID, "state": "running", "url_counts": COUNTS}
    session.get.assert_called_once_with(f"http://frontier:8000/internal/crawls/{CRAWL_ID}",
                                        headers={"X-Internal-Secret": "test-internal-secret"}, allow_redirects=False)


def test_completed_status_is_forwarded(upstream):
    _, response = upstream
    counts = dict(COUNTS, queued=0, fetched=2)
    response.json.return_value = {"crawl_id": CRAWL_ID, "state": "completed", "url_counts": counts}
    with TestClient(app) as client:
        result = client.get(f"/crawls/{CRAWL_ID}")
    assert result.status_code == 200
    assert result.json() == {"crawl_id": CRAWL_ID, "state": "completed", "url_counts": counts}


@pytest.mark.parametrize("field", list(COUNTS))
@pytest.mark.parametrize("invalid", ["missing", -1, "1", True, 1.0, None])
def test_invalid_counter_is_rejected(upstream, field, invalid):
    _, response = upstream
    counts = response.json.return_value["url_counts"]
    if invalid == "missing":
        del counts[field]
    else:
        counts[field] = invalid
    with TestClient(app) as client:
        result = client.get(f"/crawls/{CRAWL_ID}")
    assert result.status_code == 502


@pytest.mark.parametrize("mutation", ["state", "extra_top", "extra_counts", "running_empty", "completed_active"])
def test_invalid_status_contract_is_rejected(upstream, mutation):
    _, response = upstream
    body = response.json.return_value
    if mutation == "state":
        body["state"] = "unknown"
    elif mutation == "extra_top":
        body["unexpected"] = 1
    elif mutation == "extra_counts":
        body["url_counts"]["unexpected"] = 0
    elif mutation == "running_empty":
        body["url_counts"]["queued"] = 0
    else:
        body["state"] = "completed"
    with TestClient(app) as client:
        assert client.get(f"/crawls/{CRAWL_ID}").status_code == 502


def test_completed_status_with_failures_is_forwarded(upstream):
    _, response = upstream
    counts = dict(COUNTS, queued=0, failed=2)
    response.json.return_value = {"crawl_id": CRAWL_ID, "state": "completed", "url_counts": counts}
    with TestClient(app) as client:
        result = client.get(f"/crawls/{CRAWL_ID}")
    assert result.status_code == 200
    assert result.json()["url_counts"] == counts


@pytest.mark.parametrize("field", ["queued", "fetching", "downloaded"])
def test_running_when_each_active_state_has_work(upstream, field):
    _, response = upstream
    counts = dict.fromkeys(COUNTS, 0)
    counts[field] = 1
    response.json.return_value = {"crawl_id": CRAWL_ID, "state": "running", "url_counts": counts}
    with TestClient(app) as client:
        result = client.get(f"/crawls/{CRAWL_ID}")
    assert result.status_code == 200
    assert result.json()["url_counts"] == counts


def test_invalid_id_is_rejected_without_calling_frontier(upstream):
    session, _ = upstream
    with TestClient(app) as client:
        response = client.get("/crawls/not-a-uuid")
    assert response.status_code == 422
    session.get.assert_not_called()


@pytest.mark.parametrize("upstream_status, expected", [(404, 404), (500, 502), (302, 502), (503, 503)])
def test_upstream_status_is_mapped(upstream, upstream_status, expected):
    _, response = upstream
    response.status = upstream_status
    with TestClient(app) as client:
        result = client.get(f"/crawls/{CRAWL_ID}")
    assert result.status_code == expected


@pytest.mark.parametrize("body", [{"state": "running"}, {"crawl_id": CRAWL_ID, "state": [], "url_counts": {}}])
def test_invalid_frontier_body_returns_502(upstream, body):
    _, response = upstream
    response.json.return_value = body
    with TestClient(app) as client:
        result = client.get(f"/crawls/{CRAWL_ID}")
    assert result.status_code == 502


def test_frontier_timeout_returns_504(upstream):
    session, _ = upstream
    session.get.side_effect = TimeoutError("private detail")
    with TestClient(app) as client:
        response = client.get(f"/crawls/{CRAWL_ID}")
    assert response.status_code == 504
    assert "private detail" not in response.text


@pytest.mark.parametrize("error", [
    json.JSONDecodeError("invalid", "x", 0),
    aiohttp.ContentTypeError(None, (), message="unexpected content type"),
])
def test_invalid_frontier_json_returns_502(upstream, error):
    _, response = upstream
    response.json.side_effect = error
    with TestClient(app) as client:
        result = client.get(f"/crawls/{CRAWL_ID}")
    assert result.status_code == 502


def test_mismatched_crawl_id_returns_502(upstream):
    _, response = upstream
    response.json.return_value["crawl_id"] = "39f7b568-a357-44d2-a7fc-b4144bdf379e"
    with TestClient(app) as client:
        result = client.get(f"/crawls/{CRAWL_ID}")
    assert result.status_code == 502


def test_missing_frontier_configuration_returns_503(upstream, monkeypatch):
    session, _ = upstream
    monkeypatch.delenv("FRONTIER_INTERNAL_URL")
    with TestClient(app) as client:
        response = client.get(f"/crawls/{CRAWL_ID}")
    assert response.status_code == 503
    session.get.assert_not_called()


def test_missing_internal_secret_fails_closed(upstream, monkeypatch):
    session, _ = upstream
    monkeypatch.delenv("API_INTERNAL_SECRET")
    with TestClient(app) as client:
        response = client.get(f"/crawls/{CRAWL_ID}")
    assert response.status_code == 503
    session.get.assert_not_called()
