"""Opt-in public API crawl against the isolated Content acceptance stack."""

import json
import os
import subprocess
import time
from itertools import pairwise
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

import pytest

PROJECT = "content-audit-e2e"
API = "http://127.0.0.1:29883"
ORIGIN_CONTROL = "http://127.0.0.1:29889"


def verify_stack():
    ports = {"api": ("8000/tcp", "29883"), "frontier": ("8000/tcp", "29880"),
             "content": ("8000/tcp", "29882"), "fixture": ("8080/tcp", "29889"),
             "postgres": ("5432/tcp", "25439"), "elasticsearch": ("9200/tcp", "29200")}
    for service, (container_port, host_port) in ports.items():
        result = subprocess.run(["docker", "inspect", f"{PROJECT}-{service}-1"],
                                capture_output=True, text=True, timeout=10, check=True)
        items = json.loads(result.stdout)
        assert len(items) == 1
        item = items[0]
        labels = item["Config"]["Labels"]
        assert labels.get("com.docker.compose.project") == PROJECT
        assert labels.get("com.docker.compose.service") == service
        assert item["NetworkSettings"]["Ports"][container_port] == [{"HostIp": "127.0.0.1", "HostPort": host_port}]


def get_json(url, *, payload=None, key=None):
    body = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    if key is not None:
        headers["X-API-Key"] = key
    request = Request(url, data=body, headers=headers)
    with urlopen(request, timeout=15) as response:
        return response.status, json.load(response)


def assert_completed_crawl(state, expected_fetched):
    assert state["state"] == "completed"
    assert state["url_counts"] == {
        "queued": 0, "fetching": 0, "downloaded": 0,
        "fetched": expected_fetched, "failed": 0, "skipped": 0,
    }


@pytest.mark.skipif(os.environ.get("API_E2E") != "1", reason="isolated acceptance stack required")
def test_frontier_service_role_matrix():
    verify_stack()
    frontier = "http://127.0.0.1:29880"
    crawl = "27f7b568-a357-44d2-a7fc-b4144bdf379e"
    roles = [(None, 401, 401, 401), ("wrong-test-only", 401, 401, 401),
             ("content-e2e-api-internal-only", 422, 404, 403),
             ("content-e2e-fetcher-internal-only", 403, 403, 422)]
    for secret, expected_create, expected_crawl, expected_lease in roles:
        headers = {"Content-Type": "application/json"}
        if secret is not None:
            headers["X-Internal-Secret"] = secret
        cases = [("/internal/crawls", b"{}", expected_create),
                 (f"/internal/crawls/{crawl}", None, expected_crawl)]
        cases.extend((f"/internal/fetch-leases/{operation}", b"{}", expected_lease)
                     for operation in ("claim", "renew", "submit"))
        for path, data, expected in cases:
            with pytest.raises(HTTPError) as error:
                urlopen(Request(frontier + path, data=data, headers=headers), timeout=5)
            assert error.value.code == expected


@pytest.mark.skipif(os.environ.get("API_E2E") != "1", reason="isolated acceptance stack required")
def test_full_crawl_through_public_api():
    verify_stack()
    case = uuid4().hex
    seed = f"http://93.184.217.3:8080/graph/{case}/start"
    with pytest.raises(HTTPError) as denied:
        get_json(API + "/crawls", payload={"start_urls": [seed]})
    assert denied.value.code == 401
    status, created = get_json(API + "/crawls", payload={"start_urls": [seed]}, key="content-e2e-api-only")
    assert status == 201
    crawl_id = str(UUID(created["crawl_id"]))
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        _, state = get_json(f"{API}/crawls/{crawl_id}")
        if state["state"] == "completed":
            assert_completed_crawl(state, 2)
            break
        assert not state["url_counts"]["failed"]
        time.sleep(1)
    else:
        pytest.fail("crawl did not complete before deadline")
    assert_completed_crawl(state, 2)
    deadline = time.monotonic() + 30
    query = urlencode({"q": "quartzfixture", "crawl_id": crawl_id})
    while time.monotonic() < deadline:
        _, results = get_json(f"{API}/search?{query}")
        if results["total"] == 2:
            break
        time.sleep(1)
    else:
        pytest.fail("indexed pages did not become searchable before deadline")
    assert len(results["items"]) == 2
    for item in results["items"]:
        assert item["crawl_id"] == crawl_id
        assert item["highlights"] and any("<em>quartzfixture</em>" in part for part in item["highlights"])
        _, page = get_json(f"{API}/pages/{item['page_id']}")
        assert page["page_id"] == item["page_id"] and page["keywords"]
    _, observations = get_json(f"{ORIGIN_CONTROL}/graph/{case}/observations")
    assert observations == {"start": 1, "root": 1, "child": 1}


@pytest.mark.skipif(os.environ.get("API_REPLICAS_E2E") != "1", reason="isolated replica stack required")
def test_two_fetcher_replicas_share_origin_limit():
    verify_stack()
    peers = set()
    for service in ("fetcher", "fetcher-replica"):
        result = subprocess.run(["docker", "inspect", f"{PROJECT}-{service}-1"],
                                capture_output=True, text=True, timeout=10, check=True)
        item = json.loads(result.stdout)[0]
        labels = item["Config"]["Labels"]
        assert labels.get("com.docker.compose.project") == PROJECT
        assert labels.get("com.docker.compose.service") == service
        assert item["State"]["Health"]["Status"] == "healthy"
        assert "ORIGIN_REQUESTS_PER_SECOND=2" in item["Config"]["Env"]
        assert "FETCH_CONCURRENCY=1" in item["Config"]["Env"]
        assert "REDIS_HOST=redis" in item["Config"]["Env"]
        peers.add(item["NetworkSettings"]["Networks"][f"{PROJECT}_origin"]["IPAddress"])
    assert peers == {"93.184.217.2", "93.184.217.4"}
    case = uuid4().hex
    seeds = [f"http://93.184.217.3:8080/replica/{case}/{index}" for index in range(8)]
    _, created = get_json(API + "/crawls", payload={"start_urls": seeds}, key="content-e2e-api-only")
    crawl_id = str(UUID(created["crawl_id"]))
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        _, state = get_json(f"{API}/crawls/{crawl_id}")
        if state["state"] == "completed":
            assert_completed_crawl(state, len(seeds))
            break
        assert not state["url_counts"]["failed"]
        time.sleep(1)
    else:
        pytest.fail("replica crawl did not complete before deadline")
    assert_completed_crawl(state, len(seeds))
    _, arrivals = get_json(f"{ORIGIN_CONTROL}/replica/{case}/observations")
    assert len(arrivals) == len(seeds)
    assert {row["node"] for row in arrivals} == {str(index) for index in range(len(seeds))}
    assert {row["peer"] for row in arrivals} == peers
    intervals = [second["time"] - first["time"] for first, second in pairwise(arrivals)]
    assert all(interval >= 0 for interval in intervals), intervals
