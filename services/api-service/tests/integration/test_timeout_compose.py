"""Opt-in timeout load test against the dedicated disposable Compose project."""

import json
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

PROJECT = "api-audit-budget-1225"
POSTGRES = f"{PROJECT}-postgres-1"
API = "http://127.0.0.1:19883"


def _psql(sql):
    return subprocess.run(
        ["docker", "exec", POSTGRES, "psql", "-U", "crawler", "-d", "frontier_db", "-Atc", sql],
        capture_output=True, text=True, timeout=5, check=True,
    ).stdout.strip()


def _request(path, *, create=False):
    payload = json.dumps({"start_urls": ["https://example.test/"]}).encode() if create else None
    headers = {"Content-Type": "application/json", "X-API-Key": "stage10-test-admin"}
    started = time.monotonic()
    try:
        with urlopen(Request(API + path, data=payload, headers=headers), timeout=12) as response:
            return response.status, time.monotonic() - started
    except HTTPError as error:
        return error.code, time.monotonic() - started


@pytest.mark.skipif(os.environ.get("API_TIMEOUT_COMPOSE_E2E") != "1", reason="dedicated Compose stack required")
def test_timeouts_under_database_contention():
    for service in ("api", "frontier", "content", "postgres"):
        result = subprocess.run(["docker", "inspect", f"{PROJECT}-{service}-1"],
                                capture_output=True, text=True, timeout=10, check=True)
        container = json.loads(result.stdout)[0]
        labels = container["Config"]["Labels"]
        assert labels.get("com.docker.compose.project") == PROJECT
        assert labels.get("com.docker.compose.service") == service
        if service == "postgres":
            assert "/var/lib/postgresql/data" in container["HostConfig"]["Tmpfs"]
        if service == "api":
            ports = container["NetworkSettings"]["Ports"]["8000/tcp"]
            assert ports == [{"HostIp": "127.0.0.1", "HostPort": "19883"}]

    lock = subprocess.Popen(
        ["docker", "exec", POSTGRES, "psql", "-U", "crawler", "-d", "frontier_db", "-c",
         "BEGIN; LOCK TABLE crawls IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(15); COMMIT;"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            held = _psql("SELECT count(*) FROM pg_locks WHERE relation='crawls'::regclass "
                         "AND mode='AccessExclusiveLock' AND granted")
            if held == "1":
                break
            time.sleep(0.1)
        else:
            pytest.fail("Disposable PostgreSQL lock was not acquired")

        with ThreadPoolExecutor(max_workers=25) as pool:
            creations = [pool.submit(_request, "/crawls", create=True) for _ in range(20)]
            searches = [pool.submit(_request, "/search?q=ordinary") for _ in range(5)]
            created_results = [future.result() for future in creations]
            search_results = [future.result() for future in searches]

        durations = [duration for _, duration in created_results]
        print(f"\nblocked create durations: min={min(durations):.3f}s max={max(durations):.3f}s")
        print(f"concurrent search max: {max(duration for _, duration in search_results):.3f}s")
        assert all(status == 503 for status, _ in created_results)
        assert any(1.7 <= duration < 4 for duration in durations)
        assert any(7.5 <= duration < 10 for duration in durations)
        assert all(status == 200 for status, _ in search_results)
        assert lock.wait(timeout=12) == 0
        assert _request("/crawls", create=True)[0] == 201
    finally:
        if lock.poll() is None:
            lock.terminate()
            lock.wait(timeout=5)
