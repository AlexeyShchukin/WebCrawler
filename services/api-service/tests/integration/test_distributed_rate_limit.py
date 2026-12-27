"""Integration checks for shared API quotas against an isolated Redis."""

import asyncio
import hashlib
import importlib.util
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.parse import unquote, urlsplit
from urllib.request import urlopen
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import NoPermissionError

from crawler_api.rate_limit import RedisRateLimiter

pytestmark = pytest.mark.skipif(not os.environ.get("API_TEST_REDIS_URL"), reason="isolated Redis required")


def test_independent_clients_share_quota_and_capacity():
    async def run():
        redis = Redis.from_url(os.environ["API_TEST_REDIS_URL"])
        namespace = f"api:test:{uuid4().hex}"
        first = RedisRateLimiter(redis, namespace=namespace, max_entries=1)
        second = RedisRateLimiter(redis, namespace=namespace, max_entries=1)
        try:
            assert await first.check("client-a", "search", 2) is None
            assert await second.check("client-a", "search", 2) is None
            assert 1 <= await first.check("client-a", "search", 2) <= 60
            assert 1 <= await second.check("client-b", "search", 2) <= 60
        finally:
            await redis.delete(f"{namespace}:counts", f"{namespace}:expires")
            await redis.aclose()

    asyncio.run(run())


def test_concurrent_instances_cannot_overrun_quota():
    namespace = f"api:test:{uuid4().hex}"

    def request(_):
        async def run():
            redis = Redis.from_url(os.environ["API_TEST_REDIS_URL"])
            try:
                return await RedisRateLimiter(redis, namespace=namespace).check("client", "search", 10)
            finally:
                await redis.aclose()
        return asyncio.run(run())

    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(request, range(100)))
    assert results.count(None) == 10
    assert sum(isinstance(value, int) and 1 <= value <= 60 for value in results) == 90


def test_ten_thousand_active_windows_are_bounded_and_expired_slot_is_reused():
    async def run():
        redis = Redis.from_url(os.environ["API_TEST_REDIS_URL"])
        namespace = f"api:test:{uuid4().hex}"
        counts, expires = f"{namespace}:counts", f"{namespace}:expires"
        current = await redis.time()
        now = current[0] * 1000 + current[1] // 1000
        existing = "search:" + hashlib.sha256(b"existing").hexdigest()
        members = [existing, *(f"search:fake-{index}" for index in range(9999))]
        try:
            await redis.hset(counts, mapping=dict.fromkeys(members, 1))
            await redis.zadd(expires, dict.fromkeys(members, now + 60000))
            limiter = RedisRateLimiter(redis, namespace=namespace)
            assert await limiter.check("new", "search", 2) > 0
            assert await limiter.check("existing", "search", 2) is None
            await redis.zadd(expires, {members[-1]: now - 1})
            assert await limiter.check("new", "search", 2) is None
            assert await redis.zcard(expires) == 10000
            assert await redis.hlen(counts) == 10000
        finally:
            await redis.delete(counts, expires)
            await redis.aclose()

    asyncio.run(run())


@pytest.mark.skipif(not os.environ.get("API_TEST_REDIS_ACL_URL"), reason="isolated ACL Redis required")
def test_api_acl_allows_limiter_and_denies_fetcher_and_admin():
    async def run():
        redis = Redis.from_url(os.environ["API_TEST_REDIS_ACL_URL"])
        try:
            limiter = RedisRateLimiter(redis, namespace=f"api:rate:test:{uuid4().hex}")
            assert await limiter.check("client", "search", 1) is None
            assert await limiter.check("client", "search", 1) > 0
            with pytest.raises(NoPermissionError):
                await redis.hget("fetcher:origin:test", "failures")
            with pytest.raises(NoPermissionError):
                await redis.eval("return redis.call('HGET', KEYS[1], 'failures')", 1, "fetcher:origin:test")
            with pytest.raises(NoPermissionError):
                await redis.flushdb()
        finally:
            await redis.aclose()

    asyncio.run(run())


@pytest.mark.skipif(not os.environ.get("API_TEST_FETCHER_REDIS_ACL_URL"), reason="isolated ACL Redis required")
def test_fetcher_acl_supports_existing_policy_and_denies_api():
    path = Path(__file__).resolve().parents[3] / "fetcher-service/src/crawler_fetcher/origin_policy.py"
    spec = importlib.util.spec_from_file_location("fetcher_origin_policy_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    async def run():
        redis = Redis.from_url(os.environ["API_TEST_FETCHER_REDIS_ACL_URL"])
        settings = SimpleNamespace(origin_requests_per_second=1, circuit_breaker_failure_threshold=5)
        policy = module.OriginPolicy(redis, settings)
        origin = f"https://{uuid4().hex}.example.test"
        try:
            await policy.acquire(origin)
            await policy.record_failure(origin)
            await policy.record_success(origin)
            await policy.record_rate_limit(origin, 1)
            with pytest.raises(NoPermissionError):
                await redis.hget("api:rate:counts", "client")
            with pytest.raises(NoPermissionError):
                await redis.eval("return redis.call('HGET', KEYS[1], 'client')", 1, "api:rate:counts")
            with pytest.raises(NoPermissionError):
                await redis.flushdb()
        finally:
            await redis.aclose()

    asyncio.run(run())


@pytest.mark.skipif(not os.environ.get("API_TEST_REDIS_ACL_URL"), reason="isolated ACL Redis required")
def test_two_api_processes_share_http_limit():
    redis_url = urlsplit(os.environ["API_TEST_REDIS_ACL_URL"])
    environment = os.environ.copy()
    environment.update(API_REDIS_HOST=redis_url.hostname, API_REDIS_PASSWORD=unquote(redis_url.password),
                       API_RATE_SEARCH_PER_MINUTE="2", API_REDIS_PORT=str(redis_url.port or 6379))
    processes = []
    try:
        for port in (26381, 26382):
            processes.append(subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "crawler_api.app:app", "--host", "127.0.0.1",
                 "--port", str(port), "--no-proxy-headers"],
                env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            ))
        for port in (26381, 26382):
            deadline = time.monotonic() + 10
            while True:
                try:
                    with urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as response:
                        assert response.status == 200
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.1)
        for port, expected in ((26381, 503), (26382, 503), (26381, 429)):
            with pytest.raises(HTTPError) as error:
                urlopen(f"http://127.0.0.1:{port}/search?q=test", timeout=3)
            assert error.value.code == expected
            if expected == 429:
                assert int(error.value.headers["Retry-After"]) > 0
    finally:
        for process in processes:
            process.terminate()
            process.wait(timeout=10)
