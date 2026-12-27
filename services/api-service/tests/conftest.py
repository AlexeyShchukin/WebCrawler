import json
import math
import threading
import time
from collections import OrderedDict
from unittest.mock import AsyncMock, MagicMock

import pytest


class RateLimiter:
    """In-memory test double for unrelated HTTP endpoint tests."""

    def __init__(self, *, max_entries=10000, clock=time.monotonic):
        self.entries = OrderedDict()
        self.lock = threading.Lock()
        self.max_entries = max_entries
        self.clock = clock

    def check(self, client, bucket, limit):
        with self.lock:
            now = self.clock()
            while self.entries and next(iter(self.entries.values()))[0] <= now:
                self.entries.popitem(last=False)
            key = (client, bucket)
            if key not in self.entries:
                if len(self.entries) >= self.max_entries:
                    return max(1, math.ceil(next(iter(self.entries.values()))[0] - now))
                self.entries[key] = (now + 60, 1)
                return None
            expiry, count = self.entries[key]
            if count >= limit:
                return max(1, math.ceil(expiry - now))
            self.entries[key] = (expiry, count + 1)
            return None


@pytest.fixture(autouse=True)
def configured_frontier_secret(monkeypatch):
    monkeypatch.setenv("API_INTERNAL_SECRET", "test-internal-secret")


@pytest.fixture(autouse=True)
def configured_rate_limiter(monkeypatch):
    from crawler_api import app as api_app

    class TestLimiter:
        def __init__(self, redis):
            self.limiter = RateLimiter()

        async def check(self, client, bucket, limit):
            return self.limiter.check(client, bucket, limit)

    monkeypatch.setenv("API_REDIS_HOST", "redis-test")
    monkeypatch.setenv("API_REDIS_PASSWORD", "test-only")
    monkeypatch.setattr(api_app, "Redis", lambda **kwargs: MagicMock(aclose=AsyncMock()))
    monkeypatch.setattr(api_app, "RedisRateLimiter", TestLimiter)


def mock_json_response(*, status):
    response = MagicMock(status=status, content_type="application/json", headers={})
    response.json = AsyncMock()

    async def chunks(size):
        value = await response.json()
        data = json.dumps(value).encode()
        for offset in range(0, len(data), size):
            yield data[offset:offset + size]

    response.content.iter_chunked.side_effect = chunks
    return response
