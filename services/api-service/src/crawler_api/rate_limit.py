"""Bounded per-client fixed-window request limits."""

import hashlib

from redis.asyncio import Redis

_CHECK_SCRIPT = """
local now = redis.call('TIME')
local now_ms = now[1] * 1000 + math.floor(now[2] / 1000)
local member, limit, capacity = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local expiry = redis.call('ZSCORE', KEYS[2], member)
if expiry and tonumber(expiry) <= now_ms then
    redis.call('ZREM', KEYS[2], member)
    redis.call('HDEL', KEYS[1], member)
    expiry = false
end
if expiry then
    local count = redis.call('HGET', KEYS[1], member)
    if not count then return redis.error_reply('inconsistent limiter state') end
    if tonumber(count) >= limit then return math.max(1, math.ceil((tonumber(expiry) - now_ms) / 1000)) end
    redis.call('HINCRBY', KEYS[1], member, 1)
    return 0
end
if redis.call('ZCARD', KEYS[2]) >= capacity then
    local oldest = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
    if tonumber(oldest[2]) > now_ms then return math.max(1, math.ceil((tonumber(oldest[2]) - now_ms) / 1000)) end
    redis.call('ZREM', KEYS[2], oldest[1])
    redis.call('HDEL', KEYS[1], oldest[1])
end
redis.call('HSET', KEYS[1], member, 1)
redis.call('ZADD', KEYS[2], now_ms + 60000, member)
redis.call('PEXPIRE', KEYS[1], 60000)
redis.call('PEXPIRE', KEYS[2], 60000)
return 0
"""


class RedisRateLimiter:
    """Fixed-window limits shared by all API processes using one Redis."""

    def __init__(self, redis: Redis, *, namespace: str = "api:rate", max_entries: int = 10000):
        self._redis = redis
        self._namespace = namespace
        self._max_entries = max_entries

    async def check(self, client: str, bucket: str, limit: int) -> int | None:
        member = bucket + ":" + hashlib.sha256(client.encode()).hexdigest()
        result = await self._redis.eval(
            _CHECK_SCRIPT, 2, f"{self._namespace}:counts", f"{self._namespace}:expires",
            member, limit, self._max_entries,
        )
        if type(result) is not int or result < 0 or result > 60:
            raise ValueError("Invalid rate limiter response")
        return result or None
