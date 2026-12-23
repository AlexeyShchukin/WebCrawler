"""Bounded per-client fixed-window request limits for one process."""

import math
import threading
import time
from collections import OrderedDict
from collections.abc import Callable


class RateLimiter:
    def __init__(self, *, max_entries: int = 10000, clock: Callable[[], float] = time.monotonic):
        self._entries: OrderedDict[tuple[str, str], tuple[float, int]] = OrderedDict()
        self._lock = threading.Lock()
        self._max_entries = max_entries
        self._clock = clock

    def check(self, client: str, bucket: str, limit: int) -> int | None:
        """Return retry seconds when denied, or None when admitted."""
        with self._lock:
            now = self._clock()
            while self._entries:
                expires, _ = next(iter(self._entries.values()))
                if expires > now:
                    break
                self._entries.popitem(last=False)
            key = (client, bucket)
            entry = self._entries.get(key)
            if entry is None:
                if len(self._entries) >= self._max_entries:
                    first_expiry, _ = next(iter(self._entries.values()))
                    return max(1, math.ceil(first_expiry - now))
                self._entries[key] = (now + 60, 1)
                return None
            expires, count = entry
            if count >= limit:
                return max(1, math.ceil(expires - now))
            self._entries[key] = (expires, count + 1)
            return None
