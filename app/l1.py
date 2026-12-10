"""Local in-process (L1) cache: bounded LRU with per-entry TTL.

Each application instance has its own L1. It is kept consistent with other instances by
Pub/Sub invalidation (see invalidation.py), with the L1 TTL as the fallback bound on staleness.
"""

import random
import time
from collections.abc import Callable
from typing import Any

from cachetools import TLRUCache

from app.cache import MISS, CacheLookup

# Stored entries are (value, ttl_seconds); value None is a negative entry.
_Entry = tuple[dict[str, Any] | None, float]


class _CountingTLRUCache(TLRUCache):
    """TLRUCache that counts capacity evictions (popitem is only called when the cache is full)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.evictions = 0

    def popitem(self) -> tuple[Any, Any]:
        item = super().popitem()
        self.evictions += 1
        return item


class LocalCache:
    def __init__(
        self,
        *,
        max_entries: int,
        ttl_jitter_ratio: float,
        timer: Callable[[], float] = time.monotonic,
    ) -> None:
        self._jitter = ttl_jitter_ratio
        self._cache = _CountingTLRUCache(maxsize=max_entries, ttu=self._expires_at, timer=timer)
        self.hits = 0
        self.misses = 0
        # Bumped on every invalidation. A load that started before an invalidation must not
        # write its (possibly stale) result into L1 afterwards — see set().
        self.epoch = 0

    @staticmethod
    def _expires_at(_key: str, entry: _Entry, now: float) -> float:
        return now + entry[1]

    def get(self, key: str) -> CacheLookup:
        entry: _Entry | None = self._cache.get(key)
        if entry is None:
            self.misses += 1
            return MISS
        self.hits += 1
        return CacheLookup(hit=True, value=entry[0])

    def set(self, key: str, value: dict[str, Any] | None, ttl_seconds: float, *, epoch: int) -> bool:
        """Store value unless an invalidation happened since `epoch` was read. Returns whether stored."""
        if epoch != self.epoch:
            return False
        ttl = ttl_seconds * random.uniform(1 - self._jitter, 1 + self._jitter)
        self._cache[key] = (value, ttl)
        return True

    def delete(self, key: str) -> None:
        self._cache.pop(key, None)
        self.epoch += 1

    def clear(self) -> None:
        self._cache.clear()
        self.epoch += 1

    def stats(self) -> dict[str, int]:
        return {
            "size": len(self._cache),
            "hits": self.hits,
            "misses": self.misses,
            "evictions": self._cache.evictions,
        }
