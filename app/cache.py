"""Redis (L2) cache wrapper.

Values are stored as JSON. A cached JSON `null` is a *negative* entry: the record is
known not to exist in the database, so repeated lookups for it don't hit PostgreSQL.
"""

import json
import random
from dataclasses import dataclass
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError


class CacheUnavailable(Exception):
    """Raised when Redis cannot be reached or times out. Callers should fall back to the DB."""


@dataclass(frozen=True)
class CacheLookup:
    hit: bool
    # On a hit, the cached record — or None for a negative (known-missing) entry.
    value: dict[str, Any] | None = None


MISS = CacheLookup(hit=False)


def make_key(environment: str, entity: str, entity_id: str, version: str = "v1") -> str:
    """Build a deterministic key, e.g. dev:item:v1:123."""
    return f"{environment}:{entity}:{version}:{entity_id}"


def jittered_ttl_ms(base_seconds: float, jitter_ratio: float) -> int:
    factor = random.uniform(1 - jitter_ratio, 1 + jitter_ratio)
    return max(1, int(base_seconds * factor * 1000))


class RedisCache:
    def __init__(self, client: Redis, *, ttl_jitter_ratio: float, max_value_bytes: int) -> None:
        self._client = client
        self._jitter = ttl_jitter_ratio
        self._max_value_bytes = max_value_bytes

    async def get(self, key: str) -> CacheLookup:
        try:
            raw = await self._client.get(key)
        except RedisError as exc:
            raise CacheUnavailable(str(exc)) from exc
        if raw is None:
            return MISS
        return CacheLookup(hit=True, value=json.loads(raw))

    async def set(self, key: str, value: dict[str, Any] | None, ttl_seconds: float) -> bool:
        """Store a value (or a negative entry when value is None). Returns False if skipped for size."""
        payload = json.dumps(value, separators=(",", ":"))
        if len(payload.encode()) > self._max_value_bytes:
            return False
        try:
            await self._client.set(key, payload, px=jittered_ttl_ms(ttl_seconds, self._jitter))
        except RedisError as exc:
            raise CacheUnavailable(str(exc)) from exc
        return True

    async def delete(self, key: str) -> None:
        try:
            await self._client.delete(key)
        except RedisError as exc:
            raise CacheUnavailable(str(exc)) from exc

    async def publish(self, channel: str, message: str) -> None:
        try:
            await self._client.publish(channel, message)
        except RedisError as exc:
            raise CacheUnavailable(str(exc)) from exc

    async def ping(self) -> None:
        try:
            await self._client.ping()
        except RedisError as exc:
            raise CacheUnavailable(str(exc)) from exc
