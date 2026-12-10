"""Cache-aside orchestration: Redis (L2) → PostgreSQL.

Phase 1 of the design doc. L1, Pub/Sub invalidation, singleflight, distributed locks and
the circuit breaker are layered on in later phases.
"""

import logging
from typing import Protocol

from app.cache import CacheUnavailable, RedisCache, make_key
from app.config import Settings
from app.models import Item, ItemIn

log = logging.getLogger(__name__)

ENTITY = "item"


class Repository(Protocol):
    async def get(self, item_id: str) -> Item | None: ...
    async def upsert(self, item_id: str, data: ItemIn) -> Item: ...
    async def delete(self, item_id: str) -> bool: ...
    async def ping(self) -> None: ...


class ItemService:
    def __init__(self, repo: Repository, cache: RedisCache, settings: Settings) -> None:
        self._repo = repo
        self._cache = cache
        self._settings = settings

    def key(self, item_id: str) -> str:
        return make_key(self._settings.environment, ENTITY, item_id)

    async def get_item(self, item_id: str) -> Item | None:
        key = self.key(item_id)
        try:
            lookup = await self._cache.get(key)
        except CacheUnavailable as exc:
            # Redis down: serve from the source of truth and don't try to populate.
            log.warning("cache unavailable on read, falling back to db key=%s err=%s", key, exc)
            return await self._repo.get(item_id)

        if lookup.hit:
            log.debug("cache hit key=%s negative=%s", key, lookup.value is None)
            return Item(**lookup.value) if lookup.value is not None else None

        log.debug("cache miss key=%s", key)
        item = await self._repo.get(item_id)
        await self._populate(key, item)
        return item

    async def put_item(self, item_id: str, data: ItemIn) -> Item:
        # Write-around: commit to the DB first, then invalidate rather than update the cache.
        item = await self._repo.upsert(item_id, data)
        await self._invalidate(self.key(item_id))
        return item

    async def delete_item(self, item_id: str) -> bool:
        deleted = await self._repo.delete(item_id)
        await self._invalidate(self.key(item_id))
        return deleted

    async def health(self) -> dict[str, str]:
        status = {}
        try:
            await self._cache.ping()
            status["redis"] = "healthy"
        except CacheUnavailable:
            status["redis"] = "unhealthy"
        try:
            await self._repo.ping()
            status["database"] = "healthy"
        except Exception:  # any DB failure means the source of truth is unreachable
            log.exception("database health check failed")
            status["database"] = "unhealthy"
        return status

    async def _populate(self, key: str, item: Item | None) -> None:
        if item is None:
            value, ttl = None, self._settings.negative_ttl_seconds
        else:
            value, ttl = item.model_dump(), self._settings.redis_ttl_seconds
        try:
            if not await self._cache.set(key, value, ttl):
                log.info("value too large to cache key=%s", key)
        except CacheUnavailable as exc:
            log.warning("cache populate failed key=%s err=%s", key, exc)

    async def _invalidate(self, key: str) -> None:
        # The DB write already succeeded; an invalidation failure is logged, not surfaced.
        # The Redis TTL bounds how long a stale entry can survive.
        try:
            await self._cache.delete(key)
        except CacheUnavailable as exc:
            log.error("cache invalidation failed key=%s err=%s", key, exc)
