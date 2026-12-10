"""Two-level cache-aside orchestration: L1 (local) → L2 (Redis) → PostgreSQL.

Singleflight, distributed locks and the circuit breaker are layered on in Phase 3.
"""

import logging
from typing import Any, Protocol

from app.cache import CacheUnavailable, RedisCache, make_key
from app.config import Settings
from app.invalidation import InvalidationEvent
from app.l1 import LocalCache
from app.models import Item, ItemIn

log = logging.getLogger(__name__)

ENTITY = "item"

# A cached value: the record as a dict, or None for "known not to exist".
Value = dict[str, Any] | None


class Repository(Protocol):
    async def get(self, item_id: str) -> Item | None: ...
    async def upsert(self, item_id: str, data: ItemIn) -> Item: ...
    async def delete(self, item_id: str) -> bool: ...
    async def ping(self) -> None: ...


class ItemService:
    def __init__(
        self, repo: Repository, cache: RedisCache, l1: LocalCache, settings: Settings
    ) -> None:
        self._repo = repo
        self._cache = cache
        self._l1 = l1
        self._settings = settings

    @property
    def instance_id(self) -> str:
        return self._settings.instance_id

    def key(self, item_id: str) -> str:
        return make_key(self._settings.environment, ENTITY, item_id)

    # ---- reads ---------------------------------------------------------------------------

    async def get_item(self, item_id: str) -> Item | None:
        key = self.key(item_id)
        # Captured before any lookup: if an invalidation lands while we're loading,
        # the L1 write at the end is skipped (the value we loaded may be stale).
        epoch = self._l1.epoch

        local = self._l1.get(key)
        if local.hit:
            log.debug("read key=%s source=l1", key)
            return _to_item(local.value)

        try:
            remote = await self._cache.get(key)
        except CacheUnavailable as exc:
            # Redis down: serve from the source of truth. L1 still absorbs repeat reads;
            # staleness is bounded by the L1 TTL since invalidations can't be published either.
            log.warning("cache unavailable on read, falling back to db key=%s err=%s", key, exc)
            value = _to_value(await self._repo.get(item_id))
            self._set_l1(key, value, epoch)
            return _to_item(value)

        if remote.hit:
            log.debug("read key=%s source=l2", key)
            self._set_l1(key, remote.value, epoch)
            return _to_item(remote.value)

        log.debug("read key=%s source=db", key)
        value = _to_value(await self._repo.get(item_id))
        await self._set_l2(key, value)
        self._set_l1(key, value, epoch)
        return _to_item(value)

    # ---- writes --------------------------------------------------------------------------

    async def put_item(self, item_id: str, data: ItemIn) -> Item:
        # Write-around: commit to the DB first, then invalidate rather than update caches.
        item = await self._repo.upsert(item_id, data)
        await self._invalidate(item_id)
        return item

    async def delete_item(self, item_id: str) -> bool:
        deleted = await self._repo.delete(item_id)
        await self._invalidate(item_id)
        return deleted

    # ---- invalidation (called by the Pub/Sub subscriber) ----------------------------------

    def handle_invalidation(self, event: InvalidationEvent) -> None:
        if event.entity != ENTITY:
            return
        self._l1.delete(self.key(event.id))
        log.debug("l1 invalidated id=%s source=%s", event.id, event.source)

    def on_invalidation_subscribed(self) -> None:
        # Messages published while we were disconnected are lost, so drop everything local.
        self._l1.clear()

    # ---- health --------------------------------------------------------------------------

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

    def l1_stats(self) -> dict[str, int]:
        return self._l1.stats()

    # ---- internals -----------------------------------------------------------------------

    def _set_l1(self, key: str, value: Value, epoch: int) -> None:
        ttl = self._settings.l1_ttl_seconds
        if value is None:
            ttl = min(ttl, self._settings.negative_ttl_seconds)
        if not self._l1.set(key, value, ttl, epoch=epoch):
            log.debug("skipped l1 populate after concurrent invalidation key=%s", key)

    async def _set_l2(self, key: str, value: Value) -> None:
        ttl = self._settings.redis_ttl_seconds if value is not None else self._settings.negative_ttl_seconds
        try:
            if not await self._cache.set(key, value, ttl):
                log.info("value too large to cache key=%s", key)
        except CacheUnavailable as exc:
            log.warning("cache populate failed key=%s err=%s", key, exc)

    async def _invalidate(self, item_id: str) -> None:
        # Order matters. L1 is cleared *after* the Redis DEL: clearing it first would let a
        # concurrent read refill L1 from the not-yet-deleted Redis value.
        # The DB write already succeeded, so failures here are logged, not surfaced;
        # TTLs bound how long a stale entry can survive.
        key = self.key(item_id)
        try:
            await self._cache.delete(key)
        except CacheUnavailable as exc:
            log.error("redis invalidation failed key=%s err=%s", key, exc)

        self._l1.delete(key)

        event = InvalidationEvent(entity=ENTITY, id=item_id, source=self.instance_id)
        try:
            await self._cache.publish(self._settings.invalidation_channel, event.model_dump_json())
        except CacheUnavailable as exc:
            log.error("invalidation publish failed key=%s err=%s", key, exc)


def _to_value(item: Item | None) -> Value:
    return item.model_dump() if item is not None else None


def _to_item(value: Value) -> Item | None:
    return Item(**value) if value is not None else None
