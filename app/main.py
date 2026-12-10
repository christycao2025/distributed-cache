import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis.asyncio import Redis

from app.api import router
from app.cache import RedisCache
from app.config import Settings, get_settings
from app.db import ItemRepository, create_pool
from app.invalidation import InvalidationSubscriber
from app.l1 import LocalCache
from app.service import ItemService


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    logging.getLogger("app").setLevel(settings.log_level.upper())

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        pool = await create_pool(settings.database_url)
        redis = Redis.from_url(
            settings.redis_url,
            socket_timeout=settings.redis_socket_timeout_seconds,
            socket_connect_timeout=settings.redis_socket_timeout_seconds,
        )
        # Pub/Sub needs its own connection with no read timeout: it sits idle waiting for
        # messages, and health-check PINGs (not a socket timeout) detect a dead connection.
        pubsub_redis = Redis.from_url(
            settings.redis_url,
            socket_connect_timeout=settings.redis_socket_timeout_seconds,
            socket_keepalive=True,
            health_check_interval=15,
        )
        cache = RedisCache(
            redis,
            ttl_jitter_ratio=settings.ttl_jitter_ratio,
            max_value_bytes=settings.max_value_bytes,
        )
        l1 = LocalCache(max_entries=settings.l1_max_entries, ttl_jitter_ratio=settings.ttl_jitter_ratio)
        service = ItemService(ItemRepository(pool), cache, l1, settings)
        subscriber = InvalidationSubscriber(
            pubsub_redis,
            settings.invalidation_channel,
            on_event=service.handle_invalidation,
            on_subscribed=service.on_invalidation_subscribed,
        )
        app.state.service = service
        app.state.subscriber = subscriber
        subscriber_task = asyncio.create_task(subscriber.run(), name="invalidation-subscriber")
        try:
            yield
        finally:
            subscriber_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await subscriber_task
            await pubsub_redis.aclose()
            await redis.aclose()
            await pool.close()

    app = FastAPI(title="distributed-cache", lifespan=lifespan)
    app.include_router(router)
    return app


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
app = create_app()
