import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis.asyncio import Redis

from app.api import router
from app.cache import RedisCache
from app.config import Settings, get_settings
from app.db import ItemRepository, create_pool
from app.service import ItemService


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        pool = await create_pool(settings.database_url)
        redis = Redis.from_url(
            settings.redis_url,
            socket_timeout=settings.redis_socket_timeout_seconds,
            socket_connect_timeout=settings.redis_socket_timeout_seconds,
        )
        cache = RedisCache(
            redis,
            ttl_jitter_ratio=settings.ttl_jitter_ratio,
            max_value_bytes=settings.max_value_bytes,
        )
        app.state.service = ItemService(ItemRepository(pool), cache, settings)
        try:
            yield
        finally:
            await redis.aclose()
            await pool.close()

    app = FastAPI(title="distributed-cache", lifespan=lifespan)
    app.include_router(router)
    return app


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
app = create_app()
