"""End-to-end checks against the running docker compose stack.

    docker compose up -d --build
    INTEGRATION=1 uv run pytest tests/integration
"""

import os
import uuid

import httpx
import pytest
from redis.asyncio import Redis

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.getenv("INTEGRATION") != "1", reason="set INTEGRATION=1 with the stack running"),
]

BASE_URL = os.getenv("APP_BASE_URL", "http://localhost:8000")
REDIS_URL = os.getenv("APP_REDIS_URL", "redis://localhost:6379/0")


async def test_cache_aside_against_real_stack():
    item_id = uuid.uuid4().hex[:12]
    key = f"dev:item:v1:{item_id}"
    redis = Redis.from_url(REDIS_URL)
    try:
        async with httpx.AsyncClient(base_url=BASE_URL, timeout=5) as c:
            assert (await c.get("/health")).json()["status"] == "healthy"

            # Negative caching on miss.
            assert (await c.get(f"/items/{item_id}")).status_code == 404
            assert await redis.get(key) == b"null"

            # Write invalidates the negative entry.
            r = await c.put(f"/items/{item_id}", json={"name": "n", "value": "v"})
            assert r.status_code == 200
            assert await redis.get(key) is None

            # Read populates Redis with a TTL.
            assert (await c.get(f"/items/{item_id}")).json()["name"] == "n"
            assert await redis.get(key) is not None
            assert 0 < await redis.ttl(key) <= 330

            assert (await c.delete(f"/items/{item_id}")).status_code == 204
            assert await redis.get(key) is None
    finally:
        await redis.aclose()
