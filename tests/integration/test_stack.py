"""End-to-end checks against the running docker compose stack.

    docker compose up -d --build
    INTEGRATION=1 uv run pytest tests/integration
"""

import asyncio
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


APP1_URL = os.getenv("APP1_URL", "http://localhost:8001")
APP2_URL = os.getenv("APP2_URL", "http://localhost:8002")


async def test_write_on_one_instance_invalidates_l1_on_the_other():
    """Without Pub/Sub invalidation, app2 would keep serving "v1" from L1 for up to ~30s."""
    item_id = uuid.uuid4().hex[:12]
    async with (
        httpx.AsyncClient(base_url=APP1_URL, timeout=5) as app1,
        httpx.AsyncClient(base_url=APP2_URL, timeout=5) as app2,
    ):
        for c in (app1, app2):
            assert (await c.get("/health")).json()["invalidation_subscriber"] == "connected"

        await app1.put(f"/items/{item_id}", json={"name": "v1", "value": "x"})
        assert (await app2.get(f"/items/{item_id}")).json()["name"] == "v1"  # app2 caches v1 in L1
        assert (await app2.get(f"/items/{item_id}")).json()["name"] == "v1"  # served from app2's L1

        await app1.put(f"/items/{item_id}", json={"name": "v2", "value": "y"})

        # Pub/Sub delivery is asynchronous; allow a brief window, far below the 30s L1 TTL.
        async with asyncio.timeout(1.0):
            while (await app2.get(f"/items/{item_id}")).json()["name"] != "v2":
                await asyncio.sleep(0.02)

        await app1.delete(f"/items/{item_id}")
        async with asyncio.timeout(1.0):
            while (await app2.get(f"/items/{item_id}")).status_code != 404:
                await asyncio.sleep(0.02)
