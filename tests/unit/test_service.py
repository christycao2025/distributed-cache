import json

from redis.exceptions import ConnectionError as RedisConnectionError

from app.cache import RedisCache, jittered_ttl_ms, make_key
from app.models import ItemIn
from app.service import ItemService


def test_key_format():
    assert make_key("dev", "item", "123") == "dev:item:v1:123"


def test_ttl_jitter_stays_within_bounds():
    for _ in range(1000):
        assert 270_000 <= jittered_ttl_ms(300, 0.1) <= 330_000


async def test_miss_then_hit_reads_db_once(service, repo):
    await repo.upsert("1", ItemIn(name="a", value="x"))

    first = await service.get_item("1")
    second = await service.get_item("1")

    assert first == second and first.name == "a"
    assert repo.reads == 1


async def test_populated_entry_has_jittered_ttl(service, repo, redis_client, settings):
    await repo.upsert("1", ItemIn(name="a", value="x"))
    await service.get_item("1")

    key = service.key("1")
    assert json.loads(await redis_client.get(key)) == {"id": "1", "name": "a", "value": "x"}
    ttl_ms = await redis_client.pttl(key)
    base = settings.redis_ttl_seconds * 1000
    assert base * 0.85 < ttl_ms <= base * 1.1


async def test_missing_record_is_negatively_cached(service, repo, redis_client, settings):
    assert await service.get_item("nope") is None
    assert await service.get_item("nope") is None

    assert repo.reads == 1
    assert await redis_client.get(service.key("nope")) == b"null"
    assert await redis_client.pttl(service.key("nope")) <= settings.negative_ttl_seconds * 1100


async def test_put_invalidates_cached_value(service, repo):
    await service.put_item("1", ItemIn(name="old", value="x"))
    assert (await service.get_item("1")).name == "old"

    await service.put_item("1", ItemIn(name="new", value="y"))

    assert (await service.get_item("1")).name == "new"
    assert repo.reads == 2


async def test_put_clears_negative_entry(service):
    assert await service.get_item("1") is None
    await service.put_item("1", ItemIn(name="created", value="x"))
    assert (await service.get_item("1")).name == "created"


async def test_delete_invalidates(service, repo):
    await service.put_item("1", ItemIn(name="a", value="x"))
    await service.get_item("1")

    assert await service.delete_item("1") is True
    assert await service.get_item("1") is None
    assert await service.delete_item("1") is False


async def test_oversized_value_is_served_but_not_cached(repo, redis_client, settings):
    cache = RedisCache(redis_client, ttl_jitter_ratio=0.1, max_value_bytes=10)
    service = ItemService(repo, cache, settings)
    await repo.upsert("1", ItemIn(name="big", value="x" * 100))

    assert (await service.get_item("1")).name == "big"
    assert await redis_client.get(service.key("1")) is None


class BrokenRedis:
    async def _fail(self, *args, **kwargs):
        raise RedisConnectionError("connection refused")

    get = set = delete = ping = _fail


async def test_redis_down_falls_back_to_db(repo, settings):
    service = ItemService(
        repo, RedisCache(BrokenRedis(), ttl_jitter_ratio=0.1, max_value_bytes=1024), settings
    )

    item = await service.put_item("1", ItemIn(name="a", value="x"))  # invalidation fails, write succeeds
    assert await service.get_item("1") == item
    assert await service.get_item("1") == item
    assert repo.reads == 2
    assert (await service.health())["redis"] == "unhealthy"
