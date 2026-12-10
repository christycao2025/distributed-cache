import asyncio
import json

from redis.exceptions import ConnectionError as RedisConnectionError

from app.cache import RedisCache, jittered_ttl_ms, make_key
from app.invalidation import InvalidationEvent
from app.l1 import LocalCache
from app.models import ItemIn
from app.service import ItemService


def test_key_format():
    assert make_key("dev", "item", "123") == "dev:item:v1:123"


def test_ttl_jitter_stays_within_bounds():
    for _ in range(1000):
        assert 270_000 <= jittered_ttl_ms(300, 0.1) <= 330_000


# ---- read path: L1 → L2 → DB -----------------------------------------------------------


async def test_miss_then_hit_reads_db_once(service, repo):
    await repo.upsert("1", ItemIn(name="a", value="x"))

    first = await service.get_item("1")
    second = await service.get_item("1")

    assert first == second and first.name == "a"
    assert repo.reads == 1


async def test_second_read_is_served_from_l1(service, repo, redis_client):
    await repo.upsert("1", ItemIn(name="a", value="x"))
    await service.get_item("1")  # DB → fills L2 and L1

    await redis_client.flushall()  # remove L2; only L1 can answer now
    assert (await service.get_item("1")).name == "a"
    assert repo.reads == 1
    assert service.l1_stats()["hits"] == 1


async def test_l2_hit_populates_l1(make_service, repo, redis_client):
    a, b = make_service("a"), make_service("b")
    await repo.upsert("1", ItemIn(name="a", value="x"))
    await a.get_item("1")  # DB → L2 (shared) + A's L1

    await b.get_item("1")  # B: L1 miss → L2 hit → fills B's L1
    await redis_client.flushall()
    await b.get_item("1")  # served from B's L1

    assert repo.reads == 1
    assert b.l1_stats() == {"size": 1, "hits": 1, "misses": 1, "evictions": 0}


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


async def test_oversized_value_is_served_but_not_cached_in_redis(make_service, repo, redis_client):
    service = make_service(max_value_bytes=10)
    await repo.upsert("1", ItemIn(name="big", value="x" * 100))

    assert (await service.get_item("1")).name == "big"
    assert await redis_client.get(service.key("1")) is None


# ---- writes and invalidation --------------------------------------------------------------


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


async def test_delete_invalidates(service):
    await service.put_item("1", ItemIn(name="a", value="x"))
    await service.get_item("1")

    assert await service.delete_item("1") is True
    assert await service.get_item("1") is None
    assert await service.delete_item("1") is False


async def test_write_publishes_invalidation_event(service, redis_client, settings):
    pubsub = redis_client.pubsub(ignore_subscribe_messages=True)
    await pubsub.subscribe(settings.invalidation_channel)

    await service.put_item("7", ItemIn(name="a", value="x"))

    message = None
    while message is None:  # the first call consumes the subscribe confirmation
        message = await pubsub.get_message(timeout=1.0)
    event = InvalidationEvent.model_validate_json(message["data"])
    assert (event.event, event.entity, event.id, event.source) == ("cache_invalidation", "item", "7", "test-1")
    await pubsub.aclose()


async def test_handle_invalidation_evicts_l1(make_service, repo, redis_client):
    a, b = make_service("a"), make_service("b")
    await a.put_item("1", ItemIn(name="old", value="x"))
    assert (await b.get_item("1")).name == "old"  # B caches "old" in L1

    await a.put_item("1", ItemIn(name="new", value="y"))
    # Without the event, B keeps serving its stale L1 copy.
    assert (await b.get_item("1")).name == "old"

    b.handle_invalidation(InvalidationEvent(entity="item", id="1", source="a"))
    assert (await b.get_item("1")).name == "new"


async def test_invalidation_during_load_does_not_poison_l1(make_service, repo):
    """A read that loaded the old value must not write it into L1 after an invalidation."""
    service = make_service()
    await repo.upsert("1", ItemIn(name="old", value="x"))

    load_started, release_load = asyncio.Event(), asyncio.Event()
    real_get = repo.get

    async def slow_get(item_id):
        row = await real_get(item_id)  # reads "old"
        load_started.set()
        await release_load.wait()
        return row

    repo.get = slow_get
    reader = asyncio.create_task(service.get_item("1"))
    await load_started.wait()

    repo.get = real_get
    await service.put_item("1", ItemIn(name="new", value="y"))  # invalidates while reader is mid-load
    release_load.set()
    assert (await reader).name == "old"  # the in-flight read returns what it loaded...

    assert service.l1_stats()["size"] == 0  # ...but did not cache it in L1


async def test_resubscribe_clears_l1(service, repo):
    await service.put_item("1", ItemIn(name="a", value="x"))
    await service.get_item("1")
    assert service.l1_stats()["size"] == 1

    service.on_invalidation_subscribed()
    assert service.l1_stats()["size"] == 0


# ---- Redis unavailable -------------------------------------------------------------------


class BrokenRedis:
    async def _fail(self, *args, **kwargs):
        raise RedisConnectionError("connection refused")

    get = set = delete = publish = ping = _fail


async def test_redis_down_falls_back_to_db_and_uses_l1(repo, settings):
    service = ItemService(
        repo,
        RedisCache(BrokenRedis(), ttl_jitter_ratio=0.1, max_value_bytes=1024),
        LocalCache(max_entries=10, ttl_jitter_ratio=0.1),
        settings,
    )

    item = await service.put_item("1", ItemIn(name="a", value="x"))  # invalidation fails, write succeeds
    assert await service.get_item("1") == item  # DB
    assert await service.get_item("1") == item  # L1
    assert repo.reads == 1
    assert (await service.health())["redis"] == "unhealthy"

    updated = await service.put_item("1", ItemIn(name="b", value="y"))
    assert await service.get_item("1") == updated  # local writes still evict local L1
