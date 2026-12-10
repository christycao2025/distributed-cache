import asyncio

import fakeredis
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from app.invalidation import InvalidationEvent, InvalidationSubscriber
from app.models import ItemIn


async def wait_for(predicate, timeout=2.0):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.01)


@pytest.fixture
async def running(redis_server, settings):
    """Start subscribers for services; cancels them all at teardown."""
    tasks = []

    async def _start(service):
        sub = InvalidationSubscriber(
            fakeredis.FakeAsyncRedis(server=redis_server),
            settings.invalidation_channel,
            on_event=service.handle_invalidation,
            on_subscribed=service.on_invalidation_subscribed,
        )
        tasks.append(asyncio.create_task(sub.run()))
        await wait_for(lambda: sub.connected)
        return sub

    yield _start
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def test_write_on_one_instance_evicts_l1_on_another(make_service, running):
    a, b = make_service("a"), make_service("b")
    await running(a)
    await running(b)

    await a.put_item("1", ItemIn(name="old", value="x"))
    assert (await b.get_item("1")).name == "old"
    assert b.l1_stats()["size"] == 1

    await a.put_item("1", ItemIn(name="new", value="y"))

    await wait_for(lambda: b.l1_stats()["size"] == 0)
    assert (await b.get_item("1")).name == "new"


async def test_malformed_messages_are_ignored(make_service, running, redis_client, settings):
    a = make_service("a")
    await running(a)
    await a.put_item("1", ItemIn(name="v", value="x"))
    await a.get_item("1")

    await redis_client.publish(settings.invalidation_channel, "not json")
    await redis_client.publish(settings.invalidation_channel, InvalidationEvent(entity="item", id="1").model_dump_json())

    await wait_for(lambda: a.l1_stats()["size"] == 0)  # subscriber survived the bad message


async def test_subscriber_reconnects_after_connection_error(make_service, redis_server, settings):
    a = make_service("a")
    subscribed = 0

    def on_subscribed():
        nonlocal subscribed
        subscribed += 1

    client = fakeredis.FakeAsyncRedis(server=redis_server)
    sub = InvalidationSubscriber(
        client, settings.invalidation_channel, on_event=a.handle_invalidation,
        on_subscribed=on_subscribed, retry_seconds=0.01,
    )
    task = asyncio.create_task(sub.run())
    await wait_for(lambda: subscribed == 1)

    redis_server.connected = False  # simulate Redis going away
    await wait_for(lambda: not sub.connected)
    redis_server.connected = True
    await wait_for(lambda: subscribed == 2)  # resubscribed → on_subscribed (L1 clear) ran again

    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
