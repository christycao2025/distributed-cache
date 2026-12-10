from app.l1 import LocalCache


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def make(max_entries=3, jitter=0.0, clock=None) -> LocalCache:
    return LocalCache(max_entries=max_entries, ttl_jitter_ratio=jitter, timer=clock or Clock())


def test_miss_then_hit_and_counters():
    l1 = make()
    assert not l1.get("k").hit
    assert l1.set("k", {"a": 1}, 30, epoch=l1.epoch)
    lookup = l1.get("k")
    assert lookup.hit and lookup.value == {"a": 1}
    assert l1.stats() == {"size": 1, "hits": 1, "misses": 1, "evictions": 0}


def test_negative_entry_is_a_hit_with_none():
    l1 = make()
    l1.set("k", None, 30, epoch=l1.epoch)
    lookup = l1.get("k")
    assert lookup.hit and lookup.value is None


def test_entries_expire_after_ttl():
    clock = Clock()
    l1 = make(clock=clock)
    l1.set("k", {"a": 1}, 30, epoch=l1.epoch)
    clock.now = 29.9
    assert l1.get("k").hit
    clock.now = 30.1
    assert not l1.get("k").hit


def test_ttl_jitter_spreads_expiry():
    clock = Clock()
    l1 = make(max_entries=1000, jitter=0.1, clock=clock)
    for i in range(500):
        l1.set(f"k{i}", {}, 30, epoch=l1.epoch)
    clock.now = 26.9  # below the minimum (27s): everything is still cached
    assert l1.stats()["size"] == 500
    clock.now = 30.0  # around the midpoint: some, but not all, have expired
    alive = sum(l1.get(f"k{i}").hit for i in range(500))
    assert 0 < alive < 500
    clock.now = 33.1  # past the maximum (33s): all expired
    assert not any(l1.get(f"k{i}").hit for i in range(500))


def test_lru_eviction_when_full():
    l1 = make(max_entries=2)
    l1.set("a", {}, 30, epoch=l1.epoch)
    l1.set("b", {}, 30, epoch=l1.epoch)
    l1.get("a")  # a is now most recently used
    l1.set("c", {}, 30, epoch=l1.epoch)  # evicts b
    assert l1.get("a").hit and l1.get("c").hit
    assert not l1.get("b").hit
    assert l1.stats()["evictions"] == 1


def test_set_is_skipped_if_invalidated_since_epoch():
    l1 = make()
    epoch = l1.epoch  # a load starts...
    l1.delete("other")  # ...an invalidation lands while it runs...
    assert not l1.set("k", {"stale": True}, 30, epoch=epoch)  # ...so its result is dropped
    assert not l1.get("k").hit


def test_clear_drops_everything_and_bumps_epoch():
    l1 = make()
    epoch = l1.epoch
    l1.set("a", {}, 30, epoch=epoch)
    l1.clear()
    assert l1.stats()["size"] == 0
    assert l1.epoch != epoch
