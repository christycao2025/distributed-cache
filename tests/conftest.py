import fakeredis
import httpx
import pytest

from app.cache import RedisCache
from app.config import Settings
from app.l1 import LocalCache
from app.main import create_app
from app.models import Item, ItemIn
from app.service import ItemService


class FakeRepo:
    """In-memory stand-in for PostgreSQL that counts reads, so tests can assert DB load."""

    def __init__(self) -> None:
        self.rows: dict[str, Item] = {}
        self.reads = 0

    async def get(self, item_id: str) -> Item | None:
        self.reads += 1
        return self.rows.get(item_id)

    async def upsert(self, item_id: str, data: ItemIn) -> Item:
        item = Item(id=item_id, **data.model_dump())
        self.rows[item_id] = item
        return item

    async def delete(self, item_id: str) -> bool:
        return self.rows.pop(item_id, None) is not None

    async def ping(self) -> None:
        return None


@pytest.fixture
def settings() -> Settings:
    return Settings(environment="test", instance_id="test-1", _env_file=None)


@pytest.fixture
def redis_server() -> fakeredis.FakeServer:
    # One fake Redis server; every client created from it sees the same data and Pub/Sub.
    return fakeredis.FakeServer()


@pytest.fixture
def redis_client(redis_server):
    return fakeredis.FakeAsyncRedis(server=redis_server)


@pytest.fixture
def repo() -> FakeRepo:
    return FakeRepo()


@pytest.fixture
def make_service(repo, redis_server, settings):
    """Build an app instance (own L1, shared Redis + DB), like one more container."""

    def _make(instance_id: str = "test-1", **overrides) -> ItemService:
        s = settings.model_copy(update={"instance_id": instance_id, **overrides})
        cache = RedisCache(
            fakeredis.FakeAsyncRedis(server=redis_server),
            ttl_jitter_ratio=s.ttl_jitter_ratio,
            max_value_bytes=s.max_value_bytes,
        )
        l1 = LocalCache(max_entries=s.l1_max_entries, ttl_jitter_ratio=s.ttl_jitter_ratio)
        return ItemService(repo, cache, l1, s)

    return _make


@pytest.fixture
def service(make_service) -> ItemService:
    return make_service()


@pytest.fixture
async def client(service, settings):
    # ASGITransport doesn't run the lifespan, so no real Postgres/Redis connections are made.
    app = create_app(settings)
    app.state.service = service
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c
