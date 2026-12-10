import fakeredis
import httpx
import pytest

from app.cache import RedisCache
from app.config import Settings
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
    return Settings(environment="test", _env_file=None)


@pytest.fixture
def redis_client():
    return fakeredis.FakeAsyncRedis()


@pytest.fixture
def repo() -> FakeRepo:
    return FakeRepo()


@pytest.fixture
def cache(redis_client, settings) -> RedisCache:
    return RedisCache(
        redis_client,
        ttl_jitter_ratio=settings.ttl_jitter_ratio,
        max_value_bytes=settings.max_value_bytes,
    )


@pytest.fixture
def service(repo, cache, settings) -> ItemService:
    return ItemService(repo, cache, settings)


@pytest.fixture
async def client(service, settings):
    # ASGITransport doesn't run the lifespan, so no real Postgres/Redis connections are made.
    app = create_app(settings)
    app.state.service = service
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c
