"""PostgreSQL access — the source of truth.

The schema is owned by Alembic (migrations/); run `alembic upgrade head` before starting the app.
"""

import asyncpg

from app.models import Item, ItemIn


async def create_pool(database_url: str) -> asyncpg.Pool:
    return await asyncpg.create_pool(database_url, min_size=1, max_size=10, command_timeout=5)


class ItemRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def get(self, item_id: str) -> Item | None:
        row = await self._pool.fetchrow("SELECT id, name, value FROM items WHERE id = $1", item_id)
        return Item(**dict(row)) if row else None

    async def upsert(self, item_id: str, data: ItemIn) -> Item:
        row = await self._pool.fetchrow(
            """
            INSERT INTO items (id, name, value) VALUES ($1, $2, $3)
            ON CONFLICT (id) DO UPDATE
                SET name = EXCLUDED.name, value = EXCLUDED.value, updated_at = now()
            RETURNING id, name, value
            """,
            item_id,
            data.name,
            data.value,
        )
        return Item(**dict(row))

    async def delete(self, item_id: str) -> bool:
        status = await self._pool.execute("DELETE FROM items WHERE id = $1", item_id)
        return status == "DELETE 1"

    async def ping(self) -> None:
        await self._pool.fetchval("SELECT 1")
