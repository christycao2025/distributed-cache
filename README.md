# distributed-cache

A small two-level cache-aside service (FastAPI + Redis + PostgreSQL) for exploring the
trade-offs between performance, consistency, reliability, and scalability in distributed caching.

## Status

| Phase | Scope | Status |
|---|---|---|
| 1 | Redis cache-aside, CRUD API, TTL + jitter, negative caching, Docker Compose | ✅ |
| 2 | L1 in-memory LRU cache, Pub/Sub L1 invalidation | ⏳ |
| 3 | Singleflight, Redis distributed lock, circuit breaker | ⏳ |
| 4 | Prometheus metrics, structured logging, Grafana | ⏳ |
| 5 | Benchmarks | ⏳ |

## Layout

```
app/
  config.py   settings (env vars prefixed APP_)
  models.py   Pydantic request/response models
  db.py       PostgreSQL repository (source of truth, asyncpg)
  cache.py    Redis L2 wrapper: JSON values, jittered TTLs, negative entries
  service.py  cache-aside read path, write-around invalidation
  api.py      REST endpoints
  main.py     app factory + lifespan wiring
migrations/   Alembic schema migrations (versions/)
tests/
  unit/         fakeredis + in-memory repo, no Docker needed
  integration/  runs against the docker compose stack
```

## Running

```bash
uv sync
uv run pytest                              # unit tests

docker compose up -d --build               # postgres (host :5433) + redis + migrate + app on :8000
INTEGRATION=1 uv run pytest tests/integration

curl -X PUT localhost:8000/items/123 -H 'content-type: application/json' \
     -d '{"name":"Example Item","value":"example"}'
curl localhost:8000/items/123
curl localhost:8000/health
```

## Migrations

The schema is managed by Alembic. In Docker, the one-shot `migrate` service runs
`alembic upgrade head` before the app starts. Locally (against the compose Postgres on :5433):

```bash
uv run alembic upgrade head
uv run alembic revision -m "add column"    # write upgrade()/downgrade() by hand
uv run alembic downgrade -1
```

The database URL comes from `APP_DATABASE_URL` (see `app/config.py`), not `alembic.ini`.

## Behavior

- **Reads:** Redis → PostgreSQL. A miss loads from the DB and populates Redis (TTL 300s ±10%).
- **Missing records:** cached as JSON `null` with a shorter TTL (30s) to avoid repeated DB lookups.
- **Writes:** commit to PostgreSQL, then `DEL` the Redis key (write-around invalidation).
- **Redis unavailable:** reads fall back to the DB; failed invalidations are logged and bounded by TTL.
  `/health` reports `degraded` (200) when only Redis is down, `unhealthy` (503) when the DB is down.
- **Keys:** `{environment}:item:v1:{id}`, e.g. `dev:item:v1:123`.
