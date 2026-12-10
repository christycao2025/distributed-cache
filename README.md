# distributed-cache

A small two-level cache-aside service (FastAPI + Redis + PostgreSQL) for exploring the
trade-offs between performance, consistency, reliability, and scalability in distributed caching.

## Status

| Phase | Scope | Status |
|---|---|---|
| 1 | Redis cache-aside, CRUD API, TTL + jitter, negative caching, Docker Compose | ✅ |
| 2 | L1 in-memory LRU cache, Pub/Sub L1 invalidation, multi-instance stack | ✅ |
| 3 | Singleflight, Redis distributed lock, circuit breaker | ⏳ |
| 4 | Prometheus metrics, structured logging, Grafana | ⏳ |
| 5 | Benchmarks | ⏳ |

## Layout

```
app/
  config.py        settings (env vars prefixed APP_)
  models.py        Pydantic request/response models
  db.py            PostgreSQL repository (source of truth, asyncpg)
  cache.py         Redis L2 wrapper: JSON values, jittered TTLs, negative entries, publish
  l1.py            local L1 cache: bounded LRU, per-entry TTL with jitter, invalidation epoch
  invalidation.py  Pub/Sub invalidation event + subscriber (reconnects, clears L1 on resubscribe)
  service.py       L1 → L2 → DB read path, write-around invalidation
  api.py           REST endpoints
  main.py          app factory + lifespan wiring
migrations/        Alembic schema migrations (versions/)
deploy/nginx.conf  load balancer config
tests/
  unit/         fakeredis + in-memory repo, no Docker needed
  integration/  runs against the docker compose stack
```

## Running

```bash
uv sync
uv run pytest                              # unit tests

docker compose up -d --build               # see "Stack" below
INTEGRATION=1 uv run pytest tests/integration

curl -X PUT localhost:8000/items/123 -H 'content-type: application/json' \
     -d '{"name":"Example Item","value":"example"}'
curl localhost:8000/items/123
curl localhost:8000/health
```

## Stack

| Service | Host port | Notes |
|---|---|---|
| `lb` (nginx) | 8000 | Round-robins across app instances; `X-Upstream` header shows which one answered |
| `app1`, `app2` | 8001, 8002 | Same image, separate L1 caches; hit one directly to test cross-instance behavior |
| `postgres` | 5433 | Source of truth |
| `redis` | 6379 | L2 cache + Pub/Sub; `allkeys-lru`, 64mb |
| `migrate` | — | One-shot `alembic upgrade head` before the apps start |

`APP_LOG_LEVEL=DEBUG docker compose up -d` logs where each read was served from (`source=l1|l2|db`).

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

- **Reads:** L1 → Redis (L2) → PostgreSQL. An L2 hit fills L1; a DB read fills L2 then L1.
- **TTLs:** L1 30s, L2 300s, both ±10% jitter. L1 holds at most 1,000 entries (LRU).
- **Missing records:** cached as JSON `null` with a shorter TTL (30s) to avoid repeated DB lookups.
- **Writes:** commit to PostgreSQL → `DEL` the Redis key → evict local L1 → publish an
  invalidation event on `{env}:cache:invalidation`; every instance evicts that key from its L1.
- **Consistency:** eventual. A missed Pub/Sub message leaves an L1 entry stale for at most the
  L1 TTL; after any subscriber reconnect the whole L1 is cleared. A read that loaded data before a
  concurrent invalidation does not write it into L1 (invalidation epoch).
- **Redis unavailable:** reads fall back to the DB (L1 still absorbs repeats); failed invalidations
  are logged and bounded by TTL. `/health` reports `degraded` (200) when only Redis is down,
  `unhealthy` (503) when the DB is down. `/health` also shows the instance id, Pub/Sub
  subscriber state and L1 stats.
- **Keys:** `{environment}:item:v1:{id}`, e.g. `dev:item:v1:123`.
