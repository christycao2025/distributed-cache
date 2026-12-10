import socket
from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration. Every field can be overridden with an APP_-prefixed env var."""

    model_config = SettingsConfigDict(env_prefix="APP_", env_file=".env", extra="ignore")

    # Used as the first segment of every cache key: {environment}:{entity}:{version}:{id}
    environment: str = "dev"
    # Identifies this application instance in logs, /health and invalidation events.
    instance_id: str = Field(default_factory=socket.gethostname)
    # Log level for this app's own loggers ("DEBUG" logs where each read was served from).
    log_level: str = "INFO"

    database_url: str = "postgresql://cache:cache@localhost:5433/cache"
    redis_url: str = "redis://localhost:6379/0"

    # L1 (local, per instance) — short TTL bounds staleness if an invalidation is missed.
    l1_ttl_seconds: float = 30.0
    l1_max_entries: int = 1000

    # L2 (Redis) expiration — see "Expiration and Eviction" in the design doc.
    redis_ttl_seconds: float = 300.0
    # Shorter TTL for negative lookups (record does not exist in the DB).
    negative_ttl_seconds: float = 30.0
    # ±10% jitter spreads expirations out to avoid synchronized misses.
    ttl_jitter_ratio: float = 0.1
    # Values larger than this are served but not cached in Redis.
    max_value_bytes: int = 64 * 1024

    # Keep Redis calls short so a slow/unavailable Redis degrades to DB reads quickly.
    redis_socket_timeout_seconds: float = 0.5

    @property
    def invalidation_channel(self) -> str:
        return f"{self.environment}:cache:invalidation"


@lru_cache
def get_settings() -> Settings:
    return Settings()
