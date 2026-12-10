"""Cross-instance L1 invalidation over Redis Pub/Sub.

Writers publish an InvalidationEvent after deleting the Redis key; every instance runs an
InvalidationSubscriber that evicts the matching L1 entry. Pub/Sub is fire-and-forget, so
messages sent while a subscriber is disconnected are lost. To bound that window, the
subscriber clears the whole L1 every time it (re)subscribes; the L1 TTL covers the rest.
"""

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, Field, ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

log = logging.getLogger(__name__)


class InvalidationEvent(BaseModel):
    event: Literal["cache_invalidation"] = "cache_invalidation"
    entity: str
    id: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    # Instance that performed the write, for logging/debugging.
    source: str | None = None


class InvalidationSubscriber:
    def __init__(
        self,
        client: Redis,
        channel: str,
        *,
        on_event: Callable[[InvalidationEvent], None],
        on_subscribed: Callable[[], None],
        retry_seconds: float = 1.0,
        max_retry_seconds: float = 30.0,
    ) -> None:
        self._client = client
        self._channel = channel
        self._on_event = on_event
        self._on_subscribed = on_subscribed
        self._retry = retry_seconds
        self._max_retry = max_retry_seconds
        self.connected = False

    async def run(self) -> None:
        """Subscribe and dispatch events forever, reconnecting with backoff. Cancel to stop."""
        delay = self._retry
        while True:
            pubsub = self._client.pubsub(ignore_subscribe_messages=True)
            try:
                await pubsub.subscribe(self._channel)
                self.connected = True
                self._on_subscribed()
                log.info("subscribed to invalidation channel=%s", self._channel)
                delay = self._retry
                while True:
                    # A bounded wait (rather than listen()) lets redis-py run its periodic
                    # health-check PINGs, so a dead connection is noticed while idle.
                    message = await pubsub.get_message(timeout=1.0)
                    if message is not None:
                        self._dispatch(message["data"])
            except (RedisError, OSError) as exc:
                log.warning("invalidation subscriber disconnected err=%s; retrying in %.1fs", exc, delay)
            finally:
                self.connected = False
                try:
                    await pubsub.aclose()
                except (RedisError, OSError):
                    pass
            await asyncio.sleep(delay)
            delay = min(delay * 2, self._max_retry)

    def _dispatch(self, data: bytes | str) -> None:
        try:
            event = InvalidationEvent.model_validate_json(data)
        except ValidationError as exc:
            log.warning("ignoring malformed invalidation message err=%s", exc)
            return
        self._on_event(event)
