"""Cross-process fan-out.

A single process can relay strokes to its own sockets, but two uvicorn workers
each hold their own rooms and never see each other's traffic.  A
:class:`MessageBus` carries every relayed frame between processes, so clients
spread across workers share one board.

Two implementations:

* :class:`LocalMessageBus` — does nothing; the single-process default.
* :class:`RedisMessageBus` — Redis pub/sub, one channel per room, plus a
  presence hash so joiners see everybody and not just their own worker's users.

The bus carries frames that have *already* been serialised for clients, so a
receiving process relays bytes rather than rebuilding them.
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from pydantic import BaseModel

from app.protocol import UserInfo

if TYPE_CHECKING:  # pragma: no cover - import only for type checking
    # redis is an optional dependency: the single-process default never needs
    # it, so it must not be imported when the module is loaded.  Annotations
    # are strings here (``from __future__ import annotations``), so naming the
    # type costs nothing at runtime.
    from redis.asyncio import Redis

logger = logging.getLogger(__name__)

#: Channel prefix for per-room traffic.
ROOM_CHANNEL_PREFIX = "wb:room:"
#: Always-subscribed channel, so the pub/sub connection exists before any room.
CONTROL_CHANNEL = "wb:control"
#: Hash of participants per room.
PRESENCE_KEY_PREFIX = "wb:presence:"
#: Liveness key per process, used to evict users of a worker that died.
ALIVE_KEY_PREFIX = "wb:alive:"

HEARTBEAT_TTL_SECONDS = 30
HEARTBEAT_INTERVAL_SECONDS = 10
PRESENCE_TTL_SECONDS = 86_400

EnvelopeHandler = Callable[["Envelope"], Awaitable[None]]


class Envelope(BaseModel):
    """One relayed frame, addressed to a room rather than a socket."""

    #: Instance that published it; receivers skip their own messages.
    origin: str
    room: str
    #: The client-facing JSON frame, relayed verbatim.
    payload: str
    #: A user who must not receive it (the originating client).
    exclude: str | None = None
    #: Draw order for ``stroke_start``, so every process agrees on replay order.
    seq: int = 0


@runtime_checkable
class MessageBus(Protocol):
    """Transport boundary between processes."""

    instance_id: str
    distributed: bool

    async def connect(self) -> None: ...

    async def close(self) -> None: ...

    async def subscribe(self, handler: EnvelopeHandler) -> None:
        """Deliver envelopes from *other* processes to ``handler``."""

    async def listen(self, room: str) -> None:
        """Start receiving traffic for a room hosted by this process."""

    async def unlisten(self, room: str) -> None:
        """Stop receiving traffic for a room this process no longer hosts."""

    async def publish(self, envelope: Envelope) -> None: ...

    async def register_user(self, room: str, user: UserInfo) -> None: ...

    async def unregister_user(self, room: str, user_id: str) -> None: ...

    async def members(self, room: str) -> list[UserInfo]:
        """Return participants known bus-wide, across every process."""


class LocalMessageBus:
    """A bus for a single process: delivery is already local, so this is a no-op."""

    distributed = False

    def __init__(self) -> None:
        self.instance_id = secrets.token_urlsafe(6)

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def subscribe(self, handler: EnvelopeHandler) -> None:
        return None

    async def listen(self, room: str) -> None:
        return None

    async def unlisten(self, room: str) -> None:
        return None

    async def publish(self, envelope: Envelope) -> None:
        return None

    async def register_user(self, room: str, user: UserInfo) -> None:
        return None

    async def unregister_user(self, room: str, user_id: str) -> None:
        return None

    async def members(self, room: str) -> list[UserInfo]:
        return []


class RedisMessageBus:
    """Redis pub/sub fan-out with cross-process presence.

    Each room gets its own channel, so a worker only receives traffic for the
    boards it actually hosts.  The pub/sub connection is kept alive by a
    subscription to :data:`CONTROL_CHANNEL`, which means rooms can come and go
    without the reader task ever restarting.
    """

    distributed = True

    def __init__(self, url: str, *, client: Redis | None = None) -> None:
        self.url = url
        self.instance_id = secrets.token_urlsafe(6)
        self._client: Redis | None = client
        self._owns_client = client is None
        self._pubsub: object | None = None
        self._handler: EnvelopeHandler | None = None
        self._reader: asyncio.Task[None] | None = None
        self._heartbeat: asyncio.Task[None] | None = None
        self._closing = False
        #: Users registered by this process, for cleanup on shutdown.
        self._own_users: dict[str, set[str]] = {}

    @property
    def redis(self) -> Redis:
        if self._client is None:
            raise RuntimeError("RedisMessageBus.connect() was not awaited")
        return self._client

    @staticmethod
    def channel(room: str) -> str:
        return f"{ROOM_CHANNEL_PREFIX}{room}"

    @staticmethod
    def presence_key(room: str) -> str:
        return f"{PRESENCE_KEY_PREFIX}{room}"

    @staticmethod
    def alive_key(instance: str) -> str:
        return f"{ALIVE_KEY_PREFIX}{instance}"

    @staticmethod
    def _redis_class() -> type[Redis]:
        """Import redis on first use, with a readable error when it is absent.

        Installing redis is only required for multi-worker fan-out, so the
        import happens here rather than at module level: a single-process run
        must not need the package at all.
        """
        try:
            from redis.asyncio import Redis
        except ModuleNotFoundError as exc:  # pragma: no cover - env-specific
            raise RuntimeError(
                "WHITEBOARD_REDIS_URL is set, but the 'redis' package is not "
                "installed. Install it with 'pip install redis', or unset "
                "WHITEBOARD_REDIS_URL to run as a single process."
            ) from exc
        return Redis

    async def connect(self) -> None:
        if self._client is None:
            self._client = self._redis_class().from_url(self.url, decode_responses=True)
        await self._client.ping()
        self._pubsub = self._client.pubsub()
        # Subscribing to the control channel establishes the connection, so
        # get_message() is usable even while this process hosts no rooms.
        await self._pubsub.subscribe(CONTROL_CHANNEL)  # type: ignore[attr-defined]
        await self._touch_alive()
        self._heartbeat = asyncio.create_task(self._heartbeat_loop(), name="bus-heartbeat")
        logger.info("redis fan-out ready (instance %s)", self.instance_id)

    async def close(self) -> None:
        self._closing = True
        for task in (self._reader, self._heartbeat):
            if task is not None:
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):  # noqa: B014 - shutdown is best effort
                    pass
        # Take this worker's users out of presence so nobody lingers.
        for room, user_ids in list(self._own_users.items()):
            for user_id in list(user_ids):
                try:
                    await self.redis.hdel(self.presence_key(room), user_id)
                except Exception:  # pragma: no cover - shutdown is best effort
                    logger.debug("presence cleanup failed for %s/%s", room, user_id)
        self._own_users.clear()
        if self._pubsub is not None:
            try:
                await self._pubsub.aclose()  # type: ignore[attr-defined]
            except Exception:  # pragma: no cover
                pass
            self._pubsub = None
        try:
            await self.redis.delete(self.alive_key(self.instance_id))
        except Exception:  # pragma: no cover
            pass
        if self._owns_client and self._client is not None:
            await self._client.aclose()
        self._client = None

    async def subscribe(self, handler: EnvelopeHandler) -> None:
        self._handler = handler
        if self._reader is None:
            self._reader = asyncio.create_task(self._reader_loop(), name="bus-reader")

    async def listen(self, room: str) -> None:
        if self._pubsub is not None:
            await self._pubsub.subscribe(self.channel(room))  # type: ignore[attr-defined]

    async def unlisten(self, room: str) -> None:
        if self._pubsub is not None:
            await self._pubsub.unsubscribe(self.channel(room))  # type: ignore[attr-defined]

    async def publish(self, envelope: Envelope) -> None:
        try:
            await self.redis.publish(self.channel(envelope.room), envelope.model_dump_json())
        except Exception:  # pragma: no cover - a bus failure must not break drawing
            logger.exception("failed to publish to room %s", envelope.room)

    # -- presence -----------------------------------------------------------
    async def register_user(self, room: str, user: UserInfo) -> None:
        record = user.model_dump()
        record["instance"] = self.instance_id
        key = self.presence_key(room)
        await self.redis.hset(key, user.user_id, json.dumps(record))
        await self.redis.expire(key, PRESENCE_TTL_SECONDS)
        self._own_users.setdefault(room, set()).add(user.user_id)

    async def unregister_user(self, room: str, user_id: str) -> None:
        await self.redis.hdel(self.presence_key(room), user_id)
        own = self._own_users.get(room)
        if own is not None:
            own.discard(user_id)
            if not own:
                self._own_users.pop(room, None)

    async def members(self, room: str) -> list[UserInfo]:
        key = self.presence_key(room)
        raw = await self.redis.hgetall(key)
        members: list[UserInfo] = []
        stale: list[str] = []
        for user_id, blob in raw.items():
            try:
                record = json.loads(blob)
            except json.JSONDecodeError:  # pragma: no cover - defensive
                stale.append(user_id)
                continue
            instance = record.pop("instance", None)
            # A worker that died leaves entries behind; its heartbeat is gone.
            if instance != self.instance_id and not await self.redis.exists(
                self.alive_key(instance)
            ):
                stale.append(user_id)
                continue
            members.append(UserInfo(**record))
        if stale:
            await self.redis.hdel(key, *stale)
            logger.info("evicted %d stale presence entr(ies) from %s", len(stale), room)
        return members

    # -- internals ----------------------------------------------------------
    async def _touch_alive(self) -> None:
        await self.redis.set(self.alive_key(self.instance_id), "1", ex=HEARTBEAT_TTL_SECONDS)

    async def _heartbeat_loop(self) -> None:
        while not self._closing:
            await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
            try:
                await self._touch_alive()
            except Exception:  # pragma: no cover
                logger.warning("heartbeat failed", exc_info=True)

    async def _reader_loop(self) -> None:
        assert self._pubsub is not None
        while not self._closing:
            try:
                message = await self._pubsub.get_message(  # type: ignore[attr-defined]
                    ignore_subscribe_messages=True, timeout=1.0
                )
            except asyncio.CancelledError:
                raise
            except Exception:  # pragma: no cover - reconnects are Redis's job
                logger.warning("pub/sub read failed; retrying", exc_info=True)
                await asyncio.sleep(0.5)
                continue
            if message is None or message.get("type") != "message":
                continue
            try:
                envelope = Envelope.model_validate_json(message["data"])
            except Exception:  # pragma: no cover - ignore foreign traffic
                logger.warning("discarding malformed envelope")
                continue
            if envelope.origin == self.instance_id or self._handler is None:
                continue
            try:
                await self._handler(envelope)
            except Exception:  # pragma: no cover
                logger.exception("handler failed for room %s", envelope.room)


def build_bus(url: str | None) -> MessageBus:
    """Return a Redis bus when a URL is configured, else the local no-op bus."""
    if not url:
        logger.info("single-process fan-out; set WHITEBOARD_REDIS_URL to share boards")
        return LocalMessageBus()
    return RedisMessageBus(url)


__all__ = ["Envelope", "LocalMessageBus", "MessageBus", "RedisMessageBus", "build_bus"]
