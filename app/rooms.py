"""Room state and fan-out.

Live rooms are held in this process; finished strokes are written through to a
:class:`~app.store.StrokeStore`, so a board survives both an empty room and a
restart.  A room is loaded from the store the moment somebody joins it and is
dropped from memory when the last participant leaves — the strokes stay on disk.

All fan-out goes through :class:`RoomManager`, which is the seam where a Redis
pub/sub backend would slot in to support more than one worker process.

Each connection owns a bounded outbound queue drained by its own writer task.
A client that stops reading fills its queue and is disconnected, instead of
stalling the broadcast for everyone else.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import secrets
from dataclasses import dataclass, field

from fastapi import WebSocket

from app.protocol import (
    MAX_POINTS_PER_STROKE,
    MAX_STROKES_PER_ROOM,
    Point,
    StrokeData,
    Tool,
    UserInfo,
)
from app.store import NullStrokeStore, StrokeStore

logger = logging.getLogger(__name__)

#: Outbound frames buffered per connection before it is considered too slow.
SEND_QUEUE_MAXSIZE = 512

#: Colours assigned to participants, in order, for presence dots.
PALETTE: tuple[str, ...] = (
    "#ef4444",
    "#3b82f6",
    "#22c55e",
    "#f59e0b",
    "#a855f7",
    "#ec4899",
    "#14b8a6",
    "#f97316",
)

_ANIMALS: tuple[str, ...] = (
    "Otter", "Heron", "Fox", "Ibis", "Lynx", "Moth", "Wren", "Yak",
    "Crane", "Marten", "Shrike", "Tapir",
)

_name_counter = itertools.count(1)


def _friendly_name() -> str:
    """Return a short human-readable label, e.g. ``"Fox 7"``."""
    n = next(_name_counter)
    return f"{_ANIMALS[(n - 1) % len(_ANIMALS)]} {n}"


@dataclass(slots=True)
class Connection:
    """One WebSocket participant and its outbound queue."""

    websocket: WebSocket
    user_id: str
    name: str
    color: str
    queue: asyncio.Queue[str | None] = field(
        default_factory=lambda: asyncio.Queue(maxsize=SEND_QUEUE_MAXSIZE)
    )
    overflowed: bool = False

    @property
    def info(self) -> UserInfo:
        return UserInfo(user_id=self.user_id, name=self.name, color=self.color)

    def enqueue(self, payload: str) -> bool:
        """Queue a frame without blocking.

        Returns:
            ``False`` if the queue is full, meaning this client is too slow and
            should be dropped.
        """
        try:
            self.queue.put_nowait(payload)
        except asyncio.QueueFull:
            self.overflowed = True
            return False
        return True

    def stop(self) -> None:
        """Signal the writer task to finish."""
        try:
            self.queue.put_nowait(None)
        except asyncio.QueueFull:  # pragma: no cover - writer will exit anyway
            pass

    async def writer_loop(self) -> None:
        """Drain the queue to the socket until stopped or the socket dies."""
        while True:
            payload = await self.queue.get()
            if payload is None:
                return
            await self.websocket.send_text(payload)


@dataclass(slots=True)
class Room:
    """Members and stroke buffer for a single board."""

    name: str
    connections: dict[str, Connection] = field(default_factory=dict)
    #: Keyed by ``f"{user_id}:{stroke_id}"``; insertion-ordered, oldest first.
    strokes: dict[str, StrokeData] = field(default_factory=dict)
    #: Next draw-order number, continued across restarts from the store.
    next_seq: int = 1

    @staticmethod
    def stroke_key(user_id: str, stroke_id: str) -> str:
        return f"{user_id}:{stroke_id}"

    def begin_stroke(
        self, user_id: str, stroke_id: str, color: str, width: int, tool: Tool, point: Point
    ) -> None:
        """Record a new stroke, evicting the oldest if the buffer is full."""
        key = self.stroke_key(user_id, stroke_id)
        self.strokes[key] = StrokeData(
            stroke_id=stroke_id,
            user_id=user_id,
            color=color,
            width=width,
            tool=tool,
            points=[point],
            seq=self.next_seq,
        )
        self.next_seq += 1
        while len(self.strokes) > MAX_STROKES_PER_ROOM:
            self.strokes.pop(next(iter(self.strokes)))

    def extend_stroke(self, user_id: str, stroke_id: str, points: list[Point]) -> bool:
        """Append points to an open stroke.

        Returns:
            ``False`` if the stroke is unknown or already finished.
        """
        stroke = self.strokes.get(self.stroke_key(user_id, stroke_id))
        if stroke is None or stroke.done:
            return False
        room_for = MAX_POINTS_PER_STROKE - len(stroke.points)
        if room_for > 0:
            stroke.points.extend(points[:room_for])
        return True

    def end_stroke(self, user_id: str, stroke_id: str) -> StrokeData | None:
        """Mark a stroke finished.

        Returns:
            The finished stroke, ready to persist, or ``None`` if unknown.
        """
        stroke = self.strokes.get(self.stroke_key(user_id, stroke_id))
        if stroke is None:
            return None
        stroke.done = True
        return stroke

    def close_open_strokes(self, user_id: str) -> list[StrokeData]:
        """Finish any strokes left open by a departing participant.

        Returns:
            The strokes that were closed by this call, so they can be stored.
        """
        closed: list[StrokeData] = []
        for stroke in self.strokes.values():
            if stroke.user_id == user_id and not stroke.done:
                stroke.done = True
                closed.append(stroke)
        return closed

    def clear(self) -> None:
        self.strokes.clear()
        self.next_seq = 1

    def history(self) -> list[StrokeData]:
        return list(self.strokes.values())

    def members(self) -> list[UserInfo]:
        return [conn.info for conn in self.connections.values()]


class RoomManager:
    """Owns every room and is the only place that touches shared state."""

    def __init__(
        self,
        store: StrokeStore | None = None,
        max_connections_per_room: int = 64,
    ) -> None:
        self._rooms: dict[str, Room] = {}
        self._lock = asyncio.Lock()
        self.store: StrokeStore = store if store is not None else NullStrokeStore()
        self.max_connections_per_room = max_connections_per_room

    # -- membership ---------------------------------------------------------
    async def join(self, room_name: str, websocket: WebSocket) -> tuple[Room, Connection] | None:
        """Add a connection to a room.

        Returns:
            The room and the new connection, or ``None`` if the room is full.
        """
        async with self._lock:
            room = self._rooms.get(room_name)
            if room is None:
                # First joiner pays for the read; later ones hit memory.
                strokes, next_seq = await self.store.load_room(room_name)
                room = Room(
                    name=room_name,
                    strokes={Room.stroke_key(s.user_id, s.stroke_id): s for s in strokes},
                    next_seq=next_seq,
                )
                self._rooms[room_name] = room
                if strokes:
                    logger.info("restored %d stroke(s) for room %s", len(strokes), room_name)
            if len(room.connections) >= self.max_connections_per_room:
                return None
            conn = Connection(
                websocket=websocket,
                user_id=secrets.token_urlsafe(8),
                name=_friendly_name(),
                color=PALETTE[len(room.connections) % len(PALETTE)],
            )
            room.connections[conn.user_id] = conn
            return room, conn

    async def leave(self, room_name: str, conn: Connection) -> None:
        """Remove a connection and discard the room once it is empty."""
        async with self._lock:
            room = self._rooms.get(room_name)
            if room is None:
                conn.stop()
                return
            room.connections.pop(conn.user_id, None)
            orphaned = room.close_open_strokes(conn.user_id)
            empty = not room.connections
            if empty:
                del self._rooms[room_name]
        # A stroke abandoned mid-draw is still worth keeping.
        for stroke in orphaned:
            await self.persist(room_name, stroke)
        conn.stop()

    def get(self, room_name: str) -> Room | None:
        """Return a live room, or ``None`` if nobody is currently in it."""
        return self._rooms.get(room_name)

    # -- persistence --------------------------------------------------------
    async def persist(self, room_name: str, stroke: StrokeData) -> None:
        """Write a finished stroke through to the store, never failing a draw."""
        try:
            await self.store.save_stroke(room_name, stroke)
        except Exception:  # pragma: no cover - storage must not break drawing
            logger.exception("failed to persist stroke %s in %s", stroke.stroke_id, room_name)

    async def forget(self, room_name: str) -> None:
        """Drop a board's stored strokes after it has been cleared."""
        try:
            await self.store.clear_room(room_name)
        except Exception:  # pragma: no cover
            logger.exception("failed to clear stored strokes for %s", room_name)

    async def stored_stroke_count(self, room_name: str) -> int:
        """Return how many strokes are on disk for an inactive board."""
        return await self.store.count_strokes(room_name)

    @property
    def room_count(self) -> int:
        return len(self._rooms)

    # -- fan-out ------------------------------------------------------------
    async def broadcast(self, room: Room, payload: str, *, exclude: str | None = None) -> None:
        """Send one pre-serialised frame to a room, dropping slow clients."""
        too_slow = [
            conn
            for user_id, conn in room.connections.items()
            if user_id != exclude and not conn.enqueue(payload)
        ]
        for conn in too_slow:
            logger.warning("dropping slow client %s from room %s", conn.user_id, room.name)
            conn.stop()
