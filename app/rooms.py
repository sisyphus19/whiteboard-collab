"""Room state and fan-out.

Live rooms are held in this process; finished strokes are written through to a
:class:`~app.store.StrokeStore`, so a board survives both an empty room and a
restart.  A room is loaded from the store the moment somebody joins it and is
dropped from memory when the last participant leaves — the strokes stay on disk.

All fan-out goes through :class:`RoomManager`.  It delivers to this process's
own sockets and hands the same frame to a :class:`~app.bus.MessageBus`, so other
workers can relay it to theirs; frames arriving from another worker are applied
to local room state and relayed on by :meth:`RoomManager.apply_remote`.

Each connection owns a bounded outbound queue drained by its own writer task.
A client that stops reading fills its queue and is disconnected, instead of
stalling the broadcast for everyone else.
"""

from __future__ import annotations

import asyncio
import contextvars
import itertools
import json
import logging
import secrets
from collections.abc import Coroutine
from dataclasses import dataclass, field
from typing import Any

from fastapi import WebSocket

from app.bus import Envelope, LocalMessageBus, MessageBus
from app.protocol import (
    MAX_POINTS_PER_STROKE,
    MAX_STROKES_PER_ROOM,
    Point,
    StrokeData,
    Tool,
    UserInfo,
    UserLeft,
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


def _color_for(user_id: str) -> str:
    """Pick a presence colour from the user id.

    Deriving it from the id rather than from the local member count keeps
    colours stable and spread out when participants are split across workers,
    which each see only their own share of the room.
    """
    digest = sum(user_id.encode()) + len(user_id)
    return PALETTE[digest % len(PALETTE)]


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
        self.drop_undone(user_id)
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

    def apply_remote_start(
        self,
        user_id: str,
        stroke_id: str,
        color: str,
        width: int,
        tool: Tool,
        point: Point,
        seq: int,
    ) -> None:
        """Record a stroke begun on another worker, keeping its draw order."""
        self.drop_undone(user_id)
        key = self.stroke_key(user_id, stroke_id)
        self.strokes[key] = StrokeData(
            stroke_id=stroke_id,
            user_id=user_id,
            color=color,
            width=width,
            tool=tool,
            points=[point],
            seq=seq,
        )
        self.next_seq = max(self.next_seq, seq + 1)
        while len(self.strokes) > MAX_STROKES_PER_ROOM:
            self.strokes.pop(next(iter(self.strokes)))

    def apply_remote_points(self, user_id: str, stroke_id: str, points: list[Point]) -> None:
        """Append points from another worker.

        Unlike :meth:`extend_stroke` this is forgiving: a worker that adopted a
        room mid-stroke never saw the ``stroke_start``, and showing the tail of
        that stroke beats dropping it.
        """
        if self.extend_stroke(user_id, stroke_id, points):
            return
        key = self.stroke_key(user_id, stroke_id)
        if key in self.strokes:  # already finished; nothing to add
            return
        self.strokes[key] = StrokeData(
            stroke_id=stroke_id,
            user_id=user_id,
            color="#000000",
            width=2,
            tool="pen",
            points=list(points),
            seq=self.next_seq,
        )
        self.next_seq += 1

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

    def undo(self, user_id: str) -> StrokeData | None:
        """Take back ``user_id``'s most recent finished stroke.

        The caller supplies the author, which comes from the connection, so one
        participant can never undo another's work.  A stroke still being drawn
        is skipped.

        Returns:
            The stroke that was taken back, or ``None`` if there was none.
        """
        for stroke in reversed(self.strokes.values()):
            if stroke.user_id == user_id and stroke.done and not stroke.undone:
                stroke.undone = True
                return stroke
        return None

    def redo(self, user_id: str) -> StrokeData | None:
        """Put back ``user_id``'s most recently undone stroke.

        Undo always takes the newest stroke first, so an author's undone
        strokes are the tail of their work and the oldest of them is the one
        undone most recently.
        """
        for stroke in self.strokes.values():
            if stroke.user_id == user_id and stroke.undone:
                stroke.undone = False
                return stroke
        return None

    def drop_undone(self, user_id: str) -> None:
        """Discard an author's undone strokes, ending their redo stack.

        Drawing again after undoing is what triggers this, matching how an
        editor forgets the redo stack once you make a fresh edit.  The rows
        were already deleted from the store when they were undone.
        """
        for key in [
            key
            for key, stroke in self.strokes.items()
            if stroke.user_id == user_id and stroke.undone
        ]:
            del self.strokes[key]

    def set_undone(self, user_id: str, stroke_id: str, undone: bool) -> None:
        """Apply an undo or redo that happened on another worker."""
        stroke = self.strokes.get(self.stroke_key(user_id, stroke_id))
        if stroke is not None:
            stroke.undone = undone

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
        """The board as it stands, which excludes strokes their authors undid."""
        return [stroke for stroke in self.strokes.values() if not stroke.undone]

    def members(self) -> list[UserInfo]:
        return [conn.info for conn in self.connections.values()]


class RoomManager:
    """Owns every room and is the only place that touches shared state."""

    def __init__(
        self,
        store: StrokeStore | None = None,
        bus: MessageBus | None = None,
        max_connections_per_room: int = 64,
    ) -> None:
        self._rooms: dict[str, Room] = {}
        self._lock = asyncio.Lock()
        self.store: StrokeStore = store if store is not None else NullStrokeStore()
        self.bus: MessageBus = bus if bus is not None else LocalMessageBus()
        self.max_connections_per_room = max_connections_per_room
        #: Detached cleanup tasks, kept referenced so they are not collected.
        self._background: set[asyncio.Task[None]] = set()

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
            user_id = secrets.token_urlsafe(8)
            conn = Connection(
                websocket=websocket,
                user_id=user_id,
                name=_friendly_name(),
                color=_color_for(user_id),
            )
            room.connections[conn.user_id] = conn
            fresh = len(room.connections) == 1
        if fresh:
            # This worker now hosts the room, so it needs the room's traffic.
            await self.bus.listen(room_name)
        await self.bus.register_user(room_name, conn.info)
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
        await self.bus.unregister_user(room_name, conn.user_id)
        if empty:
            await self.bus.unlisten(room_name)
        conn.stop()

    def get(self, room_name: str) -> Room | None:
        """Return a live room, or ``None`` if nobody is currently in it."""
        return self._rooms.get(room_name)

    # -- background work ----------------------------------------------------
    def spawn(self, coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        """Run a coroutine outside the caller's cancel scope.

        A disconnecting socket is cancelled as it closes, which would abort any
        ``await`` in its teardown — including the Redis publish that tells other
        workers somebody left.  Departure work therefore runs detached.

        The task is given a fresh context deliberately.  Cancel scopes are
        context-local, so a task started from the dying socket would inherit its
        scope and be cancelled along with it — and the cancellation could then
        escape into the server's task machinery after the socket had gone.

        Returns:
            The task, so a caller can wait for it through :func:`asyncio.shield`.
        """
        task = asyncio.create_task(coro, context=contextvars.Context())
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        return task

    async def drain(self, timeout: float = 5.0) -> None:
        """Wait for detached cleanup to finish, at shutdown."""
        pending = {task for task in self._background if not task.done()}
        if pending:
            await asyncio.wait(pending, timeout=timeout)

    async def depart(self, room_name: str, room: Room, conn: Connection) -> None:
        """Remove a participant and tell this worker and the others."""
        try:
            await self.leave(room_name, conn)
            await self.dispatch(room, UserLeft(user_id=conn.user_id).model_dump_json())
        except Exception:  # pragma: no cover - teardown must not raise
            logger.exception("failed to clean up %s leaving %s", conn.user_id, room_name)

    async def members(self, room: Room) -> list[UserInfo]:
        """Everyone on a board, this worker's users and other workers' alike."""
        seen = {user.user_id: user for user in await self.bus.members(room.name)}
        for user in room.members():  # local connections are authoritative
            seen[user.user_id] = user
        return list(seen.values())

    # -- persistence --------------------------------------------------------
    async def persist(self, room_name: str, stroke: StrokeData) -> None:
        """Write a finished stroke through to the store, never failing a draw."""
        try:
            await self.store.save_stroke(room_name, stroke)
        except Exception:  # pragma: no cover - storage must not break drawing
            logger.exception("failed to persist stroke %s in %s", stroke.stroke_id, room_name)

    async def forget_stroke(self, room_name: str, stroke: StrokeData) -> None:
        """Remove one undone stroke from the store."""
        try:
            await self.store.delete_stroke(room_name, stroke.user_id, stroke.stroke_id)
        except Exception:  # pragma: no cover - storage must not break drawing
            logger.exception("failed to delete stroke %s in %s", stroke.stroke_id, room_name)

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
    async def dispatch(
        self, room: Room, payload: str, *, exclude: str | None = None, seq: int = 0
    ) -> None:
        """Relay a frame to this worker's clients and to every other worker."""
        await self.broadcast(room, payload, exclude=exclude)
        await self.bus.publish(
            Envelope(
                origin=self.bus.instance_id,
                room=room.name,
                payload=payload,
                exclude=exclude,
                seq=seq,
            )
        )

    async def apply_remote(self, envelope: Envelope) -> None:
        """Apply a frame published by another worker, then relay it locally.

        Frames for rooms this worker does not host are ignored: nobody here is
        looking at that board, and its strokes are read from the store when
        somebody does join.
        """
        room = self._rooms.get(envelope.room)
        if room is None:
            return
        try:
            frame = json.loads(envelope.payload)
        except json.JSONDecodeError:  # pragma: no cover - defensive
            logger.warning("discarding malformed remote frame for %s", envelope.room)
            return

        match frame.get("type"):
            case "stroke_start":
                room.apply_remote_start(
                    frame["user_id"],
                    frame["stroke_id"],
                    frame["color"],
                    frame["width"],
                    frame["tool"],
                    Point(**frame["point"]),
                    envelope.seq,
                )
            case "stroke_points":
                room.apply_remote_points(
                    frame["user_id"],
                    frame["stroke_id"],
                    [Point(**p) for p in frame["points"]],
                )
            case "stroke_end":
                room.end_stroke(frame["user_id"], frame["stroke_id"])
            case "undone":
                room.set_undone(frame["user_id"], frame["stroke_id"], True)
            case "redone":
                room.set_undone(frame["user_id"], frame["stroke_id"], False)
            case "cleared":
                room.clear()
            case _:
                pass  # presence frames carry no board state

        await self.broadcast(room, envelope.payload, exclude=envelope.exclude)

    async def broadcast(self, room: Room, payload: str, *, exclude: str | None = None) -> None:
        """Send one pre-serialised frame to this worker's clients."""
        too_slow = [
            conn
            for user_id, conn in room.connections.items()
            if user_id != exclude and not conn.enqueue(payload)
        ]
        for conn in too_slow:
            logger.warning("dropping slow client %s from room %s", conn.user_id, room.name)
            conn.stop()
