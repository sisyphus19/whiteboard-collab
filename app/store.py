"""Durable stroke storage.

Boards used to vanish when their last participant left.  A :class:`StrokeStore`
keeps finished strokes on disk so a board survives both an empty room and a
server restart.

Two implementations are provided:

* :class:`SQLiteStrokeStore` — WAL-mode SQLite via ``aiosqlite``; the default.
* :class:`NullStrokeStore` — a no-op, for ephemeral deployments and tests.

Only *finished* strokes are written.  A stroke still in progress when the
process dies is lost, which keeps the write path to one row per completed
stroke instead of one per pointer batch.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from pathlib import Path
from typing import Final, Protocol, runtime_checkable

import aiosqlite

from app.protocol import MAX_STROKES_PER_ROOM, Point, StrokeData, Tool

logger = logging.getLogger(__name__)

#: Decimal places kept for stored coordinates (~0.2 px on a 1920 px canvas).
COORD_PRECISION: Final[int] = 4

_SCHEMA: Final[str] = """
CREATE TABLE IF NOT EXISTS rooms (
    name       TEXT PRIMARY KEY,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS strokes (
    room       TEXT    NOT NULL,
    user_id    TEXT    NOT NULL,
    stroke_id  TEXT    NOT NULL,
    seq        INTEGER NOT NULL,
    color      TEXT    NOT NULL,
    width      INTEGER NOT NULL,
    tool       TEXT    NOT NULL,
    points     TEXT    NOT NULL,
    created_at REAL    NOT NULL,
    PRIMARY KEY (room, user_id, stroke_id)
);

CREATE INDEX IF NOT EXISTS idx_strokes_room_seq ON strokes (room, seq);
"""


@runtime_checkable
class StrokeStore(Protocol):
    """Persistence boundary for finished strokes."""

    async def connect(self) -> None:
        """Open resources and apply the schema."""

    async def close(self) -> None:
        """Release resources."""

    async def load_room(self, room: str) -> tuple[list[StrokeData], int]:
        """Return a room's strokes in draw order, plus the next sequence number."""

    async def save_stroke(self, room: str, stroke: StrokeData) -> None:
        """Persist one finished stroke, trimming the room to its cap."""

    async def delete_stroke(self, room: str, user_id: str, stroke_id: str) -> None:
        """Drop one stroke, when its author takes it back."""

    async def clear_room(self, room: str) -> None:
        """Drop every stroke on a board."""

    async def count_strokes(self, room: str) -> int:
        """Return how many strokes are stored for a board."""

    async def purge_older_than(self, days: float) -> int:
        """Delete boards untouched for ``days``; return how many were removed."""


class NullStrokeStore:
    """A store that forgets everything — the original ephemeral behaviour."""

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def load_room(self, room: str) -> tuple[list[StrokeData], int]:
        return [], 1

    async def save_stroke(self, room: str, stroke: StrokeData) -> None:
        return None

    async def delete_stroke(self, room: str, user_id: str, stroke_id: str) -> None:
        return None

    async def clear_room(self, room: str) -> None:
        return None

    async def count_strokes(self, room: str) -> int:
        return 0

    async def purge_older_than(self, days: float) -> int:
        return 0


def _encode_points(points: list[Point]) -> str:
    """Serialise points as a compact JSON array of ``[x, y]`` pairs."""
    return json.dumps(
        [[round(p.x, COORD_PRECISION), round(p.y, COORD_PRECISION)] for p in points],
        separators=(",", ":"),
    )


def _decode_points(raw: str) -> list[Point]:
    return [Point(x=pair[0], y=pair[1]) for pair in json.loads(raw)]


class SQLiteStrokeStore:
    """SQLite-backed store.

    A single connection is shared and guarded by a lock: SQLite serialises
    writes anyway, and one connection keeps cursors from interleaving across
    concurrently awaited coroutines.
    """

    def __init__(self, path: Path | str, *, max_strokes_per_room: int = MAX_STROKES_PER_ROOM) -> None:
        self.path = Path(path)
        self.max_strokes_per_room = max_strokes_per_room
        self._db: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()

    @property
    def _conn(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("SQLiteStrokeStore.connect() was not awaited")
        return self._db

    async def connect(self) -> None:
        if self._db is not None:
            return
        if self.path.parent != Path(""):
            self.path.parent.mkdir(parents=True, exist_ok=True)
        db = await aiosqlite.connect(self.path)
        # busy_timeout must come first: switching to WAL needs a brief
        # exclusive lock, and a second worker starting at the same moment would
        # otherwise fail outright with "database is locked".
        await db.execute("PRAGMA busy_timeout=5000")
        # WAL keeps readers from blocking the writer; NORMAL trades a fsync per
        # commit for throughput, risking only the last commits on power loss.
        await db.execute("PRAGMA journal_mode=WAL")
        await db.execute("PRAGMA synchronous=NORMAL")
        await db.execute("PRAGMA foreign_keys=ON")
        await db.executescript(_SCHEMA)
        await db.commit()
        self._db = db
        logger.info("stroke store ready at %s", self.path)

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    async def load_room(self, room: str) -> tuple[list[StrokeData], int]:
        async with self._lock:
            cursor = await self._conn.execute(
                "SELECT user_id, stroke_id, seq, color, width, tool, points "
                "FROM strokes WHERE room = ? ORDER BY seq",
                (room,),
            )
            rows = await cursor.fetchall()
            await cursor.close()

        strokes = [
            StrokeData(
                stroke_id=row[1],
                user_id=row[0],
                seq=row[2],
                color=row[3],
                width=row[4],
                tool=row[5],
                points=_decode_points(row[6]),
                done=True,
            )
            for row in rows
        ]
        next_seq = (rows[-1][2] + 1) if rows else 1
        return strokes, next_seq

    async def save_stroke(self, room: str, stroke: StrokeData) -> None:
        now = time.time()
        async with self._lock:
            await self._conn.execute(
                "INSERT INTO strokes "
                "(room, user_id, stroke_id, seq, color, width, tool, points, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(room, user_id, stroke_id) DO UPDATE SET "
                "points = excluded.points, seq = excluded.seq",
                (
                    room,
                    stroke.user_id,
                    stroke.stroke_id,
                    stroke.seq,
                    stroke.color,
                    stroke.width,
                    stroke.tool,
                    _encode_points(stroke.points),
                    now,
                ),
            )
            # Keep the stored board within the same cap the live room enforces.
            await self._conn.execute(
                "DELETE FROM strokes WHERE room = ? AND seq <= "
                "(SELECT MAX(seq) FROM strokes WHERE room = ?) - ?",
                (room, room, self.max_strokes_per_room),
            )
            await self._conn.execute(
                "INSERT INTO rooms (name, updated_at) VALUES (?, ?) "
                "ON CONFLICT(name) DO UPDATE SET updated_at = excluded.updated_at",
                (room, now),
            )
            await self._conn.commit()

    async def delete_stroke(self, room: str, user_id: str, stroke_id: str) -> None:
        async with self._lock:
            await self._conn.execute(
                "DELETE FROM strokes WHERE room = ? AND user_id = ? AND stroke_id = ?",
                (room, user_id, stroke_id),
            )
            await self._conn.commit()

    async def clear_room(self, room: str) -> None:
        async with self._lock:
            await self._conn.execute("DELETE FROM strokes WHERE room = ?", (room,))
            await self._conn.execute("DELETE FROM rooms WHERE name = ?", (room,))
            await self._conn.commit()

    async def count_strokes(self, room: str) -> int:
        async with self._lock:
            cursor = await self._conn.execute(
                "SELECT COUNT(*) FROM strokes WHERE room = ?", (room,)
            )
            row = await cursor.fetchone()
            await cursor.close()
        return int(row[0]) if row else 0

    async def purge_older_than(self, days: float) -> int:
        if days <= 0:
            return 0
        cutoff = time.time() - days * 86400
        async with self._lock:
            cursor = await self._conn.execute(
                "SELECT name FROM rooms WHERE updated_at < ?", (cutoff,)
            )
            stale = [row[0] for row in await cursor.fetchall()]
            await cursor.close()
            if stale:
                marks = ",".join("?" for _ in stale)
                await self._conn.execute(
                    f"DELETE FROM strokes WHERE room IN ({marks})", stale  # noqa: S608 - fixed marks
                )
                await self._conn.execute(
                    f"DELETE FROM rooms WHERE name IN ({marks})", stale  # noqa: S608 - fixed marks
                )
                await self._conn.commit()
        if stale:
            logger.info("purged %d board(s) idle for more than %s days", len(stale), days)
        return len(stale)


def build_store(
    *, enabled: bool, path: Path | str, max_strokes_per_room: int = MAX_STROKES_PER_ROOM
) -> StrokeStore:
    """Return the configured store, or a no-op one when persistence is off."""
    if not enabled:
        logger.info("persistence disabled; boards are ephemeral")
        return NullStrokeStore()
    return SQLiteStrokeStore(path, max_strokes_per_room=max_strokes_per_room)


__all__ = [
    "NullStrokeStore",
    "SQLiteStrokeStore",
    "StrokeStore",
    "Tool",
    "build_store",
]
