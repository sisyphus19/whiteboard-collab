"""Unit tests for the SQLite stroke store.

Async helpers are driven with ``asyncio.run`` so the suite needs no extra
pytest plugin.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TypeVar

import aiosqlite
import pytest

from app.protocol import Point, StrokeData
from app.store import NullStrokeStore, SQLiteStrokeStore

T = TypeVar("T")


def run(coro_factory: Callable[[], Awaitable[T]]) -> T:
    """Run an async helper on a fresh event loop."""
    return asyncio.run(coro_factory())


def _stroke(seq: int, *, user: str = "u1", color: str = "#123456") -> StrokeData:
    return StrokeData(
        stroke_id=f"s{seq}",
        user_id=user,
        color=color,
        width=seq,
        tool="pen",
        points=[Point(x=0.1 * seq, y=0.2), Point(x=0.3, y=0.4)],
        done=True,
        seq=seq,
    )


def test_round_trip_preserves_stroke(tmp_path: Path) -> None:
    store = SQLiteStrokeStore(tmp_path / "db.sqlite")

    async def scenario() -> tuple[list[StrokeData], int]:
        await store.connect()
        await store.save_stroke("room", _stroke(1, color="#ff00ff"))
        result = await store.load_room("room")
        await store.close()
        return result

    strokes, next_seq = run(scenario)
    assert next_seq == 2
    assert len(strokes) == 1
    stroke = strokes[0]
    assert stroke.color == "#ff00ff"
    assert stroke.width == 1
    assert stroke.tool == "pen"
    assert stroke.done is True
    assert stroke.points == [Point(x=0.1, y=0.2), Point(x=0.3, y=0.4)]


def test_strokes_load_in_draw_order_not_finish_order(tmp_path: Path) -> None:
    """A stroke started first but finished second must still replay first."""
    store = SQLiteStrokeStore(tmp_path / "db.sqlite")

    async def scenario() -> list[str]:
        await store.connect()
        await store.save_stroke("room", _stroke(2))  # finished first
        await store.save_stroke("room", _stroke(1))  # started first
        strokes, _ = await store.load_room("room")
        await store.close()
        return [s.stroke_id for s in strokes]

    assert run(scenario) == ["s1", "s2"]


def test_survives_reopening_the_file(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"

    async def write() -> None:
        store = SQLiteStrokeStore(path)
        await store.connect()
        await store.save_stroke("room", _stroke(1))
        await store.close()

    async def read() -> int:
        store = SQLiteStrokeStore(path)
        await store.connect()
        strokes, _ = await store.load_room("room")
        await store.close()
        return len(strokes)

    run(lambda: write())
    assert run(lambda: read()) == 1


def test_rooms_are_isolated(tmp_path: Path) -> None:
    store = SQLiteStrokeStore(tmp_path / "db.sqlite")

    async def scenario() -> tuple[int, int]:
        await store.connect()
        await store.save_stroke("alpha", _stroke(1))
        await store.save_stroke("beta", _stroke(1))
        await store.save_stroke("beta", _stroke(2))
        counts = (await store.count_strokes("alpha"), await store.count_strokes("beta"))
        await store.close()
        return counts

    assert run(scenario) == (1, 2)


def test_clear_room_removes_everything(tmp_path: Path) -> None:
    store = SQLiteStrokeStore(tmp_path / "db.sqlite")

    async def scenario() -> tuple[int, int]:
        await store.connect()
        await store.save_stroke("room", _stroke(1))
        await store.save_stroke("other", _stroke(1))
        await store.clear_room("room")
        counts = (await store.count_strokes("room"), await store.count_strokes("other"))
        await store.close()
        return counts

    assert run(scenario) == (0, 1)


def test_resaving_a_stroke_updates_it(tmp_path: Path) -> None:
    """A stroke persisted twice (end, then disconnect) must not duplicate."""
    store = SQLiteStrokeStore(tmp_path / "db.sqlite")

    async def scenario() -> int:
        await store.connect()
        await store.save_stroke("room", _stroke(1))
        await store.save_stroke("room", _stroke(1))
        count = await store.count_strokes("room")
        await store.close()
        return count

    assert run(scenario) == 1


def test_oldest_strokes_are_trimmed_past_the_cap(tmp_path: Path) -> None:
    store = SQLiteStrokeStore(tmp_path / "db.sqlite", max_strokes_per_room=5)

    async def scenario() -> list[str]:
        await store.connect()
        for seq in range(1, 11):
            await store.save_stroke("room", _stroke(seq))
        strokes, _ = await store.load_room("room")
        await store.close()
        return [s.stroke_id for s in strokes]

    assert run(scenario) == ["s6", "s7", "s8", "s9", "s10"]


def test_purge_removes_only_stale_boards(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    store = SQLiteStrokeStore(path)

    async def scenario() -> tuple[int, int, int]:
        await store.connect()
        await store.save_stroke("fresh", _stroke(1))
        await store.save_stroke("stale", _stroke(1))
        # Backdate one board by 40 days.
        async with aiosqlite.connect(path) as raw:
            await raw.execute(
                "UPDATE rooms SET updated_at = ? WHERE name = ?",
                (time.time() - 40 * 86400, "stale"),
            )
            await raw.commit()
        purged = await store.purge_older_than(30)
        counts = (await store.count_strokes("fresh"), await store.count_strokes("stale"))
        await store.close()
        return purged, *counts

    assert run(scenario) == (1, 1, 0)


@pytest.mark.parametrize("days", [0, -1])
def test_purge_is_disabled_for_non_positive_retention(tmp_path: Path, days: float) -> None:
    store = SQLiteStrokeStore(tmp_path / "db.sqlite")

    async def scenario() -> int:
        await store.connect()
        await store.save_stroke("room", _stroke(1))
        purged = await store.purge_older_than(days)
        await store.close()
        return purged

    assert run(scenario) == 0


def test_use_before_connect_is_an_error(tmp_path: Path) -> None:
    store = SQLiteStrokeStore(tmp_path / "db.sqlite")
    with pytest.raises(RuntimeError):
        run(lambda: store.count_strokes("room"))


def test_null_store_forgets_everything() -> None:
    store = NullStrokeStore()

    async def scenario() -> tuple[list[StrokeData], int, int]:
        await store.connect()
        await store.save_stroke("room", _stroke(1))
        strokes, next_seq = await store.load_room("room")
        count = await store.count_strokes("room")
        await store.close()
        return strokes, next_seq, count

    assert run(scenario) == ([], 1, 0)
