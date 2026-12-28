"""Unit tests for room state: stroke buffering, limits and eviction."""

from __future__ import annotations

from app.protocol import MAX_POINTS_PER_STROKE, MAX_STROKES_PER_ROOM, Point
from app.rooms import Room


def _room() -> Room:
    return Room(name="test")


def test_begin_and_extend_stroke() -> None:
    room = _room()
    room.begin_stroke("u1", "s1", "#000000", 3, "pen", Point(x=0.0, y=0.0))
    assert room.extend_stroke("u1", "s1", [Point(x=0.5, y=0.5)]) is True
    stroke = room.strokes["u1:s1"]
    assert len(stroke.points) == 2
    assert stroke.done is False


def test_extend_unknown_stroke_is_rejected() -> None:
    room = _room()
    assert room.extend_stroke("u1", "nope", [Point(x=0.1, y=0.1)]) is False


def test_extend_after_end_is_rejected() -> None:
    room = _room()
    room.begin_stroke("u1", "s1", "#000000", 3, "pen", Point(x=0.0, y=0.0))
    finished = room.end_stroke("u1", "s1")
    assert finished is not None and finished.done is True
    assert room.extend_stroke("u1", "s1", [Point(x=0.2, y=0.2)]) is False


def test_same_stroke_id_from_two_users_does_not_collide() -> None:
    room = _room()
    room.begin_stroke("u1", "s1", "#ff0000", 3, "pen", Point(x=0.0, y=0.0))
    room.begin_stroke("u2", "s1", "#00ff00", 9, "pen", Point(x=1.0, y=1.0))
    assert len(room.strokes) == 2
    assert room.strokes["u1:s1"].color == "#ff0000"
    assert room.strokes["u2:s1"].color == "#00ff00"


def test_points_per_stroke_are_capped() -> None:
    room = _room()
    room.begin_stroke("u1", "s1", "#000000", 3, "pen", Point(x=0.0, y=0.0))
    for _ in range(MAX_POINTS_PER_STROKE // 8 + 2):
        room.extend_stroke("u1", "s1", [Point(x=0.5, y=0.5)] * 8)
    assert len(room.strokes["u1:s1"].points) == MAX_POINTS_PER_STROKE


def test_oldest_strokes_are_evicted_past_the_cap() -> None:
    room = _room()
    for index in range(MAX_STROKES_PER_ROOM + 5):
        room.begin_stroke("u1", f"s{index}", "#000000", 1, "pen", Point(x=0.0, y=0.0))
    assert len(room.strokes) == MAX_STROKES_PER_ROOM
    assert "u1:s0" not in room.strokes
    assert f"u1:s{MAX_STROKES_PER_ROOM + 4}" in room.strokes


def test_clear_empties_history() -> None:
    room = _room()
    room.begin_stroke("u1", "s1", "#000000", 1, "pen", Point(x=0.0, y=0.0))
    room.clear()
    assert room.history() == []


def test_departing_user_strokes_are_closed() -> None:
    room = _room()
    room.begin_stroke("u1", "s1", "#000000", 1, "pen", Point(x=0.0, y=0.0))
    room.begin_stroke("u2", "s2", "#000000", 1, "pen", Point(x=0.0, y=0.0))
    closed = room.close_open_strokes("u1")
    assert [s.stroke_id for s in closed] == ["s1"]
    assert room.strokes["u1:s1"].done is True
    assert room.strokes["u2:s2"].done is False


def test_end_stroke_of_unknown_stroke_returns_none() -> None:
    assert _room().end_stroke("u1", "ghost") is None


def test_sequence_numbers_follow_draw_order() -> None:
    room = _room()
    room.begin_stroke("u1", "a", "#000000", 1, "pen", Point(x=0.0, y=0.0))
    room.begin_stroke("u2", "b", "#000000", 1, "pen", Point(x=0.0, y=0.0))
    assert room.strokes["u1:a"].seq == 1
    assert room.strokes["u2:b"].seq == 2


def test_clear_resets_the_sequence() -> None:
    room = _room()
    room.begin_stroke("u1", "a", "#000000", 1, "pen", Point(x=0.0, y=0.0))
    room.clear()
    room.begin_stroke("u1", "b", "#000000", 1, "pen", Point(x=0.0, y=0.0))
    assert room.strokes["u1:b"].seq == 1
