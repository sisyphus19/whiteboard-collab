"""Undo and redo, scoped to the participant who drew the stroke."""

from __future__ import annotations

import json
from typing import Any

from fastapi.testclient import TestClient


def _drain_until(ws: Any, wanted: str, limit: int = 30) -> dict[str, Any]:
    for _ in range(limit):
        message = json.loads(ws.receive_text())
        if message["type"] == wanted:
            return message
    raise AssertionError(f"no {wanted!r} frame received")


def _draw(ws: Any, stroke_id: str, color: str = "#2244ff", *, finish: bool = True) -> None:
    ws.send_json(
        {
            "type": "stroke_start",
            "stroke_id": stroke_id,
            "color": color,
            "width": 5,
            "tool": "pen",
            "point": {"x": 0.1, "y": 0.1},
        }
    )
    ws.send_json({"type": "stroke_points", "stroke_id": stroke_id, "points": [{"x": 0.8, "y": 0.8}]})
    if finish:
        ws.send_json({"type": "stroke_end", "stroke_id": stroke_id})


def _settle(ws: Any) -> None:
    """Round-trip a ping so every earlier frame has been processed."""
    ws.send_json({"type": "ping"})
    _drain_until(ws, "pong")


def _history(client: TestClient, room: str) -> list[dict[str, Any]]:
    """The board as a fresh participant would receive it."""
    with client.websocket_connect(f"/ws/{room}") as ws:
        return _drain_until(ws, "welcome")["strokes"]


def test_undo_takes_back_your_last_stroke(client: TestClient) -> None:
    with client.websocket_connect("/ws/undo") as ws:
        welcome = _drain_until(ws, "welcome")
        _draw(ws, "s1")
        _draw(ws, "s2")
        _settle(ws)

        ws.send_json({"type": "undo"})
        undone = _drain_until(ws, "undone")
        assert undone["stroke_id"] == "s2"
        assert undone["user_id"] == welcome["user_id"]

    assert [s["stroke_id"] for s in _history(client, "undo")] == ["s1"]


def test_redo_puts_it_back(client: TestClient) -> None:
    with client.websocket_connect("/ws/redo") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "s1")
        _settle(ws)
        ws.send_json({"type": "undo"})
        _drain_until(ws, "undone")
        ws.send_json({"type": "redo"})
        assert _drain_until(ws, "redone")["stroke_id"] == "s1"

    assert [s["stroke_id"] for s in _history(client, "redo")] == ["s1"]


def test_undo_never_touches_another_participants_work(client: TestClient) -> None:
    """The frame carries no stroke id, so B can only ever undo B's own stroke."""
    with client.websocket_connect("/ws/scope") as a, client.websocket_connect("/ws/scope") as b:
        _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        _draw(a, "from-a")
        _settle(a)
        _draw(b, "from-b")
        _settle(b)

        b.send_json({"type": "undo"})
        assert _drain_until(b, "undone")["stroke_id"] == "from-b"

    assert [s["stroke_id"] for s in _history(client, "scope")] == ["from-a"]


def test_undo_does_nothing_when_you_drew_nothing(client: TestClient) -> None:
    """B keeps pressing undo while only A has drawn; A's stroke is untouched."""
    with client.websocket_connect("/ws/empty") as a, client.websocket_connect("/ws/empty") as b:
        _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        _draw(a, "from-a")
        _settle(a)
        _drain_until(b, "stroke_end")

        for _ in range(3):
            b.send_json({"type": "undo"})
        # The only frame coming back is B's own pong: no undo happened.
        _settle(b)

    assert [s["stroke_id"] for s in _history(client, "empty")] == ["from-a"]


def test_everyone_is_told_about_an_undo(client: TestClient) -> None:
    with client.websocket_connect("/ws/seen") as a, client.websocket_connect("/ws/seen") as b:
        welcome_a = _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        _draw(a, "s1")
        _drain_until(b, "stroke_end")

        a.send_json({"type": "undo"})
        for ws in (a, b):
            frame = _drain_until(ws, "undone")
            assert frame == {"type": "undone", "user_id": welcome_a["user_id"], "stroke_id": "s1"}


def test_undo_works_backwards_and_redo_forwards(client: TestClient) -> None:
    with client.websocket_connect("/ws/order") as ws:
        _drain_until(ws, "welcome")
        for name in ("s1", "s2", "s3"):
            _draw(ws, name)
        _settle(ws)

        undone = []
        for _ in range(3):
            ws.send_json({"type": "undo"})
            undone.append(_drain_until(ws, "undone")["stroke_id"])
        assert undone == ["s3", "s2", "s1"]

        redone = []
        for _ in range(3):
            ws.send_json({"type": "redo"})
            redone.append(_drain_until(ws, "redone")["stroke_id"])
        assert redone == ["s1", "s2", "s3"]

    assert [s["stroke_id"] for s in _history(client, "order")] == ["s1", "s2", "s3"]


def test_drawing_again_ends_the_redo_stack(client: TestClient) -> None:
    with client.websocket_connect("/ws/stack") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "s1")
        _settle(ws)
        ws.send_json({"type": "undo"})
        _drain_until(ws, "undone")

        _draw(ws, "s2")
        _settle(ws)
        ws.send_json({"type": "redo"})
        _settle(ws)  # nothing to redo: s1 is gone for good

    assert [s["stroke_id"] for s in _history(client, "stack")] == ["s2"]


def test_a_stroke_still_being_drawn_is_not_undone(client: TestClient) -> None:
    with client.websocket_connect("/ws/inflight") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "finished")
        _draw(ws, "in-flight", finish=False)
        _settle(ws)

        ws.send_json({"type": "undo"})
        assert _drain_until(ws, "undone")["stroke_id"] == "finished"


def test_an_undone_stroke_is_removed_from_storage(client: TestClient) -> None:
    with client.websocket_connect("/ws/stored") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "s1")
        _settle(ws)
        ws.send_json({"type": "undo"})
        _drain_until(ws, "undone")

    # The room is gone from memory, so this comes back from the store.
    assert _history(client, "stored") == []
    assert client.get("/api/rooms/stored").status_code == 404


def test_a_redone_stroke_is_written_back(client: TestClient) -> None:
    with client.websocket_connect("/ws/rewritten") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "s1", "#abcdef")
        _settle(ws)
        ws.send_json({"type": "undo"})
        _drain_until(ws, "undone")
        ws.send_json({"type": "redo"})
        _drain_until(ws, "redone")

    stored = _history(client, "rewritten")
    assert [s["stroke_id"] for s in stored] == ["s1"]
    assert stored[0]["color"] == "#abcdef"
    assert stored[0]["points"] == [{"x": 0.1, "y": 0.1}, {"x": 0.8, "y": 0.8}]


def test_clear_discards_undo_history(client: TestClient) -> None:
    with client.websocket_connect("/ws/wiped") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "s1")
        _settle(ws)
        ws.send_json({"type": "undo"})
        _drain_until(ws, "undone")
        ws.send_json({"type": "clear"})
        _drain_until(ws, "cleared")

        ws.send_json({"type": "redo"})
        _settle(ws)  # nothing comes back

    assert _history(client, "wiped") == []
