"""End-to-end persistence: boards outlive empty rooms and process restarts."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from tests.conftest import manager_of


def _drain_until(ws: Any, wanted: str, limit: int = 20) -> dict[str, Any]:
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
            "width": 7,
            "tool": "pen",
            "point": {"x": 0.1, "y": 0.1},
        }
    )
    ws.send_json({"type": "stroke_points", "stroke_id": stroke_id, "points": [{"x": 0.9, "y": 0.8}]})
    if finish:
        ws.send_json({"type": "stroke_end", "stroke_id": stroke_id})
    ws.send_json({"type": "ping"})
    _drain_until(ws, "pong")


def test_board_survives_an_empty_room(client: TestClient) -> None:
    with client.websocket_connect("/ws/keep") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "s1", "#aa0000")

    # Everyone has left: the live room is gone from memory.
    assert manager_of(client).get("keep") is None

    with client.websocket_connect("/ws/keep") as ws:
        welcome = _drain_until(ws, "welcome")
        assert len(welcome["strokes"]) == 1
        stroke = welcome["strokes"][0]
        assert stroke["color"] == "#aa0000"
        assert stroke["width"] == 7
        assert stroke["done"] is True
        assert stroke["points"] == [{"x": 0.1, "y": 0.1}, {"x": 0.9, "y": 0.8}]


def test_board_survives_a_restart(settings: Settings) -> None:
    """A second application on the same file sees the first one's strokes."""
    with TestClient(create_app(settings)) as first:
        with first.websocket_connect("/ws/durable") as ws:
            _drain_until(ws, "welcome")
            _draw(ws, "s1", "#00aa00")

    with TestClient(create_app(settings)) as second:
        with second.websocket_connect("/ws/durable") as ws:
            welcome = _drain_until(ws, "welcome")
            assert [s["color"] for s in welcome["strokes"]] == ["#00aa00"]


def test_draw_order_is_preserved_across_a_restart(settings: Settings) -> None:
    with TestClient(create_app(settings)) as first:
        with first.websocket_connect("/ws/ordered") as a, first.websocket_connect("/ws/ordered") as b:
            _drain_until(a, "welcome")
            _drain_until(b, "welcome")
            # A starts first; B starts second but finishes first.
            a.send_json(
                {
                    "type": "stroke_start",
                    "stroke_id": "first",
                    "color": "#111111",
                    "width": 3,
                    "point": {"x": 0.0, "y": 0.0},
                }
            )
            b.send_json(
                {
                    "type": "stroke_start",
                    "stroke_id": "second",
                    "color": "#222222",
                    "width": 3,
                    "point": {"x": 1.0, "y": 1.0},
                }
            )
            _drain_until(b, "stroke_start")
            b.send_json({"type": "stroke_end", "stroke_id": "second"})
            a.send_json({"type": "stroke_end", "stroke_id": "first"})
            a.send_json({"type": "ping"})
            _drain_until(a, "pong")

    with TestClient(create_app(settings)) as second:
        with second.websocket_connect("/ws/ordered") as ws:
            welcome = _drain_until(ws, "welcome")
            assert [s["stroke_id"] for s in welcome["strokes"]] == ["first", "second"]


def test_stroke_abandoned_by_a_disconnect_is_still_stored(client: TestClient) -> None:
    with client.websocket_connect("/ws/abandoned") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "s1", finish=False)  # no stroke_end: the client vanishes mid-draw

    with client.websocket_connect("/ws/abandoned") as ws:
        welcome = _drain_until(ws, "welcome")
        assert len(welcome["strokes"]) == 1
        assert welcome["strokes"][0]["done"] is True


def test_clear_erases_the_stored_board(client: TestClient) -> None:
    with client.websocket_connect("/ws/wiped") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "s1")
        ws.send_json({"type": "clear"})
        _drain_until(ws, "cleared")

    with client.websocket_connect("/ws/wiped") as ws:
        assert _drain_until(ws, "welcome")["strokes"] == []
    assert client.get("/api/rooms/wiped").status_code == 404


def test_stored_board_is_reported_as_inactive(client: TestClient) -> None:
    with client.websocket_connect("/ws/reported") as ws:
        _drain_until(ws, "welcome")
        _draw(ws, "s1")

    assert client.get("/api/rooms/reported").json() == {
        "room": "reported",
        "users": 0,
        "strokes": 1,
        "active": False,
    }


def test_persistence_can_be_turned_off(settings: Settings) -> None:
    ephemeral = replace(settings, persistence_enabled=False)
    with TestClient(create_app(ephemeral)) as client:
        with client.websocket_connect("/ws/gone") as ws:
            _drain_until(ws, "welcome")
            _draw(ws, "s1")
        with client.websocket_connect("/ws/gone") as ws:
            assert _drain_until(ws, "welcome")["strokes"] == []
        assert client.get("/healthz").json()["persistence"] is False


def test_startup_purge_runs_without_error(settings: Settings) -> None:
    """Retention sweeps at boot; a 30-day cutoff leaves a fresh board alone."""
    with TestClient(create_app(settings)) as first:
        with first.websocket_connect("/ws/fresh") as ws:
            _drain_until(ws, "welcome")
            _draw(ws, "s1")

    with TestClient(create_app(replace(settings, retention_days=30.0))) as second:
        with second.websocket_connect("/ws/fresh") as ws:
            assert len(_drain_until(ws, "welcome")["strokes"]) == 1
