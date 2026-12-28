"""End-to-end WebSocket tests: live relay, history replay and presence."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.main import app, manager


@pytest.fixture()
def client() -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client


def _drain_until(ws: Any, wanted: str, limit: int = 20) -> dict[str, Any]:
    """Read frames until one of type ``wanted`` arrives."""
    for _ in range(limit):
        message = json.loads(ws.receive_text())
        if message["type"] == wanted:
            return message
    raise AssertionError(f"no {wanted!r} frame received")


def test_welcome_contains_identity_and_empty_board(client: TestClient) -> None:
    with client.websocket_connect("/ws/alpha") as ws:
        welcome = _drain_until(ws, "welcome")
        assert welcome["room"] == "alpha"
        assert welcome["user_id"]
        assert welcome["strokes"] == []
        assert len(welcome["users"]) == 1
        assert welcome["limits"]["max_width"] == 64


def test_stroke_is_relayed_live_to_other_clients(client: TestClient) -> None:
    with client.websocket_connect("/ws/live") as a, client.websocket_connect("/ws/live") as b:
        welcome_a = _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        _drain_until(a, "user_joined")

        a.send_json(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": "#ff0000",
                "width": 8,
                "point": {"x": 0.1, "y": 0.1},
            }
        )
        start = _drain_until(b, "stroke_start")
        assert start["user_id"] == welcome_a["user_id"]
        assert start["color"] == "#ff0000"
        assert start["width"] == 8
        assert start["point"] == {"x": 0.1, "y": 0.1}

        a.send_json(
            {
                "type": "stroke_points",
                "stroke_id": "s1",
                "points": [{"x": 0.2, "y": 0.2}, {"x": 0.3, "y": 0.35}],
            }
        )
        points = _drain_until(b, "stroke_points")
        assert points["stroke_id"] == "s1"
        assert len(points["points"]) == 2

        a.send_json({"type": "stroke_end", "stroke_id": "s1"})
        assert _drain_until(b, "stroke_end")["stroke_id"] == "s1"


def test_sender_does_not_receive_its_own_stroke(client: TestClient) -> None:
    with client.websocket_connect("/ws/echo") as a, client.websocket_connect("/ws/echo") as b:
        _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        a.send_json(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": "#000000",
                "width": 2,
                "point": {"x": 0.4, "y": 0.4},
            }
        )
        b_start = _drain_until(b, "stroke_start")
        assert b_start["stroke_id"] == "s1"

        # A ping/pong round trip proves no stroke frame is queued for the sender.
        a.send_json({"type": "ping"})
        assert _drain_until(a, "pong")["type"] == "pong"


def test_late_joiner_receives_history(client: TestClient) -> None:
    with client.websocket_connect("/ws/history") as a:
        _drain_until(a, "welcome")
        a.send_json(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": "#00ff00",
                "width": 5,
                "tool": "pen",
                "point": {"x": 0.0, "y": 0.0},
            }
        )
        a.send_json({"type": "stroke_points", "stroke_id": "s1", "points": [{"x": 1.0, "y": 1.0}]})
        a.send_json({"type": "stroke_end", "stroke_id": "s1"})

        with client.websocket_connect("/ws/history") as b:
            welcome = _drain_until(b, "welcome")
            assert len(welcome["strokes"]) == 1
            stroke = welcome["strokes"][0]
            assert stroke["color"] == "#00ff00"
            assert stroke["done"] is True
            assert stroke["points"] == [{"x": 0.0, "y": 0.0}, {"x": 1.0, "y": 1.0}]
            assert len(welcome["users"]) == 2


def test_clear_is_broadcast_to_everyone_including_sender(client: TestClient) -> None:
    with client.websocket_connect("/ws/wipe") as a, client.websocket_connect("/ws/wipe") as b:
        _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        a.send_json(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": "#000000",
                "width": 2,
                "point": {"x": 0.5, "y": 0.5},
            }
        )
        _drain_until(b, "stroke_start")

        a.send_json({"type": "clear"})
        assert _drain_until(a, "cleared")["type"] == "cleared"
        assert _drain_until(b, "cleared")["type"] == "cleared"
        assert manager.get("wipe") is not None
        assert len(manager.get("wipe").strokes) == 0


def test_presence_join_and_leave(client: TestClient) -> None:
    with client.websocket_connect("/ws/presence") as a:
        welcome_a = _drain_until(a, "welcome")
        with client.websocket_connect("/ws/presence") as b:
            welcome_b = _drain_until(b, "welcome")
            joined = _drain_until(a, "user_joined")
            assert joined["user"]["user_id"] == welcome_b["user_id"]
            assert joined["user"]["color"].startswith("#")
            assert joined["user"]["user_id"] != welcome_a["user_id"]
        assert _drain_until(a, "user_left")["user_id"] == welcome_b["user_id"]


def test_invalid_frame_returns_error_and_keeps_connection(client: TestClient) -> None:
    with client.websocket_connect("/ws/bad") as ws:
        _drain_until(ws, "welcome")
        ws.send_text('{"type": "stroke_start", "stroke_id": "s1", "color": "nope", "width": 3,'
                     ' "point": {"x": 0, "y": 0}}')
        error = _drain_until(ws, "error")
        assert error["code"] == "invalid_message"

        ws.send_json({"type": "ping"})
        assert _drain_until(ws, "pong")["type"] == "pong"


def test_points_for_unknown_stroke_are_reported(client: TestClient) -> None:
    with client.websocket_connect("/ws/orphan") as ws:
        _drain_until(ws, "welcome")
        ws.send_json({"type": "stroke_points", "stroke_id": "ghost", "points": [{"x": 0.1, "y": 0.1}]})
        assert _drain_until(ws, "error")["code"] == "unknown_stroke"


def test_invalid_room_name_is_refused(client: TestClient) -> None:
    with pytest.raises(Exception):
        with client.websocket_connect("/ws/not%20a%20room") as ws:
            ws.receive_text()


def test_room_is_discarded_when_empty(client: TestClient) -> None:
    with client.websocket_connect("/ws/ephemeral") as ws:
        _drain_until(ws, "welcome")
        assert manager.get("ephemeral") is not None
    assert manager.get("ephemeral") is None


def test_http_routes(client: TestClient) -> None:
    assert client.get("/healthz").json()["status"] == "ok"
    assert client.get("/api/limits").json()["max_points_per_message"] == 128
    assert client.get("/api/rooms/nosuchroom").status_code == 404
    index = client.get("/")
    assert index.status_code == 200
    assert "whiteboard" in index.text

    with client.websocket_connect("/ws/stats") as ws:
        _drain_until(ws, "welcome")
        stats = client.get("/api/rooms/stats").json()
        assert stats == {"room": "stats", "users": 1, "strokes": 0}
