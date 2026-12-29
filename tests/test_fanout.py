"""Cross-process fan-out against a real Redis.

Two applications, each with its own ``RoomManager`` and bus instance, stand in
for two uvicorn workers.  They share one Redis and one SQLite file, exactly as
workers behind a load balancer would.  The whole module is skipped when no
``redis-server`` binary is available.
"""

from __future__ import annotations

import json
import shutil
import socket
import subprocess
import time
from collections.abc import Iterator
from dataclasses import replace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app

pytestmark = [
    pytest.mark.skipif(shutil.which("redis-server") is None, reason="redis-server not installed"),
    pytest.mark.timeout(60),
]


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture(scope="module")
def redis_url(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    """Run a throwaway Redis for the module."""
    port = _free_port()
    workdir = tmp_path_factory.mktemp("redis")
    process = subprocess.Popen(
        ["redis-server", "--port", str(port), "--save", "", "--appendonly", "no"],
        cwd=workdir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                break
        except OSError:
            time.sleep(0.1)
    else:  # pragma: no cover
        process.kill()
        pytest.fail("redis-server did not start")
    try:
        yield f"redis://127.0.0.1:{port}/0"
    finally:
        process.terminate()
        process.wait(timeout=10)


@pytest.fixture()
def workers(settings: Settings, redis_url: str) -> Iterator[tuple[TestClient, TestClient]]:
    """Two applications sharing one Redis and one database file."""
    shared = replace(settings, redis_url=redis_url)
    with TestClient(create_app(shared)) as one, TestClient(create_app(shared)) as two:
        yield one, two


def _drain_until(ws: Any, wanted: str, limit: int = 30) -> dict[str, Any]:
    for _ in range(limit):
        message = json.loads(ws.receive_text())
        if message["type"] == wanted:
            return message
    raise AssertionError(f"no {wanted!r} frame received")


def test_health_reports_redis_fanout(workers: tuple[TestClient, TestClient]) -> None:
    one, _ = workers
    assert one.get("/healthz").json()["fanout"] == "redis"


def test_a_stroke_crosses_workers(workers: tuple[TestClient, TestClient]) -> None:
    one, two = workers
    with one.websocket_connect("/ws/shared") as a, two.websocket_connect("/ws/shared") as b:
        welcome_a = _drain_until(a, "welcome")
        _drain_until(b, "welcome")

        a.send_json(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": "#ff8800",
                "width": 11,
                "tool": "pen",
                "point": {"x": 0.2, "y": 0.2},
            }
        )
        start = _drain_until(b, "stroke_start")
        assert start["user_id"] == welcome_a["user_id"]
        assert start["color"] == "#ff8800"
        assert start["width"] == 11

        a.send_json(
            {"type": "stroke_points", "stroke_id": "s1", "points": [{"x": 0.6, "y": 0.75}]}
        )
        assert _drain_until(b, "stroke_points")["points"] == [{"x": 0.6, "y": 0.75}]

        a.send_json({"type": "stroke_end", "stroke_id": "s1"})
        assert _drain_until(b, "stroke_end")["stroke_id"] == "s1"


def test_presence_spans_workers(workers: tuple[TestClient, TestClient]) -> None:
    one, two = workers
    with one.websocket_connect("/ws/presence") as a:
        welcome_a = _drain_until(a, "welcome")
        assert len(welcome_a["users"]) == 1

        with two.websocket_connect("/ws/presence") as b:
            welcome_b = _drain_until(b, "welcome")
            # The joiner on worker two sees the user on worker one.
            assert sorted(u["user_id"] for u in welcome_b["users"]) == sorted(
                [welcome_a["user_id"], welcome_b["user_id"]]
            )
            joined = _drain_until(a, "user_joined")
            assert joined["user"]["user_id"] == welcome_b["user_id"]
            assert one.get("/api/rooms/presence").json()["users"] == 2

        assert _drain_until(a, "user_left")["user_id"] == welcome_b["user_id"]


def test_a_worker_adopts_room_state_from_the_bus(workers: tuple[TestClient, TestClient]) -> None:
    """Worker two never saw the client draw, yet can replay the board."""
    one, two = workers
    with one.websocket_connect("/ws/adopt") as a, two.websocket_connect("/ws/adopt") as b:
        _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        a.send_json(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": "#00ccff",
                "width": 4,
                "point": {"x": 0.0, "y": 0.0},
            }
        )
        _drain_until(b, "stroke_start")
        a.send_json({"type": "stroke_points", "stroke_id": "s1", "points": [{"x": 1.0, "y": 1.0}]})
        _drain_until(b, "stroke_points")
        a.send_json({"type": "stroke_end", "stroke_id": "s1"})
        _drain_until(b, "stroke_end")

        # A third client lands on worker two and is served from its memory.
        with two.websocket_connect("/ws/adopt") as c:
            welcome = _drain_until(c, "welcome")
            assert len(welcome["strokes"]) == 1
            stroke = welcome["strokes"][0]
            assert stroke["color"] == "#00ccff"
            assert stroke["points"] == [{"x": 0.0, "y": 0.0}, {"x": 1.0, "y": 1.0}]
            assert len(welcome["users"]) == 3


def test_draw_order_agrees_across_workers(workers: tuple[TestClient, TestClient]) -> None:
    """Both workers assign the same seq, so replay order matches everywhere."""
    one, two = workers
    with one.websocket_connect("/ws/order") as a, two.websocket_connect("/ws/order") as b:
        _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        for index, (ws, peer) in enumerate(((a, b), (b, a), (a, b)), start=1):
            ws.send_json(
                {
                    "type": "stroke_start",
                    "stroke_id": f"s{index}",
                    "color": "#000000",
                    "width": 2,
                    "point": {"x": 0.1 * index, "y": 0.1},
                }
            )
            _drain_until(peer, "stroke_start")
            ws.send_json({"type": "stroke_end", "stroke_id": f"s{index}"})
            _drain_until(peer, "stroke_end")

        room_one = one.app.state.manager.get("order")  # type: ignore[attr-defined]
        room_two = two.app.state.manager.get("order")  # type: ignore[attr-defined]
        assert [s.seq for s in room_one.history()] == [1, 2, 3]
        assert [s.stroke_id for s in room_one.history()] == [
            s.stroke_id for s in room_two.history()
        ]


def test_clear_crosses_workers(workers: tuple[TestClient, TestClient]) -> None:
    one, two = workers
    with one.websocket_connect("/ws/wipe") as a, two.websocket_connect("/ws/wipe") as b:
        _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        a.send_json(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": "#000000",
                "width": 3,
                "point": {"x": 0.5, "y": 0.5},
            }
        )
        _drain_until(b, "stroke_start")
        a.send_json({"type": "stroke_end", "stroke_id": "s1"})
        _drain_until(b, "stroke_end")

        a.send_json({"type": "clear"})
        assert _drain_until(b, "cleared")["type"] == "cleared"
        room_two = two.app.state.manager.get("wipe")  # type: ignore[attr-defined]
        assert room_two.history() == []


def test_traffic_for_another_board_is_not_delivered(
    workers: tuple[TestClient, TestClient]
) -> None:
    """Worker two hosts only its own board, so it ignores the other's frames."""
    one, two = workers
    with one.websocket_connect("/ws/alpha") as a, two.websocket_connect("/ws/beta") as b:
        _drain_until(a, "welcome")
        _drain_until(b, "welcome")
        a.send_json(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": "#000000",
                "width": 3,
                "point": {"x": 0.5, "y": 0.5},
            }
        )
        a.send_json({"type": "stroke_end", "stroke_id": "s1"})
        time.sleep(0.5)
        b.send_json({"type": "ping"})
        # The only frame waiting for b is its own pong: alpha's stroke never came.
        assert json.loads(b.receive_text())["type"] == "pong"
        assert two.app.state.manager.get("beta").history() == []  # type: ignore[attr-defined]


def test_undo_crosses_workers_and_stays_scoped(workers: tuple[TestClient, TestClient]) -> None:
    """A undoes on worker one; worker two drops the stroke but keeps B's."""
    one, two = workers
    with one.websocket_connect("/ws/undo") as a, two.websocket_connect("/ws/undo") as b:
        welcome_a = _drain_until(a, "welcome")
        _drain_until(b, "welcome")

        for ws, stroke_id in ((a, "from-a"), (b, "from-b")):
            ws.send_json(
                {
                    "type": "stroke_start",
                    "stroke_id": stroke_id,
                    "color": "#334455",
                    "width": 3,
                    "point": {"x": 0.3, "y": 0.3},
                }
            )
            ws.send_json({"type": "stroke_end", "stroke_id": stroke_id})
        _drain_until(a, "stroke_end")
        _drain_until(b, "stroke_end")

        a.send_json({"type": "undo"})
        undone = _drain_until(b, "undone")
        assert undone["stroke_id"] == "from-a"
        assert undone["user_id"] == welcome_a["user_id"]
        # The sender is told as well, so clear its own confirmation first.
        assert _drain_until(a, "undone")["stroke_id"] == "from-a"

        room_two = two.app.state.manager.get("undo")  # type: ignore[attr-defined]
        assert [s.stroke_id for s in room_two.history()] == ["from-b"]

        # B pressing undo takes back B's stroke, never A's.
        b.send_json({"type": "undo"})
        assert _drain_until(a, "undone")["stroke_id"] == "from-b"

        a.send_json({"type": "redo"})
        assert _drain_until(b, "redone")["stroke_id"] == "from-a"
        assert [s.stroke_id for s in room_two.history()] == ["from-a"]
