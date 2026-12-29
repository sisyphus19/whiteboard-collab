"""Unit tests for the fan-out bus, driven against an in-memory Redis."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import TypeVar

import fakeredis
import pytest

from app.bus import Envelope, LocalMessageBus, RedisMessageBus
from app.protocol import UserInfo

T = TypeVar("T")


def run(coro_factory: Callable[[], Awaitable[T]]) -> T:
    return asyncio.run(coro_factory())


def _pair() -> tuple[RedisMessageBus, RedisMessageBus]:
    """Two buses on one shared fake Redis — stand-ins for two workers."""
    server = fakeredis.FakeServer()
    make = lambda: fakeredis.aioredis.FakeRedis(server=server, decode_responses=True)  # noqa: E731
    return RedisMessageBus("redis://fake", client=make()), RedisMessageBus(
        "redis://fake", client=make()
    )


async def _wait_for(predicate: Callable[[], bool], timeout: float = 3.0) -> bool:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return False


def test_envelope_round_trip() -> None:
    envelope = Envelope(origin="abc", room="main", payload='{"type":"pong"}', exclude="u1", seq=4)
    assert Envelope.model_validate_json(envelope.model_dump_json()) == envelope


def test_local_bus_is_inert() -> None:
    bus = LocalMessageBus()

    async def scenario() -> list[UserInfo]:
        await bus.connect()
        await bus.listen("room")
        await bus.register_user("room", UserInfo(user_id="u1", name="A", color="#ffffff"))
        await bus.publish(Envelope(origin=bus.instance_id, room="room", payload="{}"))
        members = await bus.members("room")
        await bus.close()
        return members

    assert run(scenario) == []
    assert LocalMessageBus().distributed is False


def test_a_published_frame_reaches_the_other_worker() -> None:
    async def scenario() -> list[Envelope]:
        alpha, beta = _pair()
        received: list[Envelope] = []

        async def handler(envelope: Envelope) -> None:
            received.append(envelope)

        await alpha.connect()
        await beta.connect()
        await beta.subscribe(handler)
        await beta.listen("shared")
        await alpha.listen("shared")
        await alpha.publish(
            Envelope(origin=alpha.instance_id, room="shared", payload='{"type":"cleared"}', seq=3)
        )
        await _wait_for(lambda: bool(received))
        await alpha.close()
        await beta.close()
        return received

    received = run(scenario)
    assert len(received) == 1
    assert received[0].room == "shared"
    assert received[0].seq == 3


def test_a_worker_does_not_receive_its_own_frames() -> None:
    async def scenario() -> list[Envelope]:
        alpha, beta = _pair()
        received: list[Envelope] = []

        async def handler(envelope: Envelope) -> None:
            received.append(envelope)

        await alpha.connect()
        await beta.connect()
        await alpha.subscribe(handler)
        await alpha.listen("echo")
        await beta.listen("echo")
        await alpha.publish(Envelope(origin=alpha.instance_id, room="echo", payload="{}"))
        await asyncio.sleep(0.3)
        await alpha.close()
        await beta.close()
        return received

    assert run(scenario) == []


def test_frames_for_unhosted_rooms_are_not_delivered() -> None:
    """A worker only subscribes to the boards it actually hosts."""

    async def scenario() -> list[Envelope]:
        alpha, beta = _pair()
        received: list[Envelope] = []

        async def handler(envelope: Envelope) -> None:
            received.append(envelope)

        await alpha.connect()
        await beta.connect()
        await beta.subscribe(handler)
        await beta.listen("mine")
        await alpha.publish(Envelope(origin=alpha.instance_id, room="theirs", payload="{}"))
        await asyncio.sleep(0.3)
        await alpha.close()
        await beta.close()
        return received

    assert run(scenario) == []


def test_unlisten_stops_delivery() -> None:
    async def scenario() -> list[Envelope]:
        alpha, beta = _pair()
        received: list[Envelope] = []

        async def handler(envelope: Envelope) -> None:
            received.append(envelope)

        await alpha.connect()
        await beta.connect()
        await beta.subscribe(handler)
        await beta.listen("room")
        await beta.unlisten("room")
        await asyncio.sleep(0.1)
        await alpha.publish(Envelope(origin=alpha.instance_id, room="room", payload="{}"))
        await asyncio.sleep(0.3)
        await alpha.close()
        await beta.close()
        return received

    assert run(scenario) == []


def test_presence_is_shared_between_workers() -> None:
    async def scenario() -> tuple[list[str], list[str]]:
        alpha, beta = _pair()
        await alpha.connect()
        await beta.connect()
        await alpha.register_user("room", UserInfo(user_id="u1", name="A", color="#111111"))
        await beta.register_user("room", UserInfo(user_id="u2", name="B", color="#222222"))
        both = sorted(user.user_id for user in await beta.members("room"))
        await alpha.unregister_user("room", "u1")
        after = sorted(user.user_id for user in await beta.members("room"))
        await alpha.close()
        await beta.close()
        return both, after

    assert run(scenario) == (["u1", "u2"], ["u2"])


def test_users_of_a_dead_worker_are_evicted() -> None:
    """A worker that crashes leaves presence entries; its heartbeat expires."""

    async def scenario() -> tuple[int, int]:
        alpha, beta = _pair()
        await alpha.connect()
        await beta.connect()
        await alpha.register_user("room", UserInfo(user_id="u1", name="A", color="#111111"))
        await beta.register_user("room", UserInfo(user_id="u2", name="B", color="#222222"))
        before = len(await beta.members("room"))
        # Simulate alpha dying without cleanup: drop its liveness key only.
        await beta.redis.delete(alpha.alive_key(alpha.instance_id))
        after = len(await beta.members("room"))
        await alpha.close()
        await beta.close()
        return before, after

    assert run(scenario) == (2, 1)


def test_use_before_connect_is_an_error() -> None:
    bus = RedisMessageBus("redis://fake")
    with pytest.raises(RuntimeError):
        run(lambda: bus.members("room"))


# ---------------------------------------------------------------------------
# redis is an optional dependency


#: Blocks the redis package, then imports the app the way uvicorn does.
#: Run in a subprocess because the package is installed in this environment
#: (fakeredis depends on it), so the import has to be prevented, not uninstalled.
_IMPORT_WITHOUT_REDIS = """
import sys


class _NoRedis:
    def find_spec(self, name, path=None, target=None):
        if name == "redis" or name.startswith("redis."):
            raise ModuleNotFoundError("No module named 'redis'")
        return None


sys.meta_path.insert(0, _NoRedis())
for module in [m for m in sys.modules if m == "redis" or m.startswith("redis.")]:
    del sys.modules[module]

import app.main  # noqa: F401
from app.bus import build_bus

assert type(build_bus("")).__name__ == "LocalMessageBus"
print("imported without redis")
"""


def test_app_imports_without_the_redis_package() -> None:
    """A single-process run must not need redis installed.

    requirements.txt deliberately leaves redis out, so importing it at module
    level stopped the app from starting at all for anyone who installed only
    the listed dependencies.
    """
    import subprocess
    import sys
    from pathlib import Path

    result = subprocess.run(
        [sys.executable, "-c", _IMPORT_WITHOUT_REDIS],
        cwd=Path(__file__).resolve().parent.parent,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert "imported without redis" in result.stdout


def test_redis_bus_explains_the_missing_package() -> None:
    """Setting the URL without the package gives advice, not an import error."""
    import subprocess
    import sys
    from pathlib import Path

    script = _IMPORT_WITHOUT_REDIS.replace(
        'print("imported without redis")',
        """
import asyncio

try:
    asyncio.run(build_bus("redis://localhost:6379/0").connect())
except RuntimeError as exc:
    print(exc)
""",
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parent.parent,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert "pip install redis" in result.stdout
