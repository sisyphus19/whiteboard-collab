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
