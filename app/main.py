"""FastAPI application: static client, health/stats routes, and the board socket."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Final

from fastapi import FastAPI, HTTPException, Path as PathParam, WebSocket, WebSocketDisconnect, status
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ValidationError

from app import __version__
from app.config import Settings, get_settings
from app.protocol import (
    ClearBoard,
    ClientMessageAdapter,
    Cleared,
    ErrorMessage,
    Limits,
    Ping,
    Pong,
    RelayedStrokeEnd,
    RelayedStrokePoints,
    RelayedStrokeStart,
    RoomName,
    StrokeEnd,
    StrokePoints,
    StrokeStart,
    UserJoined,
    UserLeft,
    Welcome,
)
from app.rooms import Connection, Room, RoomManager
from app.store import StrokeStore, build_store

logger = logging.getLogger(__name__)

STATIC_DIR: Final[Path] = Path(__file__).parent / "static"


class RoomStats(BaseModel):
    """Counters for one board, live or merely stored."""

    room: str
    users: int
    strokes: int
    active: bool


class Health(BaseModel):
    status: str
    version: str
    rooms: int
    persistence: bool


def _valid_room_name(room_name: str) -> bool:
    return 1 <= len(room_name) <= 32 and all(ch.isalnum() or ch in "-_" for ch in room_name)


def create_app(settings: Settings | None = None, store: StrokeStore | None = None) -> FastAPI:
    """Build the application.

    Args:
        settings: Overrides the environment-derived configuration.
        store: Overrides the configured persistence backend; tests pass a
            temporary SQLite file or a null store here.
    """
    settings = settings or get_settings()
    store = store or build_store(
        enabled=settings.persistence_enabled, path=settings.database_path
    )
    manager = RoomManager(store=store, max_connections_per_room=settings.max_connections_per_room)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await store.connect()
        purged = await store.purge_older_than(settings.retention_days)
        if purged:
            logger.info("startup purge removed %d stale board(s)", purged)
        try:
            yield
        finally:
            await store.close()

    application = FastAPI(
        title="whiteboard-collab",
        version=__version__,
        summary="Real-time collaborative whiteboard over WebSockets.",
        lifespan=lifespan,
    )
    application.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
    application.state.settings = settings
    application.state.manager = manager
    application.state.store = store

    # -- HTTP ---------------------------------------------------------------
    @application.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        """Serve the whiteboard client."""
        return FileResponse(STATIC_DIR / "index.html")

    @application.get("/healthz", response_model=Health, tags=["ops"])
    async def healthz() -> Health:
        """Liveness probe."""
        return Health(
            status="ok",
            version=__version__,
            rooms=manager.room_count,
            persistence=settings.persistence_enabled,
        )

    @application.get("/api/rooms/{room_name}", response_model=RoomStats, tags=["rooms"])
    async def room_stats(room_name: Annotated[RoomName, PathParam()]) -> RoomStats:
        """Return counts for a board, whether it is live or only stored."""
        room = manager.get(room_name)
        if room is not None:
            return RoomStats(
                room=room_name, users=len(room.connections), strokes=len(room.strokes), active=True
            )
        stored = await manager.stored_stroke_count(room_name)
        if stored == 0:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="No such board")
        return RoomStats(room=room_name, users=0, strokes=stored, active=False)

    @application.get("/api/limits", response_model=Limits, tags=["rooms"])
    async def limits() -> Limits:
        """Expose the server-enforced protocol bounds."""
        return Limits()

    # -- WebSocket ----------------------------------------------------------
    async def handle_frame(room: Room, conn: Connection, raw: str) -> None:
        """Validate one inbound frame and fan out its effect."""
        try:
            message = ClientMessageAdapter.validate_json(raw)
        except ValidationError as exc:
            detail = exc.errors()[0].get("msg", "invalid message") if exc.errors() else "invalid"
            conn.enqueue(ErrorMessage(code="invalid_message", detail=str(detail)).model_dump_json())
            return

        match message:
            case StrokeStart():
                room.begin_stroke(
                    conn.user_id,
                    message.stroke_id,
                    message.color,
                    message.width,
                    message.tool,
                    message.point,
                )
                payload = RelayedStrokeStart(
                    user_id=conn.user_id,
                    stroke_id=message.stroke_id,
                    color=message.color,
                    width=message.width,
                    tool=message.tool,
                    point=message.point,
                ).model_dump_json()
                await manager.broadcast(room, payload, exclude=conn.user_id)

            case StrokePoints():
                if not room.extend_stroke(conn.user_id, message.stroke_id, message.points):
                    conn.enqueue(
                        ErrorMessage(
                            code="unknown_stroke", detail="stroke_points for an unknown stroke"
                        ).model_dump_json()
                    )
                    return
                payload = RelayedStrokePoints(
                    user_id=conn.user_id, stroke_id=message.stroke_id, points=message.points
                ).model_dump_json()
                await manager.broadcast(room, payload, exclude=conn.user_id)

            case StrokeEnd():
                stroke = room.end_stroke(conn.user_id, message.stroke_id)
                if stroke is None:
                    return
                payload = RelayedStrokeEnd(
                    user_id=conn.user_id, stroke_id=message.stroke_id
                ).model_dump_json()
                await manager.broadcast(room, payload, exclude=conn.user_id)
                # Write through only once a stroke is complete.
                await manager.persist(room.name, stroke)

            case ClearBoard():
                room.clear()
                await manager.forget(room.name)
                await manager.broadcast(room, Cleared(user_id=conn.user_id).model_dump_json())

            case Ping():
                conn.enqueue(Pong().model_dump_json())

    async def reader_loop(room: Room, conn: Connection) -> None:
        """Read frames until the socket closes, then release the writer task."""
        try:
            while True:
                raw = await conn.websocket.receive_text()
                await handle_frame(room, conn, raw)
        finally:
            conn.stop()

    @application.websocket("/ws/{room_name}")
    async def board_socket(websocket: WebSocket, room_name: str) -> None:
        """Join a board and exchange drawing events in real time."""
        if not _valid_room_name(room_name):
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Invalid room name")
            return
        if not settings.origin_allowed(websocket.headers.get("origin")):
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Origin not allowed")
            return
        if manager.get(room_name) is None and manager.room_count >= settings.max_rooms:
            await websocket.close(code=status.WS_1013_TRY_AGAIN_LATER, reason="Too many rooms")
            return

        await websocket.accept()
        joined = await manager.join(room_name, websocket)
        if joined is None:
            await websocket.close(code=status.WS_1013_TRY_AGAIN_LATER, reason="Room is full")
            return
        room, conn = joined

        try:
            await websocket.send_text(
                Welcome(
                    user_id=conn.user_id,
                    room=room_name,
                    users=room.members(),
                    strokes=room.history(),
                ).model_dump_json()
            )
            await manager.broadcast(
                room, UserJoined(user=conn.info).model_dump_json(), exclude=conn.user_id
            )

            async with asyncio.TaskGroup() as tg:
                tg.create_task(conn.writer_loop(), name=f"writer-{conn.user_id}")
                tg.create_task(reader_loop(room, conn), name=f"reader-{conn.user_id}")
        except* WebSocketDisconnect:
            logger.info("client %s disconnected from %s", conn.user_id, room_name)
        except* RuntimeError as group:
            # Starlette raises RuntimeError when sending on an already-closed socket.
            logger.info("socket closed for %s: %s", conn.user_id, group.exceptions[0])
        finally:
            await manager.leave(room_name, conn)
            if room.connections:
                await manager.broadcast(room, UserLeft(user_id=conn.user_id).model_dump_json())

    return application


app = create_app()

#: Convenience aliases for the default application.
settings: Settings = app.state.settings
manager: RoomManager = app.state.manager
