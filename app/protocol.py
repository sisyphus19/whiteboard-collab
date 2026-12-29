"""Wire protocol for the collaborative whiteboard.

Every frame exchanged over the WebSocket is a JSON object carrying a ``type``
discriminator.  Inbound frames are validated by :data:`ClientMessageAdapter`
before the server acts on them, so a malformed or hostile client cannot put the
room into an invalid state.

Coordinates are normalised to the unit square (``0.0``-``1.0``) so that clients
with differently sized canvases agree on where a point is.
"""

from __future__ import annotations

from typing import Annotated, Literal, TypeAlias, Union

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, TypeAdapter, field_validator

# --- Limits -----------------------------------------------------------------
# Bounds exist to keep a single client from exhausting server memory.
MAX_POINTS_PER_MESSAGE = 128
MAX_POINTS_PER_STROKE = 4096
MAX_STROKES_PER_ROOM = 2048
MIN_WIDTH = 1
MAX_WIDTH = 64

# --- Constrained primitives -------------------------------------------------
HexColor: TypeAlias = Annotated[
    str, StringConstraints(pattern=r"^#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6})$")
]
StrokeId: TypeAlias = Annotated[
    str, StringConstraints(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
]
RoomName: TypeAlias = Annotated[
    str, StringConstraints(min_length=1, max_length=32, pattern=r"^[A-Za-z0-9_-]+$")
]
Width: TypeAlias = Annotated[int, Field(ge=MIN_WIDTH, le=MAX_WIDTH)]
Coord: TypeAlias = Annotated[float, Field(allow_inf_nan=False)]
Tool: TypeAlias = Literal["pen", "eraser"]


class Point(BaseModel):
    """A single normalised canvas coordinate.

    Out-of-range values are clamped rather than rejected: a pointer dragged past
    the edge of the canvas is ordinary user behaviour, not a protocol error.
    """

    model_config = ConfigDict(extra="forbid")

    x: Coord
    y: Coord

    @field_validator("x", "y")
    @classmethod
    def _clamp_to_unit_square(cls, value: float) -> float:
        return min(1.0, max(0.0, value))


# --- Client -> server -------------------------------------------------------
class _ClientFrame(BaseModel):
    """Base for inbound frames; unknown fields are rejected outright."""

    model_config = ConfigDict(extra="forbid")


class StrokeStart(_ClientFrame):
    """Begin a new stroke. ``stroke_id`` is unique per sender, not globally."""

    type: Literal["stroke_start"]
    stroke_id: StrokeId
    color: HexColor
    width: Width
    tool: Tool = "pen"
    point: Point


class StrokePoints(_ClientFrame):
    """Append points to an in-flight stroke."""

    type: Literal["stroke_points"]
    stroke_id: StrokeId
    points: Annotated[list[Point], Field(min_length=1, max_length=MAX_POINTS_PER_MESSAGE)]


class StrokeEnd(_ClientFrame):
    """Mark a stroke finished; no further points are accepted for it."""

    type: Literal["stroke_end"]
    stroke_id: StrokeId


class ClearBoard(_ClientFrame):
    """Erase the whole board for everyone in the room."""

    type: Literal["clear"]


class Undo(_ClientFrame):
    """Take back the sender's own most recent stroke.

    The frame carries no stroke id: the server picks the stroke from the
    sending connection, so a client cannot undo anybody else's work.
    """

    type: Literal["undo"]


class Redo(_ClientFrame):
    """Put back the sender's own most recently undone stroke."""

    type: Literal["redo"]


class Ping(_ClientFrame):
    """Liveness probe; answered with :class:`Pong`."""

    type: Literal["ping"]


ClientMessage: TypeAlias = Annotated[
    Union[StrokeStart, StrokePoints, StrokeEnd, ClearBoard, Undo, Redo, Ping],
    Field(discriminator="type"),
]

ClientMessageAdapter: TypeAdapter[ClientMessage] = TypeAdapter(ClientMessage)


# --- Server -> client -------------------------------------------------------
class UserInfo(BaseModel):
    """Public identity of a connected participant."""

    user_id: str
    name: str
    color: HexColor


class StrokeData(BaseModel):
    """A stroke as replayed to a late joiner.

    ``seq`` is the board-wide draw order.  It is excluded from serialisation:
    clients replay strokes in array order and never see it, but the store needs
    it to reproduce that order across restarts, including for strokes that were
    started before, yet finished after, another.
    """

    stroke_id: str
    user_id: str
    color: HexColor
    width: int
    tool: Tool
    points: list[Point]
    done: bool = False
    seq: int = Field(default=0, exclude=True)
    #: Taken back by its author. Excluded from serialisation: undone strokes
    #: are left out of history rather than sent and filtered by the client.
    undone: bool = Field(default=False, exclude=True)


class Limits(BaseModel):
    """Server-enforced bounds, sent so the client can self-police."""

    max_points_per_message: int = MAX_POINTS_PER_MESSAGE
    max_points_per_stroke: int = MAX_POINTS_PER_STROKE
    min_width: int = MIN_WIDTH
    max_width: int = MAX_WIDTH


class Welcome(BaseModel):
    """First frame sent to a new connection: identity plus full board state."""

    type: Literal["welcome"] = "welcome"
    user_id: str
    room: str
    users: list[UserInfo]
    strokes: list[StrokeData]
    limits: Limits = Field(default_factory=Limits)


class UserJoined(BaseModel):
    type: Literal["user_joined"] = "user_joined"
    user: UserInfo


class UserLeft(BaseModel):
    type: Literal["user_left"] = "user_left"
    user_id: str


class RelayedStrokeStart(BaseModel):
    type: Literal["stroke_start"] = "stroke_start"
    user_id: str
    stroke_id: str
    color: HexColor
    width: int
    tool: Tool
    point: Point


class RelayedStrokePoints(BaseModel):
    type: Literal["stroke_points"] = "stroke_points"
    user_id: str
    stroke_id: str
    points: list[Point]


class RelayedStrokeEnd(BaseModel):
    type: Literal["stroke_end"] = "stroke_end"
    user_id: str
    stroke_id: str


class Cleared(BaseModel):
    type: Literal["cleared"] = "cleared"
    user_id: str


class Undone(BaseModel):
    """A stroke was taken back by its author; stop drawing it."""

    type: Literal["undone"] = "undone"
    user_id: str
    stroke_id: str


class Redone(BaseModel):
    """A stroke was put back by its author; draw it again."""

    type: Literal["redone"] = "redone"
    user_id: str
    stroke_id: str


class Pong(BaseModel):
    type: Literal["pong"] = "pong"


class ErrorMessage(BaseModel):
    """Non-fatal protocol complaint; the connection stays open."""

    type: Literal["error"] = "error"
    code: Literal["invalid_message", "unknown_stroke", "too_many_points", "rate_limited"]
    detail: str
