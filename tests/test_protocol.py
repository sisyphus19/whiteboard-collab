"""Validation tests for the wire protocol."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.protocol import (
    MAX_POINTS_PER_MESSAGE,
    ClientMessageAdapter,
    Point,
    StrokePoints,
    StrokeStart,
)


def test_stroke_start_round_trip() -> None:
    message = ClientMessageAdapter.validate_python(
        {
            "type": "stroke_start",
            "stroke_id": "abc-123",
            "color": "#ff0000",
            "width": 4,
            "point": {"x": 0.5, "y": 0.25},
        }
    )
    assert isinstance(message, StrokeStart)
    assert message.tool == "pen"
    assert message.point.x == 0.5


@pytest.mark.parametrize("color", ["#fff", "#FFFFFF", "#0a1b2c"])
def test_accepts_valid_colors(color: str) -> None:
    message = ClientMessageAdapter.validate_python(
        {
            "type": "stroke_start",
            "stroke_id": "s1",
            "color": color,
            "width": 1,
            "point": {"x": 0, "y": 0},
        }
    )
    assert isinstance(message, StrokeStart)


@pytest.mark.parametrize("color", ["red", "#ggg", "#12345", "", "#1234567"])
def test_rejects_invalid_colors(color: str) -> None:
    with pytest.raises(ValidationError):
        ClientMessageAdapter.validate_python(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": color,
                "width": 1,
                "point": {"x": 0, "y": 0},
            }
        )


@pytest.mark.parametrize("width", [0, -3, 65, 1000])
def test_rejects_out_of_range_width(width: int) -> None:
    with pytest.raises(ValidationError):
        ClientMessageAdapter.validate_python(
            {
                "type": "stroke_start",
                "stroke_id": "s1",
                "color": "#000000",
                "width": width,
                "point": {"x": 0, "y": 0},
            }
        )


@pytest.mark.parametrize("stroke_id", ["", "a" * 65, "has space", "semi;colon"])
def test_rejects_bad_stroke_ids(stroke_id: str) -> None:
    with pytest.raises(ValidationError):
        ClientMessageAdapter.validate_python({"type": "stroke_end", "stroke_id": stroke_id})


def test_clamps_out_of_range_coordinates() -> None:
    point = Point(x=-4.2, y=11.0)
    assert (point.x, point.y) == (0.0, 1.0)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_rejects_non_finite_coordinates(bad: float) -> None:
    with pytest.raises(ValidationError):
        Point(x=bad, y=0.0)


def test_rejects_too_many_points() -> None:
    points = [{"x": 0.1, "y": 0.1}] * (MAX_POINTS_PER_MESSAGE + 1)
    with pytest.raises(ValidationError):
        ClientMessageAdapter.validate_python(
            {"type": "stroke_points", "stroke_id": "s1", "points": points}
        )


def test_rejects_empty_point_list() -> None:
    with pytest.raises(ValidationError):
        ClientMessageAdapter.validate_python(
            {"type": "stroke_points", "stroke_id": "s1", "points": []}
        )


def test_accepts_max_points() -> None:
    points = [{"x": 0.1, "y": 0.1}] * MAX_POINTS_PER_MESSAGE
    message = ClientMessageAdapter.validate_python(
        {"type": "stroke_points", "stroke_id": "s1", "points": points}
    )
    assert isinstance(message, StrokePoints)
    assert len(message.points) == MAX_POINTS_PER_MESSAGE


def test_rejects_unknown_message_type() -> None:
    with pytest.raises(ValidationError):
        ClientMessageAdapter.validate_python({"type": "drop_database"})


def test_rejects_extra_fields() -> None:
    with pytest.raises(ValidationError):
        ClientMessageAdapter.validate_python(
            {"type": "clear", "sudo": True}
        )


def test_rejects_malformed_json() -> None:
    with pytest.raises(ValidationError):
        ClientMessageAdapter.validate_json("{not json")
