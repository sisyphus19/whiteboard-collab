"""Shared fixtures: every test gets its own throwaway database."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.rooms import RoomManager


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    """Settings pointing at a temporary SQLite file, with purging disabled."""
    return Settings(
        allowed_origins=[],
        max_connections_per_room=64,
        max_rooms=200,
        persistence_enabled=True,
        database_path=tmp_path / "whiteboard.db",
        retention_days=0.0,
    )


@pytest.fixture()
def client(settings: Settings) -> Iterator[TestClient]:
    """A running application backed by the temporary database."""
    with TestClient(create_app(settings)) as test_client:
        yield test_client


def manager_of(client: TestClient) -> RoomManager:
    """Return the room manager behind a test client."""
    return client.app.state.manager  # type: ignore[attr-defined, no-any-return]
