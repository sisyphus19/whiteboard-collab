"""Runtime configuration, read from the environment.

Nothing here is secret, but keeping it out of module bodies means deployments
can be retuned without editing code.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_list(name: str) -> list[str]:
    raw = os.environ.get(name, "")
    return [item.strip() for item in raw.split(",") if item.strip()]


@dataclass(slots=True, frozen=True)
class Settings:
    """Application settings.

    Attributes:
        allowed_origins: Origins permitted to open a WebSocket.  Empty means
            "allow any", which is fine for local development but should be set
            in production to prevent cross-site WebSocket hijacking.
        max_connections_per_room: Hard cap on participants per board.
        max_rooms: Hard cap on simultaneously live boards.
        persistence_enabled: When false, boards are ephemeral as before.
        database_path: SQLite file holding finished strokes.
        retention_days: Boards untouched for this long are purged at startup.
            Zero or less disables purging.
        redis_url: Redis connection for cross-process fan-out.  Empty keeps the
            single-process bus, where each worker holds its own boards.
    """

    allowed_origins: list[str] = field(default_factory=lambda: _env_list("WHITEBOARD_ALLOWED_ORIGINS"))
    max_connections_per_room: int = field(
        default_factory=lambda: _env_int("WHITEBOARD_MAX_CONNECTIONS_PER_ROOM", 64)
    )
    max_rooms: int = field(default_factory=lambda: _env_int("WHITEBOARD_MAX_ROOMS", 200))
    persistence_enabled: bool = field(
        default_factory=lambda: _env_bool("WHITEBOARD_PERSISTENCE", True)
    )
    database_path: Path = field(
        default_factory=lambda: Path(os.environ.get("WHITEBOARD_DB_PATH", "whiteboard.db"))
    )
    retention_days: float = field(
        default_factory=lambda: _env_float("WHITEBOARD_RETENTION_DAYS", 30.0)
    )
    redis_url: str = field(default_factory=lambda: os.environ.get("WHITEBOARD_REDIS_URL", ""))

    def origin_allowed(self, origin: str | None) -> bool:
        """Return whether a WebSocket handshake ``Origin`` is acceptable."""
        if not self.allowed_origins:
            return True
        if origin is None:
            return False
        return origin.rstrip("/") in {o.rstrip("/") for o in self.allowed_origins}


def get_settings() -> Settings:
    """Build settings from the current environment."""
    return Settings()
