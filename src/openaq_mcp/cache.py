"""Thread-safe SQLite caching for equivalent OpenAQ API responses."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any


def default_cache_path() -> Path:
    """Return the configured cache path or the default user-cache path."""
    configured = os.getenv("OPENAQ_MCP_CACHE_PATH")
    if configured:
        return Path(configured).expanduser()
    return Path.home() / ".cache" / "openaq-mcp" / "cache.sqlite3"


class ResponseCache:
    """Store JSON API responses with explicit expiration timestamps."""

    def __init__(self, path: Path | None = None) -> None:
        """Open or create the cache database and response table."""
        self.path = path or default_cache_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS responses (
                    key TEXT PRIMARY KEY,
                    response_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL
                )
                """
            )

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path, timeout=5)

    def get(self, key: str, now: datetime | None = None) -> dict[str, Any] | None:
        """Return a live cached response and remove it after expiration."""
        current = now or datetime.now(UTC)
        with self._lock, self._connect() as connection:
            row = connection.execute(
                "SELECT response_json, expires_at FROM responses WHERE key = ?", (key,)
            ).fetchone()
            if row is None:
                return None
            expires_at = datetime.fromisoformat(row[1])
            if expires_at <= current:
                connection.execute("DELETE FROM responses WHERE key = ?", (key,))
                return None
            return json.loads(row[0])

    def put(
        self,
        key: str,
        value: dict[str, Any],
        ttl: timedelta,
        now: datetime | None = None,
    ) -> None:
        """Insert or replace a JSON response with the requested time to live."""
        created_at = now or datetime.now(UTC)
        expires_at = created_at + ttl
        payload = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        with self._lock, self._connect() as connection:
            connection.execute(
                """
                INSERT INTO responses(key, response_json, created_at, expires_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    response_json = excluded.response_json,
                    created_at = excluded.created_at,
                    expires_at = excluded.expires_at
                """,
                (key, payload, created_at.isoformat(), expires_at.isoformat()),
            )

    def prune_expired(self, now: datetime | None = None) -> int:
        """Delete expired cache entries and return the number of rows removed."""
        current = now or datetime.now(UTC)
        with self._lock, self._connect() as connection:
            cursor = connection.execute(
                "DELETE FROM responses WHERE expires_at <= ?", (current.isoformat(),)
            )
            return cursor.rowcount

    def get_or_set(
        self,
        key: str,
        ttl: timedelta,
        loader: Callable[[], dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        """Return a cached value or load and store it.

        The Boolean is true for a cache hit. Callers use it to report actual
        upstream request counts.
        """
        cached = self.get(key)
        if cached is not None:
            return cached, True
        value = loader()
        self.put(key, value, ttl)
        return value, False
