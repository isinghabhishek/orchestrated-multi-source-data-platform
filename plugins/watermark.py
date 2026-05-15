"""
WatermarkStore — persistent store for incremental extraction watermarks.

Tracks the last-extracted value (timestamp, offset, or cursor) for each
source, enabling incremental extraction to resume from where it left off.

Requirements: 3.1, 3.2, 3.3, 3.4, 3.5
"""
from __future__ import annotations

import json
import logging
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from plugins.models import WatermarkState

logger = logging.getLogger(__name__)


class WatermarkStore:
    """
    Thread-safe SQLite-backed store for incremental extraction watermarks.

    INVARIANTS:
      - get() returns None if no watermark exists for source_id (first run)
      - update() is atomic — partial updates never occur
      - watermark values are JSON-serialized for type flexibility
      - extraction_count is incremented on every successful update

    Requirements: 3.1, 3.2, 3.3, 3.4, 3.5
    """

    CREATE_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS watermarks (
        source_id        TEXT PRIMARY KEY,
        last_value       TEXT NOT NULL,
        last_updated     TEXT NOT NULL,
        extraction_count INTEGER NOT NULL DEFAULT 0
    );
    """

    def __init__(self, db_path: str | Path = ":memory:"):
        """
        Args:
            db_path: Path to SQLite database file, or ':memory:' for in-memory store.
        """
        self._db_path = str(db_path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute(self.CREATE_TABLE_SQL)
            self._conn.commit()

    @contextmanager
    def _transaction(self):
        """Context manager for atomic transactions with rollback on error."""
        with self._lock:
            try:
                yield self._conn
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def get(self, source_id: str) -> WatermarkState | None:
        """
        Return the stored WatermarkState for source_id, or None if no prior run.

        POSTCONDITIONS:
          - Returns None if source_id has never been extracted (first run)
          - Returns WatermarkState with last_value, last_updated, extraction_count

        Requirements: 3.1, 3.5
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM watermarks WHERE source_id = ?",
                (source_id,)
            ).fetchone()

        if row is None:
            return None

        return WatermarkState(
            source_id=row["source_id"],
            last_value=json.loads(row["last_value"]),
            last_updated=datetime.fromisoformat(row["last_updated"]),
            extraction_count=row["extraction_count"],
        )

    def update(self, source_id: str, new_value: Any) -> WatermarkState:
        """
        Atomically update the watermark for source_id to new_value.

        Increments extraction_count on each call.

        PRECONDITIONS:
          - new_value must be JSON-serializable

        POSTCONDITIONS:
          - Watermark for source_id is updated to new_value
          - extraction_count is incremented by 1
          - last_updated is set to current UTC time
          - Returns the new WatermarkState

        Requirements: 3.2, 3.3
        """
        now = datetime.now(timezone.utc)

        # Read current count and write new value atomically under a single lock
        with self._transaction() as conn:
            existing = conn.execute(
                "SELECT extraction_count FROM watermarks WHERE source_id = ?",
                (source_id,)
            ).fetchone()

            current_count = existing["extraction_count"] if existing else 0
            new_count = current_count + 1

            conn.execute(
                """
                INSERT INTO watermarks (source_id, last_value, last_updated, extraction_count)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(source_id) DO UPDATE SET
                    last_value = excluded.last_value,
                    last_updated = excluded.last_updated,
                    extraction_count = excluded.extraction_count
                """,
                (
                    source_id,
                    json.dumps(new_value, default=str),
                    now.isoformat(),
                    new_count,
                ),
            )

        logger.debug(
            "Updated watermark for '%s': %s -> %s (count=%d)",
            source_id, current_count if existing else None, new_value, new_count
        )

        return WatermarkState(
            source_id=source_id,
            last_value=new_value,
            last_updated=now,
            extraction_count=new_count,
        )

    def delete(self, source_id: str) -> bool:
        """
        Delete the watermark for source_id. Returns True if a row was deleted.
        Useful for forcing a full reload on next run.
        """
        with self._transaction() as conn:
            cursor = conn.execute(
                "DELETE FROM watermarks WHERE source_id = ?",
                (source_id,)
            )
        deleted = cursor.rowcount > 0
        if deleted:
            logger.info("Deleted watermark for source '%s'", source_id)
        return deleted

    def list_sources(self) -> list[str]:
        """Return all source_ids that have stored watermarks."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT source_id FROM watermarks ORDER BY source_id"
            ).fetchall()
        return [row["source_id"] for row in rows]

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        self._conn.close()
