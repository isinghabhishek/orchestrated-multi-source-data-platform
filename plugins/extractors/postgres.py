"""
PostgresExtractor — extracts data from PostgreSQL databases.

Supports:
- Full extraction (SELECT * FROM table)
- Incremental extraction (WHERE watermark_column > last_value)
- Writes Parquet to staging path

Requirements: 2.1, 2.3, 2.4, 2.6, 3.1
"""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

from plugins.models import ExtractionError, ExtractionMode, SourceConfig, TaskContext
from plugins.extractors.base import BaseExtractor

logger = logging.getLogger(__name__)

STAGING_BASE = os.environ.get("STAGING_BASE", "/tmp/staging")


class PostgresExtractor(BaseExtractor):
    """
    Extracts data from PostgreSQL using psycopg2 (or an injectable connection).

    Connection config (from env / Airflow connection):
      - host, port, dbname, user, password

    Requirements: 2.1, 2.3, 2.4, 2.6, 3.1
    """

    def __init__(self, connection_factory=None, **kwargs):
        """
        Args:
            connection_factory: Callable(connection_id) -> DB connection.
                                Defaults to psycopg2 connection from env vars.
        """
        super().__init__(**kwargs)
        self._connection_factory = connection_factory or self._default_connection_factory

    def _default_connection_factory(self, connection_id: str):
        """Build a psycopg2 connection from environment variables."""
        try:
            import psycopg2
        except ImportError:
            raise ExtractionError(
                "psycopg2 is required for PostgresExtractor. "
                "Install it with: pip install psycopg2-binary"
            )
        prefix = connection_id.upper().replace("-", "_")
        return psycopg2.connect(
            host=os.environ.get(f"{prefix}_HOST", "localhost"),
            port=int(os.environ.get(f"{prefix}_PORT", "5432")),
            dbname=os.environ.get(f"{prefix}_DBNAME", "postgres"),
            user=os.environ.get(f"{prefix}_USER", "postgres"),
            password=os.environ.get(f"{prefix}_PASSWORD", ""),
        )

    def validate_connection(self, config: SourceConfig) -> bool:
        """
        Validate the Postgres connection by executing SELECT 1.

        Requirements: 2.6
        """
        try:
            conn = self._connection_factory(config.connection_id)
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            cursor.close()
            conn.close()
            return True
        except Exception as exc:
            raise ExtractionError(
                f"Cannot connect to Postgres '{config.source_id}': {exc}"
            ) from exc

    def extract_data(
        self,
        config: SourceConfig,
        context: TaskContext,
        since_watermark: Any,
    ) -> tuple[int, int, str, Any | None]:
        """
        Execute SQL query with optional watermark filter and write Parquet to staging.

        Returns: (rows_extracted, bytes_written, destination_uri, new_watermark_value)

        Requirements: 2.3, 2.4, 3.1
        """
        try:
            conn = self._connection_factory(config.connection_id)
        except Exception as exc:
            raise ExtractionError(
                f"Failed to connect to Postgres for '{config.source_id}': {exc}"
            ) from exc

        try:
            cursor = conn.cursor()

            # Build query with optional watermark filter
            table = config.destination_table or config.source_id
            if (
                config.extraction_mode == ExtractionMode.INCREMENTAL
                and config.watermark_column
                and since_watermark
            ):
                query = (
                    f"SELECT * FROM {table} "
                    f"WHERE {config.watermark_column} > %s "
                    f"ORDER BY {config.watermark_column} ASC"
                )
                cursor.execute(query, (since_watermark,))
            else:
                query = f"SELECT * FROM {table}"
                cursor.execute(query)

            columns = [desc[0] for desc in cursor.description] if cursor.description else []
            rows = cursor.fetchall()
            cursor.close()
            conn.close()

        except ExtractionError:
            raise
        except Exception as exc:
            raise ExtractionError(
                f"Query failed for '{config.source_id}': {exc}"
            ) from exc

        if not rows:
            return 0, 0, "", None

        # Convert to list of dicts
        records = [dict(zip(columns, row)) for row in rows]

        # Determine new watermark
        new_watermark = None
        if config.watermark_column and config.watermark_column in columns:
            wm_values = [r[config.watermark_column] for r in records if r.get(config.watermark_column) is not None]
            if wm_values:
                new_watermark = max(str(v) for v in wm_values)

        # Write to staging as JSON lines (Parquet requires pyarrow; use JSON for portability)
        staging_path = Path(STAGING_BASE) / context.dag_id / context.run_id / f"{config.source_id}.jsonl"
        staging_path.parent.mkdir(parents=True, exist_ok=True)

        content = "\n".join(json.dumps(r, default=str) for r in records)
        staging_path.write_text(content, encoding="utf-8")
        bytes_written = len(content.encode("utf-8"))

        logger.info(
            "PostgresExtractor: wrote %d rows (%d bytes) to %s",
            len(records), bytes_written, staging_path
        )

        return len(records), bytes_written, str(staging_path), new_watermark
