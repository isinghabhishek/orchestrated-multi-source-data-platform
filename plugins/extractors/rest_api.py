"""
RestApiExtractor — extracts data from paginated REST APIs.

Supports:
- Full extraction (all pages)
- Incremental extraction via query parameter watermark filter
- Auth via Airflow connection_id (Bearer token, API key, Basic auth)
- Writes NDJSON to staging path

Requirements: 2.1, 2.3, 2.4, 2.6
"""
from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

from plugins.models import ExtractionError, ExtractionMode, SourceConfig, TaskContext
from plugins.extractors.base import BaseExtractor

logger = logging.getLogger(__name__)

# Staging base directory (overridable via env var for tests)
STAGING_BASE = os.environ.get("STAGING_BASE", "/tmp/staging")


class RestApiExtractor(BaseExtractor):
    """
    Extracts data from paginated REST APIs.

    Connection config (from Airflow connection / env):
      - host: base URL of the API
      - extra.auth_type: "bearer" | "api_key" | "basic" | "none"
      - extra.auth_token: token/key value
      - extra.page_size: records per page (default 100)
      - extra.watermark_param: query param name for incremental filter (default "updated_since")

    Requirements: 2.1, 2.3, 2.4, 2.6
    """

    def __init__(self, http_client=None, **kwargs):
        """
        Args:
            http_client: Injectable HTTP client (requests.Session or mock).
                         Defaults to a real requests.Session.
        """
        super().__init__(**kwargs)
        self._http_client = http_client

    def _get_client(self):
        """Return the HTTP client, creating a real session if not injected."""
        if self._http_client is not None:
            return self._http_client
        try:
            import requests
            return requests.Session()
        except ImportError:
            raise ExtractionError(
                "requests library is required for RestApiExtractor. "
                "Install it with: pip install requests"
            )

    def _resolve_connection(self, connection_id: str) -> dict[str, Any]:
        """
        Resolve connection config from environment variables.
        In production this would use Airflow's connection store.

        Returns dict with: host, auth_type, auth_token, page_size, watermark_param
        """
        prefix = connection_id.upper().replace("-", "_")
        return {
            "host": os.environ.get(f"{prefix}_HOST", "http://localhost:8080"),
            "auth_type": os.environ.get(f"{prefix}_AUTH_TYPE", "none"),
            "auth_token": os.environ.get(f"{prefix}_AUTH_TOKEN", ""),
            "page_size": int(os.environ.get(f"{prefix}_PAGE_SIZE", "100")),
            "watermark_param": os.environ.get(f"{prefix}_WATERMARK_PARAM", "updated_since"),
        }

    def validate_connection(self, config: SourceConfig) -> bool:
        """
        Validate the REST API connection by sending a HEAD/GET to the health endpoint.

        Requirements: 2.6
        """
        conn = self._resolve_connection(config.connection_id)
        client = self._get_client()
        health_url = f"{conn['host']}/health"

        try:
            headers = self._build_auth_headers(conn)
            response = client.get(health_url, headers=headers, timeout=10)
            if response.status_code >= 500:
                raise ExtractionError(
                    f"REST API health check failed for '{config.source_id}': "
                    f"HTTP {response.status_code}"
                )
            return True
        except ExtractionError:
            raise
        except Exception as exc:
            raise ExtractionError(
                f"Cannot connect to REST API '{config.source_id}' at {health_url}: {exc}"
            ) from exc

    def extract_data(
        self,
        config: SourceConfig,
        context: TaskContext,
        since_watermark: Any,
    ) -> tuple[int, int, str, Any | None]:
        """
        Paginate the REST API and write records as NDJSON to staging.

        Returns: (rows_extracted, bytes_written, destination_uri, new_watermark_value)

        Requirements: 2.3, 2.4
        """
        conn = self._resolve_connection(config.connection_id)
        client = self._get_client()
        headers = self._build_auth_headers(conn)

        base_url = f"{conn['host']}/{config.destination_table or config.source_id}"
        page_size = conn["page_size"]
        watermark_param = conn["watermark_param"]

        all_records: list[dict] = []
        page = 1
        max_watermark = None

        while True:
            params: dict[str, Any] = {"page": page, "page_size": page_size}

            if config.extraction_mode == ExtractionMode.INCREMENTAL and since_watermark:
                params[watermark_param] = since_watermark

            try:
                response = client.get(base_url, headers=headers, params=params, timeout=30)
                response.raise_for_status()
            except Exception as exc:
                raise ExtractionError(
                    f"REST API request failed for '{config.source_id}' page {page}: {exc}"
                ) from exc

            try:
                data = response.json()
            except Exception as exc:
                raise ExtractionError(
                    f"Failed to parse JSON response from '{config.source_id}': {exc}"
                ) from exc

            # Support both list responses and {"data": [...]} envelope
            records = data if isinstance(data, list) else data.get("data", data.get("results", []))

            if not records:
                break

            all_records.extend(records)

            # Track max watermark value across all records
            if config.watermark_column and records:
                page_max = max(
                    (r.get(config.watermark_column) for r in records if config.watermark_column in r),
                    default=None,
                )
                if page_max is not None:
                    max_watermark = page_max if max_watermark is None else max(str(max_watermark), str(page_max))

            # Stop if we got fewer records than page_size (last page)
            if len(records) < page_size:
                break

            page += 1

        if not all_records:
            return 0, 0, "", None

        # Write NDJSON to staging
        staging_path = Path(STAGING_BASE) / context.dag_id / context.run_id / f"{config.source_id}.ndjson"
        staging_path.parent.mkdir(parents=True, exist_ok=True)

        ndjson_content = "\n".join(json.dumps(r) for r in all_records)
        staging_path.write_text(ndjson_content, encoding="utf-8")

        bytes_written = len(ndjson_content.encode("utf-8"))
        logger.info(
            "RestApiExtractor: wrote %d records (%d bytes) to %s",
            len(all_records), bytes_written, staging_path
        )

        return len(all_records), bytes_written, str(staging_path), max_watermark

    def _build_auth_headers(self, conn: dict) -> dict[str, str]:
        """Build HTTP auth headers from connection config."""
        auth_type = conn.get("auth_type", "none")
        token = conn.get("auth_token", "")

        if auth_type == "bearer":
            return {"Authorization": f"Bearer {token}"}
        elif auth_type == "api_key":
            return {"X-API-Key": token}
        elif auth_type == "basic":
            import base64
            encoded = base64.b64encode(token.encode()).decode()
            return {"Authorization": f"Basic {encoded}"}
        return {}
