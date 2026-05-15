"""
S3Extractor — extracts objects from S3-compatible object storage.

Supports:
- Full extraction (all objects under prefix)
- Incremental extraction via LastModified watermark
- Writes downloaded objects to staging path

Requirements: 2.1, 2.3, 2.4, 2.6
"""
from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

from plugins.models import ExtractionError, ExtractionMode, SourceConfig, TaskContext
from plugins.extractors.base import BaseExtractor

logger = logging.getLogger(__name__)

STAGING_BASE = os.environ.get("STAGING_BASE", "/tmp/staging")


class S3Extractor(BaseExtractor):
    """
    Extracts objects from S3 or S3-compatible storage (MinIO, GCS, etc.).

    Connection config (from env / Airflow connection):
      - endpoint_url: S3 endpoint (empty for AWS S3)
      - aws_access_key_id, aws_secret_access_key, region_name
      - bucket: target bucket name
      - prefix: object key prefix to list

    Incremental mode uses LastModified timestamp as watermark.

    Requirements: 2.1, 2.3, 2.4, 2.6
    """

    def __init__(self, s3_client=None, **kwargs):
        """
        Args:
            s3_client: Injectable boto3 S3 client (or mock).
                       Defaults to a real boto3 client from env vars.
        """
        super().__init__(**kwargs)
        self._s3_client = s3_client

    def _get_client(self, connection_id: str):
        """Return the S3 client, creating a real boto3 client if not injected."""
        if self._s3_client is not None:
            return self._s3_client
        try:
            import boto3
        except ImportError:
            raise ExtractionError(
                "boto3 is required for S3Extractor. "
                "Install it with: pip install boto3"
            )
        prefix = connection_id.upper().replace("-", "_")
        kwargs: dict = {
            "aws_access_key_id": os.environ.get(f"{prefix}_ACCESS_KEY_ID"),
            "aws_secret_access_key": os.environ.get(f"{prefix}_SECRET_ACCESS_KEY"),
            "region_name": os.environ.get(f"{prefix}_REGION", "us-east-1"),
        }
        endpoint = os.environ.get(f"{prefix}_ENDPOINT_URL")
        if endpoint:
            kwargs["endpoint_url"] = endpoint
        return boto3.client("s3", **kwargs)

    def _resolve_bucket_prefix(self, connection_id: str, config: SourceConfig) -> tuple[str, str]:
        """Resolve bucket and prefix from connection config."""
        prefix_env = connection_id.upper().replace("-", "_")
        bucket = os.environ.get(f"{prefix_env}_BUCKET", config.destination_table.split("/")[0] if "/" in config.destination_table else config.destination_table)
        prefix = os.environ.get(f"{prefix_env}_PREFIX", config.destination_table)
        return bucket, prefix

    def validate_connection(self, config: SourceConfig) -> bool:
        """
        Validate S3 connection by calling head_bucket().

        Requirements: 2.6
        """
        client = self._get_client(config.connection_id)
        bucket, _ = self._resolve_bucket_prefix(config.connection_id, config)
        try:
            client.head_bucket(Bucket=bucket)
            return True
        except Exception as exc:
            raise ExtractionError(
                f"Cannot connect to S3 bucket '{bucket}' for source '{config.source_id}': {exc}"
            ) from exc

    def extract_data(
        self,
        config: SourceConfig,
        context: TaskContext,
        since_watermark: Any,
    ) -> tuple[int, int, str, Any | None]:
        """
        List and download S3 objects, optionally filtered by LastModified watermark.

        Returns: (objects_downloaded, bytes_written, staging_dir, new_watermark_value)

        Requirements: 2.3, 2.4
        """
        client = self._get_client(config.connection_id)
        bucket, prefix = self._resolve_bucket_prefix(config.connection_id, config)

        # List objects under prefix
        try:
            paginator = client.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
            all_objects = []
            for page in pages:
                all_objects.extend(page.get("Contents", []))
        except Exception as exc:
            raise ExtractionError(
                f"Failed to list S3 objects for '{config.source_id}': {exc}"
            ) from exc

        # Filter by LastModified for incremental mode
        if config.extraction_mode == ExtractionMode.INCREMENTAL and since_watermark:
            try:
                from datetime import datetime, timezone
                if isinstance(since_watermark, str):
                    # Parse ISO string watermark
                    since_dt = datetime.fromisoformat(since_watermark.replace("Z", "+00:00"))
                else:
                    since_dt = since_watermark
                def _is_after_watermark(obj) -> bool:
                    lm = obj["LastModified"]
                    if lm.tzinfo is None:
                        lm = lm.replace(tzinfo=timezone.utc)
                    return lm > since_dt

                all_objects = [obj for obj in all_objects if _is_after_watermark(obj)]
            except Exception:
                # If watermark parsing fails, fall back to full extraction
                logger.warning("S3Extractor: failed to parse watermark '%s', doing full extraction", since_watermark)

        if not all_objects:
            return 0, 0, "", None

        # Download objects to staging
        staging_dir = Path(STAGING_BASE) / context.dag_id / context.run_id / config.source_id
        staging_dir.mkdir(parents=True, exist_ok=True)

        total_bytes = 0
        max_last_modified = None

        for obj in all_objects:
            key = obj["Key"]
            filename = Path(key).name or key.replace("/", "_")
            dest_path = staging_dir / filename

            try:
                response = client.get_object(Bucket=bucket, Key=key)
                content = response["Body"].read()
                dest_path.write_bytes(content)
                total_bytes += len(content)
            except Exception as exc:
                raise ExtractionError(
                    f"Failed to download S3 object '{key}' for '{config.source_id}': {exc}"
                ) from exc

            # Track max LastModified for watermark
            last_modified = obj.get("LastModified")
            if last_modified is not None:
                lm_str = last_modified.isoformat() if hasattr(last_modified, "isoformat") else str(last_modified)
                if max_last_modified is None or lm_str > max_last_modified:
                    max_last_modified = lm_str

        logger.info(
            "S3Extractor: downloaded %d objects (%d bytes) to %s",
            len(all_objects), total_bytes, staging_dir
        )

        return len(all_objects), total_bytes, str(staging_dir), max_last_modified
