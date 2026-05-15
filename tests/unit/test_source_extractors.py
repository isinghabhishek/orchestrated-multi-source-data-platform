"""
Unit tests for source-specific extractors:
  RestApiExtractor, PostgresExtractor, S3Extractor, KafkaExtractor

Tests: success path, auth failure, schema mismatch, zero-row incremental.
All external dependencies (HTTP, DB, S3, Kafka) are mocked.
Requirements: 2.3, 2.4, 2.6, 3.1–3.5
"""
from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from plugins.models import (
    ExtractionError,
    ExtractionMode,
    ExtractionStatus,
    SourceConfig,
    TaskContext,
)
from plugins.watermark import WatermarkStore
from plugins.observability.emitter import ObservabilityEmitter
from plugins.extractors.rest_api import RestApiExtractor
from plugins.extractors.postgres import PostgresExtractor
from plugins.extractors.s3 import S3Extractor
from plugins.extractors.kafka import KafkaExtractor


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def make_context(run_id: str = "run_001") -> TaskContext:
    return TaskContext(
        run_id=run_id,
        dag_id="test_dag",
        execution_date=datetime.now(timezone.utc),
    )


def make_deps():
    return WatermarkStore(), ObservabilityEmitter()


def make_full_config(source_id: str, source_type: str, destination_table: str = "") -> SourceConfig:
    return SourceConfig(
        source_id=source_id,
        source_type=source_type,
        connection_id=f"conn_{source_id}",
        extraction_mode=ExtractionMode.FULL,
        destination_table=destination_table or source_id,
    )


def make_incremental_config(
    source_id: str, source_type: str, watermark_column: str = "updated_at"
) -> SourceConfig:
    return SourceConfig(
        source_id=source_id,
        source_type=source_type,
        connection_id=f"conn_{source_id}",
        extraction_mode=ExtractionMode.INCREMENTAL,
        watermark_column=watermark_column,
        destination_table=source_id,
    )


# ---------------------------------------------------------------------------
# RestApiExtractor tests
# ---------------------------------------------------------------------------

class TestRestApiExtractor:
    """
    The RestApiExtractor.extract_data() is called by BaseExtractor.extract().
    validate_connection() is a separate call — not invoked automatically.
    The mock client only needs to handle the paginated GET calls (no health check).
    """

    def _make_page_client(self, pages: list[list[dict]]):
        """
        Create a mock HTTP client that returns paginated responses.
        Each call to client.get() returns the next page.
        The last page has fewer records than page_size to signal end-of-data.
        """
        mock_client = MagicMock()
        responses = []
        for page_data in pages:
            resp = MagicMock()
            resp.status_code = 200
            resp.json.return_value = page_data
            resp.raise_for_status = MagicMock()
            responses.append(resp)
        mock_client.get.side_effect = responses
        return mock_client

    def test_full_extraction_success(self, tmp_path):
        """Requirement 2.3: successful full extraction returns correct result."""
        records = [{"id": i, "name": f"item_{i}", "updated_at": "2025-06-01"} for i in range(5)]
        # Single page with 5 records (< default page_size of 100 → signals last page)
        client = self._make_page_client(pages=[records])

        store, obs = make_deps()
        extractor = RestApiExtractor(http_client=client, watermark_store=store, observability=obs)
        config = make_full_config("api_orders", "rest_api", "orders")

        with patch.dict(os.environ, {"STAGING_BASE": str(tmp_path)}):
            with patch("plugins.extractors.rest_api.STAGING_BASE", str(tmp_path)):
                result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 5
        assert result.source_id == "api_orders"

    def test_incremental_extraction_passes_watermark_param(self, tmp_path):
        """Requirement 2.3: incremental mode passes watermark as query param."""
        records = [{"id": 1, "updated_at": "2025-07-01"}]
        client = self._make_page_client(pages=[records])

        store, obs = make_deps()
        store.update("api_orders", "2025-06-01")

        extractor = RestApiExtractor(http_client=client, watermark_store=store, observability=obs)
        config = make_incremental_config("api_orders", "rest_api", "updated_at")

        with patch("plugins.extractors.rest_api.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        # Verify watermark param was passed in the GET call
        call_kwargs = client.get.call_args_list[0][1]
        assert "updated_since" in call_kwargs.get("params", {})

    def test_zero_rows_returns_success_with_no_watermark_update(self, tmp_path):
        """Requirement 3.3: zero-row response leaves watermark unchanged."""
        client = self._make_page_client(pages=[[]])  # empty page

        store, obs = make_deps()
        store.update("api_orders", "2025-05-01")

        extractor = RestApiExtractor(http_client=client, watermark_store=store, observability=obs)
        config = make_incremental_config("api_orders", "rest_api")

        with patch("plugins.extractors.rest_api.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 0
        assert store.get("api_orders").last_value == "2025-05-01"

    def test_http_error_raises_extraction_error(self, tmp_path):
        """Requirement 2.4: HTTP errors raise ExtractionError."""
        from requests.exceptions import HTTPError
        mock_client = MagicMock()
        error_resp = MagicMock()
        error_resp.raise_for_status.side_effect = HTTPError("HTTP 500")
        mock_client.get.return_value = error_resp

        store, obs = make_deps()
        extractor = RestApiExtractor(http_client=mock_client, watermark_store=store, observability=obs)
        config = make_full_config("api_orders", "rest_api")

        with patch("plugins.extractors.rest_api.STAGING_BASE", str(tmp_path)):
            with pytest.raises(ExtractionError):
                extractor.extract(config, make_context())

    def test_validate_connection_success(self):
        """Requirement 2.6: validate_connection returns True on 200 response."""
        mock_client = MagicMock()
        resp = MagicMock()
        resp.status_code = 200
        mock_client.get.return_value = resp

        store, obs = make_deps()
        extractor = RestApiExtractor(http_client=mock_client, watermark_store=store, observability=obs)
        config = make_full_config("api_src", "rest_api")

        assert extractor.validate_connection(config) is True

    def test_validate_connection_failure_raises(self):
        """Requirement 2.6: connection failure raises ExtractionError."""
        mock_client = MagicMock()
        mock_client.get.side_effect = ConnectionError("refused")

        store, obs = make_deps()
        extractor = RestApiExtractor(http_client=mock_client, watermark_store=store, observability=obs)
        config = make_full_config("api_src", "rest_api")

        with pytest.raises(ExtractionError, match="Cannot connect"):
            extractor.validate_connection(config)

    def test_ndjson_written_correctly(self, tmp_path):
        """Extracted records are written as valid NDJSON."""
        records = [{"id": 1, "val": "a"}, {"id": 2, "val": "b"}]
        client = self._make_page_client(pages=[records])

        store, obs = make_deps()
        extractor = RestApiExtractor(http_client=client, watermark_store=store, observability=obs)
        config = make_full_config("api_src", "rest_api")

        with patch("plugins.extractors.rest_api.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.rows_extracted == 2
        lines = Path(result.destination_uri).read_text().strip().split("\n")
        assert len(lines) == 2
        assert json.loads(lines[0]) == {"id": 1, "val": "a"}


# ---------------------------------------------------------------------------
# PostgresExtractor tests
# ---------------------------------------------------------------------------

class TestPostgresExtractor:
    def _make_connection(self, rows: list[tuple], columns: list[str]):
        """Create a mock psycopg2 connection."""
        mock_cursor = MagicMock()
        mock_cursor.description = [(col,) for col in columns]
        mock_cursor.fetchall.return_value = rows
        mock_conn = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        return mock_conn, mock_cursor

    def test_full_extraction_success(self, tmp_path):
        """Requirement 2.3: full extraction returns all rows."""
        columns = ["id", "name", "updated_at"]
        rows = [(1, "Alice", "2025-06-01"), (2, "Bob", "2025-06-02")]
        conn, _ = self._make_connection(rows, columns)

        store, obs = make_deps()
        extractor = PostgresExtractor(
            connection_factory=lambda cid: conn,
            watermark_store=store, observability=obs
        )
        config = make_full_config("pg_users", "postgres", "users")

        with patch("plugins.extractors.postgres.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 2

    def test_incremental_query_uses_watermark(self, tmp_path):
        """Requirement 3.1: incremental query includes WHERE watermark_column > ?"""
        columns = ["id", "updated_at"]
        rows = [(3, "2025-07-01")]
        conn, mock_cursor = self._make_connection(rows, columns)

        store, obs = make_deps()
        store.update("pg_orders", "2025-06-01")

        extractor = PostgresExtractor(
            connection_factory=lambda cid: conn,
            watermark_store=store, observability=obs
        )
        config = make_incremental_config("pg_orders", "postgres", "updated_at")

        with patch("plugins.extractors.postgres.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        execute_call = mock_cursor.execute.call_args
        assert "WHERE" in execute_call[0][0]
        assert execute_call[0][1] == ("2025-06-01",)

    def test_zero_rows_leaves_watermark_unchanged(self, tmp_path):
        """Requirement 3.3: zero rows from Postgres leaves watermark unchanged."""
        columns = ["id", "updated_at"]
        conn, _ = self._make_connection([], columns)

        store, obs = make_deps()
        store.update("pg_orders", "2025-05-01")

        extractor = PostgresExtractor(
            connection_factory=lambda cid: conn,
            watermark_store=store, observability=obs
        )
        config = make_incremental_config("pg_orders", "postgres", "updated_at")

        with patch("plugins.extractors.postgres.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 0
        assert store.get("pg_orders").last_value == "2025-05-01"

    def test_connection_failure_raises_extraction_error(self, tmp_path):
        """Requirement 2.4: connection failure raises ExtractionError."""
        def failing_factory(cid):
            raise ConnectionError("Connection refused")

        store, obs = make_deps()
        extractor = PostgresExtractor(
            connection_factory=failing_factory,
            watermark_store=store, observability=obs
        )
        config = make_full_config("pg_orders", "postgres")

        with patch("plugins.extractors.postgres.STAGING_BASE", str(tmp_path)):
            with pytest.raises(ExtractionError, match="Failed to connect"):
                extractor.extract(config, make_context())

    def test_validate_connection_success(self):
        """Requirement 2.6: validate_connection executes SELECT 1."""
        mock_cursor = MagicMock()
        mock_conn = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        store, obs = make_deps()
        extractor = PostgresExtractor(
            connection_factory=lambda cid: mock_conn,
            watermark_store=store, observability=obs
        )
        config = make_full_config("pg_src", "postgres")
        assert extractor.validate_connection(config) is True
        mock_cursor.execute.assert_called_once_with("SELECT 1")

    def test_validate_connection_failure_raises(self):
        """Requirement 2.6: DB connection failure raises ExtractionError."""
        def failing_factory(cid):
            raise Exception("auth failed")

        store, obs = make_deps()
        extractor = PostgresExtractor(
            connection_factory=failing_factory,
            watermark_store=store, observability=obs
        )
        config = make_full_config("pg_src", "postgres")

        with pytest.raises(ExtractionError, match="Cannot connect"):
            extractor.validate_connection(config)

    def test_watermark_updated_after_successful_extraction(self, tmp_path):
        """Requirement 3.2: watermark updated to MAX(watermark_column) after success."""
        columns = ["id", "updated_at"]
        rows = [(1, "2025-06-01"), (2, "2025-07-01"), (3, "2025-08-01")]
        conn, _ = self._make_connection(rows, columns)

        store, obs = make_deps()
        extractor = PostgresExtractor(
            connection_factory=lambda cid: conn,
            watermark_store=store, observability=obs
        )
        config = make_incremental_config("pg_orders", "postgres", "updated_at")

        with patch("plugins.extractors.postgres.STAGING_BASE", str(tmp_path)):
            extractor.extract(config, make_context())

        state = store.get("pg_orders")
        assert state is not None
        assert state.last_value == "2025-08-01"


# ---------------------------------------------------------------------------
# S3Extractor tests
# ---------------------------------------------------------------------------

class TestS3Extractor:
    def _make_s3_client(self, objects: list[dict], content: bytes = b"data"):
        """Create a mock boto3 S3 client."""
        mock_client = MagicMock()
        mock_client.head_bucket.return_value = {}

        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [{"Contents": objects}]
        mock_client.get_paginator.return_value = mock_paginator

        mock_body = MagicMock()
        mock_body.read.return_value = content
        mock_client.get_object.return_value = {"Body": mock_body}

        return mock_client

    def test_full_extraction_downloads_all_objects(self, tmp_path):
        """Requirement 2.3: full extraction downloads all objects."""
        objects = [
            {"Key": "data/file1.json", "LastModified": datetime(2025, 6, 1, tzinfo=timezone.utc), "Size": 100},
            {"Key": "data/file2.json", "LastModified": datetime(2025, 6, 2, tzinfo=timezone.utc), "Size": 200},
        ]
        s3_client = self._make_s3_client(objects, content=b'{"id": 1}')

        store, obs = make_deps()
        extractor = S3Extractor(s3_client=s3_client, watermark_store=store, observability=obs)
        config = make_full_config("s3_data", "s3", "my-bucket/data")

        with patch("plugins.extractors.s3.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 2

    def test_zero_objects_returns_success(self, tmp_path):
        """Requirement 3.3: no objects returns success with zero rows."""
        mock_client = MagicMock()
        mock_client.head_bucket.return_value = {}
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [{"Contents": []}]
        mock_client.get_paginator.return_value = mock_paginator

        store, obs = make_deps()
        extractor = S3Extractor(s3_client=mock_client, watermark_store=store, observability=obs)
        config = make_full_config("s3_empty", "s3", "bucket/prefix")

        with patch("plugins.extractors.s3.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 0

    def test_validate_connection_calls_head_bucket(self):
        """Requirement 2.6: validate_connection calls head_bucket."""
        mock_client = MagicMock()
        mock_client.head_bucket.return_value = {}

        store, obs = make_deps()
        extractor = S3Extractor(s3_client=mock_client, watermark_store=store, observability=obs)
        config = make_full_config("s3_src", "s3", "my-bucket/prefix")

        assert extractor.validate_connection(config) is True
        mock_client.head_bucket.assert_called_once()

    def test_validate_connection_failure_raises(self):
        """Requirement 2.6: head_bucket failure raises ExtractionError."""
        mock_client = MagicMock()
        mock_client.head_bucket.side_effect = Exception("NoSuchBucket")

        store, obs = make_deps()
        extractor = S3Extractor(s3_client=mock_client, watermark_store=store, observability=obs)
        config = make_full_config("s3_src", "s3", "missing-bucket/prefix")

        with pytest.raises(ExtractionError, match="Cannot connect"):
            extractor.validate_connection(config)

    def test_download_failure_raises_extraction_error(self, tmp_path):
        """Requirement 2.4: get_object failure raises ExtractionError."""
        objects = [{"Key": "data/file.json", "LastModified": datetime(2025, 6, 1, tzinfo=timezone.utc), "Size": 100}]
        mock_client = MagicMock()
        mock_client.head_bucket.return_value = {}
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [{"Contents": objects}]
        mock_client.get_paginator.return_value = mock_paginator
        mock_client.get_object.side_effect = Exception("AccessDenied")

        store, obs = make_deps()
        extractor = S3Extractor(s3_client=mock_client, watermark_store=store, observability=obs)
        config = make_full_config("s3_src", "s3", "bucket/data")

        with patch("plugins.extractors.s3.STAGING_BASE", str(tmp_path)):
            with pytest.raises(ExtractionError, match="Failed to download"):
                extractor.extract(config, make_context())

    def test_watermark_set_to_max_last_modified(self, tmp_path):
        """Requirement 3.2: watermark updated to max LastModified after success."""
        objects = [
            {"Key": "data/f1.json", "LastModified": datetime(2025, 6, 1, tzinfo=timezone.utc), "Size": 10},
            {"Key": "data/f2.json", "LastModified": datetime(2025, 8, 1, tzinfo=timezone.utc), "Size": 10},
        ]
        s3_client = self._make_s3_client(objects, content=b"x")

        store, obs = make_deps()
        extractor = S3Extractor(s3_client=s3_client, watermark_store=store, observability=obs)
        config = make_incremental_config("s3_src", "s3")

        with patch("plugins.extractors.s3.STAGING_BASE", str(tmp_path)):
            extractor.extract(config, make_context())

        state = store.get("s3_src")
        assert state is not None
        assert "2025-08-01" in state.last_value


# ---------------------------------------------------------------------------
# KafkaExtractor tests
# ---------------------------------------------------------------------------

class TestKafkaExtractor:
    def _make_consumer(self, messages: list[dict]):
        """
        Create a mock Kafka consumer that returns messages via poll().
        Explicitly spec'd to only have poll() and close() — no __iter__ —
        so the extractor uses the poll() code path.
        """
        mock_consumer = MagicMock(spec=["poll", "close"])
        mock_consumer.close = MagicMock()

        # Build mock message objects
        mock_messages = []
        for msg in messages:
            m = MagicMock(spec=["topic", "partition", "offset", "key", "value", "timestamp"])
            m.topic = msg.get("topic", "test_topic")
            m.partition = msg.get("partition", 0)
            m.offset = msg.get("offset", 0)
            raw_key = msg.get("key")
            m.key = raw_key.encode() if isinstance(raw_key, str) else raw_key
            m.value = msg.get("value", {})
            m.timestamp = msg.get("timestamp", 0)
            mock_messages.append(m)

        mock_tp = MagicMock()
        mock_consumer.poll.return_value = {mock_tp: mock_messages}
        return mock_consumer

    def test_full_extraction_consumes_all_messages(self, tmp_path):
        """Requirement 2.3: full extraction consumes all messages."""
        messages = [
            {"offset": 0, "value": {"id": 1, "event": "order_created"}},
            {"offset": 1, "value": {"id": 2, "event": "order_updated"}},
            {"offset": 2, "value": {"id": 3, "event": "order_shipped"}},
        ]
        consumer = self._make_consumer(messages)

        store, obs = make_deps()
        extractor = KafkaExtractor(
            consumer_factory=lambda cid, topic, offset: consumer,
            watermark_store=store, observability=obs
        )
        config = make_full_config("kafka_orders", "kafka", "orders_topic")

        with patch("plugins.extractors.kafka.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 3

    def test_zero_messages_returns_success(self, tmp_path):
        """Requirement 3.3: no messages returns success with zero rows."""
        mock_consumer = MagicMock(spec=["poll", "close"])
        mock_consumer.poll.return_value = {}
        mock_consumer.close = MagicMock()

        store, obs = make_deps()
        extractor = KafkaExtractor(
            consumer_factory=lambda cid, topic, offset: mock_consumer,
            watermark_store=store, observability=obs
        )
        config = make_full_config("kafka_empty", "kafka", "empty_topic")

        with patch("plugins.extractors.kafka.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 0

    def test_watermark_updated_to_max_offset(self, tmp_path):
        """Requirement 3.2: watermark updated to max offset after success."""
        messages = [
            {"offset": 100, "value": {"id": 1}},
            {"offset": 150, "value": {"id": 2}},
            {"offset": 200, "value": {"id": 3}},
        ]
        consumer = self._make_consumer(messages)

        store, obs = make_deps()
        extractor = KafkaExtractor(
            consumer_factory=lambda cid, topic, offset: consumer,
            watermark_store=store, observability=obs
        )
        # Use INCREMENTAL mode with an integer seed watermark so the extractor
        # stores the new max offset in the watermark store
        config = make_incremental_config("kafka_orders", "kafka", "offset")
        store.update("kafka_orders", 50)  # seed with integer watermark

        with patch("plugins.extractors.kafka.STAGING_BASE", str(tmp_path)):
            extractor.extract(config, make_context())

        state = store.get("kafka_orders")
        assert state is not None
        assert state.last_value == 200

    def test_watermark_unchanged_on_zero_messages(self, tmp_path):
        """Requirement 3.3: zero messages leaves watermark unchanged."""
        mock_consumer = MagicMock(spec=["poll", "close"])
        mock_consumer.poll.return_value = {}
        mock_consumer.close = MagicMock()

        store, obs = make_deps()
        store.update("kafka_orders", 99)

        extractor = KafkaExtractor(
            consumer_factory=lambda cid, topic, offset: mock_consumer,
            watermark_store=store, observability=obs
        )
        config = make_incremental_config("kafka_orders", "kafka")

        with patch("plugins.extractors.kafka.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.rows_extracted == 0
        assert store.get("kafka_orders").last_value == 99

    def test_consumer_error_raises_extraction_error(self, tmp_path):
        """Requirement 2.4: consumer failure raises ExtractionError."""
        mock_consumer = MagicMock(spec=["poll", "close"])
        mock_consumer.poll.side_effect = Exception("Broker unavailable")
        mock_consumer.close = MagicMock()

        store, obs = make_deps()
        extractor = KafkaExtractor(
            consumer_factory=lambda cid, topic, offset: mock_consumer,
            watermark_store=store, observability=obs
        )
        config = make_full_config("kafka_orders", "kafka", "orders_topic")

        with patch("plugins.extractors.kafka.STAGING_BASE", str(tmp_path)):
            with pytest.raises(ExtractionError, match="Failed to consume"):
                extractor.extract(config, make_context())

    def test_validate_connection_with_factory_returns_true(self):
        """Requirement 2.6: validate_connection returns True when factory is injected."""
        store, obs = make_deps()
        extractor = KafkaExtractor(
            consumer_factory=lambda cid, topic, offset: MagicMock(spec=[]),
            watermark_store=store, observability=obs
        )
        config = make_full_config("kafka_src", "kafka", "topic")
        assert extractor.validate_connection(config) is True

    def test_ndjson_written_correctly(self, tmp_path):
        """Messages are written as valid NDJSON."""
        messages = [{"offset": 0, "value": {"event": "click", "user_id": 42}}]
        consumer = self._make_consumer(messages)

        store, obs = make_deps()
        extractor = KafkaExtractor(
            consumer_factory=lambda cid, topic, offset: consumer,
            watermark_store=store, observability=obs
        )
        config = make_full_config("kafka_events", "kafka", "events_topic")

        with patch("plugins.extractors.kafka.STAGING_BASE", str(tmp_path)):
            result = extractor.extract(config, make_context())

        assert result.rows_extracted == 1
        lines = Path(result.destination_uri).read_text().strip().split("\n")
        assert len(lines) == 1
        parsed = json.loads(lines[0])
        assert parsed["value"] == {"event": "click", "user_id": 42}
