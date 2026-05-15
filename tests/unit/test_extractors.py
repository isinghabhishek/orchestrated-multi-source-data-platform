"""
Unit tests for BaseExtractor and ExtractorRegistry.
Tests dispatch, SourceTypeNotFoundError, watermark update/no-update logic,
and ExtractionError leaving watermark unchanged.
Requirements: 2.1–2.7, 3.1–3.6
"""
from __future__ import annotations

import pytest
from datetime import datetime, timezone

from plugins.models import (
    ExtractionMode,
    ExtractionResult,
    ExtractionStatus,
    SourceConfig,
    SourceTypeNotFoundError,
    TaskContext,
    ExtractionError,
)
from plugins.watermark import WatermarkStore
from plugins.observability.emitter import ObservabilityEmitter
from plugins.extractors.base import BaseExtractor, EPOCH_WATERMARK
from plugins.extractors.registry import ExtractorRegistry


# ---------------------------------------------------------------------------
# Test doubles
# ---------------------------------------------------------------------------

class SuccessExtractor(BaseExtractor):
    """Always succeeds, returns configurable rows and watermark."""

    def __init__(self, rows: int = 100, new_watermark=None, **kwargs):
        super().__init__(**kwargs)
        self._rows = rows
        self._new_watermark = new_watermark or "2025-06-01T00:00:00"

    def extract_data(self, config, context, since_watermark):
        if self._rows == 0:
            return 0, 0, f"staging/{config.source_id}", None
        return self._rows, self._rows * 512, f"staging/{config.source_id}", self._new_watermark

    def validate_connection(self, config):
        return True


class FailingExtractor(BaseExtractor):
    """Always raises ExtractionError."""

    def extract_data(self, config, context, since_watermark):
        raise ExtractionError("Simulated failure")

    def validate_connection(self, config):
        raise ExtractionError("Cannot connect")


class ConnectionValidExtractor(BaseExtractor):
    """Validates connection successfully, extraction succeeds."""

    def extract_data(self, config, context, since_watermark):
        return 50, 5000, f"staging/{config.source_id}", "2025-07-01"

    def validate_connection(self, config):
        return True


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_full_config(source_id: str = "src1", source_type: str = "postgres") -> SourceConfig:
    return SourceConfig(
        source_id=source_id,
        source_type=source_type,
        connection_id="conn_test",
        extraction_mode=ExtractionMode.FULL,
        destination_table=f"bronze.{source_id}",
    )


def make_incremental_config(source_id: str = "src1", source_type: str = "postgres") -> SourceConfig:
    return SourceConfig(
        source_id=source_id,
        source_type=source_type,
        connection_id="conn_test",
        extraction_mode=ExtractionMode.INCREMENTAL,
        watermark_column="updated_at",
        destination_table=f"bronze.{source_id}",
    )


def make_context(run_id: str = "run_001") -> TaskContext:
    return TaskContext(
        run_id=run_id,
        dag_id="test_dag",
        execution_date=datetime.now(timezone.utc),
    )


def make_shared_deps():
    store = WatermarkStore()
    obs = ObservabilityEmitter()
    return store, obs


# ---------------------------------------------------------------------------
# BaseExtractor — success path
# ---------------------------------------------------------------------------

class TestBaseExtractorSuccess:
    def test_full_extraction_returns_success_result(self):
        """Requirement 2.3: successful extraction returns ExtractionResult with SUCCESS."""
        store, obs = make_shared_deps()
        extractor = SuccessExtractor(rows=200, watermark_store=store, observability=obs)
        result = extractor.extract(make_full_config(), make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 200
        assert result.source_id == "src1"
        assert result.destination_uri == "staging/src1"

    def test_full_extraction_does_not_update_watermark(self):
        """Full mode extraction must NOT update the watermark store."""
        store, obs = make_shared_deps()
        extractor = SuccessExtractor(rows=100, new_watermark="2025-06-01", watermark_store=store, observability=obs)
        extractor.extract(make_full_config(), make_context())

        # No watermark should be stored for full mode
        assert store.get("src1") is None

    def test_incremental_extraction_updates_watermark(self):
        """Requirement 3.2: successful incremental extraction updates watermark."""
        store, obs = make_shared_deps()
        extractor = SuccessExtractor(rows=50, new_watermark="2025-08-01", watermark_store=store, observability=obs)
        extractor.extract(make_incremental_config(), make_context())

        state = store.get("src1")
        assert state is not None
        assert state.last_value == "2025-08-01"
        assert state.extraction_count == 1

    def test_incremental_extraction_uses_stored_watermark(self):
        """Requirement 3.1: incremental extraction queries from stored watermark."""
        store, obs = make_shared_deps()
        store.update("src1", "2025-05-01T00:00:00")

        seen_watermarks = []

        class WatermarkCapturingExtractor(BaseExtractor):
            def extract_data(self, config, context, since_watermark):
                seen_watermarks.append(since_watermark)
                return 10, 1000, "staging/src1", "2025-06-01T00:00:00"

            def validate_connection(self, config):
                return True

        extractor = WatermarkCapturingExtractor(watermark_store=store, observability=obs)
        extractor.extract(make_incremental_config(), make_context())

        assert seen_watermarks == ["2025-05-01T00:00:00"]

    def test_first_run_uses_epoch_watermark(self):
        """Requirement 3.5: no prior watermark → uses EPOCH_WATERMARK."""
        store, obs = make_shared_deps()
        seen_watermarks = []

        class WatermarkCapturingExtractor(BaseExtractor):
            def extract_data(self, config, context, since_watermark):
                seen_watermarks.append(since_watermark)
                return 5, 500, "staging/src1", "2025-01-01"

            def validate_connection(self, config):
                return True

        extractor = WatermarkCapturingExtractor(watermark_store=store, observability=obs)
        extractor.extract(make_incremental_config(), make_context())

        assert seen_watermarks == [EPOCH_WATERMARK]

    def test_zero_rows_does_not_update_watermark(self):
        """Requirement 3.3: zero-row extraction leaves watermark unchanged."""
        store, obs = make_shared_deps()
        store.update("src1", "2025-04-01")
        initial_count = store.get("src1").extraction_count

        extractor = SuccessExtractor(rows=0, watermark_store=store, observability=obs)
        result = extractor.extract(make_incremental_config(), make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 0

        state = store.get("src1")
        assert state.last_value == "2025-04-01"
        assert state.extraction_count == initial_count  # unchanged

    def test_result_contains_duration(self):
        """ExtractionResult.duration_seconds must be >= 0."""
        store, obs = make_shared_deps()
        extractor = SuccessExtractor(watermark_store=store, observability=obs)
        result = extractor.extract(make_full_config(), make_context())
        assert result.duration_seconds >= 0.0

    def test_result_rows_extracted_always_non_negative(self):
        """Requirement 2.3: rows_extracted >= 0 always."""
        store, obs = make_shared_deps()
        extractor = SuccessExtractor(rows=0, watermark_store=store, observability=obs)
        result = extractor.extract(make_full_config(), make_context())
        assert result.rows_extracted >= 0


# ---------------------------------------------------------------------------
# BaseExtractor — failure path
# ---------------------------------------------------------------------------

class TestBaseExtractorFailure:
    def test_extraction_error_is_raised(self):
        """Requirement 2.4: ExtractionError propagates to caller."""
        store, obs = make_shared_deps()
        extractor = FailingExtractor(watermark_store=store, observability=obs)
        with pytest.raises(ExtractionError):
            extractor.extract(make_full_config(), make_context())

    def test_watermark_unchanged_on_extraction_error(self):
        """Requirement 3.4: ExtractionError leaves watermark unchanged."""
        store, obs = make_shared_deps()
        store.update("src1", "2025-03-01")

        extractor = FailingExtractor(watermark_store=store, observability=obs)
        with pytest.raises(ExtractionError):
            extractor.extract(make_incremental_config(), make_context())

        state = store.get("src1")
        assert state.last_value == "2025-03-01"
        assert state.extraction_count == 1  # only the initial update

    def test_no_watermark_stored_on_first_run_failure(self):
        """First-run failure must not create a watermark entry."""
        store, obs = make_shared_deps()
        extractor = FailingExtractor(watermark_store=store, observability=obs)
        with pytest.raises(ExtractionError):
            extractor.extract(make_incremental_config(), make_context())

        assert store.get("src1") is None


# ---------------------------------------------------------------------------
# BaseExtractor — observability
# ---------------------------------------------------------------------------

class TestBaseExtractorObservability:
    def test_extraction_event_emitted_on_success(self):
        """Requirement 2.7: observability event emitted on successful extraction."""
        store, obs = make_shared_deps()
        extractor = SuccessExtractor(rows=10, watermark_store=store, observability=obs)
        extractor.extract(make_full_config(source_id="pg_orders"), make_context(run_id="run_obs"))

        events = obs.get_events_for_run("run_obs")
        assert len(events) == 1
        assert events[0].payload["source_id"] == "pg_orders"
        assert events[0].payload["status"] == "success"

    def test_extraction_event_emitted_on_failure(self):
        """Requirement 2.7: observability event emitted even on failure."""
        store, obs = make_shared_deps()
        extractor = FailingExtractor(watermark_store=store, observability=obs)
        with pytest.raises(ExtractionError):
            extractor.extract(make_full_config(source_id="failing_src"), make_context(run_id="run_fail"))

        events = obs.get_events_for_run("run_fail")
        assert len(events) == 1
        assert events[0].payload["status"] == "failed"

    def test_get_watermark_delegates_to_store(self):
        """get_watermark() returns the stored WatermarkState."""
        store, obs = make_shared_deps()
        store.update("src1", "2025-09-01")
        extractor = SuccessExtractor(watermark_store=store, observability=obs)

        state = extractor.get_watermark("src1")
        assert state is not None
        assert state.last_value == "2025-09-01"

    def test_get_watermark_returns_none_for_unknown_source(self):
        """get_watermark() returns None for sources with no prior run."""
        store, obs = make_shared_deps()
        extractor = SuccessExtractor(watermark_store=store, observability=obs)
        assert extractor.get_watermark("never_extracted") is None


# ---------------------------------------------------------------------------
# ExtractorRegistry
# ---------------------------------------------------------------------------

class TestExtractorRegistry:
    def test_register_and_get_extractor(self):
        """Requirement 2.1: registered extractor is retrievable by source_type."""
        registry = ExtractorRegistry()
        registry.register("postgres", SuccessExtractor)

        extractor = registry.get("postgres")
        assert isinstance(extractor, SuccessExtractor)

    def test_get_unregistered_raises_source_type_not_found(self):
        """Requirement 2.5: unregistered source_type raises SourceTypeNotFoundError."""
        registry = ExtractorRegistry()
        with pytest.raises(SourceTypeNotFoundError, match="oracle_db"):
            registry.get("oracle_db")

    def test_extract_dispatches_to_correct_extractor(self):
        """Requirement 2.2: extract() dispatches to the registered extractor."""
        store, obs = make_shared_deps()
        registry = ExtractorRegistry(watermark_store=store, observability=obs)
        registry.register("postgres", SuccessExtractor)

        config = make_full_config(source_type="postgres")
        result = registry.extract(config, make_context())

        assert result.status == ExtractionStatus.SUCCESS
        assert result.rows_extracted == 100

    def test_extract_unregistered_raises_source_type_not_found(self):
        """Requirement 2.5: extract() raises SourceTypeNotFoundError for unknown type."""
        registry = ExtractorRegistry()
        config = make_full_config(source_type="oracle_db")
        with pytest.raises(SourceTypeNotFoundError):
            registry.extract(config, make_context())

    def test_multiple_source_types_registered(self):
        """Requirement 2.1: multiple source types can be registered independently."""
        registry = ExtractorRegistry()
        registry.register("postgres", SuccessExtractor)
        registry.register("rest_api", ConnectionValidExtractor)

        pg = registry.get("postgres")
        api = registry.get("rest_api")

        assert isinstance(pg, SuccessExtractor)
        assert isinstance(api, ConnectionValidExtractor)

    def test_registered_types_returns_all_types(self):
        """registered_types() returns all registered source_type strings."""
        registry = ExtractorRegistry()
        registry.register("postgres", SuccessExtractor)
        registry.register("s3", SuccessExtractor)
        registry.register("kafka", SuccessExtractor)

        types = registry.registered_types()
        assert set(types) == {"postgres", "s3", "kafka"}

    def test_is_registered_returns_true_for_known_type(self):
        registry = ExtractorRegistry()
        registry.register("postgres", SuccessExtractor)
        assert registry.is_registered("postgres") is True

    def test_is_registered_returns_false_for_unknown_type(self):
        registry = ExtractorRegistry()
        assert registry.is_registered("oracle_db") is False

    def test_registry_shares_watermark_store_across_extractors(self):
        """All extractors from the same registry share the same WatermarkStore."""
        store, obs = make_shared_deps()
        registry = ExtractorRegistry(watermark_store=store, observability=obs)
        registry.register("postgres", SuccessExtractor)
        registry.register("s3", SuccessExtractor)

        pg_extractor = registry.get("postgres")
        s3_extractor = registry.get("s3")

        # Both should use the same store instance
        assert pg_extractor._watermark_store is store
        assert s3_extractor._watermark_store is store

    def test_overwrite_registration(self):
        """Re-registering a source_type replaces the previous extractor."""
        registry = ExtractorRegistry()
        registry.register("postgres", SuccessExtractor)
        registry.register("postgres", FailingExtractor)

        extractor = registry.get("postgres")
        assert isinstance(extractor, FailingExtractor)

    def test_error_message_includes_source_type(self):
        """SourceTypeNotFoundError message includes the unregistered type name."""
        registry = ExtractorRegistry()
        with pytest.raises(SourceTypeNotFoundError) as exc_info:
            registry.get("my_custom_db")
        assert "my_custom_db" in str(exc_info.value)
