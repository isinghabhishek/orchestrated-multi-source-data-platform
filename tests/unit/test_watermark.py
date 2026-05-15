"""
Unit tests for WatermarkStore.
Tests initial None return, update persistence, extraction_count increment,
concurrent update safety, and delete behavior.
Requirements: 3.1–3.5
"""
import threading
import pytest
from datetime import datetime, timezone, timedelta
from plugins.models import WatermarkState
from plugins.watermark import WatermarkStore


class TestGetWatermark:
    def test_get_returns_none_for_unknown_source(self):
        """Requirement 3.5: first run returns None (no prior watermark)."""
        store = WatermarkStore()
        result = store.get("source_that_never_ran")
        assert result is None

    def test_get_returns_none_for_different_source(self):
        """get() is source-scoped — other sources don't bleed through."""
        store = WatermarkStore()
        store.update("source_a", "2025-01-01T00:00:00")
        result = store.get("source_b")
        assert result is None

    def test_get_returns_watermark_state_after_update(self):
        """Requirement 3.2: get() returns WatermarkState after update."""
        store = WatermarkStore()
        store.update("pg_orders", "2025-06-01T12:00:00")
        state = store.get("pg_orders")

        assert state is not None
        assert isinstance(state, WatermarkState)
        assert state.source_id == "pg_orders"
        assert state.last_value == "2025-06-01T12:00:00"

    def test_get_returns_latest_value_after_multiple_updates(self):
        """get() always returns the most recent watermark value."""
        store = WatermarkStore()
        store.update("src", "2025-01-01")
        store.update("src", "2025-06-01")
        store.update("src", "2025-12-01")

        state = store.get("src")
        assert state.last_value == "2025-12-01"


class TestUpdateWatermark:
    def test_update_persists_string_watermark(self):
        """Requirement 3.2: string watermarks (ISO timestamps) are persisted."""
        store = WatermarkStore()
        state = store.update("api_source", "2025-03-15T08:30:00+00:00")

        assert state.source_id == "api_source"
        assert state.last_value == "2025-03-15T08:30:00+00:00"
        assert state.extraction_count == 1

    def test_update_persists_integer_watermark(self):
        """Integer watermarks (Kafka offsets, sequence numbers) are persisted."""
        store = WatermarkStore()
        state = store.update("kafka_topic", 42_000)

        assert state.last_value == 42_000
        assert state.extraction_count == 1

    def test_update_persists_dict_watermark(self):
        """Dict watermarks (multi-column cursors) are persisted."""
        store = WatermarkStore()
        cursor = {"partition": 3, "offset": 9_999}
        state = store.update("kafka_partitioned", cursor)

        assert state.last_value == cursor

    def test_update_increments_extraction_count(self):
        """Requirement 3.2: extraction_count increments on each update."""
        store = WatermarkStore()
        store.update("src", "v1")
        store.update("src", "v2")
        state = store.update("src", "v3")

        assert state.extraction_count == 3

    def test_update_sets_last_updated_to_utc_now(self):
        """last_updated is set to current UTC time on each update."""
        before = datetime.now(timezone.utc)
        store = WatermarkStore()
        state = store.update("src", "value")
        after = datetime.now(timezone.utc)

        # last_updated should be between before and after
        # Handle both tz-aware and tz-naive comparisons
        lu = state.last_updated
        if lu.tzinfo is None:
            lu = lu.replace(tzinfo=timezone.utc)
        assert before <= lu <= after

    def test_update_returns_new_watermark_state(self):
        """update() returns the new WatermarkState immediately."""
        store = WatermarkStore()
        returned = store.update("src", 100)
        fetched = store.get("src")

        assert returned.last_value == fetched.last_value
        assert returned.extraction_count == fetched.extraction_count

    def test_update_overwrites_previous_value(self):
        """Requirement 3.2: update() replaces the previous watermark value."""
        store = WatermarkStore()
        store.update("src", "old_value")
        store.update("src", "new_value")

        state = store.get("src")
        assert state.last_value == "new_value"


class TestWatermarkIsolation:
    def test_multiple_sources_are_independent(self):
        """Each source_id has its own independent watermark."""
        store = WatermarkStore()
        store.update("source_a", "ts_a_v1")
        store.update("source_b", "ts_b_v1")
        store.update("source_a", "ts_a_v2")

        state_a = store.get("source_a")
        state_b = store.get("source_b")

        assert state_a.last_value == "ts_a_v2"
        assert state_a.extraction_count == 2
        assert state_b.last_value == "ts_b_v1"
        assert state_b.extraction_count == 1

    def test_list_sources_returns_all_tracked_sources(self):
        """list_sources() returns all source_ids with stored watermarks."""
        store = WatermarkStore()
        store.update("src_1", "v1")
        store.update("src_2", "v2")
        store.update("src_3", "v3")

        sources = store.list_sources()
        assert set(sources) == {"src_1", "src_2", "src_3"}

    def test_list_sources_empty_on_new_store(self):
        """list_sources() returns empty list on a fresh store."""
        store = WatermarkStore()
        assert store.list_sources() == []


class TestDeleteWatermark:
    def test_delete_removes_watermark(self):
        """delete() removes the watermark so get() returns None again."""
        store = WatermarkStore()
        store.update("src", "value")
        assert store.get("src") is not None

        deleted = store.delete("src")
        assert deleted is True
        assert store.get("src") is None

    def test_delete_nonexistent_returns_false(self):
        """delete() returns False when source_id has no watermark."""
        store = WatermarkStore()
        result = store.delete("nonexistent_source")
        assert result is False

    def test_delete_resets_extraction_count(self):
        """After delete + re-update, extraction_count starts from 1 again."""
        store = WatermarkStore()
        store.update("src", "v1")
        store.update("src", "v2")
        store.delete("src")
        state = store.update("src", "v3")

        assert state.extraction_count == 1


class TestConcurrentUpdates:
    def test_concurrent_updates_are_thread_safe(self):
        """
        Requirement 3.2: concurrent updates from multiple threads must not
        corrupt the watermark store.
        """
        store = WatermarkStore()
        errors: list[Exception] = []
        results: list[WatermarkState] = []
        lock = threading.Lock()

        def update_worker(value: int) -> None:
            try:
                state = store.update("shared_source", value)
                with lock:
                    results.append(state)
            except Exception as exc:
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=update_worker, args=(i,)) for i in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert errors == [], f"Thread errors: {errors}"
        assert len(results) == 20

        # Final state must be one of the written values
        final = store.get("shared_source")
        assert final is not None
        assert final.last_value in list(range(20))
        # extraction_count must equal number of successful updates
        assert final.extraction_count == 20

    def test_concurrent_reads_are_thread_safe(self):
        """Concurrent reads must not raise or return corrupted data."""
        store = WatermarkStore()
        store.update("read_source", "stable_value")
        errors: list[Exception] = []

        def read_worker() -> None:
            try:
                state = store.get("read_source")
                assert state is not None
                assert state.last_value == "stable_value"
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=read_worker) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert errors == [], f"Thread errors: {errors}"


class TestWatermarkMonotonicity:
    def test_watermark_monotonicity_with_timestamps(self):
        """
        Requirement 3.2: simulating sequential extractions — watermark values
        should reflect the progression of time (monotonically increasing timestamps).
        """
        store = WatermarkStore()
        timestamps = [
            "2025-01-01T00:00:00",
            "2025-02-01T00:00:00",
            "2025-03-01T00:00:00",
            "2025-04-01T00:00:00",
        ]

        for ts in timestamps:
            store.update("time_source", ts)

        final = store.get("time_source")
        assert final.last_value == timestamps[-1]
        assert final.extraction_count == len(timestamps)
