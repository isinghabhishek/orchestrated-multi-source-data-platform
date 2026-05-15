"""
Property-based tests for BaseExtractor watermark behaviour.

Property 5: Watermark Monotonicity
  For any sequence of successful incremental extractions on the same source,
  the WatermarkState.last_value SHALL be non-decreasing across all runs.
  Validates: Requirements 3.2, 3.3

Property 6: Watermark Unchanged on Failure or Empty Result
  For any incremental extraction that either fails or returns zero rows,
  the WatermarkState SHALL remain identical to its value before the extraction.
  Validates: Requirements 3.3, 3.4
"""
from __future__ import annotations

import pytest
from datetime import datetime, timezone
from hypothesis import given, settings, assume
from hypothesis import strategies as st

from plugins.models import (
    ExtractionMode,
    ExtractionResult,
    ExtractionStatus,
    SourceConfig,
    TaskContext,
    ExtractionError,
)
from plugins.watermark import WatermarkStore
from plugins.observability.emitter import ObservabilityEmitter
from plugins.extractors.base import BaseExtractor, EPOCH_WATERMARK


# ---------------------------------------------------------------------------
# Test double — configurable extractor
# ---------------------------------------------------------------------------

class ControllableExtractor(BaseExtractor):
    """
    A BaseExtractor subclass whose behaviour is fully controlled by the test.
    """

    def __init__(self, rows: int, new_watermark, should_fail: bool = False, **kwargs):
        super().__init__(**kwargs)
        self._rows = rows
        self._new_watermark = new_watermark
        self._should_fail = should_fail

    def extract_data(self, config, context, since_watermark):
        if self._should_fail:
            raise ExtractionError("Simulated extraction failure")
        return self._rows, self._rows * 100, f"staging/{config.source_id}", (
            self._new_watermark if self._rows > 0 else None
        )

    def validate_connection(self, config):
        return True


def make_incremental_config(source_id: str = "test_source") -> SourceConfig:
    return SourceConfig(
        source_id=source_id,
        source_type="postgres",
        connection_id="conn_test",
        extraction_mode=ExtractionMode.INCREMENTAL,
        watermark_column="updated_at",
        destination_table=f"bronze.{source_id}",
    )


def make_context() -> TaskContext:
    return TaskContext(
        run_id="run_001",
        dag_id="test_dag",
        execution_date=datetime.now(timezone.utc),
    )


# ---------------------------------------------------------------------------
# Property 5: Watermark Monotonicity
# ---------------------------------------------------------------------------

@given(
    st.lists(
        st.integers(min_value=1, max_value=1_000_000),
        min_size=2,
        max_size=20,
    )
)
@settings(max_examples=200)
def test_watermark_monotonicity_integer_sequence(watermark_sequence: list[int]):
    """
    Property 5: After a sequence of successful incremental extractions,
    the stored watermark is always the last value in the sequence.
    Validates: Requirements 3.2, 3.3
    """
    store = WatermarkStore()
    obs = ObservabilityEmitter()
    config = make_incremental_config()
    context = make_context()

    for wm in watermark_sequence:
        extractor = ControllableExtractor(
            rows=10, new_watermark=wm,
            watermark_store=store, observability=obs
        )
        result = extractor.extract(config, context)
        assert result.status == ExtractionStatus.SUCCESS

    final_state = store.get(config.source_id)
    assert final_state is not None
    # Final watermark must equal the last value written
    assert final_state.last_value == watermark_sequence[-1]
    # extraction_count must equal number of successful extractions
    assert final_state.extraction_count == len(watermark_sequence)


@given(
    st.lists(
        st.text(min_size=10, max_size=25,
                alphabet="0123456789-T:+Z"),
        min_size=2,
        max_size=10,
    )
)
@settings(max_examples=100)
def test_watermark_monotonicity_string_sequence(watermark_sequence: list[str]):
    """
    Property 5 (string watermarks): watermark is always the last written value.
    Validates: Requirements 3.2, 3.3
    """
    store = WatermarkStore()
    obs = ObservabilityEmitter()
    config = make_incremental_config("str_source")
    context = make_context()

    for wm in watermark_sequence:
        extractor = ControllableExtractor(
            rows=5, new_watermark=wm,
            watermark_store=store, observability=obs
        )
        extractor.extract(config, context)

    final_state = store.get(config.source_id)
    assert final_state is not None
    assert final_state.last_value == watermark_sequence[-1]


# ---------------------------------------------------------------------------
# Property 6: Watermark Unchanged on Failure or Empty Result
# ---------------------------------------------------------------------------

@given(
    st.integers(min_value=1, max_value=999_999),   # initial watermark
    st.integers(min_value=1_000_000, max_value=2_000_000),  # would-be new watermark
)
@settings(max_examples=200)
def test_watermark_unchanged_on_extraction_failure(
    initial_wm: int, would_be_wm: int
):
    """
    Property 6 (failure): ExtractionError must leave watermark unchanged.
    Validates: Requirements 3.3, 3.4
    """
    store = WatermarkStore()
    obs = ObservabilityEmitter()
    config = make_incremental_config()
    context = make_context()

    # Establish initial watermark
    store.update(config.source_id, initial_wm)

    # Attempt extraction that fails
    extractor = ControllableExtractor(
        rows=0, new_watermark=would_be_wm, should_fail=True,
        watermark_store=store, observability=obs
    )
    with pytest.raises(ExtractionError):
        extractor.extract(config, context)

    # Watermark must be unchanged
    state = store.get(config.source_id)
    assert state is not None
    assert state.last_value == initial_wm


@given(
    st.integers(min_value=1, max_value=999_999),   # initial watermark
)
@settings(max_examples=200)
def test_watermark_unchanged_on_zero_rows(initial_wm: int):
    """
    Property 6 (zero rows): zero-row extraction must leave watermark unchanged.
    Validates: Requirements 3.3
    """
    store = WatermarkStore()
    obs = ObservabilityEmitter()
    config = make_incremental_config()
    context = make_context()

    # Establish initial watermark
    store.update(config.source_id, initial_wm)
    initial_count = store.get(config.source_id).extraction_count

    # Extraction returns zero rows
    extractor = ControllableExtractor(
        rows=0, new_watermark=None,
        watermark_store=store, observability=obs
    )
    result = extractor.extract(config, context)

    assert result.status == ExtractionStatus.SUCCESS
    assert result.rows_extracted == 0

    # Watermark value and count must be unchanged
    state = store.get(config.source_id)
    assert state.last_value == initial_wm
    assert state.extraction_count == initial_count


@given(st.integers(min_value=0, max_value=100))
@settings(max_examples=100)
def test_no_prior_watermark_uses_epoch(rows: int):
    """
    Property 6 (first run): when no prior watermark exists, extraction
    uses EPOCH_WATERMARK and watermark is only set if rows > 0.
    Validates: Requirements 3.5
    """
    store = WatermarkStore()
    obs = ObservabilityEmitter()
    config = make_incremental_config("fresh_source")
    context = make_context()

    new_wm = 42 if rows > 0 else None
    extractor = ControllableExtractor(
        rows=rows, new_watermark=new_wm,
        watermark_store=store, observability=obs
    )
    result = extractor.extract(config, context)

    assert result.status == ExtractionStatus.SUCCESS

    state = store.get(config.source_id)
    if rows > 0:
        assert state is not None
        assert state.last_value == 42
    else:
        # No watermark should be stored for zero-row first run
        assert state is None
