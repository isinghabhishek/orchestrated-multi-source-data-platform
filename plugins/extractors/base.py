"""
BaseExtractor — abstract base class for all source-specific extractors.

Defines the common interface and implements shared logic:
- Incremental watermark extraction (query WHERE watermark_col > last_value)
- Watermark update on success, unchanged on failure or zero rows
- Observability event emission on every extraction attempt

Requirements: 2.3, 2.4, 2.6, 2.7, 3.1, 3.2, 3.3, 3.4, 3.5
"""
from __future__ import annotations

import logging
import time
import uuid
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any

from plugins.models import (
    ExtractionMode,
    ExtractionResult,
    ExtractionStatus,
    EventSeverity,
    EventType,
    PipelineEvent,
    SourceConfig,
    TaskContext,
    WatermarkState,
    ExtractionError,
)
from plugins.watermark import WatermarkStore
from plugins.observability.emitter import ObservabilityEmitter

logger = logging.getLogger(__name__)

# Sentinel used when no prior watermark exists (epoch / beginning of time)
EPOCH_WATERMARK = "1970-01-01T00:00:00+00:00"


class BaseExtractor(ABC):
    """
    Abstract base class for all source-specific extractors.

    Subclasses must implement:
      - extract_data(): perform the actual data fetch and write
      - validate_connection(): verify the source is reachable

    The base class handles:
      - Watermark management (get / update / leave unchanged)
      - Observability event emission
      - Incremental vs full extraction mode routing

    INVARIANTS:
      - On success with rows > 0: watermark is updated to new_watermark_value
      - On success with rows == 0: watermark is unchanged
      - On failure (ExtractionError): watermark is unchanged
      - An observability event is always emitted after each attempt

    Requirements: 2.3, 2.4, 2.6, 2.7, 3.1, 3.2, 3.3, 3.4, 3.5
    """

    def __init__(
        self,
        watermark_store: WatermarkStore | None = None,
        observability: ObservabilityEmitter | None = None,
    ):
        self._watermark_store = watermark_store or WatermarkStore()
        self._observability = observability or ObservabilityEmitter()

    # ------------------------------------------------------------------
    # Abstract interface — subclasses must implement these
    # ------------------------------------------------------------------

    @abstractmethod
    def extract_data(
        self,
        config: SourceConfig,
        context: TaskContext,
        since_watermark: Any,
    ) -> tuple[int, int, str, Any | None]:
        """
        Perform the actual data extraction.

        Args:
            config: Source configuration.
            context: Task execution context.
            since_watermark: The watermark value to extract from (EPOCH for full load).

        Returns:
            Tuple of (rows_extracted, bytes_written, destination_uri, new_watermark_value)
            - new_watermark_value should be None if zero rows were extracted

        Raises:
            ExtractionError: on unrecoverable failure (no partial data written)
        """
        ...

    @abstractmethod
    def validate_connection(self, config: SourceConfig) -> bool:
        """
        Verify the source connection is reachable before extraction.

        Returns:
            True if connection is valid.

        Raises:
            ExtractionError: if connection cannot be established.
        """
        ...

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    def extract(self, config: SourceConfig, context: TaskContext) -> ExtractionResult:
        """
        Execute extraction with watermark management and observability.

        PRECONDITIONS:
          - config.connection_id resolves to a valid, reachable connection
          - For incremental mode: watermark store is accessible
          - context.execution_date <= now()

        POSTCONDITIONS:
          - On success with rows > 0: watermark updated, status == SUCCESS
          - On success with rows == 0: watermark unchanged, status == SUCCESS
          - On failure: raises ExtractionError, watermark unchanged

        Requirements: 2.3, 2.4, 2.6, 2.7, 3.1, 3.2, 3.3, 3.4, 3.5
        """
        start_time = time.monotonic()

        # Determine watermark to extract from
        since_watermark: Any = EPOCH_WATERMARK
        if config.extraction_mode == ExtractionMode.INCREMENTAL:
            state = self._watermark_store.get(config.source_id)
            since_watermark = state.last_value if state is not None else EPOCH_WATERMARK

        try:
            rows, bytes_written, destination_uri, new_watermark = self.extract_data(
                config, context, since_watermark
            )
        except ExtractionError:
            # Watermark unchanged on failure — re-raise after emitting event
            duration = time.monotonic() - start_time
            result = ExtractionResult(
                source_id=config.source_id,
                rows_extracted=0,
                bytes_written=0,
                destination_uri="",
                watermark_value=since_watermark,
                duration_seconds=duration,
                status=ExtractionStatus.FAILED,
                errors=["ExtractionError raised — watermark unchanged"],
            )
            self._emit_extraction_event(config, context, result)
            raise
        except Exception as exc:
            # Wrap unexpected exceptions as ExtractionError
            duration = time.monotonic() - start_time
            result = ExtractionResult(
                source_id=config.source_id,
                rows_extracted=0,
                bytes_written=0,
                destination_uri="",
                watermark_value=since_watermark,
                duration_seconds=duration,
                status=ExtractionStatus.FAILED,
                errors=[str(exc)],
            )
            self._emit_extraction_event(config, context, result)
            raise ExtractionError(f"Unexpected error in {config.source_id}: {exc}") from exc

        duration = time.monotonic() - start_time

        # Update watermark only if rows were extracted
        final_watermark = since_watermark
        if rows > 0 and new_watermark is not None:
            if config.extraction_mode == ExtractionMode.INCREMENTAL:
                self._watermark_store.update(config.source_id, new_watermark)
            final_watermark = new_watermark
        else:
            logger.info(
                "Source '%s': zero rows extracted — watermark unchanged (%s)",
                config.source_id, since_watermark
            )

        result = ExtractionResult(
            source_id=config.source_id,
            rows_extracted=rows,
            bytes_written=bytes_written,
            destination_uri=destination_uri,
            watermark_value=final_watermark,
            duration_seconds=duration,
            status=ExtractionStatus.SUCCESS,
        )
        self._emit_extraction_event(config, context, result)
        return result

    def get_watermark(self, source_id: str) -> WatermarkState | None:
        """
        Return the current WatermarkState for source_id, or None if no prior run.

        Requirements: 3.1, 3.5
        """
        return self._watermark_store.get(source_id)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _emit_extraction_event(
        self,
        config: SourceConfig,
        context: TaskContext,
        result: ExtractionResult,
    ) -> None:
        """Emit an extraction metadata event to the observability layer."""
        severity = (
            EventSeverity.ERROR
            if result.status == ExtractionStatus.FAILED
            else EventSeverity.INFO
        )
        event = PipelineEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.EXTRACTION,
            dag_id=context.dag_id,
            dag_run_id=context.run_id,
            task_id=f"extract_{config.source_id}",
            timestamp=datetime.now(timezone.utc),
            payload={
                "source_id": config.source_id,
                "source_type": config.source_type,
                "rows_extracted": result.rows_extracted,
                "bytes_written": result.bytes_written,
                "destination_table": config.destination_table,
                "status": result.status.value,
                "duration_seconds": result.duration_seconds,
                "watermark_value": str(result.watermark_value),
                "errors": result.errors,
            },
            severity=severity,
            triggered_by=context.triggered_by,
        )
        try:
            self._observability.emit(event)
        except Exception as exc:
            # Observability failures must never block extraction
            logger.warning("Failed to emit extraction event for '%s': %s", config.source_id, exc)
