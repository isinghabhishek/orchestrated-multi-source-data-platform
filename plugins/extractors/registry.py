"""
ExtractorRegistry — pluggable registry mapping source_type to extractor classes.

Dispatches extraction calls to the correct BaseExtractor implementation
based on SourceConfig.source_type.

Requirements: 2.1, 2.2, 2.5
"""
from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from plugins.models import (
    ExtractionResult,
    SourceConfig,
    SourceTypeNotFoundError,
    TaskContext,
)
from plugins.observability.emitter import ObservabilityEmitter
from plugins.watermark import WatermarkStore

if TYPE_CHECKING:
    from plugins.extractors.base import BaseExtractor

logger = logging.getLogger(__name__)

# Supported source types — pre-registered on first import
SUPPORTED_SOURCE_TYPES = frozenset({
    "rest_api",
    "postgres",
    "mysql",
    "s3",
    "kafka",
    "kinesis",
    "salesforce",
})


class ExtractorRegistry:
    """
    Registry that maps source_type strings to BaseExtractor subclasses.

    Usage:
        registry = ExtractorRegistry()
        registry.register("postgres", PostgresExtractor)
        result = registry.extract(source_config, context)

    INVARIANTS:
      - get() raises SourceTypeNotFoundError for unregistered source_types
      - extract() dispatches to the registered extractor for source_config.source_type
      - All registered extractors share the same WatermarkStore and ObservabilityEmitter

    Requirements: 2.1, 2.2, 2.5
    """

    def __init__(
        self,
        watermark_store: WatermarkStore | None = None,
        observability: ObservabilityEmitter | None = None,
    ):
        self._registry: dict[str, type[BaseExtractor]] = {}
        self._watermark_store = watermark_store or WatermarkStore()
        self._observability = observability or ObservabilityEmitter()

    def register(self, source_type: str, extractor_class: type[BaseExtractor]) -> None:
        """
        Register an extractor class for a given source_type.

        Args:
            source_type: The source type identifier (e.g. "postgres", "rest_api").
            extractor_class: A BaseExtractor subclass (not an instance).

        Requirements: 2.1
        """
        self._registry[source_type] = extractor_class
        logger.debug("Registered extractor '%s' for source_type '%s'",
                     extractor_class.__name__, source_type)

    def get(self, source_type: str) -> BaseExtractor:
        """
        Return an instantiated extractor for source_type.

        POSTCONDITIONS:
          - Returns a BaseExtractor instance wired with shared WatermarkStore
            and ObservabilityEmitter
          - Raises SourceTypeNotFoundError if source_type is not registered

        Requirements: 2.2, 2.5
        """
        extractor_class = self._registry.get(source_type)
        if extractor_class is None:
            raise SourceTypeNotFoundError(
                f"No extractor registered for source_type '{source_type}'. "
                f"Registered types: {sorted(self._registry.keys())}"
            )
        return extractor_class(
            watermark_store=self._watermark_store,
            observability=self._observability,
        )

    def extract(
        self,
        source_config: SourceConfig,
        context: TaskContext,
    ) -> ExtractionResult:
        """
        Dispatch extraction to the registered extractor for source_config.source_type.

        POSTCONDITIONS:
          - Delegates to the correct BaseExtractor.extract() implementation
          - Raises SourceTypeNotFoundError if source_type is not registered

        Requirements: 2.2
        """
        extractor = self.get(source_config.source_type)
        return extractor.extract(source_config, context)

    def is_registered(self, source_type: str) -> bool:
        """Return True if source_type has a registered extractor."""
        return source_type in self._registry

    def registered_types(self) -> list[str]:
        """Return sorted list of all registered source_type strings."""
        return sorted(self._registry.keys())
