"""
Validation logic for PipelineConfig and SourceConfig.
Raises ConfigValidationError with descriptive messages on any violation.
"""
import re
from croniter import croniter
from plugins.models import (
    PipelineConfig, SourceConfig, ExtractionMode, ConfigValidationError
)

AIRFLOW_SCHEDULE_PRESETS = {
    "@once", "@hourly", "@daily", "@weekly", "@monthly", "@yearly", "None"
}

REGISTERED_SOURCE_TYPES = {
    "rest_api", "postgres", "mysql", "s3", "kafka", "kinesis", "salesforce"
}


class ConfigValidator:
    def __init__(self):
        self._registered_dag_ids: set[str] = set()

    def validate_pipeline_config(self, config: PipelineConfig) -> None:
        """Validate a PipelineConfig. Raises ConfigValidationError on any violation."""
        self._validate_dag_id_unique(config.dag_id)
        self._validate_schedule_interval(config.schedule_interval)
        self._validate_sla(config.sla)
        self._validate_quality_gates(config.quality_gates)
        self._validate_retry_policy(config.retry_policy)
        for source in config.sources:
            self.validate_source_config(source)
        # Register dag_id after all validations pass
        self._registered_dag_ids.add(config.dag_id)

    def validate_source_config(self, config: SourceConfig) -> None:
        """Validate a SourceConfig. Raises ConfigValidationError on any violation."""
        self._validate_source_type(config.source_type)
        self._validate_watermark_column(config)

    def reset_registry(self) -> None:
        """Clear registered dag_ids (useful for testing)."""
        self._registered_dag_ids.clear()

    def _validate_dag_id_unique(self, dag_id: str) -> None:
        if dag_id in self._registered_dag_ids:
            raise ConfigValidationError(
                f"dag_id '{dag_id}' is already registered. dag_id must be unique across all pipelines."
            )

    def _validate_schedule_interval(self, schedule_interval: str) -> None:
        if schedule_interval in AIRFLOW_SCHEDULE_PRESETS:
            return
        try:
            croniter(schedule_interval)
        except (ValueError, KeyError):
            raise ConfigValidationError(
                f"schedule_interval '{schedule_interval}' is not a valid cron expression "
                f"or recognized Airflow preset. Valid presets: {AIRFLOW_SCHEDULE_PRESETS}"
            )

    def _validate_sla(self, sla) -> None:
        from datetime import timedelta
        if not isinstance(sla, timedelta) or sla.total_seconds() <= 0:
            raise ConfigValidationError(
                f"sla must be a positive timedelta. Got: {sla}"
            )

    def _validate_quality_gates(self, quality_gates: list) -> None:
        if not quality_gates:
            raise ConfigValidationError(
                "At least one quality_gate must be defined per pipeline. Got zero quality gates."
            )

    def _validate_retry_policy(self, retry_policy) -> None:
        if retry_policy.max_retries < 0:
            raise ConfigValidationError(
                f"RetryPolicy.max_retries must be >= 0. Got: {retry_policy.max_retries}"
            )

    def _validate_source_type(self, source_type: str) -> None:
        if source_type not in REGISTERED_SOURCE_TYPES:
            raise ConfigValidationError(
                f"source_type '{source_type}' is not registered. "
                f"Registered types: {sorted(REGISTERED_SOURCE_TYPES)}"
            )

    def _validate_watermark_column(self, config: SourceConfig) -> None:
        if config.extraction_mode == ExtractionMode.INCREMENTAL and config.watermark_column is None:
            raise ConfigValidationError(
                f"SourceConfig '{config.source_id}': watermark_column is required "
                f"when extraction_mode is INCREMENTAL."
            )
