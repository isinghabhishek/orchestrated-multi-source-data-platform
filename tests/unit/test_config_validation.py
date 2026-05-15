"""
Unit tests for PipelineConfig and SourceConfig validation logic.
Tests all rejection cases: missing watermark_column, zero quality gates,
negative max_retries, duplicate dag_id.
Validates: Requirements 10.1–10.7, 6.7
"""
import pytest
from datetime import timedelta
from plugins.models import (
    PipelineConfig, SourceConfig, RetryPolicy, QualityGate,
    DataLayer, FailureAction, ExtractionMode, ConfigValidationError
)
from plugins.validators.config_validator import ConfigValidator


def make_valid_source() -> SourceConfig:
    return SourceConfig(
        source_id="src1",
        source_type="postgres",
        connection_id="conn_postgres",
    )


def make_valid_config(dag_id: str = "test_dag") -> PipelineConfig:
    return PipelineConfig(
        dag_id=dag_id,
        schedule_interval="@hourly",
        sources=[make_valid_source()],
        dbt_select="tag:silver",
        sla=timedelta(hours=2),
        retry_policy=RetryPolicy(),
        quality_gates=[QualityGate(checkpoint_name="bronze_cp", layer=DataLayer.BRONZE)],
    )


class TestDagIdUniqueness:
    def test_duplicate_dag_id_raises(self):
        """Requirement 10.1: duplicate dag_id must be rejected."""
        validator = ConfigValidator()
        validator.validate_pipeline_config(make_valid_config("my_dag"))
        with pytest.raises(ConfigValidationError, match="dag_id"):
            validator.validate_pipeline_config(make_valid_config("my_dag"))

    def test_different_dag_ids_accepted(self):
        validator = ConfigValidator()
        validator.validate_pipeline_config(make_valid_config("dag_a"))
        validator.validate_pipeline_config(make_valid_config("dag_b"))  # no error


class TestScheduleIntervalValidation:
    @pytest.mark.parametrize("valid_schedule", [
        "@hourly", "@daily", "@weekly", "@monthly", "@once",
        "0 * * * *", "*/15 * * * *", "0 6 * * 1-5",
    ])
    def test_valid_schedules_accepted(self, valid_schedule):
        """Requirement 10.2: valid cron and presets must be accepted."""
        validator = ConfigValidator()
        config = make_valid_config()
        config.schedule_interval = valid_schedule
        validator.validate_pipeline_config(config)  # no error

    @pytest.mark.parametrize("invalid_schedule", [
        "not-a-cron", "every hour", "99 99 99 99 99", "random_string",
    ])
    def test_invalid_schedules_rejected(self, invalid_schedule):
        """Requirement 10.2: invalid cron expressions must be rejected."""
        validator = ConfigValidator()
        config = make_valid_config()
        config.schedule_interval = invalid_schedule
        with pytest.raises(ConfigValidationError, match="schedule_interval"):
            validator.validate_pipeline_config(config)


class TestSLAValidation:
    def test_zero_sla_rejected(self):
        """Requirement 10.3: sla must be > 0."""
        validator = ConfigValidator()
        config = make_valid_config()
        config.sla = timedelta(seconds=0)
        with pytest.raises(ConfigValidationError, match="sla"):
            validator.validate_pipeline_config(config)

    def test_negative_sla_rejected(self):
        validator = ConfigValidator()
        config = make_valid_config()
        config.sla = timedelta(seconds=-1)
        with pytest.raises(ConfigValidationError, match="sla"):
            validator.validate_pipeline_config(config)

    def test_positive_sla_accepted(self):
        validator = ConfigValidator()
        config = make_valid_config()
        config.sla = timedelta(minutes=30)
        validator.validate_pipeline_config(config)  # no error


class TestQualityGatesValidation:
    def test_zero_quality_gates_rejected(self):
        """Requirement 10.4: at least one quality_gate required."""
        validator = ConfigValidator()
        config = make_valid_config()
        config.quality_gates = []
        with pytest.raises(ConfigValidationError, match="quality_gate"):
            validator.validate_pipeline_config(config)

    def test_one_quality_gate_accepted(self):
        validator = ConfigValidator()
        config = make_valid_config()
        config.quality_gates = [QualityGate(checkpoint_name="cp", layer=DataLayer.BRONZE)]
        validator.validate_pipeline_config(config)  # no error


class TestSourceTypeValidation:
    def test_unregistered_source_type_rejected(self):
        """Requirement 10.5: unregistered source_type must be rejected."""
        validator = ConfigValidator()
        config = make_valid_config()
        config.sources[0].source_type = "oracle_db"  # not registered
        with pytest.raises(ConfigValidationError, match="source_type"):
            validator.validate_pipeline_config(config)

    @pytest.mark.parametrize("source_type", [
        "rest_api", "postgres", "mysql", "s3", "kafka", "kinesis", "salesforce"
    ])
    def test_all_registered_source_types_accepted(self, source_type):
        validator = ConfigValidator()
        config = make_valid_config()
        config.sources[0].source_type = source_type
        validator.validate_pipeline_config(config)  # no error


class TestWatermarkColumnValidation:
    def test_incremental_without_watermark_column_rejected(self):
        """Requirement 10.6: incremental mode requires watermark_column."""
        validator = ConfigValidator()
        source = SourceConfig(
            source_id="src1",
            source_type="postgres",
            connection_id="conn1",
            extraction_mode=ExtractionMode.INCREMENTAL,
            watermark_column=None,  # missing!
        )
        with pytest.raises(ConfigValidationError, match="watermark_column"):
            validator.validate_source_config(source)

    def test_incremental_with_watermark_column_accepted(self):
        validator = ConfigValidator()
        source = SourceConfig(
            source_id="src1",
            source_type="postgres",
            connection_id="conn1",
            extraction_mode=ExtractionMode.INCREMENTAL,
            watermark_column="updated_at",
        )
        validator.validate_source_config(source)  # no error

    def test_full_mode_without_watermark_column_accepted(self):
        """Full extraction mode does not require watermark_column."""
        validator = ConfigValidator()
        source = SourceConfig(
            source_id="src1",
            source_type="postgres",
            connection_id="conn1",
            extraction_mode=ExtractionMode.FULL,
            watermark_column=None,
        )
        validator.validate_source_config(source)  # no error


class TestRetryPolicyValidation:
    def test_negative_max_retries_rejected(self):
        """Requirement 6.7: negative max_retries must be rejected."""
        validator = ConfigValidator()
        config = make_valid_config()
        config.retry_policy.max_retries = -1
        with pytest.raises(ConfigValidationError, match="max_retries"):
            validator.validate_pipeline_config(config)

    def test_zero_max_retries_accepted(self):
        validator = ConfigValidator()
        config = make_valid_config()
        config.retry_policy.max_retries = 0
        validator.validate_pipeline_config(config)  # no error
