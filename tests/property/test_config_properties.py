"""
Property 15: PipelineConfig Validation Rejects Invalid Cron
For any PipelineConfig where schedule_interval is not a valid cron expression
or recognized Airflow preset, DAGFactory validation SHALL reject the configuration
before producing any DAG.
Validates: Requirements 1.7, 10.2
"""
import pytest
from datetime import timedelta
from hypothesis import given, settings, assume
from hypothesis import strategies as st
from plugins.models import (
    PipelineConfig, SourceConfig, RetryPolicy, QualityGate,
    DataLayer, FailureAction, ExtractionMode, ConfigValidationError
)
from plugins.validators.config_validator import ConfigValidator, AIRFLOW_SCHEDULE_PRESETS

# Strategy for strings that are NOT valid cron expressions and NOT Airflow presets
invalid_cron_strategy = st.text(
    alphabet=st.characters(whitelist_categories=("Lu", "Ll", "Nd"), whitelist_characters="!@#$%^&*()"),
    min_size=1,
    max_size=50
).filter(lambda s: s not in AIRFLOW_SCHEDULE_PRESETS)


def make_minimal_pipeline_config(schedule_interval: str, dag_id: str = "test_dag") -> PipelineConfig:
    return PipelineConfig(
        dag_id=dag_id,
        schedule_interval=schedule_interval,
        sources=[
            SourceConfig(
                source_id="src1",
                source_type="postgres",
                connection_id="conn1",
            )
        ],
        dbt_select="tag:silver",
        sla=timedelta(hours=2),
        retry_policy=RetryPolicy(),
        quality_gates=[QualityGate(checkpoint_name="bronze_cp", layer=DataLayer.BRONZE)],
    )


@given(invalid_cron_strategy)
@settings(max_examples=100)
def test_invalid_cron_always_rejected(schedule_interval: str):
    """Property 15: Any non-cron, non-preset schedule_interval must be rejected."""
    # Filter out strings that happen to be valid cron expressions
    from croniter import croniter
    try:
        croniter(schedule_interval)
        assume(False)  # skip if it's accidentally a valid cron
    except (ValueError, KeyError):
        pass  # confirmed invalid cron

    validator = ConfigValidator()
    config = make_minimal_pipeline_config(schedule_interval)
    with pytest.raises(ConfigValidationError, match="schedule_interval"):
        validator.validate_pipeline_config(config)


@given(st.sampled_from(sorted(AIRFLOW_SCHEDULE_PRESETS)))
def test_valid_airflow_presets_accepted(preset: str):
    """Valid Airflow presets must always be accepted."""
    validator = ConfigValidator()
    config = make_minimal_pipeline_config(preset)
    # Should not raise
    validator.validate_pipeline_config(config)
