"""
Unit tests for DataContractValidator.
Tests all three FailureAction modes, zero-expectation rejection,
metadata store publish on pass and fail.
Requirements: 4.1–4.7
"""
from __future__ import annotations

import uuid
import pytest
from datetime import datetime, timezone

from plugins.models import (
    ContractViolationError,
    DataLayer,
    EventType,
    ExpectationFailure,
    FailureAction,
    ValidationResult,
)
from plugins.observability.emitter import ObservabilityEmitter
from plugins.validators.contract import (
    BatchRequest,
    DataContractValidator,
    InMemoryGEContext,
    ValidationContext,
    make_failing_checkpoint,
    make_passing_checkpoint,
    make_zero_expectation_checkpoint,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_validator(checkpoints: dict | None = None) -> tuple[DataContractValidator, ObservabilityEmitter]:
    """Create a DataContractValidator with an InMemoryGEContext and ObservabilityEmitter."""
    ge_ctx = InMemoryGEContext()
    if checkpoints:
        for name, fn in checkpoints.items():
            ge_ctx.register_checkpoint(name, fn)
    obs = ObservabilityEmitter()
    validator = DataContractValidator(ge_context=ge_ctx, observability=obs)
    return validator, obs


def make_batch(data: list[dict] | None = None) -> BatchRequest:
    return BatchRequest("test_ds", "test_asset", inline_data=data or [{"id": 1}])


def make_ctx(layer: DataLayer = DataLayer.BRONZE, run_id: str | None = None) -> ValidationContext:
    return ValidationContext(
        run_id=run_id or str(uuid.uuid4()),
        layer=layer,
        dag_id="test_dag",
    )


def make_failed_result(
    checkpoint_name: str = "bronze_cp",
    layer: DataLayer = DataLayer.BRONZE,
    evaluated: int = 5,
    failed: int = 2,
) -> ValidationResult:
    return ValidationResult(
        checkpoint_name=checkpoint_name,
        layer=layer,
        success=False,
        evaluated_expectations=evaluated,
        failed_expectations=failed,
        failure_details=[
            ExpectationFailure(
                expectation_type="expect_column_values_to_not_be_null",
                column=f"col_{i}",
                observed_value=None,
                expected_value="not_null",
            )
            for i in range(failed)
        ],
        run_id=str(uuid.uuid4()),
        batch_id=str(uuid.uuid4()),
    )


def make_passed_result(
    checkpoint_name: str = "bronze_cp",
    layer: DataLayer = DataLayer.BRONZE,
) -> ValidationResult:
    return ValidationResult(
        checkpoint_name=checkpoint_name,
        layer=layer,
        success=True,
        evaluated_expectations=5,
        failed_expectations=0,
        failure_details=[],
        run_id=str(uuid.uuid4()),
        batch_id=str(uuid.uuid4()),
    )


# ---------------------------------------------------------------------------
# run_checkpoint() — basic mapping
# ---------------------------------------------------------------------------

class TestRunCheckpoint:
    def test_passing_checkpoint_returns_success_true(self):
        """Requirement 4.1: passing checkpoint returns ValidationResult with success=True."""
        validator, _ = make_validator({"bronze_cp": make_passing_checkpoint(evaluated=5)})
        result = validator.run_checkpoint("bronze_cp", make_batch(), make_ctx())

        assert result.success is True
        assert result.evaluated_expectations == 5
        assert result.failed_expectations == 0
        assert result.failure_details == []

    def test_failing_checkpoint_returns_success_false(self):
        """Requirement 4.1: failing checkpoint returns ValidationResult with success=False."""
        validator, _ = make_validator({"bronze_cp": make_failing_checkpoint(evaluated=5, failed=2)})
        result = validator.run_checkpoint("bronze_cp", make_batch(), make_ctx())

        assert result.success is False
        assert result.evaluated_expectations == 5
        assert result.failed_expectations == 2
        assert len(result.failure_details) == 2

    def test_failure_details_contain_expectation_type(self):
        """Requirement 4.2: failure_details include expectation_type."""
        validator, _ = make_validator({"bronze_cp": make_failing_checkpoint(evaluated=3, failed=1)})
        result = validator.run_checkpoint("bronze_cp", make_batch(), make_ctx())

        assert len(result.failure_details) == 1
        assert result.failure_details[0].expectation_type == "expect_column_values_to_not_be_null"

    def test_failure_details_contain_column(self):
        """Requirement 4.2: failure_details include column name."""
        validator, _ = make_validator({"bronze_cp": make_failing_checkpoint(evaluated=3, failed=1)})
        result = validator.run_checkpoint("bronze_cp", make_batch(), make_ctx())

        assert result.failure_details[0].column == "col_0"

    def test_checkpoint_name_preserved_in_result(self):
        """ValidationResult.checkpoint_name matches the requested checkpoint."""
        validator, _ = make_validator({"my_checkpoint": make_passing_checkpoint()})
        result = validator.run_checkpoint("my_checkpoint", make_batch(), make_ctx())
        assert result.checkpoint_name == "my_checkpoint"

    def test_layer_preserved_in_result(self):
        """ValidationResult.layer matches the context layer."""
        validator, _ = make_validator({"silver_cp": make_passing_checkpoint()})
        result = validator.run_checkpoint("silver_cp", make_batch(), make_ctx(layer=DataLayer.SILVER))
        assert result.layer == DataLayer.SILVER

    def test_run_id_preserved_in_result(self):
        """ValidationResult.run_id matches the context run_id."""
        run_id = "run_abc_123"
        validator, _ = make_validator({"cp": make_passing_checkpoint()})
        result = validator.run_checkpoint("cp", make_batch(), make_ctx(run_id=run_id))
        assert result.run_id == run_id

    def test_unknown_checkpoint_raises_value_error(self):
        """Unregistered checkpoint name raises ValueError."""
        validator, _ = make_validator()
        with pytest.raises(ValueError, match="not found"):
            validator.run_checkpoint("nonexistent_cp", make_batch(), make_ctx())

    def test_zero_expectations_raises_value_error(self):
        """Requirement 4.7: checkpoint with zero expectations is rejected."""
        validator, _ = make_validator({"zero_cp": make_zero_expectation_checkpoint()})
        with pytest.raises(ValueError, match="zero evaluated expectations"):
            validator.run_checkpoint("zero_cp", make_batch(), make_ctx())


# ---------------------------------------------------------------------------
# run_checkpoint() — observability
# ---------------------------------------------------------------------------

class TestRunCheckpointObservability:
    def test_passing_checkpoint_publishes_validation_event(self):
        """Requirement 4.6: passing checkpoint publishes event to metadata store."""
        run_id = str(uuid.uuid4())
        validator, obs = make_validator({"bronze_cp": make_passing_checkpoint()})
        validator.run_checkpoint("bronze_cp", make_batch(), make_ctx(run_id=run_id))

        events = obs.get_events_for_run(run_id)
        assert len(events) == 1
        assert events[0].event_type == EventType.VALIDATION
        assert events[0].payload["success"] is True

    def test_failing_checkpoint_publishes_validation_event(self):
        """Requirement 4.6: failing checkpoint also publishes event to metadata store."""
        run_id = str(uuid.uuid4())
        validator, obs = make_validator({"bronze_cp": make_failing_checkpoint()})
        validator.run_checkpoint("bronze_cp", make_batch(), make_ctx(run_id=run_id))

        events = obs.get_events_for_run(run_id)
        assert len(events) == 1
        assert events[0].payload["success"] is False
        assert events[0].payload["failed_expectations"] == 2

    def test_event_payload_contains_checkpoint_name(self):
        """Event payload includes checkpoint_name."""
        run_id = str(uuid.uuid4())
        validator, obs = make_validator({"my_cp": make_passing_checkpoint()})
        validator.run_checkpoint("my_cp", make_batch(), make_ctx(run_id=run_id))

        events = obs.get_events_for_run(run_id)
        assert events[0].payload["checkpoint_name"] == "my_cp"

    def test_event_payload_contains_layer(self):
        """Event payload includes layer."""
        run_id = str(uuid.uuid4())
        validator, obs = make_validator({"gold_cp": make_passing_checkpoint()})
        validator.run_checkpoint("gold_cp", make_batch(), make_ctx(layer=DataLayer.GOLD, run_id=run_id))

        events = obs.get_events_for_run(run_id)
        assert events[0].payload["layer"] == "gold"


# ---------------------------------------------------------------------------
# assert_contract() — RAISE mode
# ---------------------------------------------------------------------------

class TestAssertContractRaise:
    def test_raise_on_failed_result(self):
        """Requirement 4.3: RAISE mode raises ContractViolationError on failure."""
        validator, _ = make_validator()
        result = make_failed_result()

        with pytest.raises(ContractViolationError):
            validator.assert_contract(result, FailureAction.RAISE)

    def test_raise_error_message_contains_checkpoint_name(self):
        """ContractViolationError message includes checkpoint name."""
        validator, _ = make_validator()
        result = make_failed_result(checkpoint_name="bronze_checkpoint")

        with pytest.raises(ContractViolationError, match="bronze_checkpoint"):
            validator.assert_contract(result, FailureAction.RAISE)

    def test_raise_error_message_contains_layer(self):
        """ContractViolationError message includes layer name."""
        validator, _ = make_validator()
        result = make_failed_result(layer=DataLayer.SILVER)

        with pytest.raises(ContractViolationError, match="silver"):
            validator.assert_contract(result, FailureAction.RAISE)

    def test_raise_does_not_raise_on_passing_result(self):
        """RAISE mode does not raise when result.success is True."""
        validator, _ = make_validator()
        result = make_passed_result()
        validator.assert_contract(result, FailureAction.RAISE)  # must not raise

    def test_raise_blocks_downstream_by_raising(self):
        """Requirement 4.3: RAISE mode raises — caller must catch to proceed."""
        validator, _ = make_validator()
        result = make_failed_result()
        raised = False
        try:
            validator.assert_contract(result, FailureAction.RAISE)
        except ContractViolationError:
            raised = True
        assert raised is True


# ---------------------------------------------------------------------------
# assert_contract() — WARN mode
# ---------------------------------------------------------------------------

class TestAssertContractWarn:
    def test_warn_does_not_raise_on_failed_result(self):
        """Requirement 4.4: WARN mode does not raise on failure."""
        validator, _ = make_validator()
        result = make_failed_result()
        validator.assert_contract(result, FailureAction.WARN)  # must not raise

    def test_warn_emits_violation_event(self):
        """Requirement 4.4: WARN mode emits a contract violation event."""
        validator, obs = make_validator()
        result = make_failed_result()
        validator.assert_contract(result, FailureAction.WARN)

        events = obs.get_events_for_run(result.run_id)
        assert len(events) == 1
        assert events[0].payload["violation_type"] == "contract_violation"

    def test_warn_does_not_raise_on_passing_result(self):
        """WARN mode does not raise when result.success is True."""
        validator, _ = make_validator()
        result = make_passed_result()
        validator.assert_contract(result, FailureAction.WARN)  # must not raise

    def test_warn_does_not_quarantine_rows(self):
        """WARN mode does not add rows to quarantine."""
        validator, _ = make_validator()
        result = make_failed_result()
        validator.assert_contract(result, FailureAction.WARN, failing_rows=[{"id": 1}])
        assert validator.get_quarantine() == []


# ---------------------------------------------------------------------------
# assert_contract() — QUARANTINE mode
# ---------------------------------------------------------------------------

class TestAssertContractQuarantine:
    def test_quarantine_does_not_raise_on_failed_result(self):
        """Requirement 4.5: QUARANTINE mode does not raise on failure."""
        validator, _ = make_validator()
        result = make_failed_result()
        validator.assert_contract(result, FailureAction.QUARANTINE, failing_rows=[{"id": 1}])

    def test_quarantine_writes_failing_rows(self):
        """Requirement 4.5: failing rows are written to quarantine store."""
        validator, _ = make_validator()
        result = make_failed_result()
        failing_rows = [{"id": 1, "col_0": None}, {"id": 2, "col_0": None}]
        validator.assert_contract(result, FailureAction.QUARANTINE, failing_rows=failing_rows)

        quarantine = validator.get_quarantine()
        assert len(quarantine) == 1
        assert quarantine[0]["rows"] == failing_rows
        assert quarantine[0]["row_count"] == 2

    def test_quarantine_records_checkpoint_name(self):
        """Quarantine entry includes checkpoint_name for traceability."""
        validator, _ = make_validator()
        result = make_failed_result(checkpoint_name="bronze_cp")
        validator.assert_contract(result, FailureAction.QUARANTINE, failing_rows=[{"id": 1}])

        quarantine = validator.get_quarantine()
        assert quarantine[0]["checkpoint_name"] == "bronze_cp"

    def test_quarantine_emits_violation_event(self):
        """Requirement 4.5: QUARANTINE mode emits a contract violation event."""
        validator, obs = make_validator()
        result = make_failed_result()
        validator.assert_contract(result, FailureAction.QUARANTINE, failing_rows=[{"id": 1}])

        events = obs.get_events_for_run(result.run_id)
        assert len(events) == 1
        assert events[0].payload["violation_type"] == "contract_violation"

    def test_quarantine_does_not_raise_on_passing_result(self):
        """QUARANTINE mode does not raise when result.success is True."""
        validator, _ = make_validator()
        result = make_passed_result()
        validator.assert_contract(result, FailureAction.QUARANTINE)  # must not raise

    def test_quarantine_empty_failing_rows(self):
        """QUARANTINE mode with empty failing_rows stores empty row list."""
        validator, _ = make_validator()
        result = make_failed_result()
        validator.assert_contract(result, FailureAction.QUARANTINE, failing_rows=[])

        quarantine = validator.get_quarantine()
        assert len(quarantine) == 1
        assert quarantine[0]["row_count"] == 0

    def test_multiple_quarantine_batches_accumulate(self):
        """Multiple QUARANTINE calls accumulate separate entries."""
        validator, _ = make_validator()
        result1 = make_failed_result(checkpoint_name="bronze_cp")
        result2 = make_failed_result(checkpoint_name="silver_cp")

        validator.assert_contract(result1, FailureAction.QUARANTINE, failing_rows=[{"id": 1}])
        validator.assert_contract(result2, FailureAction.QUARANTINE, failing_rows=[{"id": 2}, {"id": 3}])

        quarantine = validator.get_quarantine()
        assert len(quarantine) == 2
        assert quarantine[0]["checkpoint_name"] == "bronze_cp"
        assert quarantine[1]["checkpoint_name"] == "silver_cp"

    def test_clear_quarantine(self):
        """clear_quarantine() empties the quarantine store."""
        validator, _ = make_validator()
        result = make_failed_result()
        validator.assert_contract(result, FailureAction.QUARANTINE, failing_rows=[{"id": 1}])
        assert len(validator.get_quarantine()) == 1

        validator.clear_quarantine()
        assert validator.get_quarantine() == []


# ---------------------------------------------------------------------------
# get_contract_spec()
# ---------------------------------------------------------------------------

class TestGetContractSpec:
    def test_returns_contract_spec_for_bronze(self):
        """get_contract_spec() returns ContractSpec for BRONZE layer."""
        validator, _ = make_validator()
        spec = validator.get_contract_spec(DataLayer.BRONZE)

        assert spec.layer == DataLayer.BRONZE
        assert "bronze" in spec.checkpoint_name
        assert "bronze" in spec.expectation_suite_name

    def test_returns_contract_spec_for_silver(self):
        validator, _ = make_validator()
        spec = validator.get_contract_spec(DataLayer.SILVER)
        assert spec.layer == DataLayer.SILVER

    def test_returns_contract_spec_for_gold(self):
        validator, _ = make_validator()
        spec = validator.get_contract_spec(DataLayer.GOLD)
        assert spec.layer == DataLayer.GOLD
        assert spec.failure_action == FailureAction.RAISE


# ---------------------------------------------------------------------------
# End-to-end: run_checkpoint + assert_contract
# ---------------------------------------------------------------------------

class TestEndToEnd:
    def test_passing_checkpoint_then_assert_raise_does_not_raise(self):
        """Full flow: passing checkpoint + RAISE assert = no exception."""
        validator, _ = make_validator({"bronze_cp": make_passing_checkpoint()})
        result = validator.run_checkpoint("bronze_cp", make_batch(), make_ctx())
        validator.assert_contract(result, FailureAction.RAISE)  # must not raise

    def test_failing_checkpoint_then_assert_raise_raises(self):
        """Full flow: failing checkpoint + RAISE assert = ContractViolationError."""
        validator, _ = make_validator({"bronze_cp": make_failing_checkpoint()})
        result = validator.run_checkpoint("bronze_cp", make_batch(), make_ctx())
        with pytest.raises(ContractViolationError):
            validator.assert_contract(result, FailureAction.RAISE)

    def test_failing_checkpoint_then_assert_warn_continues(self):
        """Full flow: failing checkpoint + WARN assert = no exception, event emitted."""
        run_id = str(uuid.uuid4())
        validator, obs = make_validator({"bronze_cp": make_failing_checkpoint()})
        result = validator.run_checkpoint("bronze_cp", make_batch(), make_ctx(run_id=run_id))
        validator.assert_contract(result, FailureAction.WARN)  # must not raise

        # Two events: one from run_checkpoint, one from assert_contract WARN
        events = obs.get_events_for_run(run_id)
        assert len(events) == 2

    def test_failing_checkpoint_then_assert_quarantine_stores_rows(self):
        """Full flow: failing checkpoint + QUARANTINE = rows stored, no exception."""
        validator, _ = make_validator({"bronze_cp": make_failing_checkpoint()})
        failing_rows = [{"id": 99, "bad_col": None}]
        result = validator.run_checkpoint("bronze_cp", make_batch(), make_ctx())
        validator.assert_contract(result, FailureAction.QUARANTINE, failing_rows=failing_rows)

        quarantine = validator.get_quarantine()
        assert len(quarantine) == 1
        assert quarantine[0]["rows"] == failing_rows
