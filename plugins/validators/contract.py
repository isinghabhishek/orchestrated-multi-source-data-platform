"""
DataContractValidator — wraps Great Expectations checkpoints into pipeline-native quality gates.

Blocks downstream tasks if contracts are violated (RAISE mode).
Emits structured failure events to the observability layer.
Supports three failure actions: RAISE, WARN, QUARANTINE.

Requirements: 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7
"""
from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from plugins.models import (
    ContractSpec,
    ContractViolationError,
    DataLayer,
    EventSeverity,
    EventType,
    ExpectationFailure,
    FailureAction,
    PipelineEvent,
    ValidationResult,
)
from plugins.observability.emitter import ObservabilityEmitter

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Batch / context types (lightweight stand-ins for GE types)
# ---------------------------------------------------------------------------

class BatchRequest:
    """
    Describes a data batch to validate.

    In production this maps to a Great Expectations BatchRequest.
    In tests / dev it carries the data directly.
    """

    def __init__(
        self,
        datasource_name: str,
        data_asset_name: str,
        batch_spec_passthrough: dict[str, Any] | None = None,
        # For in-process testing: pass data directly
        inline_data: list[dict] | None = None,
    ):
        self.datasource_name = datasource_name
        self.data_asset_name = data_asset_name
        self.batch_spec_passthrough = batch_spec_passthrough or {}
        self.inline_data = inline_data  # used by InMemoryGEContext


class ValidationContext:
    """Carries run-level metadata for a validation run."""

    def __init__(self, run_id: str, layer: DataLayer, dag_id: str = "unknown"):
        self.run_id = run_id
        self.layer = layer
        self.dag_id = dag_id


# ---------------------------------------------------------------------------
# GE context interface (pluggable)
# ---------------------------------------------------------------------------

class GEContext:
    """
    Abstract interface for a Great Expectations data context.
    Allows swapping in a real GE context or an in-memory test double.
    """

    def run_checkpoint(
        self,
        checkpoint_name: str,
        batch_request: BatchRequest,
    ) -> dict[str, Any]:
        """
        Run a named checkpoint against the batch.

        Returns a GE-style result dict:
        {
            "success": bool,
            "statistics": {"evaluated_expectations": int, "failed_expectations": int},
            "results": [{"success": bool, "expectation_config": {...}, "result": {...}}]
        }
        """
        raise NotImplementedError


class InMemoryGEContext(GEContext):
    """
    In-memory GE context for testing.
    Checkpoints are registered as callables that receive inline_data and return results.
    """

    def __init__(self):
        self._checkpoints: dict[str, Any] = {}

    def register_checkpoint(self, name: str, checkpoint_fn) -> None:
        """Register a checkpoint function: fn(data) -> GE result dict."""
        self._checkpoints[name] = checkpoint_fn

    def run_checkpoint(
        self,
        checkpoint_name: str,
        batch_request: BatchRequest,
    ) -> dict[str, Any]:
        if checkpoint_name not in self._checkpoints:
            raise KeyError(f"Checkpoint '{checkpoint_name}' not registered in InMemoryGEContext")
        fn = self._checkpoints[checkpoint_name]
        return fn(batch_request.inline_data or [])


# ---------------------------------------------------------------------------
# DataContractValidator
# ---------------------------------------------------------------------------

class DataContractValidator:
    """
    Wraps Great Expectations checkpoints into pipeline-native quality gates.

    INVARIANTS:
      - Every ValidationResult is published to the metadata store (pass or fail)
      - evaluated_expectations >= 1 for every checkpoint run
      - assert_contract() with RAISE blocks downstream tasks on failure
      - assert_contract() with WARN logs and emits but does not raise
      - assert_contract() with QUARANTINE writes failing rows to quarantine table

    Requirements: 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7
    """

    def __init__(
        self,
        ge_context: GEContext | None = None,
        observability: ObservabilityEmitter | None = None,
    ):
        self._ge_context = ge_context or InMemoryGEContext()
        self._observability = observability or ObservabilityEmitter()
        # Quarantine store: list of (batch_id, failing_rows)
        self._quarantine: list[dict[str, Any]] = []

    # ------------------------------------------------------------------
    # Core validation
    # ------------------------------------------------------------------

    def run_checkpoint(
        self,
        checkpoint_name: str,
        batch_request: BatchRequest,
        context: ValidationContext,
    ) -> ValidationResult:
        """
        Execute a named GE checkpoint against the batch and return a ValidationResult.

        PRECONDITIONS:
          - checkpoint_name exists in the GE data context
          - batch_request references an accessible data asset
          - context.layer is a valid DataLayer enum value

        POSTCONDITIONS:
          - Returns ValidationResult with success, evaluated_expectations,
            failed_expectations, and failure_details
          - evaluated_expectations >= 1 (misconfigured checkpoints rejected)
          - ValidationResult published to metadata store regardless of outcome

        Requirements: 4.1, 4.2, 4.6, 4.7
        """
        batch_id = str(uuid.uuid4())

        try:
            raw_result = self._ge_context.run_checkpoint(checkpoint_name, batch_request)
        except KeyError as exc:
            raise ValueError(
                f"Checkpoint '{checkpoint_name}' not found in GE data context: {exc}"
            ) from exc
        except Exception as exc:
            raise RuntimeError(
                f"GE checkpoint '{checkpoint_name}' failed to execute: {exc}"
            ) from exc

        # Map GE result to ValidationResult
        validation_result = self._map_ge_result(
            raw_result=raw_result,
            checkpoint_name=checkpoint_name,
            layer=context.layer,
            run_id=context.run_id,
            batch_id=batch_id,
        )

        # Reject misconfigured checkpoints (zero expectations)
        if validation_result.evaluated_expectations < 1:
            raise ValueError(
                f"Checkpoint '{checkpoint_name}' has zero evaluated expectations. "
                "A checkpoint must define at least one expectation."
            )

        # Always publish to metadata store
        self._publish_validation_event(validation_result, context)

        return validation_result

    def assert_contract(
        self,
        result: ValidationResult,
        on_failure: FailureAction,
        failing_rows: list[dict] | None = None,
    ) -> None:
        """
        Enforce the contract based on the ValidationResult and FailureAction.

        RAISE:      Raise ContractViolationError — blocks all downstream tasks.
        WARN:       Log warning and emit event — pipeline continues.
        QUARANTINE: Write failing rows to quarantine store — pipeline continues with clean rows.

        Requirements: 4.3, 4.4, 4.5
        """
        if result.success:
            logger.info(
                "Contract passed: checkpoint='%s' layer=%s (%d/%d expectations passed)",
                result.checkpoint_name,
                result.layer.value,
                result.evaluated_expectations - result.failed_expectations,
                result.evaluated_expectations,
            )
            return

        # Contract failed — apply failure action
        failure_summary = self._format_failure_summary(result)

        if on_failure == FailureAction.RAISE:
            logger.error(
                "Contract VIOLATED (RAISE): checkpoint='%s' layer=%s — %d/%d expectations failed",
                result.checkpoint_name, result.layer.value,
                result.failed_expectations, result.evaluated_expectations,
            )
            raise ContractViolationError(
                f"Data contract violated for checkpoint '{result.checkpoint_name}' "
                f"at layer {result.layer.value}. "
                f"{result.failed_expectations}/{result.evaluated_expectations} expectations failed. "
                f"Details: {failure_summary}"
            )

        elif on_failure == FailureAction.WARN:
            logger.warning(
                "Contract VIOLATED (WARN): checkpoint='%s' layer=%s — %d/%d expectations failed. "
                "Pipeline continues. Details: %s",
                result.checkpoint_name, result.layer.value,
                result.failed_expectations, result.evaluated_expectations,
                failure_summary,
            )
            # Emit a warning-level contract violation event
            self._emit_violation_event(result, severity=EventSeverity.WARNING)

        elif on_failure == FailureAction.QUARANTINE:
            logger.warning(
                "Contract VIOLATED (QUARANTINE): checkpoint='%s' layer=%s — "
                "writing %d failing rows to quarantine. Pipeline continues with clean rows.",
                result.checkpoint_name, result.layer.value,
                len(failing_rows) if failing_rows else 0,
            )
            self._quarantine_rows(result, failing_rows or [])
            self._emit_violation_event(result, severity=EventSeverity.WARNING)

    def get_contract_spec(self, layer: DataLayer) -> ContractSpec:
        """
        Return the ContractSpec for a given medallion layer.

        Requirements: 4.1
        """
        return ContractSpec(
            layer=layer,
            expectation_suite_name=f"{layer.value}_suite",
            checkpoint_name=f"{layer.value}_checkpoint",
            failure_action=FailureAction.RAISE,
        )

    def get_quarantine(self) -> list[dict[str, Any]]:
        """Return all quarantined row batches (for inspection / testing)."""
        return list(self._quarantine)

    def clear_quarantine(self) -> None:
        """Clear the quarantine store."""
        self._quarantine.clear()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _map_ge_result(
        self,
        raw_result: dict[str, Any],
        checkpoint_name: str,
        layer: DataLayer,
        run_id: str,
        batch_id: str,
    ) -> ValidationResult:
        """Map a raw GE checkpoint result dict to a ValidationResult dataclass."""
        stats = raw_result.get("statistics", {})
        evaluated = stats.get("evaluated_expectations", 0)
        failed = stats.get("failed_expectations", 0)
        success = raw_result.get("success", False)

        # Build failure details from individual expectation results
        failure_details: list[ExpectationFailure] = []
        for exp_result in raw_result.get("results", []):
            if not exp_result.get("success", True):
                config = exp_result.get("expectation_config", {})
                result_data = exp_result.get("result", {})
                failure_details.append(ExpectationFailure(
                    expectation_type=config.get("expectation_type", "unknown"),
                    column=config.get("kwargs", {}).get("column"),
                    observed_value=result_data.get("observed_value"),
                    expected_value=config.get("kwargs", {}).get("value_set")
                        or config.get("kwargs", {}).get("min_value"),
                    details=json.dumps(result_data, default=str),
                ))

        return ValidationResult(
            checkpoint_name=checkpoint_name,
            layer=layer,
            success=success,
            evaluated_expectations=evaluated,
            failed_expectations=failed,
            failure_details=failure_details,
            run_id=run_id,
            batch_id=batch_id,
        )

    def _publish_validation_event(
        self,
        result: ValidationResult,
        context: ValidationContext,
    ) -> None:
        """Publish a validation event to the observability layer."""
        severity = EventSeverity.INFO if result.success else EventSeverity.ERROR
        event = PipelineEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.VALIDATION,
            dag_id=context.dag_id,
            dag_run_id=context.run_id,
            task_id=f"validate_{result.layer.value}",
            timestamp=datetime.now(timezone.utc),
            payload={
                "checkpoint_name": result.checkpoint_name,
                "layer": result.layer.value,
                "success": result.success,
                "evaluated_expectations": result.evaluated_expectations,
                "failed_expectations": result.failed_expectations,
                "batch_id": result.batch_id,
                "failure_count": len(result.failure_details),
            },
            severity=severity,
        )
        try:
            self._observability.emit(event)
        except Exception as exc:
            logger.warning("Failed to emit validation event: %s", exc)

    def _emit_violation_event(
        self,
        result: ValidationResult,
        severity: EventSeverity,
    ) -> None:
        """Emit a contract violation event (for WARN and QUARANTINE modes)."""
        event = PipelineEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.VALIDATION,
            dag_id="unknown",
            dag_run_id=result.run_id,
            task_id=f"contract_violation_{result.layer.value}",
            timestamp=datetime.now(timezone.utc),
            payload={
                "checkpoint_name": result.checkpoint_name,
                "layer": result.layer.value,
                "success": False,
                "evaluated_expectations": result.evaluated_expectations,
                "failed_expectations": result.failed_expectations,
                "violation_type": "contract_violation",
            },
            severity=severity,
        )
        try:
            self._observability.emit(event)
        except Exception as exc:
            logger.warning("Failed to emit violation event: %s", exc)

    def _quarantine_rows(
        self,
        result: ValidationResult,
        failing_rows: list[dict],
    ) -> None:
        """Write failing rows to the quarantine store."""
        self._quarantine.append({
            "batch_id": result.batch_id,
            "checkpoint_name": result.checkpoint_name,
            "layer": result.layer.value,
            "run_id": result.run_id,
            "quarantined_at": datetime.now(timezone.utc).isoformat(),
            "rows": failing_rows,
            "row_count": len(failing_rows),
        })
        logger.info(
            "Quarantined %d rows from checkpoint '%s' (batch_id=%s)",
            len(failing_rows), result.checkpoint_name, result.batch_id
        )

    def _format_failure_summary(self, result: ValidationResult) -> str:
        """Format a concise failure summary string."""
        if not result.failure_details:
            return f"{result.failed_expectations} expectations failed (no details)"
        summaries = [
            f"{f.expectation_type}(column={f.column}, observed={f.observed_value})"
            for f in result.failure_details[:3]  # show first 3
        ]
        suffix = f" ... +{len(result.failure_details) - 3} more" if len(result.failure_details) > 3 else ""
        return "; ".join(summaries) + suffix


# ---------------------------------------------------------------------------
# Checkpoint builder helpers (for tests and dev)
# ---------------------------------------------------------------------------

def make_passing_checkpoint(evaluated: int = 5) -> callable:
    """Return a checkpoint function that always passes."""
    def checkpoint(data):
        return {
            "success": True,
            "statistics": {
                "evaluated_expectations": evaluated,
                "failed_expectations": 0,
            },
            "results": [
                {"success": True, "expectation_config": {"expectation_type": f"expect_col_{i}_not_null", "kwargs": {}}, "result": {}}
                for i in range(evaluated)
            ],
        }
    return checkpoint


def make_failing_checkpoint(evaluated: int = 5, failed: int = 2) -> callable:
    """Return a checkpoint function that fails `failed` out of `evaluated` expectations."""
    def checkpoint(data):
        results = []
        for i in range(evaluated):
            is_failed = i < failed
            results.append({
                "success": not is_failed,
                "expectation_config": {
                    "expectation_type": "expect_column_values_to_not_be_null",
                    "kwargs": {"column": f"col_{i}"},
                },
                "result": {
                    "observed_value": None if is_failed else "ok",
                    "element_count": len(data),
                    "unexpected_count": 1 if is_failed else 0,
                },
            })
        return {
            "success": False,
            "statistics": {
                "evaluated_expectations": evaluated,
                "failed_expectations": failed,
            },
            "results": results,
        }
    return checkpoint


def make_zero_expectation_checkpoint() -> callable:
    """Return a checkpoint with zero expectations (misconfigured)."""
    def checkpoint(data):
        return {
            "success": True,
            "statistics": {"evaluated_expectations": 0, "failed_expectations": 0},
            "results": [],
        }
    return checkpoint
