"""
Property 14: ValidationResult Mapping Accuracy
For any Great Expectations checkpoint output, the ValidationResult produced by
DataContractValidator.run_checkpoint() SHALL accurately reflect success,
evaluated_expectations, failed_expectations, and failure_details from the
checkpoint output.
Validates: Requirements 4.1, 4.2
"""
from __future__ import annotations

import uuid
from hypothesis import given, settings, assume
from hypothesis import strategies as st

from plugins.models import DataLayer, FailureAction
from plugins.observability.emitter import ObservabilityEmitter
from plugins.validators.contract import (
    BatchRequest,
    DataContractValidator,
    InMemoryGEContext,
    ValidationContext,
)


# ---------------------------------------------------------------------------
# Strategies
# ---------------------------------------------------------------------------

layer_strategy = st.sampled_from(list(DataLayer))

ge_result_strategy = st.fixed_dictionaries({
    "evaluated": st.integers(min_value=1, max_value=50),
    "failed": st.integers(min_value=0, max_value=50),
}).map(lambda d: {
    **d,
    "failed": min(d["failed"], d["evaluated"]),  # failed <= evaluated
})


def make_ge_result(evaluated: int, failed: int) -> dict:
    """Build a GE-style result dict with the given counts."""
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
                "element_count": 100,
                "unexpected_count": 1 if is_failed else 0,
            },
        })
    return {
        "success": failed == 0,
        "statistics": {
            "evaluated_expectations": evaluated,
            "failed_expectations": failed,
        },
        "results": results,
    }


# ---------------------------------------------------------------------------
# Property 14: ValidationResult Mapping Accuracy
# ---------------------------------------------------------------------------

@given(ge_result_strategy, layer_strategy)
@settings(max_examples=300)
def test_validation_result_maps_success_correctly(ge_counts: dict, layer: DataLayer):
    """
    Property 14: success field in ValidationResult matches GE checkpoint output.
    Validates: Requirements 4.1, 4.2
    """
    evaluated = ge_counts["evaluated"]
    failed = ge_counts["failed"]
    ge_result = make_ge_result(evaluated, failed)

    ge_ctx = InMemoryGEContext()
    ge_ctx.register_checkpoint("test_cp", lambda data: ge_result)

    obs = ObservabilityEmitter()
    validator = DataContractValidator(ge_context=ge_ctx, observability=obs)

    batch = BatchRequest("ds", "asset", inline_data=[])
    ctx = ValidationContext(run_id=str(uuid.uuid4()), layer=layer)

    result = validator.run_checkpoint("test_cp", batch, ctx)

    # success must match: True iff failed == 0
    assert result.success == (failed == 0)


@given(ge_result_strategy, layer_strategy)
@settings(max_examples=300)
def test_validation_result_maps_evaluated_expectations_correctly(
    ge_counts: dict, layer: DataLayer
):
    """
    Property 14: evaluated_expectations in ValidationResult matches GE output.
    Validates: Requirements 4.1, 4.2
    """
    evaluated = ge_counts["evaluated"]
    failed = ge_counts["failed"]
    ge_result = make_ge_result(evaluated, failed)

    ge_ctx = InMemoryGEContext()
    ge_ctx.register_checkpoint("test_cp", lambda data: ge_result)

    obs = ObservabilityEmitter()
    validator = DataContractValidator(ge_context=ge_ctx, observability=obs)

    batch = BatchRequest("ds", "asset", inline_data=[])
    ctx = ValidationContext(run_id=str(uuid.uuid4()), layer=layer)

    result = validator.run_checkpoint("test_cp", batch, ctx)

    assert result.evaluated_expectations == evaluated


@given(ge_result_strategy, layer_strategy)
@settings(max_examples=300)
def test_validation_result_maps_failed_expectations_correctly(
    ge_counts: dict, layer: DataLayer
):
    """
    Property 14: failed_expectations in ValidationResult matches GE output.
    Validates: Requirements 4.1, 4.2
    """
    evaluated = ge_counts["evaluated"]
    failed = ge_counts["failed"]
    ge_result = make_ge_result(evaluated, failed)

    ge_ctx = InMemoryGEContext()
    ge_ctx.register_checkpoint("test_cp", lambda data: ge_result)

    obs = ObservabilityEmitter()
    validator = DataContractValidator(ge_context=ge_ctx, observability=obs)

    batch = BatchRequest("ds", "asset", inline_data=[])
    ctx = ValidationContext(run_id=str(uuid.uuid4()), layer=layer)

    result = validator.run_checkpoint("test_cp", batch, ctx)

    assert result.failed_expectations == failed


@given(ge_result_strategy, layer_strategy)
@settings(max_examples=300)
def test_validation_result_failure_details_count_matches(
    ge_counts: dict, layer: DataLayer
):
    """
    Property 14: failure_details length matches failed_expectations count.
    Validates: Requirements 4.2
    """
    evaluated = ge_counts["evaluated"]
    failed = ge_counts["failed"]
    ge_result = make_ge_result(evaluated, failed)

    ge_ctx = InMemoryGEContext()
    ge_ctx.register_checkpoint("test_cp", lambda data: ge_result)

    obs = ObservabilityEmitter()
    validator = DataContractValidator(ge_context=ge_ctx, observability=obs)

    batch = BatchRequest("ds", "asset", inline_data=[])
    ctx = ValidationContext(run_id=str(uuid.uuid4()), layer=layer)

    result = validator.run_checkpoint("test_cp", batch, ctx)

    assert len(result.failure_details) == failed


@given(ge_result_strategy, layer_strategy)
@settings(max_examples=200)
def test_validation_result_always_published_to_metadata_store(
    ge_counts: dict, layer: DataLayer
):
    """
    Property 14 (observability): every checkpoint run publishes a validation event,
    regardless of pass or fail outcome.
    Validates: Requirements 4.6
    """
    evaluated = ge_counts["evaluated"]
    failed = ge_counts["failed"]
    ge_result = make_ge_result(evaluated, failed)

    ge_ctx = InMemoryGEContext()
    ge_ctx.register_checkpoint("test_cp", lambda data: ge_result)

    obs = ObservabilityEmitter()
    validator = DataContractValidator(ge_context=ge_ctx, observability=obs)

    run_id = str(uuid.uuid4())
    batch = BatchRequest("ds", "asset", inline_data=[])
    ctx = ValidationContext(run_id=run_id, layer=layer)

    validator.run_checkpoint("test_cp", batch, ctx)

    events = obs.get_events_for_run(run_id)
    assert len(events) == 1
    assert events[0].payload["checkpoint_name"] == "test_cp"
