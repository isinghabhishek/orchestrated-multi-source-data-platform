"""
Unit tests for ObservabilityEmitter.
Tests emit, emit_batch atomicity, get_run_summary aggregation,
and unsupported event type rejection.
Requirements: 8.1–8.6
"""
import uuid
from datetime import datetime, timezone
import pytest

from plugins.models import (
    PipelineEvent, EventType, EventSeverity,
    LineageGraph, RunSummary,
)
from plugins.observability.emitter import ObservabilityEmitter, SQLiteBackend


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_event(
    event_type: EventType = EventType.EXTRACTION,
    dag_id: str = "test_dag",
    dag_run_id: str = "run_001",
    task_id: str | None = "extract_task",
    payload: dict | None = None,
    severity: EventSeverity = EventSeverity.INFO,
    triggered_by: str | None = "scheduler",
) -> PipelineEvent:
    return PipelineEvent(
        event_id=str(uuid.uuid4()),
        event_type=event_type,
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        task_id=task_id,
        timestamp=datetime.now(timezone.utc),
        payload=payload or {"status": "success", "rows": 100},
        severity=severity,
        triggered_by=triggered_by,
    )


def make_emitter() -> ObservabilityEmitter:
    return ObservabilityEmitter(backend=SQLiteBackend(":memory:"))


# ---------------------------------------------------------------------------
# Test: emit() basic persistence
# ---------------------------------------------------------------------------

class TestEmit:
    def test_emit_persists_event(self):
        """Requirement 8.1: emitted event is retrievable from metadata store."""
        emitter = make_emitter()
        event = make_event(dag_run_id="run_abc")
        emitter.emit(event)

        retrieved = emitter.get_events_for_run("run_abc")
        assert len(retrieved) == 1
        assert retrieved[0].event_id == event.event_id

    def test_emit_preserves_payload(self):
        """Requirement 8.1: payload is intact after round-trip."""
        emitter = make_emitter()
        payload = {"source_id": "pg_orders", "rows": 42_000, "status": "success"}
        event = make_event(payload=payload, dag_run_id="run_payload")
        emitter.emit(event)

        retrieved = emitter.get_events_for_run("run_payload")[0]
        assert retrieved.payload == payload

    def test_emit_preserves_timestamp(self):
        """Requirement 8.1: timestamp is intact after round-trip."""
        emitter = make_emitter()
        ts = datetime(2025, 6, 15, 12, 0, 0, tzinfo=timezone.utc)
        event = make_event(dag_run_id="run_ts")
        event.timestamp = ts
        emitter.emit(event)

        retrieved = emitter.get_events_for_run("run_ts")[0]
        assert retrieved.timestamp.isoformat() == ts.isoformat()

    def test_emit_records_triggered_by(self):
        """Requirement 11.4: triggering identity recorded alongside timestamp."""
        emitter = make_emitter()
        event = make_event(triggered_by="manual_user", dag_run_id="run_identity")
        emitter.emit(event)

        retrieved = emitter.get_events_for_run("run_identity")[0]
        assert retrieved.triggered_by == "manual_user"

    def test_emit_all_valid_event_types(self):
        """Requirement 8.2: all five event types must be accepted."""
        emitter = make_emitter()
        for et in EventType:
            event = make_event(event_type=et, dag_run_id=f"run_{et.value}")
            emitter.emit(event)  # must not raise

    def test_emit_invalid_event_type_raises(self):
        """Unsupported event_type must be rejected."""
        emitter = make_emitter()
        event = make_event()
        event.event_type = "invalid_type"  # bypass enum
        with pytest.raises(ValueError, match="Unsupported event_type"):
            emitter.emit(event)

    def test_multiple_events_same_run(self):
        """Multiple events for the same run_id are all retrievable."""
        emitter = make_emitter()
        run_id = "run_multi"
        events = [make_event(dag_run_id=run_id) for _ in range(5)]
        for e in events:
            emitter.emit(e)

        retrieved = emitter.get_events_for_run(run_id)
        assert len(retrieved) == 5


# ---------------------------------------------------------------------------
# Test: emit_batch()
# ---------------------------------------------------------------------------

class TestEmitBatch:
    def test_emit_batch_persists_all_events(self):
        """Requirement 8.6: all events in batch are persisted."""
        emitter = make_emitter()
        run_id = "run_batch"
        events = [make_event(dag_run_id=run_id) for _ in range(10)]
        failed = emitter.emit_batch(events)

        assert failed == []
        retrieved = emitter.get_events_for_run(run_id)
        assert len(retrieved) == 10

    def test_emit_batch_returns_empty_on_success(self):
        """Requirement 8.6: empty list returned on full success."""
        emitter = make_emitter()
        events = [make_event() for _ in range(3)]
        result = emitter.emit_batch(events)
        assert result == []

    def test_emit_batch_empty_list(self):
        """emit_batch with empty list returns empty list."""
        emitter = make_emitter()
        result = emitter.emit_batch([])
        assert result == []


# ---------------------------------------------------------------------------
# Test: get_run_summary()
# ---------------------------------------------------------------------------

class TestGetRunSummary:
    def test_run_summary_unknown_run(self):
        """get_run_summary for unknown run_id returns status 'unknown'."""
        emitter = make_emitter()
        summary = emitter.get_run_summary("nonexistent_run")
        assert summary.status == "unknown"
        assert summary.events_count == 0

    def test_run_summary_counts_events(self):
        """Requirement 8.4: events_count reflects total events for the run."""
        emitter = make_emitter()
        run_id = "run_summary_count"
        for _ in range(4):
            emitter.emit(make_event(dag_run_id=run_id))

        summary = emitter.get_run_summary(run_id)
        assert summary.events_count == 4

    def test_run_summary_detects_pipeline_complete(self):
        """pipeline_complete event sets status to 'success'."""
        emitter = make_emitter()
        run_id = "run_complete"
        emitter.emit(make_event(event_type=EventType.EXTRACTION, dag_run_id=run_id))
        emitter.emit(make_event(event_type=EventType.PIPELINE_COMPLETE, dag_run_id=run_id))

        summary = emitter.get_run_summary(run_id)
        assert summary.status == "success"

    def test_run_summary_sla_breach_marks_non_compliant(self):
        """Requirement 8.4: SLA breach event sets sla_compliant=False."""
        emitter = make_emitter()
        run_id = "run_sla"
        emitter.emit(make_event(event_type=EventType.EXTRACTION, dag_run_id=run_id))
        emitter.emit(make_event(
            event_type=EventType.SLA_BREACH,
            dag_run_id=run_id,
            payload={"task_id": "extract_task", "sla_seconds": 3600},
        ))

        summary = emitter.get_run_summary(run_id)
        assert summary.sla_compliant is False

    def test_run_summary_quality_scores(self):
        """Requirement 8.4: quality scores computed from validation events."""
        emitter = make_emitter()
        run_id = "run_quality"
        emitter.emit(make_event(
            event_type=EventType.VALIDATION,
            dag_run_id=run_id,
            payload={
                "checkpoint_name": "bronze_checkpoint",
                "success": True,
                "evaluated_expectations": 10,
                "failed_expectations": 2,
            },
        ))

        summary = emitter.get_run_summary(run_id)
        assert "bronze_checkpoint" in summary.quality_scores
        assert summary.quality_scores["bronze_checkpoint"] == 0.8

    def test_run_summary_task_statuses(self):
        """Requirement 8.4: task statuses populated from extraction events."""
        emitter = make_emitter()
        run_id = "run_tasks"
        emitter.emit(make_event(
            event_type=EventType.EXTRACTION,
            dag_run_id=run_id,
            task_id="extract_api",
            payload={"status": "success", "rows": 500},
        ))
        emitter.emit(make_event(
            event_type=EventType.EXTRACTION,
            dag_run_id=run_id,
            task_id="extract_db",
            payload={"status": "failed", "rows": 0},
        ))

        summary = emitter.get_run_summary(run_id)
        assert summary.task_statuses["extract_api"] == "success"
        assert summary.task_statuses["extract_db"] == "failed"

    def test_run_summary_dag_id(self):
        """Requirement 8.4: dag_id populated from events."""
        emitter = make_emitter()
        run_id = "run_dagid"
        emitter.emit(make_event(dag_id="my_pipeline", dag_run_id=run_id))

        summary = emitter.get_run_summary(run_id)
        assert summary.dag_id == "my_pipeline"


# ---------------------------------------------------------------------------
# Test: get_lineage()
# ---------------------------------------------------------------------------

class TestGetLineage:
    def test_get_lineage_returns_lineage_graph(self):
        """Requirement 8.3: get_lineage returns a LineageGraph."""
        emitter = make_emitter()
        emitter.emit(make_event(
            event_type=EventType.EXTRACTION,
            dag_run_id="run_lineage",
            payload={"source_id": "pg_orders", "destination_table": "bronze.orders", "status": "success", "rows": 100},
        ))

        graph = emitter.get_lineage("bronze.orders")
        assert isinstance(graph, LineageGraph)
        assert graph.dataset_id == "bronze.orders"
