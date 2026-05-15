"""
Property 13: Observability Event Round-Trip
For any PipelineEvent passed to ObservabilityEmitter.emit(), the event SHALL be
retrievable from the metadata store with its payload and timestamp intact.
Validates: Requirements 8.1
"""
import uuid
from datetime import datetime, timezone, timedelta
from hypothesis import given, settings
from hypothesis import strategies as st

from plugins.models import (
    PipelineEvent, EventType, EventSeverity,
)
from plugins.observability.emitter import ObservabilityEmitter, SQLiteBackend


# ---------------------------------------------------------------------------
# Strategies
# ---------------------------------------------------------------------------

event_type_strategy = st.sampled_from(list(EventType))
severity_strategy = st.sampled_from(list(EventSeverity))

payload_strategy = st.fixed_dictionaries({
    "source_id": st.text(min_size=1, max_size=20),
    "rows": st.integers(min_value=0, max_value=1_000_000),
    "status": st.sampled_from(["success", "failed", "partial"]),
})

pipeline_event_strategy = st.builds(
    PipelineEvent,
    event_id=st.uuids().map(str),
    event_type=event_type_strategy,
    dag_id=st.text(min_size=1, max_size=30, alphabet=st.characters(whitelist_categories=("Ll", "Lu", "Nd"), whitelist_characters="_")),
    dag_run_id=st.uuids().map(str),
    timestamp=st.datetimes(
        min_value=datetime(2020, 1, 1),
        max_value=datetime(2030, 12, 31),
        timezones=st.just(timezone.utc),
    ),
    payload=payload_strategy,
    severity=severity_strategy,
    task_id=st.one_of(st.none(), st.text(min_size=1, max_size=20)),
    triggered_by=st.one_of(st.none(), st.just("scheduler"), st.just("manual")),
)


# ---------------------------------------------------------------------------
# Property 13: Event Round-Trip
# ---------------------------------------------------------------------------

@given(pipeline_event_strategy)
@settings(max_examples=200)
def test_event_round_trip_preserves_payload(event: PipelineEvent):
    """
    Property 13: emit() then get_events_for_run() returns the event with
    payload and timestamp intact.
    Validates: Requirements 8.1
    """
    emitter = ObservabilityEmitter(backend=SQLiteBackend(":memory:"))
    emitter.emit(event)

    retrieved = emitter.get_events_for_run(event.dag_run_id)
    assert len(retrieved) == 1

    r = retrieved[0]
    assert r.event_id == event.event_id
    assert r.dag_id == event.dag_id
    assert r.dag_run_id == event.dag_run_id
    assert r.payload == event.payload
    # Timestamp preserved (compare as ISO string to avoid tz-aware vs naive issues)
    assert r.timestamp.isoformat() == event.timestamp.isoformat()
    emitter.close()


@given(st.lists(pipeline_event_strategy, min_size=1, max_size=20))
@settings(max_examples=100)
def test_emit_batch_round_trip(events: list[PipelineEvent]):
    """
    Property 13 (batch): emit_batch() persists all events retrievably.
    Validates: Requirements 8.6
    """
    # Use a single dag_run_id for easy retrieval
    run_id = str(uuid.uuid4())
    for e in events:
        object.__setattr__(e, "dag_run_id", run_id) if hasattr(e, "__dataclass_fields__") else None
        e.dag_run_id = run_id

    emitter = ObservabilityEmitter(backend=SQLiteBackend(":memory:"))
    failed = emitter.emit_batch(events)

    assert failed == [], f"Expected no failures, got: {failed}"

    retrieved = emitter.get_events_for_run(run_id)
    assert len(retrieved) == len(events)
    emitter.close()
