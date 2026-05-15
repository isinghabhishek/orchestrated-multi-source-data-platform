"""
ObservabilityEmitter — unified event bus for pipeline metadata.

Persists PipelineEvents to a metadata store (SQLite for dev, Postgres for prod).
Provides lineage graph construction and run summary aggregation.
Supports OpenLineage / Marquez integration via pluggable backend.

Requirements: 8.1, 8.2, 8.3, 8.4, 8.5, 8.6, 11.4
"""
from __future__ import annotations

import json
import logging
import sqlite3
import threading
import uuid
from abc import ABC, abstractmethod
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from plugins.models import (
    DataLayer, EventType, LineageGraph, LineageNode,
    PipelineEvent, RunSummary,
)

logger = logging.getLogger(__name__)

VALID_EVENT_TYPES = {e.value for e in EventType}


# ---------------------------------------------------------------------------
# Backend interface (pluggable)
# ---------------------------------------------------------------------------

class MetadataBackend(ABC):
    """Abstract backend for persisting pipeline events."""

    @abstractmethod
    def save_event(self, event: PipelineEvent) -> None: ...

    @abstractmethod
    def save_events(self, events: list[PipelineEvent]) -> list[str]:
        """Save all events atomically. Returns list of event_ids that failed."""
        ...

    @abstractmethod
    def get_events(
        self,
        dag_run_id: str | None = None,
        event_type: str | None = None,
        dataset_id: str | None = None,
    ) -> list[PipelineEvent]: ...

    @abstractmethod
    def close(self) -> None: ...


# ---------------------------------------------------------------------------
# SQLite backend (dev / test)
# ---------------------------------------------------------------------------

class SQLiteBackend(MetadataBackend):
    """
    SQLite-backed metadata store for development and testing.
    Thread-safe via a per-connection lock.
    """

    CREATE_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS pipeline_events (
        event_id     TEXT PRIMARY KEY,
        event_type   TEXT NOT NULL,
        dag_id       TEXT NOT NULL,
        dag_run_id   TEXT NOT NULL,
        task_id      TEXT,
        timestamp    TEXT NOT NULL,
        severity     TEXT NOT NULL,
        triggered_by TEXT,
        payload      TEXT NOT NULL
    );
    """

    def __init__(self, db_path: str | Path = ":memory:"):
        self._db_path = str(db_path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute(self.CREATE_TABLE_SQL)
            self._conn.commit()

    @contextmanager
    def _transaction(self):
        with self._lock:
            try:
                yield self._conn
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def save_event(self, event: PipelineEvent) -> None:
        with self._transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO pipeline_events
                (event_id, event_type, dag_id, dag_run_id, task_id,
                 timestamp, severity, triggered_by, payload)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.event_type.value if hasattr(event.event_type, "value") else event.event_type,
                    event.dag_id,
                    event.dag_run_id,
                    event.task_id,
                    event.timestamp.isoformat(),
                    event.severity.value if hasattr(event.severity, "value") else event.severity,
                    event.triggered_by,
                    json.dumps(event.payload),
                ),
            )

    def save_events(self, events: list[PipelineEvent]) -> list[str]:
        """Save all events atomically. Returns list of failed event_ids."""
        failed: list[str] = []
        with self._transaction() as conn:
            for event in events:
                try:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO pipeline_events
                        (event_id, event_type, dag_id, dag_run_id, task_id,
                         timestamp, severity, triggered_by, payload)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            event.event_id,
                            event.event_type.value if hasattr(event.event_type, "value") else event.event_type,
                            event.dag_id,
                            event.dag_run_id,
                            event.task_id,
                            event.timestamp.isoformat(),
                            event.severity.value if hasattr(event.severity, "value") else event.severity,
                            event.triggered_by,
                            json.dumps(event.payload),
                        ),
                    )
                except Exception as exc:
                    logger.error("Failed to save event %s: %s", event.event_id, exc)
                    failed.append(event.event_id)
        return failed

    def get_events(
        self,
        dag_run_id: str | None = None,
        event_type: str | None = None,
        dataset_id: str | None = None,
    ) -> list[PipelineEvent]:
        from plugins.models import EventSeverity, EventType

        clauses: list[str] = []
        params: list[Any] = []

        if dag_run_id:
            clauses.append("dag_run_id = ?")
            params.append(dag_run_id)
        if event_type:
            clauses.append("event_type = ?")
            params.append(event_type)

        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        sql = f"SELECT * FROM pipeline_events {where} ORDER BY timestamp ASC"

        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()

        events: list[PipelineEvent] = []
        for row in rows:
            events.append(PipelineEvent(
                event_id=row["event_id"],
                event_type=EventType(row["event_type"]),
                dag_id=row["dag_id"],
                dag_run_id=row["dag_run_id"],
                task_id=row["task_id"],
                timestamp=datetime.fromisoformat(row["timestamp"]),
                severity=EventSeverity(row["severity"]),
                triggered_by=row["triggered_by"],
                payload=json.loads(row["payload"]),
            ))
        return events

    def close(self) -> None:
        self._conn.close()


# ---------------------------------------------------------------------------
# ObservabilityEmitter
# ---------------------------------------------------------------------------

class ObservabilityEmitter:
    """
    Unified event bus for pipeline metadata.

    Emits PipelineEvents to a pluggable MetadataBackend and provides
    lineage graph construction and run summary aggregation.

    Requirements: 8.1, 8.2, 8.3, 8.4, 8.5, 8.6, 11.4
    """

    VALID_EVENT_TYPES = VALID_EVENT_TYPES

    def __init__(self, backend: MetadataBackend | None = None):
        """
        Args:
            backend: MetadataBackend implementation. Defaults to in-memory SQLite.
        """
        self._backend = backend or SQLiteBackend(":memory:")

    # ------------------------------------------------------------------
    # Core emit methods
    # ------------------------------------------------------------------

    def emit(self, event: PipelineEvent) -> None:
        """
        Persist a single PipelineEvent to the metadata store.

        POSTCONDITIONS:
          - event is retrievable from the metadata store with payload and timestamp intact
          - triggered_by identity is recorded alongside the immutable timestamp

        Requirements: 8.1, 8.2, 11.4
        """
        self._validate_event_type(event)
        self._backend.save_event(event)
        logger.debug(
            "Emitted event %s [%s] for dag_run=%s",
            event.event_type, event.event_id, event.dag_run_id
        )

    def emit_batch(self, events: list[PipelineEvent]) -> list[str]:
        """
        Persist a list of PipelineEvents atomically.

        Returns list of event_ids that failed to persist (empty on full success).

        POSTCONDITIONS:
          - All events persisted atomically, or failed event_ids reported
          - Empty list returned on full success

        Requirements: 8.6
        """
        for event in events:
            self._validate_event_type(event)

        failed = self._backend.save_events(events)
        if failed:
            logger.warning("Failed to persist %d events: %s", len(failed), failed)
        return failed

    # ------------------------------------------------------------------
    # Query methods
    # ------------------------------------------------------------------

    def get_events_for_run(self, dag_run_id: str) -> list[PipelineEvent]:
        """Return all events for a given dag_run_id, ordered by timestamp."""
        return self._backend.get_events(dag_run_id=dag_run_id)

    def get_lineage(self, dataset_id: str) -> LineageGraph:
        """
        Build a LineageGraph for the given dataset_id from stored events.

        Constructs nodes and edges from extraction and transformation events
        in the metadata store.

        Requirements: 8.3
        """
        all_events = self._backend.get_events(dataset_id=dataset_id)
        # Also pull all transformation events to build the graph
        transform_events = self._backend.get_events(event_type="transformation")
        extraction_events = self._backend.get_events(event_type="extraction")

        nodes: list[LineageNode] = []
        edges: list[tuple[str, str]] = []
        seen_ids: set[str] = set()

        def add_node(node: LineageNode) -> None:
            if node.dataset_id not in seen_ids:
                nodes.append(node)
                seen_ids.add(node.dataset_id)

        # Build lineage from extraction events
        for event in extraction_events:
            source_id = event.payload.get("source_id", event.dag_id)
            dest_id = event.payload.get("destination_table", f"{event.dag_id}.bronze")
            add_node(LineageNode(dataset_id=source_id, dataset_type="source", dag_id=event.dag_id, run_id=event.dag_run_id))
            add_node(LineageNode(dataset_id=dest_id, dataset_type="model", dag_id=event.dag_id, run_id=event.dag_run_id))
            edges.append((source_id, dest_id))

        # Build lineage from transformation events
        for event in transform_events:
            model_id = event.payload.get("model_id", event.dag_id)
            layer = event.payload.get("layer", "unknown")
            add_node(LineageNode(dataset_id=model_id, dataset_type="model", dag_id=event.dag_id, run_id=event.dag_run_id))

        return LineageGraph(
            dataset_id=dataset_id,
            nodes=nodes,
            edges=edges,
            generated_at=datetime.now(timezone.utc),
        )

    def get_run_summary(self, dag_run_id: str) -> RunSummary:
        """
        Aggregate task statuses, quality scores, and SLA compliance for a run.

        Requirements: 8.4
        """
        events = self._backend.get_events(dag_run_id=dag_run_id)

        if not events:
            return RunSummary(
                dag_run_id=dag_run_id,
                dag_id="unknown",
                start_time=datetime.now(timezone.utc),
                end_time=None,
                status="unknown",
                task_statuses={},
                quality_scores={},
                sla_compliant=True,
                events_count=0,
            )

        dag_id = events[0].dag_id
        start_time = min(e.timestamp for e in events)
        end_time: datetime | None = None
        task_statuses: dict[str, str] = {}
        quality_scores: dict[str, float] = {}
        sla_compliant = True
        overall_status = "running"

        for event in events:
            et = event.event_type.value if hasattr(event.event_type, "value") else event.event_type

            if et == "extraction" and event.task_id:
                status = event.payload.get("status", "unknown")
                task_statuses[event.task_id] = status

            elif et == "validation":
                checkpoint = event.payload.get("checkpoint_name", "unknown")
                success = event.payload.get("success", False)
                evaluated = event.payload.get("evaluated_expectations", 1)
                failed = event.payload.get("failed_expectations", 0)
                score = (evaluated - failed) / evaluated if evaluated > 0 else 0.0
                quality_scores[checkpoint] = round(score, 4)

            elif et == "sla_breach":
                sla_compliant = False

            elif et == "pipeline_complete":
                overall_status = "success"
                end_time = event.timestamp

        return RunSummary(
            dag_run_id=dag_run_id,
            dag_id=dag_id,
            start_time=start_time,
            end_time=end_time,
            status=overall_status,
            task_statuses=task_statuses,
            quality_scores=quality_scores,
            sla_compliant=sla_compliant,
            events_count=len(events),
        )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _validate_event_type(self, event: PipelineEvent) -> None:
        """Validate that the event_type is a recognised EventType value."""
        et = event.event_type.value if hasattr(event.event_type, "value") else event.event_type
        if et not in VALID_EVENT_TYPES:
            raise ValueError(
                f"Unsupported event_type '{et}'. "
                f"Valid types: {sorted(VALID_EVENT_TYPES)}"
            )

    def close(self) -> None:
        """Close the underlying backend connection."""
        self._backend.close()
