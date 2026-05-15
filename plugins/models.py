from __future__ import annotations
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class DataLayer(str, Enum):
    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"


class FailureAction(str, Enum):
    RAISE = "raise"
    WARN = "warn"
    QUARANTINE = "quarantine"


class ExtractionMode(str, Enum):
    FULL = "full"
    INCREMENTAL = "incremental"


class EventSeverity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class EventType(str, Enum):
    EXTRACTION = "extraction"
    VALIDATION = "validation"
    TRANSFORMATION = "transformation"
    SLA_BREACH = "sla_breach"
    PIPELINE_COMPLETE = "pipeline_complete"


class ExtractionStatus(str, Enum):
    SUCCESS = "success"
    PARTIAL = "partial"
    FAILED = "failed"


# ---------------------------------------------------------------------------
# Dataclasses
# ---------------------------------------------------------------------------

@dataclass
class RetryPolicy:
    max_retries: int = 3
    retry_delay: timedelta = field(default_factory=lambda: timedelta(minutes=5))
    retry_exponential_backoff: bool = True
    max_retry_delay: timedelta = field(default_factory=lambda: timedelta(hours=1))
    retryable_exceptions: list[str] = field(default_factory=list)


@dataclass
class QualityGate:
    checkpoint_name: str
    layer: DataLayer
    failure_action: FailureAction = FailureAction.RAISE


@dataclass
class SourceConfig:
    source_id: str
    source_type: str  # "rest_api" | "postgres" | "mysql" | "s3" | "kafka" | "kinesis" | "salesforce"
    connection_id: str
    extraction_mode: ExtractionMode = ExtractionMode.FULL
    watermark_column: str | None = None
    destination_table: str = ""
    schema_contract: str | None = None


@dataclass
class PipelineConfig:
    dag_id: str
    schedule_interval: str
    sources: list[SourceConfig]
    dbt_select: str
    sla: timedelta
    retry_policy: RetryPolicy
    quality_gates: list[QualityGate]
    tags: list[str] = field(default_factory=list)
    owner: str = "data-engineering"
    cross_dag_dependencies: list[dict[str, str]] = field(default_factory=list)


@dataclass
class TaskContext:
    run_id: str
    dag_id: str
    execution_date: datetime
    triggered_by: str = "scheduler"


@dataclass
class ExtractionResult:
    source_id: str
    rows_extracted: int
    bytes_written: int
    destination_uri: str
    watermark_value: Any | None
    duration_seconds: float
    status: ExtractionStatus
    errors: list[str] = field(default_factory=list)


@dataclass
class WatermarkState:
    source_id: str
    last_value: Any
    last_updated: datetime
    extraction_count: int = 0


@dataclass
class ExpectationFailure:
    expectation_type: str
    column: str | None
    observed_value: Any
    expected_value: Any
    details: str = ""


@dataclass
class ValidationResult:
    checkpoint_name: str
    layer: DataLayer
    success: bool
    evaluated_expectations: int
    failed_expectations: int
    failure_details: list[ExpectationFailure]
    run_id: str
    batch_id: str


@dataclass
class PipelineEvent:
    event_id: str  # UUID
    event_type: EventType
    dag_id: str
    dag_run_id: str
    timestamp: datetime
    payload: dict[str, Any]
    severity: EventSeverity = EventSeverity.INFO
    task_id: str | None = None
    triggered_by: str | None = None


@dataclass
class SLABreach:
    dag_id: str
    task_id: str
    expected_by: datetime
    detected_at: datetime
    current_state: str


@dataclass
class DbtRunResult:
    status: str  # "success" | "failed" | "error"
    models_run: int
    models_failed: int
    run_id: str
    duration_seconds: float
    errors: list[str] = field(default_factory=list)


@dataclass
class DbtTestResult:
    status: str
    tests_run: int
    tests_failed: int
    failures: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class DbtManifest:
    nodes: dict[str, Any]
    sources: dict[str, Any]
    generated_at: datetime
    dbt_schema_version: str = ""


@dataclass
class LineageNode:
    dataset_id: str
    dataset_type: str  # "source" | "model" | "sink"
    dag_id: str | None = None
    run_id: str | None = None


@dataclass
class LineageGraph:
    dataset_id: str
    nodes: list[LineageNode]
    edges: list[tuple[str, str]]  # (upstream_id, downstream_id)
    generated_at: datetime


@dataclass
class RunSummary:
    dag_run_id: str
    dag_id: str
    start_time: datetime
    end_time: datetime | None
    status: str
    task_statuses: dict[str, str]
    quality_scores: dict[str, float]
    sla_compliant: bool
    events_count: int


@dataclass
class ContractSpec:
    layer: DataLayer
    expectation_suite_name: str
    checkpoint_name: str
    failure_action: FailureAction
    sampling_threshold: int = 100_000_000  # rows above which sampling is used


# ---------------------------------------------------------------------------
# Custom Exceptions
# ---------------------------------------------------------------------------

class ConfigValidationError(Exception):
    """Raised when a PipelineConfig or SourceConfig fails validation."""
    pass


class ExtractionError(Exception):
    """Raised when a source extractor fails unrecoverably."""
    pass


class SourceTypeNotFoundError(Exception):
    """Raised when an unregistered source_type is requested from ExtractorRegistry."""
    pass


class ContractViolationError(Exception):
    """Raised when a data contract checkpoint fails with FailureAction.RAISE."""
    pass


class RetryExhausted(Exception):
    """Raised when all retry attempts are exhausted."""

    def __init__(self, task_name: str, attempt_errors: list):
        self.task_name = task_name
        self.attempt_errors = attempt_errors
        super().__init__(
            f"All retries exhausted for {task_name} after {len(attempt_errors)} attempts"
        )


class WarehouseConnectionError(Exception):
    """Raised when the data warehouse is unreachable."""
    pass
