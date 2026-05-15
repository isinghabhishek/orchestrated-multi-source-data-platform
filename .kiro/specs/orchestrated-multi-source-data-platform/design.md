# Design Document: Orchestrated Multi-Source Data Platform

## Overview

This platform orchestrates complex, multi-source data pipelines using Apache Airflow (or Dagster/Prefect) as the orchestration layer, dbt for transformation, Snowflake/BigQuery as the analytical warehouse, and Great Expectations for data quality enforcement. It is designed to ingest data from heterogeneous sources (REST APIs, databases, file stores, event streams), apply medallion-architecture transformations, enforce data contracts at every layer boundary, and expose observability metrics for SLA tracking and alerting.

The platform builds on the patterns established in Projects 1 and 2 (streaming and batch ELT), adding first-class orchestration primitives: DAG dependency graphs, retry policies, SLA callbacks, cross-DAG sensors, and data contract validation gates. Every pipeline stage is observable — execution metadata, data quality scores, and lineage are captured and surfaced through a unified observability layer.

The core design philosophy is "fail fast, recover gracefully": pipelines validate data contracts before advancing between layers, retries are bounded and exponential, and SLA breaches trigger automated escalation rather than silent failures.

---

## Architecture

### System Context

```mermaid
graph TD
    subgraph Sources["Data Sources"]
        S1[REST APIs]
        S2[Relational DBs<br/>Postgres / MySQL]
        S3[Object Storage<br/>S3 / GCS]
        S4[Event Streams<br/>Kafka / Kinesis]
        S5[SaaS Connectors<br/>Salesforce / Stripe]
    end

    subgraph Orchestration["Orchestration Layer (Airflow / Dagster / Prefect)"]
        SCHED[Scheduler]
        EXEC[Executor Pool]
        SENSOR[Cross-DAG Sensors]
        SLA[SLA Monitor]
        RETRY[Retry Manager]
    end

    subgraph Ingestion["Ingestion Layer"]
        EXT[Extractors]
        STAGE[Raw Staging Area]
    end

    subgraph Transform["Transformation Layer (dbt)"]
        BRONZE[Bronze — Raw]
        SILVER[Silver — Cleaned]
        GOLD[Gold — Aggregated]
    end

    subgraph Quality["Data Quality (Great Expectations)"]
        GE_BRONZE[Bronze Checkpoint]
        GE_SILVER[Silver Checkpoint]
        GE_GOLD[Gold Checkpoint]
    end

    subgraph Warehouse["Analytical Warehouse<br/>(Snowflake / BigQuery)"]
        WH[(Warehouse)]
    end

    subgraph Observability["Observability"]
        META[Metadata Store]
        LINEAGE[Lineage Graph]
        ALERTS[Alert Manager]
        DASH[Dashboard]
    end

    Sources --> EXT
    EXT --> STAGE
    STAGE --> GE_BRONZE --> BRONZE
    BRONZE --> SILVER --> GE_SILVER
    SILVER --> GOLD --> GE_GOLD
    GOLD --> WH

    SCHED --> EXEC
    EXEC --> EXT
    EXEC --> Transform
    SENSOR --> SCHED
    SLA --> ALERTS
    RETRY --> EXEC

    Transform --> META
    Quality --> META
    META --> LINEAGE
    META --> DASH
```

### DAG Dependency Graph

```mermaid
graph LR
    subgraph Ingestion_DAG["ingest_sources_dag (hourly)"]
        T1[extract_api_sources]
        T2[extract_db_sources]
        T3[extract_file_sources]
        T4[validate_raw_bronze]
        T1 --> T4
        T2 --> T4
        T3 --> T4
    end

    subgraph Transform_DAG["transform_dbt_dag (hourly + 15m)"]
        T5[dbt_run_silver]
        T6[validate_silver]
        T7[dbt_run_gold]
        T8[validate_gold]
        T5 --> T6 --> T7 --> T8
    end

    subgraph Export_DAG["export_warehouse_dag (daily)"]
        T9[export_reports]
        T10[notify_consumers]
        T9 --> T10
    end

    T4 -->|ExternalTaskSensor| T5
    T8 -->|ExternalTaskSensor| T9
```

### Sequence: End-to-End Pipeline Run

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant EXT as Extractor
    participant STG as Staging
    participant GE as Great Expectations
    participant DBT as dbt Runner
    participant WH as Warehouse
    participant OBS as Observability

    SCH->>EXT: trigger extract tasks (parallel)
    EXT->>STG: write raw files / tables
    EXT->>OBS: emit extraction_metadata event
    STG->>GE: run bronze checkpoint
    GE-->>SCH: checkpoint result (pass/fail)
    alt Checkpoint Fails
        SCH->>OBS: emit quality_failure event
        SCH->>SCH: retry or raise SLA breach
    else Checkpoint Passes
        SCH->>DBT: trigger dbt run (silver models)
        DBT->>WH: execute SQL transformations
        DBT->>OBS: emit dbt_run_result
        WH->>GE: run silver checkpoint
        GE-->>SCH: checkpoint result
        SCH->>DBT: trigger dbt run (gold models)
        DBT->>WH: execute SQL transformations
        WH->>GE: run gold checkpoint
        GE-->>SCH: checkpoint result
        SCH->>OBS: emit pipeline_complete event
    end
```

---

## Components and Interfaces

### Component 1: DAG Factory

**Purpose**: Generates Airflow/Dagster DAG objects from declarative YAML pipeline configs, eliminating boilerplate and enforcing consistent retry/SLA policies.

**Interface**:
```python
class DAGFactory:
    def build_dag(self, config: PipelineConfig) -> DAG
    def register_all(self, config_dir: str) -> list[DAG]
    def get_default_args(self, config: PipelineConfig) -> dict
```

**Responsibilities**:
- Parse YAML pipeline configs into `PipelineConfig` objects
- Inject default retry, timeout, and SLA callback arguments
- Wire `ExternalTaskSensor` dependencies between DAGs
- Register DAGs with the Airflow scheduler

---

### Component 2: Extractor Registry

**Purpose**: Pluggable registry of source-specific extractors. Each extractor implements a common interface so the orchestrator can invoke any source uniformly.

**Interface**:
```python
class BaseExtractor:
    def extract(self, config: SourceConfig, context: TaskContext) -> ExtractionResult
    def validate_connection(self, config: SourceConfig) -> bool
    def get_watermark(self, source_id: str) -> WatermarkState

class ExtractorRegistry:
    def register(self, source_type: str, extractor: type[BaseExtractor]) -> None
    def get(self, source_type: str) -> BaseExtractor
    def extract(self, source_config: SourceConfig, context: TaskContext) -> ExtractionResult
```

**Responsibilities**:
- Dispatch extraction to the correct extractor by `source_type`
- Manage incremental watermarks (last-extracted timestamp / offset)
- Emit extraction metadata events to the observability layer
- Handle connection validation before extraction begins

---

### Component 3: Data Contract Validator

**Purpose**: Wraps Great Expectations checkpoints into a pipeline-native gate. Blocks downstream tasks if contracts are violated; emits structured failure events.

**Interface**:
```python
class DataContractValidator:
    def run_checkpoint(
        self,
        checkpoint_name: str,
        batch_request: BatchRequest,
        context: ValidationContext
    ) -> ValidationResult

    def assert_contract(
        self,
        result: ValidationResult,
        on_failure: FailureAction
    ) -> None

    def get_contract_spec(self, layer: DataLayer) -> ContractSpec
```

**Responsibilities**:
- Execute Great Expectations checkpoints against bronze/silver/gold layers
- Map GE validation results to structured `ValidationResult` objects
- Enforce failure actions: `RAISE`, `WARN`, `QUARANTINE`
- Publish contract results to the metadata store

---

### Component 4: dbt Runner

**Purpose**: Programmatic interface to dbt CLI/API for running models, tests, and generating artifacts within Airflow tasks.

**Interface**:
```python
class DbtRunner:
    def run_models(
        self,
        select: str,
        target: str,
        vars: dict[str, Any]
    ) -> DbtRunResult

    def run_tests(self, select: str) -> DbtTestResult
    def generate_docs(self) -> None
    def get_manifest(self) -> DbtManifest
```

**Responsibilities**:
- Invoke dbt run/test commands with proper environment isolation
- Parse dbt artifacts (manifest, run_results) for lineage and observability
- Pass pipeline execution variables (run date, batch ID) as dbt vars
- Surface dbt test failures as pipeline-level quality events

---

### Component 5: SLA Monitor

**Purpose**: Tracks task and DAG-level SLA deadlines; triggers escalation callbacks when breaches occur.

**Interface**:
```python
class SLAMonitor:
    def register_sla(self, dag_id: str, task_id: str, sla: timedelta) -> None
    def check_sla(self, dag_run: DagRun) -> list[SLABreach]
    def on_sla_miss(self, dag: DAG, task_list: list, blocking_list: list, slas: list, blocking_tis: list) -> None
```

**Responsibilities**:
- Register per-task SLA deadlines from pipeline config
- Detect SLA misses and invoke registered callbacks
- Emit `sla_breach` events to the alert manager
- Log breach history for trend analysis

---

### Component 6: Observability Emitter

**Purpose**: Unified event bus for pipeline metadata — extractions, transformations, quality results, SLA events — written to a metadata store and surfaced in dashboards.

**Interface**:
```python
class ObservabilityEmitter:
    def emit(self, event: PipelineEvent) -> None
    def emit_batch(self, events: list[PipelineEvent]) -> None
    def get_lineage(self, dataset_id: str) -> LineageGraph
    def get_run_summary(self, dag_run_id: str) -> RunSummary
```

**Responsibilities**:
- Serialize and persist pipeline events to the metadata store
- Build and update the lineage graph from dbt manifest + extraction metadata
- Provide query interface for dashboards and alerting rules
- Support OpenLineage / Marquez integration for external lineage consumers

---

## Data Models

### PipelineConfig

```python
@dataclass
class PipelineConfig:
    dag_id: str
    schedule_interval: str          # cron expression
    sources: list[SourceConfig]
    dbt_select: str                 # dbt node selector
    sla: timedelta
    retry_policy: RetryPolicy
    quality_gates: list[QualityGate]
    tags: list[str]
    owner: str
```

**Validation Rules**:
- `dag_id` must be unique across all registered DAGs
- `schedule_interval` must be a valid cron expression or Airflow preset
- `sla` must be greater than the expected maximum runtime
- At least one `quality_gate` must be defined per pipeline

---

### SourceConfig

```python
@dataclass
class SourceConfig:
    source_id: str
    source_type: str                # "rest_api" | "postgres" | "s3" | "kafka"
    connection_id: str              # Airflow connection reference
    extraction_mode: str            # "full" | "incremental"
    watermark_column: str | None
    destination_table: str
    schema_contract: str | None     # path to JSON Schema or GE suite name
```

**Validation Rules**:
- `source_type` must be registered in `ExtractorRegistry`
- `watermark_column` is required when `extraction_mode == "incremental"`
- `connection_id` must exist in Airflow connections store

---

### ExtractionResult

```python
@dataclass
class ExtractionResult:
    source_id: str
    rows_extracted: int
    bytes_written: int
    destination_uri: str
    watermark_value: Any | None
    duration_seconds: float
    status: Literal["success", "partial", "failed"]
    errors: list[str]
```

---

### ValidationResult

```python
@dataclass
class ValidationResult:
    checkpoint_name: str
    layer: DataLayer                # DataLayer.BRONZE | SILVER | GOLD
    success: bool
    evaluated_expectations: int
    failed_expectations: int
    failure_details: list[ExpectationFailure]
    run_id: str
    batch_id: str
```

---

### RetryPolicy

```python
@dataclass
class RetryPolicy:
    max_retries: int                # default: 3
    retry_delay: timedelta          # default: 5 minutes
    retry_exponential_backoff: bool # default: True
    max_retry_delay: timedelta      # default: 1 hour
    retryable_exceptions: list[str]
```

---

### WatermarkState

```python
@dataclass
class WatermarkState:
    source_id: str
    last_value: Any                 # timestamp, offset, or cursor
    last_updated: datetime
    extraction_count: int
```

---

### PipelineEvent

```python
@dataclass
class PipelineEvent:
    event_id: str                   # UUID
    event_type: str                 # "extraction", "validation", "transformation", "sla_breach"
    dag_id: str
    dag_run_id: str
    task_id: str | None
    timestamp: datetime
    payload: dict[str, Any]
    severity: Literal["info", "warning", "error", "critical"]
```

---

## Algorithmic Pseudocode

### Main Pipeline Execution Algorithm

```pascal
ALGORITHM execute_pipeline_dag(pipeline_config, execution_date)
INPUT: pipeline_config: PipelineConfig, execution_date: datetime
OUTPUT: PipelineRunResult

PRECONDITIONS:
  - pipeline_config is valid and all sources are reachable
  - execution_date <= now()
  - warehouse connection is available

POSTCONDITIONS:
  - All sources extracted or marked failed with retry scheduled
  - Bronze quality gate passed before silver transformation begins
  - Silver quality gate passed before gold transformation begins
  - All pipeline events emitted to observability layer
  - Watermarks updated for incremental sources

BEGIN
  run_id ← generate_run_id(pipeline_config.dag_id, execution_date)
  results ← []

  // Phase 1: Parallel extraction
  PARALLEL FOR each source IN pipeline_config.sources DO
    ASSERT source.connection_id EXISTS IN airflow_connections
    extractor ← registry.get(source.source_type)
    
    TRY
      result ← extractor.extract(source, TaskContext(run_id, execution_date))
      observability.emit(ExtractionEvent(run_id, source.source_id, result))
      results.append(result)
    CATCH ExtractionError AS e
      IF should_retry(e, source.retry_policy) THEN
        schedule_retry(source, pipeline_config.retry_policy)
      ELSE
        RAISE PipelineFailure("Extraction failed: " + source.source_id)
      END IF
    END TRY
  END PARALLEL FOR

  // Phase 2: Bronze quality gate
  bronze_validation ← validator.run_checkpoint(
    "bronze_checkpoint",
    build_batch_request(results),
    ValidationContext(run_id, DataLayer.BRONZE)
  )
  validator.assert_contract(bronze_validation, FailureAction.RAISE)
  observability.emit(ValidationEvent(run_id, bronze_validation))

  // Phase 3: Silver transformation
  silver_result ← dbt_runner.run_models(
    select=pipeline_config.dbt_select + " tag:silver",
    target="prod",
    vars={"run_date": execution_date, "run_id": run_id}
  )
  ASSERT silver_result.status = "success"

  silver_validation ← validator.run_checkpoint("silver_checkpoint", ...)
  validator.assert_contract(silver_validation, FailureAction.RAISE)

  // Phase 4: Gold transformation
  gold_result ← dbt_runner.run_models(
    select=pipeline_config.dbt_select + " tag:gold",
    target="prod",
    vars={"run_date": execution_date, "run_id": run_id}
  )
  ASSERT gold_result.status = "success"

  gold_validation ← validator.run_checkpoint("gold_checkpoint", ...)
  validator.assert_contract(gold_validation, FailureAction.RAISE)

  observability.emit(PipelineCompleteEvent(run_id, execution_date))
  RETURN PipelineRunResult(run_id, "success", results)
END
```

**Loop Invariants**:
- After each source extraction completes, `results` contains only successful or explicitly-failed extractions — no partial states
- After each quality gate, the downstream layer is guaranteed to satisfy its contract before transformation begins

---

### Incremental Watermark Algorithm

```pascal
ALGORITHM extract_incremental(source_config, context)
INPUT: source_config: SourceConfig, context: TaskContext
OUTPUT: ExtractionResult

PRECONDITIONS:
  - source_config.extraction_mode = "incremental"
  - source_config.watermark_column IS NOT NULL
  - watermark store is accessible

POSTCONDITIONS:
  - Only rows WHERE watermark_column > last_watermark are extracted
  - Watermark store updated to max(watermark_column) of extracted batch
  - If zero rows extracted, watermark is unchanged

BEGIN
  state ← watermark_store.get(source_config.source_id)
  last_wm ← state.last_value IF state EXISTS ELSE EPOCH

  query ← build_incremental_query(
    table=source_config.destination_table,
    watermark_col=source_config.watermark_column,
    since=last_wm
  )

  rows ← source_connection.execute(query)

  IF len(rows) = 0 THEN
    observability.emit(NoNewDataEvent(source_config.source_id, context.run_id))
    RETURN ExtractionResult(rows_extracted=0, status="success", watermark_value=last_wm)
  END IF

  new_wm ← MAX(row[source_config.watermark_column] FOR row IN rows)
  write_to_staging(rows, source_config.destination_table)
  watermark_store.update(source_config.source_id, new_wm)

  RETURN ExtractionResult(
    rows_extracted=len(rows),
    watermark_value=new_wm,
    status="success"
  )
END
```

**Loop Invariants**: N/A (set-based query, no explicit loop)

---

### Retry with Exponential Backoff Algorithm

```pascal
ALGORITHM execute_with_retry(task_fn, args, retry_policy)
INPUT: task_fn: callable, args: dict, retry_policy: RetryPolicy
OUTPUT: TaskResult

PRECONDITIONS:
  - retry_policy.max_retries >= 0
  - retry_policy.retry_delay > 0

POSTCONDITIONS:
  - task_fn executed at most (max_retries + 1) times
  - On final failure, raises RetryExhausted with full attempt history
  - On success, returns result from first successful attempt

BEGIN
  attempt ← 0
  delay ← retry_policy.retry_delay
  errors ← []

  WHILE attempt <= retry_policy.max_retries DO
    ASSERT attempt <= retry_policy.max_retries  // loop invariant

    TRY
      result ← task_fn(**args)
      RETURN TaskResult(success=True, result=result, attempts=attempt+1)
    CATCH Exception AS e
      IF e.type NOT IN retry_policy.retryable_exceptions THEN
        RAISE e  // non-retryable, fail immediately
      END IF

      errors.append(AttemptError(attempt, e, timestamp=now()))
      attempt ← attempt + 1

      IF attempt <= retry_policy.max_retries THEN
        sleep(delay)
        IF retry_policy.retry_exponential_backoff THEN
          delay ← MIN(delay * 2, retry_policy.max_retry_delay)
        END IF
      END IF
    END TRY
  END WHILE

  RAISE RetryExhausted(task_fn, errors)
END
```

**Loop Invariants**:
- `attempt` strictly increases by 1 each iteration — loop always terminates
- `delay` is bounded above by `retry_policy.max_retry_delay`
- `errors` contains exactly `attempt` entries at the start of each iteration

---

### SLA Breach Detection Algorithm

```pascal
ALGORITHM check_and_enforce_sla(dag_run, sla_registry)
INPUT: dag_run: DagRun, sla_registry: dict[task_id, timedelta]
OUTPUT: list[SLABreach]

PRECONDITIONS:
  - dag_run.start_date IS NOT NULL
  - sla_registry contains entries for all tasks in dag_run

POSTCONDITIONS:
  - All breached tasks have SLABreach records emitted
  - Alert callbacks invoked for each breach
  - Breach history persisted to metadata store

BEGIN
  breaches ← []
  now ← current_timestamp()

  FOR each task_instance IN dag_run.task_instances DO
    sla_deadline ← dag_run.start_date + sla_registry[task_instance.task_id]

    IF task_instance.state NOT IN ["success", "skipped"] AND now > sla_deadline THEN
      breach ← SLABreach(
        dag_id=dag_run.dag_id,
        task_id=task_instance.task_id,
        expected_by=sla_deadline,
        detected_at=now,
        current_state=task_instance.state
      )
      breaches.append(breach)
      alert_manager.notify(breach)
      observability.emit(SLABreachEvent(breach))
    END IF
  END FOR

  RETURN breaches
END
```

**Loop Invariants**:
- Each task instance is evaluated exactly once
- `breaches` only grows — no breach is removed once added

---

## Key Functions with Formal Specifications

### `DAGFactory.build_dag()`

```python
def build_dag(self, config: PipelineConfig) -> DAG
```

**Preconditions**:
- `config.dag_id` is unique and not already registered
- `config.schedule_interval` is a valid cron string or Airflow preset
- All `config.sources[*].source_type` values are registered in `ExtractorRegistry`

**Postconditions**:
- Returns a fully-wired `DAG` object with all tasks and dependencies set
- Default args include `retries`, `retry_delay`, `sla`, and `on_sla_miss` callback
- `ExternalTaskSensor` tasks are created for all cross-DAG dependencies declared in config

---

### `DataContractValidator.run_checkpoint()`

```python
def run_checkpoint(self, checkpoint_name: str, batch_request: BatchRequest, context: ValidationContext) -> ValidationResult
```

**Preconditions**:
- `checkpoint_name` exists in the Great Expectations data context
- `batch_request` references an accessible data asset
- `context.layer` is a valid `DataLayer` enum value

**Postconditions**:
- Returns `ValidationResult` with `success=True` if all expectations pass
- Returns `ValidationResult` with `success=False` and populated `failure_details` if any expectation fails
- Validation run is persisted to the GE validation store
- `evaluated_expectations >= 1` (checkpoint has at least one expectation)

---

### `BaseExtractor.extract()`

```python
def extract(self, config: SourceConfig, context: TaskContext) -> ExtractionResult
```

**Preconditions**:
- `config.connection_id` resolves to a valid, reachable connection
- For incremental mode: watermark store is accessible
- `context.execution_date <= now()`

**Postconditions**:
- On success: `result.status == "success"` and `result.destination_uri` is a valid, written path
- On partial: `result.status == "partial"`, `result.errors` is non-empty, partial data is written
- On failure: raises `ExtractionError` — no partial data written, watermark unchanged
- `result.rows_extracted >= 0` always

---

### `DbtRunner.run_models()`

```python
def run_models(self, select: str, target: str, vars: dict[str, Any]) -> DbtRunResult
```

**Preconditions**:
- `select` is a valid dbt node selector expression
- `target` exists in `profiles.yml`
- `vars` contains at minimum `run_date` (ISO date string)

**Postconditions**:
- All selected models executed in dependency order
- `result.status == "success"` iff all models compiled and ran without error
- dbt artifacts (`manifest.json`, `run_results.json`) written to target path
- `result.models_run` equals the count of nodes matching `select`

---

## Error Handling

### Scenario 1: Source Extraction Failure

**Condition**: A source extractor raises an exception (network timeout, auth failure, schema mismatch)
**Response**: Retry up to `RetryPolicy.max_retries` times with exponential backoff. If all retries exhausted, mark task as `failed`, emit `ExtractionFailureEvent`, and block downstream tasks via Airflow task state propagation.
**Recovery**: Operator can manually clear the failed task to re-trigger extraction. Watermark is not advanced on failure, so the next run re-extracts the same window.

---

### Scenario 2: Data Contract Violation

**Condition**: Great Expectations checkpoint returns `success=False` at any layer boundary
**Response**: Depending on `FailureAction`:
- `RAISE`: Immediately fail the task, block all downstream tasks, emit `ContractViolationEvent` with full failure details
- `WARN`: Log warning, emit event, allow pipeline to continue
- `QUARANTINE`: Write failing rows to a quarantine table, continue with clean rows only

**Recovery**: Data engineering team reviews `failure_details`, fixes upstream data or updates expectations, then re-runs from the failed checkpoint task.

---

### Scenario 3: SLA Breach

**Condition**: A task or DAG run exceeds its configured SLA deadline
**Response**: `on_sla_miss` callback fires, emitting `SLABreachEvent`. Alert manager sends notification (Slack/PagerDuty/email). Pipeline continues running — SLA breach is observability-only, not a hard failure.
**Recovery**: Investigate slow tasks via observability dashboard. Tune parallelism, resource allocation, or adjust SLA thresholds.

---

### Scenario 4: dbt Model Failure

**Condition**: One or more dbt models fail during `run_models()`
**Response**: `DbtRunResult.status == "failed"`, task marked failed in Airflow. Downstream gold models and quality gates are blocked. `DbtFailureEvent` emitted with model name and error.
**Recovery**: Fix dbt model SQL, clear failed task, re-run from silver transformation step.

---

### Scenario 5: Warehouse Connectivity Loss

**Condition**: Snowflake/BigQuery connection unavailable during transformation
**Response**: dbt runner raises `WarehouseConnectionError`. Task retried per `RetryPolicy`. If retries exhausted, entire DAG run marked failed.
**Recovery**: Automatic retry on next scheduled run. Watermarks ensure no data is lost or double-counted.

---

## Testing Strategy

### Unit Testing Approach

Test each component in isolation with mocked dependencies:
- `DAGFactory`: Assert correct task wiring, retry args, and SLA callbacks from various `PipelineConfig` inputs
- `ExtractorRegistry`: Assert correct extractor dispatch and watermark management
- `DataContractValidator`: Mock GE context; assert correct mapping of GE results to `ValidationResult`
- `RetryPolicy` execution: Assert attempt counts, delay progression, and non-retryable exception propagation

### Property-Based Testing Approach

**Property Test Library**: `hypothesis` (Python)

Key properties to verify:

1. **Retry termination**: For any `RetryPolicy` with `max_retries >= 0`, `execute_with_retry` always terminates in at most `max_retries + 1` attempts.
2. **Watermark monotonicity**: For any sequence of incremental extractions, the watermark value is non-decreasing.
3. **DAG acyclicity**: For any valid `PipelineConfig`, `build_dag()` produces a DAG with no cycles.
4. **Contract gate ordering**: For any pipeline run, gold transformation never executes before silver checkpoint passes.
5. **Exponential backoff bounds**: For any retry policy, delay never exceeds `max_retry_delay`.

### Integration Testing Approach

- Spin up a local Airflow instance (via `docker-compose`) with a test warehouse (DuckDB or BigQuery sandbox)
- Run end-to-end DAG executions against synthetic source data
- Assert final warehouse table row counts, schema correctness, and watermark state
- Inject deliberate data quality failures and assert quarantine/block behavior
- Verify SLA breach callbacks fire on artificially delayed tasks

---

## Performance Considerations

- **Parallel extraction**: All source extractors run as independent Airflow tasks in parallel, bounded by the executor's worker pool size. Use `KubernetesExecutor` or `CeleryExecutor` for horizontal scaling.
- **Incremental loading**: Watermark-based incremental extraction minimizes data volume per run. Full-refresh runs are scheduled weekly or on schema change.
- **dbt parallelism**: dbt's `--threads` parameter controls model-level parallelism within a run. Set to match warehouse concurrency limits (typically 4–8 for Snowflake, up to 16 for BigQuery).
- **Warehouse partitioning**: Bronze and silver tables partitioned by `ingestion_date`; gold tables partitioned by business date. Ensures dbt incremental models scan only relevant partitions.
- **Great Expectations sampling**: For large tables (>100M rows), configure GE checkpoints to validate on a statistical sample rather than full table scan.

---

## Security Considerations

- **Credential management**: All source and warehouse credentials stored in Airflow Connections / Secrets Backend (AWS Secrets Manager, HashiCorp Vault). Never hardcoded in DAG files or dbt profiles.
- **Least-privilege warehouse roles**: Separate Snowflake/BigQuery roles for ingestion (write to raw), transformation (read raw, write silver/gold), and reporting (read gold only).
- **Data contract schemas**: JSON Schema / GE expectation suites version-controlled in Git. Changes require PR review — prevents silent schema drift.
- **Network isolation**: Extractors run in a private subnet; warehouse access via private endpoints or VPC peering. No public internet exposure for warehouse credentials.
- **Audit logging**: All pipeline events (including who triggered manual reruns) persisted to the metadata store with immutable timestamps.

---

## Dependencies

| Dependency | Version | Purpose |
|---|---|---|
| Apache Airflow | 2.8+ | Orchestration, scheduling, DAG management |
| dbt-core | 1.7+ | SQL transformation framework |
| dbt-snowflake / dbt-bigquery | latest | Warehouse adapter |
| great-expectations | 0.18+ | Data quality / contract validation |
| Snowflake / BigQuery | — | Analytical warehouse |
| hypothesis | 6.x | Property-based testing |
| pytest | 7.x | Unit and integration testing |
| docker-compose | 2.x | Local development environment |
| OpenLineage / Marquez | latest | External lineage integration (optional) |

---

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: DAG Acyclicity

*For any* valid `PipelineConfig`, `DAGFactory.build_dag()` SHALL produce a DAG that contains no dependency cycles.

**Validates: Requirements 1.4**

---

### Property 2: DAG Default Args Completeness

*For any* valid `PipelineConfig`, the DAG produced by `DAGFactory.build_dag()` SHALL have `default_args` containing `retries`, `retry_delay`, `sla`, and `on_sla_miss`.

**Validates: Requirements 1.2**

---

### Property 3: ExternalTaskSensor Wiring

*For any* `PipelineConfig` that declares cross-DAG dependencies, the resulting DAG SHALL contain an `ExternalTaskSensor` task for each declared dependency.

**Validates: Requirements 1.3, 9.6**

---

### Property 4: Incremental Extraction Filters by Watermark

*For any* `SourceConfig` with `extraction_mode == "incremental"` and any stored `WatermarkState`, the extracted rows SHALL contain only rows where `watermark_column > WatermarkState.last_value`.

**Validates: Requirements 3.1**

---

### Property 5: Watermark Monotonicity

*For any* sequence of successful incremental extractions on the same source, the `WatermarkState.last_value` SHALL be non-decreasing across all runs.

**Validates: Requirements 3.2, 3.3**

---

### Property 6: Watermark Unchanged on Failure or Empty Result

*For any* incremental extraction that either fails or returns zero rows, the `WatermarkState` SHALL remain identical to its value before the extraction began.

**Validates: Requirements 3.3, 3.4**

---

### Property 7: Contract Gate Ordering — Silver Before Gold

*For any* pipeline run, the Gold transformation SHALL never begin execution before the Silver quality gate has returned `success == True`, and the Silver transformation SHALL never begin before the Bronze quality gate has returned `success == True`.

**Validates: Requirements 5.6, 5.7, 9.2, 9.3, 9.4**

---

### Property 8: Retry Termination

*For any* `RetryPolicy` with `max_retries >= 0`, `execute_with_retry` SHALL terminate after at most `max_retries + 1` total execution attempts regardless of the exception sequence.

**Validates: Requirements 6.1**

---

### Property 9: Exponential Backoff Bounded by Max Delay

*For any* `RetryPolicy` with `retry_exponential_backoff == True`, the retry delay at every attempt SHALL be bounded above by `RetryPolicy.max_retry_delay`.

**Validates: Requirements 6.2, 6.3**

---

### Property 10: Non-Retryable Exception Propagation

*For any* exception whose type is not listed in `RetryPolicy.retryable_exceptions`, `execute_with_retry` SHALL re-raise the exception immediately without consuming any retry attempts.

**Validates: Requirements 6.4**

---

### Property 11: SLA Breach Detection Completeness

*For any* DAG run where a task instance is not in `"success"` or `"skipped"` state and the current time exceeds `dag_run.start_date + sla_deadline`, `SLAMonitor.check_sla()` SHALL record an `SLABreach` for that task.

**Validates: Requirements 7.2**

---

### Property 12: SLA Breach Does Not Halt Pipeline

*For any* DAG run that experiences one or more SLA breaches, the pipeline SHALL continue executing and SHALL NOT transition to a failed state solely due to the breach.

**Validates: Requirements 7.4**

---

### Property 13: Observability Event Round-Trip

*For any* `PipelineEvent` passed to `ObservabilityEmitter.emit()`, the event SHALL be retrievable from the metadata store with its payload and timestamp intact.

**Validates: Requirements 8.1**

---

### Property 14: ValidationResult Mapping Accuracy

*For any* Great Expectations checkpoint output, the `ValidationResult` produced by `DataContractValidator.run_checkpoint()` SHALL accurately reflect `success`, `evaluated_expectations`, `failed_expectations`, and `failure_details` from the checkpoint output.

**Validates: Requirements 4.1, 4.2**

---

### Property 15: PipelineConfig Validation Rejects Invalid Cron

*For any* `PipelineConfig` where `schedule_interval` is not a valid cron expression or recognized Airflow preset, `DAGFactory` validation SHALL reject the configuration before producing any DAG.

**Validates: Requirements 1.7, 10.2**
