# Requirements Document

## Introduction

The Orchestrated Multi-Source Data Platform ingests data from heterogeneous sources (REST APIs, relational databases, object storage, event streams, and SaaS connectors), applies medallion-architecture transformations (Bronze → Silver → Gold) via dbt, enforces data contracts at every layer boundary using Great Expectations, and exposes unified observability metrics for SLA tracking and alerting. The platform is orchestrated by Apache Airflow (or Dagster/Prefect) and stores analytical output in Snowflake or BigQuery.

The platform follows a "fail fast, recover gracefully" philosophy: pipelines validate data contracts before advancing between layers, retries are bounded and exponential, and SLA breaches trigger automated escalation rather than silent failures.

---

## Glossary

- **DAGFactory**: Component that generates Airflow/Dagster DAG objects from declarative YAML pipeline configurations.
- **ExtractorRegistry**: Pluggable registry that maps source types to their corresponding extractor implementations.
- **BaseExtractor**: Abstract interface that all source-specific extractors must implement.
- **DataContractValidator**: Component that wraps Great Expectations checkpoints into pipeline-native quality gates.
- **DbtRunner**: Programmatic interface to the dbt CLI/API for running models and tests within Airflow tasks.
- **SLAMonitor**: Component that tracks task- and DAG-level SLA deadlines and triggers escalation callbacks on breach.
- **ObservabilityEmitter**: Unified event bus that persists pipeline metadata to the metadata store and surfaces it in dashboards.
- **PipelineConfig**: Declarative configuration object describing a full pipeline: sources, schedule, SLA, retry policy, and quality gates.
- **SourceConfig**: Configuration object for a single data source, including connection, extraction mode, and schema contract.
- **WatermarkState**: Persistent record of the last-extracted value for an incremental source.
- **ValidationResult**: Structured output of a Great Expectations checkpoint run, including pass/fail status and failure details.
- **RetryPolicy**: Configuration object specifying retry count, delay, backoff strategy, and retryable exception types.
- **PipelineEvent**: Structured event emitted to the observability layer at each significant pipeline milestone.
- **Bronze Layer**: Raw, unmodified data as landed from source systems.
- **Silver Layer**: Cleaned and conformed data produced by dbt silver models.
- **Gold Layer**: Aggregated, business-ready data produced by dbt gold models.
- **SLABreach**: Record of a task or DAG run that exceeded its configured SLA deadline.
- **FailureAction**: Enum controlling contract violation response: `RAISE`, `WARN`, or `QUARANTINE`.
- **Scheduler**: Airflow/Dagster component responsible for triggering DAG runs on schedule.
- **ExternalTaskSensor**: Airflow operator that blocks a downstream DAG until an upstream task in another DAG completes.
- **Watermark**: A cursor value (timestamp, offset, or sequence number) marking the boundary of the last successful incremental extraction.

---

## Requirements

### Requirement 1: DAG Generation from Declarative Configuration

**User Story:** As a data engineer, I want to define pipelines in YAML configuration files, so that I can create consistent, boilerplate-free DAGs without writing repetitive Airflow code.

#### Acceptance Criteria

1. WHEN a valid `PipelineConfig` is provided, THE `DAGFactory` SHALL produce a fully-wired DAG object with all tasks and inter-task dependencies correctly set.
2. THE `DAGFactory` SHALL inject `retries`, `retry_delay`, `sla`, and `on_sla_miss` callback into the default arguments of every generated DAG.
3. WHEN a `PipelineConfig` declares cross-DAG dependencies, THE `DAGFactory` SHALL create `ExternalTaskSensor` tasks for each declared dependency.
4. FOR ALL valid `PipelineConfig` inputs, THE `DAGFactory` SHALL produce a DAG that contains no dependency cycles.
5. WHEN `DAGFactory.register_all()` is called with a config directory, THE `DAGFactory` SHALL parse all YAML files in that directory and return the list of generated DAGs.
6. IF a `PipelineConfig` contains a `dag_id` that is already registered, THEN THE `DAGFactory` SHALL raise a configuration error and halt registration.
7. IF a `PipelineConfig` contains an invalid cron expression in `schedule_interval`, THEN THE `DAGFactory` SHALL raise a validation error before producing any DAG.

---

### Requirement 2: Multi-Source Extraction

**User Story:** As a data engineer, I want to extract data from heterogeneous sources through a uniform interface, so that I can add new source types without modifying orchestration logic.

#### Acceptance Criteria

1. THE `ExtractorRegistry` SHALL support registration of extractors for source types: `rest_api`, `postgres`, `mysql`, `s3`, `kafka`, `kinesis`, and `salesforce`.
2. WHEN `ExtractorRegistry.extract()` is called with a `SourceConfig`, THE `ExtractorRegistry` SHALL dispatch the call to the extractor registered for `SourceConfig.source_type`.
3. WHEN `BaseExtractor.extract()` completes successfully, THE `BaseExtractor` SHALL return an `ExtractionResult` with `status == "success"` and a valid, written `destination_uri`.
4. WHEN `BaseExtractor.extract()` encounters an unrecoverable error, THE `BaseExtractor` SHALL raise an `ExtractionError` without writing partial data and without advancing the watermark.
5. IF a `SourceConfig.source_type` is not registered in the `ExtractorRegistry`, THEN THE `ExtractorRegistry` SHALL raise a `SourceTypeNotFoundError` before attempting extraction.
6. WHEN `BaseExtractor.validate_connection()` is called, THE `BaseExtractor` SHALL verify the connection is reachable before extraction begins.
7. THE `BaseExtractor` SHALL emit an extraction metadata event to the `ObservabilityEmitter` upon completion of each extraction attempt.

---

### Requirement 3: Incremental Watermark Extraction

**User Story:** As a data engineer, I want incremental sources to extract only new or changed rows since the last run, so that pipeline runtimes and warehouse load are minimized.

#### Acceptance Criteria

1. WHEN `extraction_mode` is `"incremental"`, THE `BaseExtractor` SHALL query only rows where `watermark_column` is strictly greater than the stored `WatermarkState.last_value`.
2. WHEN an incremental extraction succeeds and at least one row is extracted, THE `BaseExtractor` SHALL update the `WatermarkState` to `MAX(watermark_column)` of the extracted batch.
3. WHEN an incremental extraction produces zero rows, THE `BaseExtractor` SHALL leave the `WatermarkState` unchanged and return an `ExtractionResult` with `rows_extracted == 0` and `status == "success"`.
4. WHEN an incremental extraction fails, THE `BaseExtractor` SHALL leave the `WatermarkState` unchanged so that the next run re-extracts the same window.
5. WHEN no prior `WatermarkState` exists for a source, THE `BaseExtractor` SHALL treat the watermark as epoch (beginning of time) and perform a full initial load.
6. IF `extraction_mode` is `"incremental"` and `watermark_column` is `null`, THEN THE `SourceConfig` validation SHALL reject the configuration with a descriptive error.

---

### Requirement 4: Data Contract Validation

**User Story:** As a data engineer, I want data quality contracts enforced at every medallion layer boundary, so that invalid data never propagates to downstream consumers.

#### Acceptance Criteria

1. WHEN `DataContractValidator.run_checkpoint()` is called, THE `DataContractValidator` SHALL execute the named Great Expectations checkpoint against the provided batch and return a `ValidationResult`.
2. THE `DataContractValidator` SHALL map Great Expectations checkpoint output to a `ValidationResult` containing `success`, `evaluated_expectations`, `failed_expectations`, and `failure_details`.
3. WHEN `assert_contract()` is called with `FailureAction.RAISE` and a failed `ValidationResult`, THE `DataContractValidator` SHALL raise an exception that blocks all downstream tasks.
4. WHEN `assert_contract()` is called with `FailureAction.WARN` and a failed `ValidationResult`, THE `DataContractValidator` SHALL log a warning and emit a contract violation event without raising an exception.
5. WHEN `assert_contract()` is called with `FailureAction.QUARANTINE` and a failed `ValidationResult`, THE `DataContractValidator` SHALL write failing rows to a quarantine table and allow the pipeline to continue with clean rows only.
6. THE `DataContractValidator` SHALL publish every `ValidationResult` to the metadata store regardless of pass or fail outcome.
7. THE `DataContractValidator` SHALL enforce that `evaluated_expectations >= 1` for every checkpoint run; a checkpoint with zero expectations SHALL be rejected as misconfigured.

---

### Requirement 5: Medallion Architecture Transformations

**User Story:** As a data analyst, I want raw data transformed through Bronze, Silver, and Gold layers via dbt, so that I can consume clean, aggregated data from the warehouse.

#### Acceptance Criteria

1. WHEN `DbtRunner.run_models()` is called with a node selector, THE `DbtRunner` SHALL execute all matching dbt models in topological dependency order.
2. WHEN `DbtRunner.run_models()` completes, THE `DbtRunner` SHALL write `manifest.json` and `run_results.json` artifacts to the configured target path.
3. WHEN `DbtRunner.run_models()` is called, THE `DbtRunner` SHALL pass `run_date` and `run_id` as dbt variables to all executed models.
4. WHEN all selected models execute without error, THE `DbtRunner` SHALL return a `DbtRunResult` with `status == "success"` and `models_run` equal to the count of nodes matching the selector.
5. WHEN one or more dbt models fail, THE `DbtRunner` SHALL return a `DbtRunResult` with `status == "failed"` and emit a `DbtFailureEvent` containing the model name and error details.
6. THE pipeline SHALL execute Silver transformation only after the Bronze quality gate returns `success == True`.
7. THE pipeline SHALL execute Gold transformation only after the Silver quality gate returns `success == True`.

---

### Requirement 6: Retry Policy with Exponential Backoff

**User Story:** As a platform operator, I want failed tasks to retry automatically with bounded exponential backoff, so that transient failures recover without manual intervention.

#### Acceptance Criteria

1. WHEN a retryable task fails, THE `RetryPolicy` executor SHALL retry the task up to `RetryPolicy.max_retries` times, for a total of at most `max_retries + 1` execution attempts.
2. WHEN `retry_exponential_backoff` is `True`, THE `RetryPolicy` executor SHALL double the retry delay after each failed attempt.
3. WHILE retrying, THE `RetryPolicy` executor SHALL cap the retry delay at `RetryPolicy.max_retry_delay` regardless of the number of attempts.
4. WHEN an exception type is not listed in `RetryPolicy.retryable_exceptions`, THE `RetryPolicy` executor SHALL re-raise the exception immediately without consuming any retry attempts.
5. WHEN all retry attempts are exhausted, THE `RetryPolicy` executor SHALL raise `RetryExhausted` containing the full attempt history.
6. WHEN a task succeeds on any attempt, THE `RetryPolicy` executor SHALL return the result immediately without further retries.
7. IF `RetryPolicy.max_retries` is negative, THEN THE `RetryPolicy` validation SHALL reject the configuration with a descriptive error.

---

### Requirement 7: SLA Monitoring and Breach Escalation

**User Story:** As a platform operator, I want SLA deadlines tracked per task and per DAG, so that I am automatically alerted when pipelines are running late.

#### Acceptance Criteria

1. THE `SLAMonitor` SHALL register per-task SLA deadlines from the `PipelineConfig` for every task in a DAG.
2. WHEN a task instance is not in `"success"` or `"skipped"` state and the current time exceeds `dag_run.start_date + sla_deadline`, THE `SLAMonitor` SHALL record an `SLABreach` for that task.
3. WHEN an `SLABreach` is detected, THE `SLAMonitor` SHALL invoke the registered alert callback and emit an `SLABreachEvent` to the `ObservabilityEmitter`.
4. WHEN an SLA breach occurs, THE pipeline SHALL continue executing — SLA breach SHALL NOT halt or fail the DAG run.
5. THE `SLAMonitor` SHALL persist breach history to the metadata store for trend analysis.
6. WHEN `SLAMonitor.check_sla()` is called, THE `SLAMonitor` SHALL evaluate each task instance exactly once per invocation.

---

### Requirement 8: Unified Observability and Lineage

**User Story:** As a data engineer, I want all pipeline events — extractions, transformations, quality results, and SLA breaches — captured in a unified metadata store, so that I can diagnose failures and trace data lineage.

#### Acceptance Criteria

1. WHEN `ObservabilityEmitter.emit()` is called with a `PipelineEvent`, THE `ObservabilityEmitter` SHALL persist the event to the metadata store with an immutable timestamp.
2. THE `ObservabilityEmitter` SHALL support event types: `"extraction"`, `"validation"`, `"transformation"`, `"sla_breach"`, and `"pipeline_complete"`.
3. WHEN `ObservabilityEmitter.get_lineage()` is called with a `dataset_id`, THE `ObservabilityEmitter` SHALL return a `LineageGraph` built from dbt manifest artifacts and extraction metadata.
4. WHEN `ObservabilityEmitter.get_run_summary()` is called with a `dag_run_id`, THE `ObservabilityEmitter` SHALL return a `RunSummary` containing task statuses, quality scores, and SLA compliance for that run.
5. THE `ObservabilityEmitter` SHALL support OpenLineage / Marquez integration for external lineage consumers.
6. WHEN `ObservabilityEmitter.emit_batch()` is called with a list of `PipelineEvent` objects, THE `ObservabilityEmitter` SHALL persist all events atomically or report which events failed to persist.

---

### Requirement 9: End-to-End Pipeline Orchestration

**User Story:** As a data engineer, I want the full pipeline — extraction, quality gates, and transformations — to execute as a coordinated DAG run, so that data flows reliably from sources to the warehouse on schedule.

#### Acceptance Criteria

1. WHEN the `Scheduler` triggers a DAG run, THE `Scheduler` SHALL execute all source extraction tasks in parallel, bounded by the executor worker pool.
2. WHEN all extraction tasks complete, THE pipeline SHALL run the Bronze quality gate before any transformation task begins.
3. WHEN the Bronze quality gate passes, THE pipeline SHALL trigger the Silver dbt models via the `DbtRunner`.
4. WHEN the Silver quality gate passes, THE pipeline SHALL trigger the Gold dbt models via the `DbtRunner`.
5. WHEN the Gold quality gate passes, THE pipeline SHALL emit a `pipeline_complete` event to the `ObservabilityEmitter`.
6. WHEN a downstream DAG depends on an upstream DAG's output, THE `Scheduler` SHALL use an `ExternalTaskSensor` to block the downstream DAG until the upstream task reaches `"success"` state.
7. WHEN any extraction task fails after all retries are exhausted, THE pipeline SHALL block all downstream transformation tasks and emit an `ExtractionFailureEvent`.

---

### Requirement 10: Pipeline Configuration Validation

**User Story:** As a data engineer, I want pipeline configurations validated at registration time, so that misconfigured pipelines are caught before they run and cause data issues.

#### Acceptance Criteria

1. THE `PipelineConfig` validation SHALL reject any configuration where `dag_id` is not unique across all registered DAGs.
2. THE `PipelineConfig` validation SHALL reject any configuration where `schedule_interval` is not a valid cron expression or recognized Airflow preset.
3. THE `PipelineConfig` validation SHALL reject any configuration where `sla` is not greater than zero.
4. THE `PipelineConfig` validation SHALL reject any configuration that defines zero `quality_gates`.
5. THE `SourceConfig` validation SHALL reject any configuration where `source_type` is not registered in the `ExtractorRegistry`.
6. THE `SourceConfig` validation SHALL reject any incremental `SourceConfig` where `watermark_column` is `null`.
7. THE `SourceConfig` validation SHALL reject any configuration where `connection_id` does not exist in the Airflow connections store at registration time.

---

### Requirement 11: Credential and Security Management

**User Story:** As a security engineer, I want all credentials managed through a secrets backend, so that sensitive credentials are never exposed in code or configuration files.

#### Acceptance Criteria

1. THE platform SHALL retrieve all source and warehouse credentials exclusively from the Airflow Connections store or a configured secrets backend (AWS Secrets Manager, HashiCorp Vault).
2. THE platform SHALL enforce least-privilege warehouse roles: a write-only role for ingestion, a read-raw/write-silver-gold role for transformation, and a read-gold-only role for reporting.
3. THE platform SHALL version-control all data contract schemas (JSON Schema / GE expectation suites) in Git and require pull request review before changes are applied.
4. WHEN a pipeline event is persisted to the metadata store, THE `ObservabilityEmitter` SHALL record the triggering identity (user or service account) alongside an immutable timestamp.

---

### Requirement 12: Performance and Scalability

**User Story:** As a platform operator, I want the platform to scale extraction and transformation workloads horizontally, so that pipeline runtimes remain within SLA as data volumes grow.

#### Acceptance Criteria

1. THE platform SHALL support horizontal scaling of extraction tasks using `KubernetesExecutor` or `CeleryExecutor` worker pools.
2. WHEN running dbt models, THE `DbtRunner` SHALL accept a `--threads` parameter to control model-level parallelism within a single run.
3. THE platform SHALL partition Bronze and Silver warehouse tables by `ingestion_date` and Gold tables by business date to enable partition-pruned incremental model scans.
4. WHERE table row count exceeds a configurable threshold, THE `DataContractValidator` SHALL validate against a statistical sample rather than a full table scan.
5. THE platform SHALL support weekly full-refresh runs in addition to incremental runs to recover from watermark drift or schema changes.
