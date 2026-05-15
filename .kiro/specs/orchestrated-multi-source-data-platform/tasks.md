# Implementation Plan: Orchestrated Multi-Source Data Platform

## Overview

Implement a production-grade, orchestrated multi-source data platform using Apache Airflow, dbt, Great Expectations, and Python. The implementation follows the medallion architecture (Bronze → Silver → Gold) with data contract validation at every layer boundary, incremental watermark extraction, exponential-backoff retry policies, SLA monitoring, and unified observability. All components are wired into end-to-end Airflow DAGs and validated with property-based tests using `hypothesis`.

## Tasks

- [x] 1. Set up project scaffolding and environment
  - Create directory structure: `dags/`, `plugins/extractors/`, `plugins/validators/`, `plugins/runners/`, `plugins/observability/`, `models/bronze/`, `models/silver/`, `models/gold/`, `tests/unit/`, `tests/integration/`, `tests/property/`, `config/pipelines/`, `expectations/`
  - Write `docker-compose.yml` with services: `airflow-webserver`, `airflow-scheduler`, `airflow-worker`, `postgres` (metadata DB), `redis` (Celery broker), and `duckdb` or `postgres` as the test warehouse
  - Write `requirements.txt` / `pyproject.toml` pinning: `apache-airflow>=2.8`, `dbt-core>=1.7`, `great-expectations>=0.18`, `hypothesis>=6`, `pytest>=7`, `dbt-duckdb` (for local testing)
  - Write `dbt/profiles.yml` with `dev` (DuckDB) and `prod` (Snowflake/BigQuery) targets
  - Write `dbt/dbt_project.yml` with model paths and tag conventions (`bronze`, `silver`, `gold`)
  - _Requirements: 12.1_

- [x] 2. Implement core data models and types
  - [x] 2.1 Define all dataclasses and enums in `plugins/models.py`
    - Implement `PipelineConfig`, `SourceConfig`, `ExtractionResult`, `ValidationResult`, `RetryPolicy`, `WatermarkState`, `PipelineEvent`, `DbtRunResult`, `DbtTestResult`, `SLABreach`, `LineageGraph`, `RunSummary`, `QualityGate`, `TaskContext`, `ContractSpec`, `ExpectationFailure`, `DbtManifest`
    - Implement `DataLayer` enum (`BRONZE`, `SILVER`, `GOLD`), `FailureAction` enum (`RAISE`, `WARN`, `QUARANTINE`), `ExtractionMode` enum (`full`, `incremental`)
    - _Requirements: 1.1, 2.3, 3.1, 4.2, 6.1, 7.2, 8.1_

  - [x] 2.2 Implement `PipelineConfig` and `SourceConfig` validation logic
    - Validate `dag_id` uniqueness, `schedule_interval` cron/preset validity, `sla > 0`, at least one `quality_gate`
    - Validate `source_type` registration, `watermark_column` required for incremental mode, `connection_id` existence
    - Raise descriptive `ConfigValidationError` on any violation
    - _Requirements: 1.6, 1.7, 3.6, 10.1, 10.2, 10.3, 10.4, 10.5, 10.6, 10.7_

  - [x]* 2.3 Write property test: PipelineConfig rejects invalid cron expressions
    - **Property 15: PipelineConfig Validation Rejects Invalid Cron**
    - **Validates: Requirements 1.7, 10.2**

  - [x]* 2.4 Write unit tests for `PipelineConfig` and `SourceConfig` validation
    - Test all rejection cases: missing `watermark_column`, zero quality gates, negative `max_retries`, duplicate `dag_id`
    - _Requirements: 10.1–10.7, 6.7_

- [x] 3. Implement RetryPolicy executor
  - [x] 3.1 Implement `execute_with_retry()` in `plugins/retry.py`
    - Execute `task_fn` up to `max_retries + 1` total attempts
    - Implement exponential backoff: double delay each attempt, cap at `max_retry_delay`
    - Re-raise non-retryable exceptions immediately without consuming retry budget
    - Raise `RetryExhausted` with full attempt history when all retries are exhausted
    - Return result immediately on first successful attempt
    - _Requirements: 6.1, 6.2, 6.3, 6.4, 6.5, 6.6_

  - [x]* 3.2 Write property test: retry termination
    - **Property 8: Retry Termination**
    - **Validates: Requirements 6.1**

  - [x]* 3.3 Write property test: exponential backoff bounded by max delay
    - **Property 9: Exponential Backoff Bounded by Max Delay**
    - **Validates: Requirements 6.2, 6.3**

  - [x]* 3.4 Write property test: non-retryable exception propagation
    - **Property 10: Non-Retryable Exception Propagation**
    - **Validates: Requirements 6.4**

  - [x]* 3.5 Write unit tests for `execute_with_retry()`
    - Test attempt count, delay sequence, `RetryExhausted` contents, immediate re-raise for non-retryable exceptions
    - _Requirements: 6.1–6.7_

- [x] 4. Checkpoint — Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [x] 5. Implement ObservabilityEmitter
  - [x] 5.1 Implement `ObservabilityEmitter` in `plugins/observability/emitter.py`
    - Implement `emit(event: PipelineEvent)`: serialize and persist event to metadata store (SQLite for dev, Postgres for prod) with immutable timestamp and triggering identity
    - Implement `emit_batch(events: list[PipelineEvent])`: persist all events atomically; report failures per-event on partial failure
    - Implement `get_lineage(dataset_id: str) -> LineageGraph`: build lineage from dbt manifest + extraction metadata
    - Implement `get_run_summary(dag_run_id: str) -> RunSummary`: aggregate task statuses, quality scores, SLA compliance
    - Support OpenLineage / Marquez integration via pluggable backend
    - _Requirements: 8.1, 8.2, 8.3, 8.4, 8.5, 8.6, 11.4_

  - [x]* 5.2 Write property test: observability event round-trip
    - **Property 13: Observability Event Round-Trip**
    - **Validates: Requirements 8.1**

  - [x]* 5.3 Write unit tests for `ObservabilityEmitter`
    - Test `emit`, `emit_batch` atomicity, `get_run_summary` aggregation, unsupported event type rejection
    - _Requirements: 8.1–8.6_

- [x] 6. Implement WatermarkStore
  - [x] 6.1 Implement `WatermarkStore` in `plugins/watermark.py`
    - Implement `get(source_id: str) -> WatermarkState | None`: return stored state or `None` if no prior run
    - Implement `update(source_id: str, new_value: Any) -> None`: persist new watermark atomically
    - Back by the same metadata store as `ObservabilityEmitter`
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5_

  - [x]* 6.2 Write unit tests for `WatermarkStore`
    - Test initial `None` return, update persistence, concurrent update safety
    - _Requirements: 3.1–3.5_

- [x] 7. Implement BaseExtractor and ExtractorRegistry
  - [x] 7.1 Implement `BaseExtractor` abstract class in `plugins/extractors/base.py`
    - Define abstract methods: `extract(config, context) -> ExtractionResult`, `validate_connection(config) -> bool`
    - Implement `get_watermark(source_id) -> WatermarkState` using `WatermarkStore`
    - Implement incremental extraction logic: query `WHERE watermark_column > last_value`, update watermark on success, leave unchanged on failure or zero rows
    - Emit extraction metadata event to `ObservabilityEmitter` on every attempt completion
    - _Requirements: 2.3, 2.4, 2.6, 2.7, 3.1, 3.2, 3.3, 3.4, 3.5_

  - [x] 7.2 Implement `ExtractorRegistry` in `plugins/extractors/registry.py`
    - Implement `register(source_type, extractor_class)`: store mapping
    - Implement `get(source_type) -> BaseExtractor`: raise `SourceTypeNotFoundError` if not registered
    - Implement `extract(source_config, context) -> ExtractionResult`: dispatch to registered extractor
    - Pre-register supported types: `rest_api`, `postgres`, `mysql`, `s3`, `kafka`, `kinesis`, `salesforce`
    - _Requirements: 2.1, 2.2, 2.5_

  - [x]* 7.3 Write property test: watermark monotonicity
    - **Property 5: Watermark Monotonicity**
    - **Validates: Requirements 3.2, 3.3**

  - [x]* 7.4 Write property test: watermark unchanged on failure or empty result
    - **Property 6: Watermark Unchanged on Failure or Empty Result**
    - **Validates: Requirements 3.3, 3.4**

  - [x]* 7.5 Write unit tests for `BaseExtractor` and `ExtractorRegistry`
    - Test dispatch, `SourceTypeNotFoundError`, watermark update/no-update logic, `ExtractionError` leaves watermark unchanged
    - _Requirements: 2.1–2.7, 3.1–3.6_

- [x] 8. Implement source-specific extractors
  - [x] 8.1 Implement `RestApiExtractor` in `plugins/extractors/rest_api.py`
    - Implement `extract()`: paginate REST API, write NDJSON to staging path, handle auth via `connection_id`
    - Implement `validate_connection()`: HTTP HEAD or GET to health endpoint
    - Support incremental mode via query param watermark filter
    - _Requirements: 2.1, 2.3, 2.4, 2.6_

  - [x] 8.2 Implement `PostgresExtractor` in `plugins/extractors/postgres.py`
    - Implement `extract()`: execute SQL query with watermark filter, write Parquet to staging
    - Implement `validate_connection()`: test `SELECT 1`
    - _Requirements: 2.1, 2.3, 2.4, 2.6, 3.1_

  - [x] 8.3 Implement `S3Extractor` in `plugins/extractors/s3.py`
    - Implement `extract()`: list and download objects from S3 prefix, write to staging
    - Implement `validate_connection()`: `s3.head_bucket()`
    - Support incremental mode via `LastModified` watermark
    - _Requirements: 2.1, 2.3, 2.4, 2.6_

  - [x] 8.4 Implement `KafkaExtractor` in `plugins/extractors/kafka.py`
    - Implement `extract()`: consume messages from topic up to current high-water offset, write to staging
    - Implement `validate_connection()`: broker metadata fetch
    - Use Kafka offset as watermark value
    - _Requirements: 2.1, 2.3, 2.4, 2.6, 3.1_

  - [x]* 8.5 Write unit tests for all source-specific extractors
    - Mock connections; test success path, auth failure, schema mismatch, zero-row incremental
    - _Requirements: 2.3, 2.4, 2.6, 3.1–3.5_

- [x] 9. Implement DataContractValidator
  - [x] 9.1 Implement `DataContractValidator` in `plugins/validators/contract.py`
    - Implement `run_checkpoint(checkpoint_name, batch_request, context) -> ValidationResult`
    - Map GE checkpoint output to `ValidationResult`: `success`, `evaluated_expectations`, `failed_expectations`, `failure_details`
    - Reject checkpoints with `evaluated_expectations == 0` as misconfigured
    - Publish every `ValidationResult` to metadata store via `ObservabilityEmitter`
    - _Requirements: 4.1, 4.2, 4.6, 4.7_

  - [x] 9.2 Implement `assert_contract()` with all three `FailureAction` modes
    - `RAISE`: raise `ContractViolationError` blocking downstream tasks
    - `WARN`: log warning and emit contract violation event, do not raise
    - `QUARANTINE`: write failing rows to quarantine table, continue with clean rows
    - _Requirements: 4.3, 4.4, 4.5_

  - [x]* 9.3 Write property test: ValidationResult mapping accuracy
    - **Property 14: ValidationResult Mapping Accuracy**
    - **Validates: Requirements 4.1, 4.2**

  - [x]* 9.4 Write unit tests for `DataContractValidator`
    - Test all three `FailureAction` modes, zero-expectation rejection, metadata store publish on pass and fail
    - _Requirements: 4.1–4.7_

- [ ] 10. Implement DbtRunner
  - [ ] 10.1 Implement `DbtRunner` in `plugins/runners/dbt_runner.py`
    - Implement `run_models(select, target, vars) -> DbtRunResult`: invoke dbt CLI subprocess with `--select`, `--target`, `--vars`; pass `run_date` and `run_id` as vars
    - Parse `run_results.json` to populate `DbtRunResult.status` and `models_run`
    - Write `manifest.json` and `run_results.json` to configured target path
    - Emit `DbtFailureEvent` on model failure with model name and error details
    - Implement `run_tests(select) -> DbtTestResult`, `generate_docs()`, `get_manifest() -> DbtManifest`
    - Accept `--threads` parameter for model-level parallelism
    - _Requirements: 5.1, 5.2, 5.3, 5.4, 5.5, 12.2_

  - [ ]* 10.2 Write unit tests for `DbtRunner`
    - Mock subprocess; test success/failure result parsing, vars injection, artifact path writing, `DbtFailureEvent` emission
    - _Requirements: 5.1–5.5_

- [ ] 11. Implement SLAMonitor
  - [ ] 11.1 Implement `SLAMonitor` in `plugins/observability/sla_monitor.py`
    - Implement `register_sla(dag_id, task_id, sla)`: store per-task SLA deadline
    - Implement `check_sla(dag_run) -> list[SLABreach]`: evaluate each task instance exactly once; record breach if `state not in ["success", "skipped"]` and `now > start_date + sla`
    - Implement `on_sla_miss()`: invoke alert callback and emit `SLABreachEvent` to `ObservabilityEmitter`
    - Persist breach history to metadata store
    - SLA breach must NOT halt or fail the DAG run
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5, 7.6_

  - [ ]* 11.2 Write property test: SLA breach detection completeness
    - **Property 11: SLA Breach Detection Completeness**
    - **Validates: Requirements 7.2**

  - [ ]* 11.3 Write property test: SLA breach does not halt pipeline
    - **Property 12: SLA Breach Does Not Halt Pipeline**
    - **Validates: Requirements 7.4**

  - [ ]* 11.4 Write unit tests for `SLAMonitor`
    - Test breach detection, exactly-once evaluation per invocation, alert callback invocation, breach persistence
    - _Requirements: 7.1–7.6_

- [ ] 12. Checkpoint — Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [ ] 13. Implement DAGFactory
  - [ ] 13.1 Implement `DAGFactory` in `dags/factory.py`
    - Implement `build_dag(config: PipelineConfig) -> DAG`: create Airflow DAG with all tasks and inter-task dependencies
    - Inject `retries`, `retry_delay`, `sla`, and `on_sla_miss` into `default_args` for every generated DAG
    - Create `ExternalTaskSensor` tasks for each declared cross-DAG dependency
    - Raise `ConfigValidationError` on duplicate `dag_id` or invalid cron before producing any DAG
    - Implement `register_all(config_dir: str) -> list[DAG]`: parse all YAML files in directory and return generated DAGs
    - _Requirements: 1.1, 1.2, 1.3, 1.5, 1.6, 1.7_

  - [ ]* 13.2 Write property test: DAG acyclicity
    - **Property 1: DAG Acyclicity**
    - **Validates: Requirements 1.4**

  - [ ]* 13.3 Write property test: DAG default args completeness
    - **Property 2: DAG Default Args Completeness**
    - **Validates: Requirements 1.2**

  - [ ]* 13.4 Write property test: ExternalTaskSensor wiring
    - **Property 3: ExternalTaskSensor Wiring**
    - **Validates: Requirements 1.3, 9.6**

  - [ ]* 13.5 Write unit tests for `DAGFactory`
    - Test task wiring, retry/SLA args injection, duplicate `dag_id` rejection, invalid cron rejection, `register_all()` directory scan
    - _Requirements: 1.1–1.7_

- [ ] 14. Implement incremental watermark extraction (integration)
  - [ ] 14.1 Wire `BaseExtractor` incremental logic into `PostgresExtractor` and `RestApiExtractor`
    - Ensure `WHERE watermark_column > last_value` query is built and executed correctly
    - Ensure watermark is updated to `MAX(watermark_column)` after successful extraction
    - Ensure watermark is unchanged on zero rows or failure
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6_

  - [ ]* 14.2 Write property test: incremental extraction filters by watermark
    - **Property 4: Incremental Extraction Filters by Watermark**
    - **Validates: Requirements 3.1**

- [ ] 15. Wire end-to-end pipeline DAGs
  - [ ] 15.1 Create `dags/ingest_sources_dag.py`
    - Define `ingest_sources_dag` (hourly): parallel `extract_api_sources`, `extract_db_sources`, `extract_file_sources` tasks → `validate_raw_bronze` task
    - Use `ExtractorRegistry` for all extraction tasks; wrap each in `execute_with_retry()`
    - Wire Bronze quality gate: `DataContractValidator.run_checkpoint("bronze_checkpoint", ...)` with `FailureAction.RAISE`
    - Emit `ExtractionFailureEvent` and block downstream tasks when all retries exhausted
    - _Requirements: 9.1, 9.2, 9.7_

  - [ ] 15.2 Create `dags/transform_dbt_dag.py`
    - Define `transform_dbt_dag` (hourly + 15m): `ExternalTaskSensor` on `validate_raw_bronze` → `dbt_run_silver` → `validate_silver` → `dbt_run_gold` → `validate_gold`
    - Use `DbtRunner.run_models()` for silver and gold steps with `run_date` and `run_id` vars
    - Wire Silver and Gold quality gates with `DataContractValidator`
    - Emit `pipeline_complete` event via `ObservabilityEmitter` after Gold quality gate passes
    - _Requirements: 5.6, 5.7, 9.3, 9.4, 9.5, 9.6_

  - [ ] 15.3 Create `dags/export_warehouse_dag.py`
    - Define `export_warehouse_dag` (daily): `ExternalTaskSensor` on `validate_gold` → `export_reports` → `notify_consumers`
    - _Requirements: 9.6_

  - [ ]* 15.4 Write property test: contract gate ordering (Silver before Gold)
    - **Property 7: Contract Gate Ordering — Silver Before Gold**
    - **Validates: Requirements 5.6, 5.7, 9.2, 9.3, 9.4**

  - [ ]* 15.5 Write unit tests for DAG task wiring
    - Assert task dependency order, `ExternalTaskSensor` presence, `pipeline_complete` event emission
    - _Requirements: 9.1–9.7_

- [ ] 16. Create dbt models for Bronze, Silver, and Gold layers
  - [ ] 16.1 Create Bronze layer dbt models in `models/bronze/`
    - Write raw staging models that land source data as-is with `ingestion_date` partition column
    - Tag all models with `bronze`
    - _Requirements: 5.1, 12.3_

  - [ ] 16.2 Create Silver layer dbt models in `models/silver/`
    - Write cleaning and conforming models that read from Bronze; add data type casting, deduplication, null handling
    - Tag all models with `silver`; partition by `ingestion_date`
    - _Requirements: 5.1, 5.6, 12.3_

  - [ ] 16.3 Create Gold layer dbt models in `models/gold/`
    - Write aggregation models that read from Silver; produce business-ready metrics
    - Tag all models with `gold`; partition by business date
    - _Requirements: 5.1, 5.7, 12.3_

  - [ ]* 16.4 Write dbt tests for all model layers
    - Add `not_null`, `unique`, `accepted_values` schema tests in `schema.yml` for each layer
    - _Requirements: 5.4_

- [ ] 17. Create Great Expectations expectation suites and checkpoints
  - [ ] 17.1 Create Bronze expectation suite in `expectations/bronze_suite.json`
    - Define at least one expectation per source table (row count > 0, required columns present, no nulls on key columns)
    - _Requirements: 4.7_

  - [ ] 17.2 Create Silver and Gold expectation suites
    - Define referential integrity, value range, and uniqueness expectations for Silver and Gold layers
    - _Requirements: 4.7_

  - [ ] 17.3 Configure GE checkpoints for Bronze, Silver, and Gold in `great_expectations/checkpoints/`
    - Wire each checkpoint to its expectation suite and data asset
    - Configure statistical sampling for tables exceeding row count threshold
    - _Requirements: 4.1, 12.4_

- [ ] 18. Checkpoint — Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [ ] 19. Integration tests with docker-compose
  - [ ]* 19.1 Write integration test: end-to-end DAG run with synthetic data
    - Spin up docker-compose stack; trigger `ingest_sources_dag` with synthetic source data; assert Bronze table row counts, watermark state, and `pipeline_complete` event in metadata store
    - _Requirements: 9.1–9.7_

  - [ ]* 19.2 Write integration test: data contract violation triggers quarantine
    - Inject rows that violate Bronze expectations; assert failing rows written to quarantine table and clean rows continue to Silver
    - _Requirements: 4.5_

  - [ ]* 19.3 Write integration test: SLA breach callback fires on delayed task
    - Artificially delay a task past its SLA; assert `SLABreachEvent` emitted and DAG continues to completion
    - _Requirements: 7.2, 7.3, 7.4_

  - [ ]* 19.4 Write integration test: incremental watermark prevents re-extraction
    - Run pipeline twice; assert second run extracts zero rows for unchanged source and watermark is unchanged
    - _Requirements: 3.2, 3.3_

- [ ] 20. Final checkpoint — Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

## Notes

- Tasks marked with `*` are optional and can be skipped for a faster MVP
- Each task references specific requirements for traceability
- Checkpoints ensure incremental validation at key milestones
- Property tests (hypothesis) validate universal correctness properties across all 15 design properties
- Unit tests validate specific examples and edge cases
- Integration tests require the docker-compose stack to be running
