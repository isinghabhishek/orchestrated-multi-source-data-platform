# Task 1 — Project Scaffolding and Environment Setup

## Summary

Initial project scaffolding for the Orchestrated Multi-Source Data Platform. Sets up the full directory structure, Docker Compose stack, Python dependencies, and dbt configuration.

---

## Files and Directories Created

### Directory Structure

| Path | Type | Description |
|---|---|---|
| `dags/` | directory | Airflow DAG definitions |
| `dags/__init__.py` | file | Python package marker |
| `plugins/` | directory | Airflow plugins root |
| `plugins/__init__.py` | file | Python package marker |
| `plugins/extractors/` | directory | Source-specific extractor implementations |
| `plugins/extractors/__init__.py` | file | Python package marker |
| `plugins/validators/` | directory | Data contract validator implementations |
| `plugins/validators/__init__.py` | file | Python package marker |
| `plugins/runners/` | directory | dbt runner and other task runners |
| `plugins/runners/__init__.py` | file | Python package marker |
| `plugins/observability/` | directory | Observability emitter and SLA monitor |
| `plugins/observability/__init__.py` | file | Python package marker |
| `models/bronze/` | directory | dbt Bronze layer models (raw) |
| `models/silver/` | directory | dbt Silver layer models (cleaned) |
| `models/gold/` | directory | dbt Gold layer models (aggregated) |
| `tests/` | directory | Test suite root |
| `tests/__init__.py` | file | Python package marker |
| `tests/conftest.py` | file | Shared pytest fixtures |
| `tests/unit/` | directory | Unit tests |
| `tests/unit/__init__.py` | file | Python package marker |
| `tests/integration/` | directory | Integration tests (requires docker-compose stack) |
| `tests/integration/__init__.py` | file | Python package marker |
| `tests/property/` | directory | Property-based tests (hypothesis) |
| `tests/property/__init__.py` | file | Python package marker |
| `config/pipelines/` | directory | YAML pipeline configuration files for DAGFactory |
| `config/pipelines/example_pipeline.yml` | file | Sample pipeline config |
| `expectations/` | directory | Great Expectations expectation suites |
| `great_expectations/` | directory | Great Expectations project root |
| `great_expectations/checkpoints/` | directory | GE checkpoint definitions |
| `great_expectations/great_expectations.yml` | file | GE data context configuration |
| `warehouse/` | directory | Local DuckDB warehouse files (dev only, gitignored) |

---

### Configuration Files

#### `docker-compose.yml`
Local development stack using CeleryExecutor for horizontal scaling (Requirement 12.1).

Services:
| Service | Image | Purpose |
|---|---|---|
| `postgres` | `postgres:15` | Airflow metadata database |
| `redis` | `redis:7.2-alpine` | Celery broker |
| `airflow-webserver` | `apache/airflow:2.8.4` | Airflow UI (port 8080) |
| `airflow-scheduler` | `apache/airflow:2.8.4` | DAG scheduling |
| `airflow-worker` | `apache/airflow:2.8.4` | Celery task execution |
| `airflow-triggerer` | `apache/airflow:2.8.4` | Deferred operator support |
| `airflow-init` | `apache/airflow:2.8.4` | DB migration and admin user creation |

DuckDB is used as the dev/test warehouse — file-based, no separate service required. The dbt `dev` profile points to `./warehouse/dev.duckdb`.

Volumes mounted into all Airflow containers:
- `./dags` → `/opt/airflow/dags`
- `./plugins` → `/opt/airflow/plugins`
- `./config` → `/opt/airflow/config`
- `./dbt` → `/opt/airflow/dbt`
- `./expectations` → `/opt/airflow/expectations`
- `./great_expectations` → `/opt/airflow/great_expectations`

---

#### `pyproject.toml`
Python project configuration with pinned dependencies.

Key dependency groups:

| Group | Key Packages |
|---|---|
| Core | `apache-airflow>=2.8`, `apache-airflow-providers-celery`, `apache-airflow-providers-postgres`, `apache-airflow-providers-amazon`, `apache-airflow-providers-http` |
| dbt | `dbt-core>=1.7`, `dbt-duckdb>=1.7` |
| Quality | `great-expectations>=0.18` |
| Extractors | `kafka-python>=2.0`, `boto3>=1.34`, `psycopg2-binary>=2.9`, `requests>=2.31` |
| Utilities | `pydantic>=2.6`, `PyYAML>=6.0`, `croniter>=2.0`, `pyarrow>=15.0`, `duckdb>=0.10` |
| `[prod]` extras | `dbt-snowflake>=1.7`, `dbt-bigquery>=1.7`, Snowflake/BigQuery Airflow providers |
| `[dev]` extras | `pytest>=7.4`, `hypothesis>=6.100`, `pytest-cov>=4.1`, `ruff>=0.3`, `mypy>=1.9` |

---

#### `dbt/profiles.yml`
dbt connection profiles for all environments. All credentials sourced from environment variables — never hardcoded.

| Target | Type | Notes |
|---|---|---|
| `dev` | DuckDB | File at `../warehouse/dev.duckdb`, 4 threads |
| `prod-snowflake` | Snowflake | Credentials via `SNOWFLAKE_*` env vars, 8 threads |
| `prod-bigquery` | BigQuery | ADC or service account via `BIGQUERY_*` env vars, 16 threads |

---

#### `dbt/dbt_project.yml`
dbt project configuration with medallion layer conventions.

| Layer | Tag | Materialization | Schema | Partition |
|---|---|---|---|---|
| Bronze | `bronze` | `incremental` (append) | `bronze` | `ingestion_date` |
| Silver | `silver` | `incremental` (merge) | `silver` | `ingestion_date` |
| Gold | `gold` | `table` | `gold` | business date |

Runtime variables injected by `DbtRunner` (Requirement 5.3):
- `run_date` — ISO date string of the pipeline execution date
- `run_id` — unique run identifier

---

#### `.env.example`
Template for required environment variables. Copy to `.env` and populate before running the stack.

#### `.gitignore`
Excludes `warehouse/`, `dbt/target/`, `dbt/dbt_packages/`, `.env`, `__pycache__/`, and other generated artifacts.

---

## Requirements Addressed

| Requirement | Description |
|---|---|
| 12.1 | Platform supports horizontal scaling via CeleryExecutor worker pool (docker-compose) |
| 12.2 | `DbtRunner` `--threads` parameter supported via `dbt_project.yml` thread config per target |
| 12.3 | Bronze/Silver tables partitioned by `ingestion_date`; Gold by business date (dbt_project.yml) |
| 12.4 | `sample_threshold_rows` var defined in `dbt_project.yml` for GE statistical sampling |
| 12.5 | `full_refresh_override` var defined for weekly full-refresh runs |
