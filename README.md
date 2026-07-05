# 🎼 Orchestrated Multi-Source Data Platform

> A scalable, production-ready data platform that ingests, transforms, and serves data from multiple heterogeneous sources through a unified orchestration layer.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.10+-blue.svg)](https://www.python.org/)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.x-017CEE.svg)](https://airflow.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Ready-2496ED.svg)](https://www.docker.com/)
[![Build Status](https://img.shields.io/badge/build-passing-brightgreen.svg)](#)
[![codecov](https://img.shields.io/badge/coverage-85%25-brightgreen.svg)](#)

---

## 📑 Table of Contents

- [Overview](#-overview)
- [Architecture](#-architecture)
- [Key Features](#-key-features)
- [Tech Stack](#-tech-stack)
- [Repository Structure](#-repository-structure)
- [Data Sources](#-data-sources)
- [Pipeline Workflow](#-pipeline-workflow)
- [Prerequisites](#-prerequisites)
- [Installation & Setup](#-installation--setup)
- [Configuration](#-configuration)
- [Usage](#-usage)
- [Testing](#-testing)
- [Deployment](#-deployment)
- [Monitoring & Observability](#-monitoring--observability)
- [Roadmap](#-roadmap)
- [Contributing](#-contributing)
- [License](#-license)
- [Contact](#-contact)

---

## 🔭 Overview

The **Orchestrated Multi-Source Data Platform** is an end-to-end data engineering solution designed to:

- **Ingest** data from multiple heterogeneous sources (REST APIs, databases, files, streaming endpoints).
- **Orchestrate** complex pipelines using Apache Airflow (or equivalent orchestrator).
- **Transform** raw data into analytics-ready models using dbt / Spark / Pandas.
- **Store** curated datasets in a centralized warehouse (e.g., Snowflake, BigQuery, Postgres).
- **Serve** downstream consumers via BI tools, APIs, or ML pipelines.

The platform is containerized for portability and follows medallion architecture (Bronze → Silver → Gold) for clean data layering.

---

## 🏗 Architecture
    ┌─────────────┐   ┌─────────────┐   ┌─────────────┐   ┌─────────────┐
    │  REST API   │   │ PostgreSQL  │   │   Kafka     │   │  S3 / GCS   │
    └──────┬──────┘   └──────┬──────┘   └──────┬──────┘   └──────┬──────┘
           │                 │                 │                 │
           └─────────────────┴────────┬────────┴─────────────────┘
                                    │
                            ┌───────▼────────┐
                            │   Ingestion    │  (Python, Airflow operators)
                            │     Layer      │
                            └───────┬────────┘
                                    │
                            ┌───────▼────────┐
                            │    Bronze      │  (Raw landing zone)
                            └───────┬────────┘
                                    │
                            ┌───────▼────────┐
                            │  Transformation│  (dbt / Spark / Pandas)
                            │     Layer      │
                            └───────┬────────┘
                                    │
                            ┌───────▼────────┐
                            │  Silver / Gold │  (Curated, analytics-ready)
                            └───────┬────────┘
                                    │
                   ┌────────────────┼────────────────┐
                   │                │                │
            ┌──────▼──────┐  ┌──────▼──────┐  ┌──────▼──────┐
            │  BI / Dash  │  │  ML Pipeline │  │  Downstream │
            │  (Metabase) │  │  (Feature    │  │    APIs     │
            └─────────────┘  │   Store)     │  └─────────────┘
                             └─────────────┘
                             
> 📌 *Replace this ASCII diagram with an architecture image (`docs/architecture.png`) for a more polished look.*

---

## ✨ Key Features

- ✅ **Multi-source ingestion** – plug-and-play connectors for REST APIs, RDBMS, streaming, and object storage.
- ✅ **Workflow orchestration** – DAG-based pipelines with retries, SLAs, and dependency management.
- ✅ **Medallion architecture** – Bronze / Silver / Gold layering for clean separation of concerns.
- ✅ **Idempotent pipelines** – safe reruns without data duplication.
- ✅ **Schema evolution** – handles evolving source schemas gracefully.
- ✅ **Data quality checks** – built-in validation with Great Expectations / dbt tests.
- ✅ **Containerized deployment** – fully Dockerized for local dev and production parity.
- ✅ **Observability** – logging, metrics, and alerting on pipeline health.
- ✅ **Secrets management** – secure handling of credentials via `.env` / Vault / Secrets Manager.
- ✅ **CI/CD ready** – GitHub Actions workflows for automated testing and deployment.

---

## 🧰 Tech Stack

| Layer              | Technology                                   |
|--------------------|----------------------------------------------|
| Orchestration      | Apache Airflow 2.x                           |
| Ingestion          | Python, Requests, SQLAlchemy, Kafka consumers |
| Transformation     | dbt, PySpark, Pandas                         |
| Storage            | PostgreSQL / Snowflake / BigQuery           |
| Object Storage     | Amazon S3 / Google Cloud Storage             |
| Streaming          | Apache Kafka                                 |
| Data Quality       | Great Expectations, dbt tests                |
| Containerization   | Docker, Docker Compose                       |
| CI/CD              | GitHub Actions                               |
| Monitoring         | StatsD, Grafana, Airflow metrics             |

---

## 📁 Repository Structure
orchestrated-multi-source-data-platform/
├── dags/ # Airflow DAGs
│ ├── ingestion/
│ ├── transformation/
│ └── utils/
├── plugins/ # Custom Airflow plugins & operators
├── config/ # Configuration files (YAML, JSON)
│ ├── sources.yaml
│ └── airflow.cfg
├── data/ # Sample / test data
├── dbt/ # dbt project
│ ├── models/
│ │ ├── bronze/
│ │ ├── silver/
│ │ └── gold/
│ ├── tests/
│ └── dbt_project.yml
├── src/ # Reusable Python modules
│ ├── connectors/
│ ├── transformers/
│ └── validators/
├── tests/ # Unit & integration tests
├── docker/ # Dockerfiles
├── docker-compose.yml
├── requirements.txt
├── setup.py
├── .env.example
├── .gitignore
└── README.md

markdown
Copy
---

## 🔌 Data Sources

| Source            | Type           | Frequency   | Description                              |
|-------------------|----------------|--------------|------------------------------------------|
| REST API (Source A) | API          | Hourly       | Customer interaction data                |
| PostgreSQL (Source B) | Database   | Daily        | Transactional records                    |
| Kafka Topic (Source C) | Streaming  | Real-time    | Event stream from frontend applications  |
| S3 Bucket (Source D) | File/Object Storage | Event-driven | Third-party data drops           |

> 📌 *Update this table to reflect the actual sources in your implementation.*

---

## 🔄 Pipeline Workflow

1. **Trigger** – Airflow DAG triggers on schedule or external event.
2. **Extract** – Connectors pull/land raw data into the Bronze layer.
3. **Validate** – Schema and data quality checks run against incoming data.
4. **Transform** – dbt/Spark models clean, deduplicate, and conform data into Silver.
5. **Aggregate** – Business-level aggregations build Gold tables.
6. **Publish** – Curated datasets are exposed to BI / ML / API consumers.
7. **Monitor** – Success/failure metrics emitted; alerts raised on anomalies.

---

## ✅ Prerequisites

Before you begin, ensure you have the following installed:

- [Docker](https://www.docker.com/) `>= 20.10`
- [Docker Compose](https://docs.docker.com/compose/) `>= 2.0`
- [Python](https://www.python.org/) `>= 3.10`
- [Git](https://git-scm.com/)
- [Make](https://www.gnu.org/software/make/) (optional, for convenience commands)

---

## 🚀 Installation & Setup

### 1. Clone the repository

```bash
git clone https://github.com/isinghabhishek/orchestrated-multi-source-data-platform.git
cd orchestrated-multi-source-data-platform
2. Create your environment file
bash
Copy
cp .env.example .env
Edit .env and fill in your credentials (see Configuration).

3. Build and start services
bash
Copy
docker-compose up -d --build
4. Initialize Airflow
bash
Copy
docker-compose exec airflow-webserver airflow db init
docker-compose exec airflow-webserver airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin
5. Access the UI
Service	URL	Default Credentials
Airflow Web UI	http://localhost:8080	admin / admin
Postgres	localhost:5432	(see .env)
Metabase	http://localhost:3000	—
⚙️ Configuration
All configuration is driven via environment variables and YAML files.

.env example
env
Copy
# Airflow
AIRFLOW__CORE__EXECUTOR=LocalExecutor
AIRFLOW__CORE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@postgres:5432/airflow

# Source: REST API
SOURCE_API_BASE_URL=https://api.example.com
SOURCE_API_KEY=your_api_key_here

# Source: PostgreSQL
PG_HOST=postgres
PG_PORT=5432
PG_USER=your_user
PG_PASSWORD=your_password
PG_DB=your_db

# Warehouse
WAREHOUSE_TYPE=snowflake
WAREHOUSE_USER=your_wh_user
WAREHOUSE_PASSWORD=your_wh_password
WAREHOUSE_ACCOUNT=your_account
WAREHOUSE_DATABASE=your_db
config/sources.yaml
yaml
Copy
sources:
  - name: source_api
    type: rest_api
    endpoint: /v1/data
    schedule: "0 * * * *"
    enabled: true
  - name: source_postgres
    type: postgres
    schedule: "0 2 * * *"
    enabled: true
🧑‍💻 Usage
Running a DAG manually
bash
Copy
docker-compose exec airflow-webserver airflow dags trigger <dag_id>
Listing available DAGs
bash
Copy
docker-compose exec airflow-webserver airflow dags list
Running dbt models
bash
Copy
cd dbt
dbt run --select silver
dbt test --select silver
Running tests
bash
Copy
make test
# or
pytest tests/ -v --cov=src
🧪 Testing
The project includes:

Unit tests – for connectors, transformers, and validators.
Integration tests – for end-to-end pipeline runs in Docker.
Data quality tests – dbt tests and Great Expectations suites.
bash
Copy
# Run all tests
pytest tests/

# Run with coverage
pytest tests/ --cov=src --cov-report=html

# Run dbt tests
cd dbt && dbt test
☁️ Deployment
Local / Development
bash
Copy
docker-compose -f docker-compose.yml up -d
Production
Production deployment is supported via:

Docker Swarm / Kubernetes (Helm charts under deploy/k8s/)
Managed Airflow (Astronomer, MWAA, Cloud Composer)
CI/CD through GitHub Actions (.github/workflows/)
bash
Copy
# Build production image
docker build -f docker/Dockerfile.prod -t ompd:latest .

# Deploy to Kubernetes (example)
helm install ompd deploy/k8s/
📈 Monitoring & Observability
Airflow UI – DAG runs, task logs, retries, SLA misses.
Grafana Dashboards – pipeline health, throughput, error rates.
Alerting – Slack / email alerts on pipeline failures.
Data Quality Reports – generated by Great Expectations.
🗺 Roadmap
 Add real-time streaming with Flink
 Implement schema registry
 Add Snowflake / BigQuery warehouse support
 Build self-serve data catalog (DataHub / Amundsen)
 Add row-level lineage tracking
 Implement data contracts
🤝 Contributing
Contributions are welcome! Please follow these steps:

Fork the repository.
Create a feature branch: git checkout -b feature/your-feature
Commit your changes: git commit -m 'Add some feature'
Push to the branch: git push origin feature/your-feature
Open a Pull Request.
Please make sure to:

Run tests before submitting (make test).
Follow the existing code style (black, flake8, isort).
Update documentation as needed.
See CONTRIBUTING.md for more details.

📄 License
This project is licensed under the MIT License — see the LICENSE file for details.

📬 Contact
Author: Abhishek Singh
GitHub: @isinghabhishek
Repository: orchestrated-multi-source-data-platform

For questions, suggestions, or collaboration, please open an issue or reach out via GitHub.

<p align="center">
⭐ If you find this project useful, please consider giving it a star! ⭐
</p>
```
