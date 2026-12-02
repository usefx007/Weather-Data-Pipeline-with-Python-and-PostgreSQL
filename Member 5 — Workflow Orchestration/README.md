# Member 5 — Workflow Orchestration

![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.4-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-Enabled-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![SQL Server](https://img.shields.io/badge/SQL%20Server-2022-CC2927?style=for-the-badge&logo=microsoftsqlserver&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)

End-to-end automated orchestration for the **Weather Data Pipeline** (`weather_pipeline_dag`), scheduled `@daily` via **Apache Airflow** and containerized with **Docker Compose**. This module coordinates extraction, transformation, warehouse loading, and automated data quality gates across all team components.

**Quick Navigation:** [Architecture](#architecture--services) • [Pipeline Stages](#pipeline-stages) • [Quick Start](#quick-start) • [Configuration](#environment-configuration) • [Folder Structure](#folder-structure) • [Troubleshooting](#operations--troubleshooting)

---

## Architecture & Services

The stack runs in an isolated Docker network defined in `docker-compose.yml`:

| Service | Image / Technology | Port | Responsibility |
| :--- | :--- | :--- | :--- |
| **`airflow-webserver`** | `apache/airflow:2.10.4` | `8080` | Serves the Airflow Web UI and REST API. |
| **`airflow-scheduler`** | `apache/airflow:2.10.4` | — | Schedules and executes DAG tasks using `LocalExecutor`. |
| **`airflow-init`** | `apache/airflow:2.10.4` | — | Runs Airflow DB migrations and creates the default admin user. |
| **`postgres`** | `postgres:15` | `5432` *(internal)* | Stores Airflow metadata, task states, and execution logs. |
| **`mssql`** | `mcr.microsoft.com/mssql/server:2022-latest` | `1433` | Hosts the `WeatherDataWarehouse` SQL Server database. |
| **`mssql-init`** | `mcr.microsoft.com/mssql/server:2022-latest` | — | Automatically executes `01_create_database.sql` and `02_seed_cities.sql` on startup. |

> **Dependency Isolation:** Project scripts execute inside a dedicated persistent virtual environment (`/opt/project_venv`) mounted across Airflow containers, preventing dependency conflicts between Airflow and member packages.

---

## Pipeline Stages

**DAG ID:** `weather_pipeline_dag` | **Schedule:** `@daily` | **Retries:** `2` (with 5-minute delay)

| Step | Task ID | Owner | Description | Target / Output |
| :---: | :--- | :--- | :--- | :--- |
| **1** | `extract_weather_data` | Member 1 | Fetches raw hourly forecast metrics from the Open-Meteo API. | Raw JSON files |
| **2** | `transform_and_clean_data` | Member 2 | Validates schema, normalizes timestamps/units, and deduplicates records. | `weather_staging.csv` |
| **3** | `load_staging` | Member 3 | Bulk-loads cleaned CSV records into the warehouse staging layer. | `dbo.staging_weather` |
| **4** | `validate_staging` | Member 3 | Verifies row counts, non-null keys, and staging data integrity. | Quality gate check |
| **5** | `incremental_load` | Member 3 | Performs idempotent upsert/insert into the core clean table. | `dbo.weather_clean` |
| **6** | `validate_clean` | Member 3 | Audits constraints and consistency in the production table. | Quality gate check |
| **7** | `daily_summary` | Member 3 | Aggregates daily temperature, humidity, wind, and precipitation per city. | `dbo.daily_summary` |
| **8** | `validate_final` | Member 3 | Executes final end-to-end warehouse reconciliation checks. | Pipeline sign-off |

---

## Quick Start

### 1. Prerequisites
* **Docker Desktop** installed and running (with WSL 2 backend enabled on Windows).
* At least **4 GB RAM** allocated to Docker (required for SQL Server 2022).

### 2. Start the Stack
Open a terminal inside `Member 5 — Workflow Orchestration` and run:
```bash
docker compose up -d
```
Wait ~30 seconds until `postgres` and `mssql` report `Healthy`, and initialization containers finish.

### 3. Access Airflow & Run the Pipeline
1. Open **[http://localhost:8080](http://localhost:8080)** in your browser.
2. Sign in with the default credentials:
   * **Username:** `admin`
   * **Password:** `admin`
3. Locate **`weather_pipeline_dag`**, toggle it **ON** (unpause) for `@daily` runs, or click the **Trigger DAG (▶)** button on the right to run all 8 stages immediately.

### 4. Stop or Reset the Environment
* **Stop containers (keep database data & logs):**
  ```bash
  docker compose down
  ```
* **Full reset (remove volumes and re-initialize databases from scratch):**
  ```bash
  docker compose down -v
  ```

---

## Environment Configuration

Key variables injected into Airflow containers via `docker-compose.yml`:

| Variable | Default Value | Purpose |
| :--- | :--- | :--- |
| `WEATHER_PROJECT_ROOT` | `/opt/project` | Root path of the mounted repository inside containers. |
| `WEATHER_PYTHON` | `/opt/project_venv/bin/python` | Isolated Python binary used by all `BashOperator` tasks. |
| `DB_SERVER` | `mssql` | Docker service hostname for SQL Server. |
| `DB_PORT` | `1433` | SQL Server TCP port. |
| `DB_NAME` / `DB_DATABASE` | `WeatherDataWarehouse` | Target data warehouse name. |
| `DB_USER` | `sa` | SQL Server login username. |
| `DB_PASSWORD` | `YourStrongPassword123` | SQL Server `sa` password. |

---

## Folder Structure

```text
Member 5 — Workflow Orchestration/
├── DAGs/
│   └── weather_pipeline_dag.py   # Main Airflow DAG defining all 8 sequential tasks & callbacks
├── logs/                         # Task execution logs generated by Airflow scheduler/workers
├── plugins/                      # Custom Airflow plugins directory
├── docker-compose.yml            # Multi-container setup (Airflow, PostgreSQL, SQL Server 2022)
└── README.md                     # Documentation and operational guide
```

---

## Operations & Troubleshooting

* **Re-running a specific failed task:** In the Airflow UI **Grid** view, click the colored status box next to the failed task, click **Clear task**, and confirm. Airflow will re-run that task and all downstream stages automatically.
* **Installing extra Python packages into the project environment:**
  ```bash
  docker compose exec airflow-webserver /opt/project_venv/bin/pip install <package-name>
  ```
* **Querying SQL Server directly from the terminal:**
  ```bash
  docker compose exec mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "YourStrongPassword123" -C -d WeatherDataWarehouse -Q "SELECT COUNT(*) AS clean_rows FROM dbo.weather_clean;"
  ```