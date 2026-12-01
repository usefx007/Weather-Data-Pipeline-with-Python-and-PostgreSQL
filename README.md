
# Weather Data Pipeline with Python and PostgreSQL

A team-based Weather Data Engineering project built with Python. The project covers the complete data engineering lifecycle, including historical weather data extraction, data cleaning and transformation, database ingestion, SQL analytics, workflow orchestration, and containerization.

The pipeline uses the Open-Meteo Historical Archive API to retrieve weather data for five Egyptian cities and processes the data through multiple stages to support analysis and reporting.

## 👥 Project Team & Responsibility Matrix

This repository is developed by a 6-member engineering team. Each member owns a distinct stage of the data engineering lifecycle.

| Team Member | Focus Area | Deliverables | Status |
|---|---|---|---|
| **Mohamed Mahmoud** | **Data Extraction (Backend)** | `Member 1 — Data Extraction/`: extraction code, configuration, raw JSON data, and automated tests | **Done** |
| **Seif Moataz** | Data Cleaning & Transformation | Pandas cleansing, outlier treatment, missing value imputation | **Done** |
| **Youssef Ali** | Database Design & Ingestion | Database schema, DDL scripts, batch ingestion engine | **Done** |
| **Bedeir Abdelhamid** | Advanced SQL & Analytics | Aggregations, monthly metrics, temperature anomalies | **Done** |
| **Mohamed Mosad** | Workflow Orchestration | Apache Airflow DAGs, automated scheduling, SLA alerting | **Done** |
| **Ibrahim Mohamed** | Containerization & DevOps | Docker Compose, environment management, CI/CD pipeline | **Done** |

---

## 🏛️ Architecture Overview — Data Pipeline

The project follows a multi-stage data engineering architecture:

```mermaid
flowchart TD
    API["Open-Meteo Historical Archive API"]
    M1["Data Extraction<br/>Mohamed Mahmoud"]
    M2["Data Cleaning & Transformation<br/>Seif Moataz"]
    M3["Database Design & Ingestion<br/>Youssef Ali"]
    M4["Advanced SQL & Analytics<br/>Bedeir Abdelhamid"]
    M5["Workflow Orchestration<br/>Mohamed Mosad"]
    M6["Containerization & DevOps<br/>Ibrahim Mohamed"]

    API --> M1
    M1 --> M2
    M2 --> M3
    M3 --> M4
    M5 --> M1
    M5 --> M2
    M5 --> M3
    M5 --> M4
    M6 --> M5
```

---

## 🚀 Project Features

### 1. Data Extraction
- Integrates with the Open-Meteo Historical Archive API without requiring an API key.
- Retrieves historical weather data for five Egyptian cities:
  - Cairo
  - Alexandria
  - Mansoura
  - Aswan
  - Port Said
- Collects hourly temperature, relative humidity, precipitation, wind speed, and weather codes.
- Uses a dynamic 30-day historical window with a 5-day availability buffer.
- Implements retry handling, exponential backoff, and `Retry-After` parsing.
- Isolates city failures so one failed extraction does not stop the remaining cities.
- Validates API payload structure and hourly array alignment.
- Stores raw responses as structured JSON files using atomic file writes.
- Includes 28 automated tests for extraction, storage, and validation.

### 2. Data Cleaning & Transformation
- Loads raw JSON extraction files.
- Handles duplicate records and multiple extraction snapshots.
- Performs data cleaning and transformation.
- Handles missing values and data quality checks.

### 3. Database Design & Ingestion
- Defines the database schema and tables.
- Provides database creation and ingestion scripts.
- Supports batch data loading.

### 4. Advanced SQL & Analytics
- Performs SQL aggregations and analytical queries.
- Calculates monthly weather metrics.
- Analyzes temperature patterns and anomalies.

### 5. Workflow Orchestration
- Uses Apache Airflow for workflow orchestration.
- Defines DAG-based pipeline execution and scheduling.
- Supports monitoring and task dependencies.

### 6. Containerization & DevOps
- Uses Docker and Docker Compose.
- Manages project environments and services.
- Includes DevOps and CI/CD-related configuration.

---

## 📂 Repository Structure

```text
Weather-Data-Pipeline-with-Python-and-PostgreSQL/
├── .gitignore
├── README.md
├── data_contract.md
├── Member 1 — Data Extraction/
│   ├── requirements.txt
│   ├── config.py
│   ├── extract_weather.py
│   ├── raw_data/
│   │   ├── alexandria/
│   │   ├── aswan/
│   │   ├── cairo/
│   │   ├── mansoura/
│   │   └── port_said/
│   └── tests/
│       ├── test_extraction.py
│       ├── test_storage.py
│       └── test_validation.py
├── Member 2 — Data Cleaning & Transformation/
├── Member 3 — Database Design & Ingestion/
├── Member 4 — Analytics/
├── Member 5 — Workflow Orchestration/
└── Member 6 — Containerization & DevOps/
```

---

## ⚙️ Installation & Setup

### Prerequisites

- Python 3.10 or higher.
- Git.
- Required dependencies listed in the relevant `requirements.txt` files.

### Clone the Repository

```bash
git clone https://github.com/usefx007/Weather-Data-Pipeline-with-Python-and-PostgreSQL.git
cd Weather-Data-Pipeline-with-Python-and-PostgreSQL
```

### Set Up the Python Environment

**Windows (PowerShell):**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

If script execution is disabled, use the virtual environment Python executable directly:

```powershell
.\.venv\Scripts\python.exe
```

**Linux / macOS:**

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### Install Extraction Dependencies

```bash
pip install -r "Member 1 — Data Extraction/requirements.txt"
```

---

## 🏃 Running the Data Extraction

To extract historical weather data for all five Egyptian cities:

```bash
python "Member 1 — Data Extraction/extract_weather.py"
```

Raw JSON files are saved under:

```text
Member 1 — Data Extraction/raw_data/<city_key>/
```

The extraction layer processes each city independently. A failure in one city does not prevent processing the others.

Logs are written to:

```text
Member 1 — Data Extraction/logs/extraction.log
```

---

## 🧪 Running Automated Tests

The extraction test suite runs offline using `pytest` and mock objects.

From the repository root:

```powershell
cd "Member 1 — Data Extraction"
pytest -v
```

To run individual test suites:

```bash
pytest -v tests/test_extraction.py
pytest -v tests/test_validation.py
pytest -v tests/test_storage.py
```

Expected result for the extraction test suite:

```text
28 passed
```

---

## 📜 Data Contract & Downstream Handover

Downstream consumers should review [`data_contract.md`](./data_contract.md) for details about:

- Raw JSON envelope metadata.
- Hourly array structure and physical units.
- Missing value handling and preservation of upstream `null` values.
- WMO weather code reference mapping.
- Suggested database staging table structure.

---

## 📄 License

This project is developed for educational purposes as part of a university Data Engineering project.
