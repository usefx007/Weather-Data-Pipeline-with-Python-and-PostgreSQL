# Weather Data Pipeline with Python and PostgreSQL

A team-based Weather Data Engineering project built with Python. The project covers the data engineering lifecycle, including historical weather data extraction, data cleaning and transformation, database ingestion, SQL analytics, workflow orchestration, and containerization.

The pipeline uses the Open-Meteo Historical Archive API to retrieve hourly weather data for five Egyptian cities and prepare it for downstream processing and analysis.

---

## 👥 Project Team & Responsibilities

| Team Member | Responsibility | Status |
|---|---|---|
| **Mohamed Mahmoud** | Data Extraction | **Done** |
| **Seif Moataz** | Data Cleaning & Transformation | **Done** |
| **Youssef Ali** | Database Design & Ingestion | **Done** |
| **Bedeir Abdelhamid** | Advanced SQL & Analytics | **Done** |
| **Mohamed Mosad** | Workflow Orchestration | **Done** |
| **Ibrahim Mohamed** | Containerization & DevOps | **Done** |

---

## 🏛️ Architecture Overview

The project is organized into multiple stages, starting with raw weather data extraction and continuing through data preparation, database ingestion, analytics, orchestration, and containerization.

```mermaid
flowchart TD
    API["Open-Meteo Historical Archive API"] --> EXT["Mohamed Mahmoud<br/>Data Extraction"]
    EXT --> RAW["Raw JSON Data"]
    RAW --> CLEAN["Seif Moataz<br/>Data Cleaning & Transformation"]
    CLEAN --> DB["Youssef Ali<br/>Database Design & Ingestion"]
    DB --> SQL["Bedeir Abdelhamid<br/>SQL Analytics"]
    AIR["Mohamed Mosad<br/>Workflow Orchestration"] -. Coordinates .-> EXT
    AIR -. Coordinates .-> CLEAN
    AIR -. Coordinates .-> DB
    AIR -. Coordinates .-> SQL
    DOCKER["Ibrahim Mohamed<br/>Containerization & DevOps"] -. Supports deployment .-> AIR
```

---

## 🚀 Project Features

### 1. Data Extraction

The extraction layer retrieves historical weather data from the Open-Meteo Historical Archive API.

- **API Integration:** Uses Open-Meteo without requiring an API key.
- **Target Cities:** Cairo, Alexandria, Mansoura, Aswan, and Port Said.
- **Hourly Weather Variables:**
  - Temperature (`temperature_2m`)
  - Relative humidity (`relative_humidity_2m`)
  - Precipitation (`precipitation`)
  - Wind speed (`wind_speed_10m`)
  - Weather code (`weather_code`)
- **Dynamic Date Range:** Retrieves a 30-day historical period with a 5-day availability buffer.
- **Request Resilience:**
  - Handles HTTP 429 responses and parses `Retry-After` in numeric and HTTP-date formats.
  - Uses exponential backoff for transient server errors (`500`, `502`, `503`, `504`) and connection timeouts.
  - Fails fast on client errors such as `400` and `404`.
- **City Failure Isolation:** A failure for one city does not stop extraction for the remaining cities.
- **Structural Validation:** Checks the alignment of hourly arrays across all requested weather variables.
- **Atomic File Storage:** Writes data to temporary files before replacing the final JSON files using `os.replace`.
- **Automated Testing:** Includes 28 offline unit tests covering extraction, storage, and validation.

### 2. Data Cleaning & Transformation

- Processes the extracted raw weather data.
- Handles duplicate records and multiple extraction snapshots.
- Applies data-cleaning and transformation rules.
- Performs missing-value handling and data quality checks.

### 3. Database Design & Ingestion

- Defines the database structure.
- Provides database schema and DDL scripts.
- Loads processed weather records into the database.

### 4. Advanced SQL & Analytics

- Uses SQL queries to analyze weather data.
- Produces aggregations and monthly metrics.
- Supports temperature and weather-pattern analysis.

### 5. Workflow Orchestration

- Uses Apache Airflow to organize pipeline execution.
- Defines task dependencies and scheduling.
- Supports monitoring of pipeline tasks.

### 6. Containerization & DevOps

- Uses Docker-based configuration.
- Organizes environment and service configuration.
- Supports reproducible deployment of project components.

---

## 📂 Repository Structure

```text
Weather-Data-Pipeline-with-Python-and-PostgreSQL/
├── .gitignore
├── README.md
├── data_contract.md
└── Member 1 — Data Extraction/
    ├── requirements.txt
    ├── config.py
    ├── extract_weather.py
    ├── raw_data/
    │   ├── alexandria/
    │   ├── aswan/
    │   ├── cairo/
    │   ├── mansoura/
    │   └── port_said/
    └── tests/
        ├── test_extraction.py
        ├── test_storage.py
        └── test_validation.py
```

---

## ⚙️ Installation & Setup

### Prerequisites

- Python 3.10 or higher
- Git

### 1. Clone the repository

```bash
git clone https://github.com/usefx007/Weather-Data-Pipeline-with-Python-and-PostgreSQL.git
cd Weather-Data-Pipeline-with-Python-and-PostgreSQL
```

### 2. Create a virtual environment

**Windows PowerShell:**

```powershell
python -m venv .venv
```

If script execution is disabled, use the virtual environment's Python executable directly.

### 3. Install dependencies

```powershell
pip install -r "Member 1 — Data Extraction/requirements.txt"
```

---

## 🏃 Running Data Extraction

To extract historical weather data for the five Egyptian cities:

```powershell
python "Member 1 — Data Extraction/extract_weather.py"
```

Raw JSON files are saved under:

```text
Member 1 — Data Extraction/raw_data/<city_key>/
```

The extraction process handles each city independently. A failure for one city does not prevent processing the remaining cities.

---

## 🧪 Running Automated Tests

The extraction test suite runs offline using `pytest` and mock objects.

From the repository root:

```powershell
cd "Member 1 — Data Extraction"
pytest -v
```

Run individual test suites:

```powershell
pytest -v tests/test_extraction.py
pytest -v tests/test_validation.py
pytest -v tests/test_storage.py
```

**Previously verified test result:** `28 passed`.

---

## 📜 Data Contract & Downstream Handover

The [`data_contract.md`](./data_contract.md) file documents the raw data structure and provides guidance for downstream processing.

It covers:

- Envelope metadata schema.
- Hourly array types and physical units.
- Missing-value policy: legitimate upstream `null` values are preserved.
- WMO weather-code reference mapping.
- Suggested PostgreSQL staging-table DDL.

---

## 📄 License

This project is developed for educational purposes as part of an engineering data engineering project.