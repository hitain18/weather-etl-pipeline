# UK Weather Data ETL Pipeline

An automated, containerized end-to-end data engineering pipeline that extracts real-time weather data for 20 UK cities from the OpenWeatherMap API, orchestrates multi-stage ETL with Apache Airflow, stores structured records in PostgreSQL, and visualizes regional trends in Metabase.

## Architecture

```text
OpenWeatherMap API (20 UK Cities across 4 Regions)
        │
        ▼
Apache Airflow (TaskFlow API — Daily Schedule)
  ├── extract_weather   → Fetches live JSON via coordinates
  ├── transform_weather → Cleans & extracts 9 weather metrics
  └── load_weather      → Inserts records into PostgreSQL
        │
        ▼
PostgreSQL 15 (Persistent Docker Volume + Auto-Initialized Schema)
        │
        ├──► pgAdmin 4  (SQL Inspection & Querying)
        └──► Metabase   (Interactive BI Dashboards)
```

## Dashboard & Pipeline Preview

### Airflow DAG
![Airflow DAG](images/airflow_dag.png)

### Metabase Dashboard
![Metabase Dashboard Top](images/dashboard_1.png)
![Metabase Dashboard Bottom](images/dashboard_2.png)

## Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| **Data Source** | OpenWeatherMap API | Live coordinate-based weather data (metric units) |
| **Orchestration** | Apache Airflow 2.9 (`LocalExecutor`) | Schedules and monitors the 3-task ETL DAG |
| **Language** | Python (`requests`, `psycopg2`) | API extraction, JSON transformation, DB loading |
| **Database** | PostgreSQL 15 | Relational storage with auto-initialized schema |
| **DB Management** | pgAdmin 4 | Web GUI for inspecting tables and running SQL |
| **BI & Visualization** | Metabase | Live dashboards comparing cities and UK regions |
| **Infrastructure** | Docker & Docker Compose | Single-command multi-container deployment |

## Data Coverage

* **20 UK Cities across 4 Regions:**
  * **England:** London, Manchester, Birmingham, Leeds, Liverpool, Bristol, Sheffield, Newcastle, Nottingham, Brighton, Oxford, York
  * **Scotland:** Edinburgh, Glasgow, Aberdeen, Inverness
  * **Wales:** Cardiff, Swansea
  * **Northern Ireland:** Belfast, Derry
* **Metrics Tracked:** Temperature (°C), Feels Like (°C), Humidity (%), Wind Speed (m/s), Atmospheric Pressure (hPa), Cloudiness (%), Weather Description, and UTC Timestamp.

## Project Structure

```text
weather-etl-pipeline/
├── dags/
│   └── weather_etl.py       # 3-task Airflow DAG (extract -> transform -> load)
├── postgres/
│   └── init.sql             # Auto-creates the `weather` table on first boot
├── docker-compose.yml       # Orchestrates Postgres, pgAdmin, Airflow, and Metabase
├── .env                     # Local secrets & credentials (git-ignored)
├── .gitignore
└── README.md
```

## Database Schema

```sql
CREATE TABLE IF NOT EXISTS weather (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100),
    region VARCHAR(50),
    temperature FLOAT,
    feels_like FLOAT,
    humidity INT,
    wind_speed FLOAT,
    pressure INT,
    cloudiness INT,
    weather_description VARCHAR(255),
    date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## Quick Start

### 1. Prerequisites
* Docker & Docker Compose (or GitHub Codespaces)
* A free [OpenWeatherMap API key](https://openweathermap.org/api)

### 2. Clone the Repository
```bash
git clone [https://github.com/](https://github.com/)<your-username>/weather-etl-pipeline.git
cd weather-etl-pipeline
```

### 3. Configure Environment Variables
Create a `.env` file in the project root:

```env
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
POSTGRES_DB=weather_db
PGADMIN_DEFAULT_EMAIL=admin@admin.com
PGADMIN_DEFAULT_PASSWORD=admin
AIRFLOW_USER=airflow
AIRFLOW_PASSWORD=airflow
OPENWEATHER_API_KEY=your_openweather_api_key
```

### 4. Start the Stack
```bash
docker compose up -d
```

### 5. Access the Services

| Service | URL | Default Credentials |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | `airflow` / `airflow` |
| **pgAdmin 4** | `http://localhost:5050` | `admin@admin.com` / `admin` |
| **Metabase** | `http://localhost:3000` | Configured on first visit |
|
