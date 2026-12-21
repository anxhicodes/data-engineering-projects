# Weather ETL Pipeline (`01-weather-etl-pipeline`)

A modular, reproducible **Extract-Transform-Load (ETL)** pipeline ingesting hourly weather forecasts and historical archive series from the public **Open-Meteo API** into **PostgreSQL 16** (or SQLite for local testing) with strict schema validation, idempotent upserts, analytical CSV/JSON exports, automated data-quality checks, and structured JSON logging.

Built as **Project #1 (Level 2 — Applied Systems)** in [`data-engineering-projects`](../README.md).

---

## Features

- **Resilient Extraction & Backfill (`extract.py`)**:
  - Live `OpenMeteoClient` supporting both forecast ingestion (`/v1/forecast`) and historical date-range backfills (`--start-date` / `--end-date` via `/v1/archive`) with configurable HTTP timeouts and bounded exponential backoff retries.
  - Deterministic `FileWeatherSource` reading local JSON fixtures (`examples/open_meteo_sample.json`) with date-range filtering for reproducible offline runs and testing.
- **Schema Validation & Enrichment (`transform.py`)**:
  - Validates required hourly series lengths, normalizes ISO-8601 timestamps to UTC (`YYYY-MM-DDTHH:MM:SSZ`), and enforces physical bounds (`temperature_2m` in `[-90, 60]°C`, `relative_humidity_2m` in `[0, 100]%`, `precipitation >= 0`, `wind_speed_10m >= 0`).
  - Maps numeric WMO weather codes to readable conditions, derives thermal `comfort_band`, and computes a deterministic SHA-256 `record_hash`.
- **Idempotent Relational Loading (`load.py`)**:
  - Supports both **PostgreSQL 16** (`psycopg` v3) and **SQLite** via parameterized `ON CONFLICT (location_key, observed_at) DO UPDATE` upserts—safe to re-run without creating duplicate observations.
  - Tracks execution metadata (`run_id`, `status`, counts, duration, errors) in `pipeline_runs`, audit quality runs in `quality_checks`, and serves daily city summaries (`min_temp_c`, `avg_temp_c`, `max_temp_c`, `total_precip_mm`, `avg_humidity_pct`, `max_wind_speed_kmh`).
- **Analytics Exports (`export.py`)**:
  - Exports filtered `daily` aggregations or `hourly` observations to UTF-8 **CSV** or structured **JSON** via `weather-etl export`.
- **Data-Freshness & Anomaly Quality Checks (`quality.py`)**:
  - Verifies non-empty coverage, observation freshness (`--max-age-hours`), hourly time-series continuity, sudden hourly temperature jumps (`--max-temp-jump`), extreme weather spikes, and SHA-256 `record_hash` integrity via `weather-etl quality-check`.
- **Containerized Stack & Observability (`docker-compose.yml`, `logging_utils.py`)**:
  - Ready-to-run `Dockerfile` + `docker-compose.yml` pairing the ETL container with a health-checked `postgres:16-alpine` database.
  - Single-line JSON structured logging with `run_id`, `stage`, `event`, `location_key`, `records_count`, and `duration_ms`.

---

## Architecture

```text
01-weather-etl-pipeline/
├── .env.example
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
├── requirements.txt
├── README.md
├── examples/
│   └── open_meteo_sample.json
├── src/
│   └── weather_etl/
│       ├── __init__.py          # Package exports & version (1.0.0)
│       ├── __main__.py          # `python -m weather_etl` entrypoint
│       ├── cli.py               # CLI commands (`init-db`, `run`, `summary`, `export`, `quality-check`, `status`)
│       ├── config.py            # Environment settings, date-range validation & location catalog
│       ├── export.py            # UTF-8 CSV and JSON analytics exporter
│       ├── extract.py           # Open-Meteo forecast/archive client & fixture extractor
│       ├── load.py              # PostgreSQL / SQLite schema, upserts & audit stores
│       ├── logging_utils.py     # Structured JSON log formatter
│       ├── models.py            # Typed dataclasses, quality models & exceptions
│       ├── pipeline.py          # ETL orchestration & per-location fault isolation
│       ├── quality.py           # Freshness, continuity, anomaly & hash integrity checks
│       └── transform.py         # Schema validation, UTC normalization & enrichment
└── tests/
    ├── __init__.py
    ├── test_cli.py
    ├── test_extract_and_transform.py
    └── test_load_and_pipeline.py
```

---

## Quick Start

### Local SQLite Demo (Zero External Dependencies)

```bash
# Initialize schema and load deterministic sample dataset
PYTHONPATH=src python3 -m weather_etl --db-url sqlite:///./local_weather.db run --input-file examples/open_meteo_sample.json

# Run historical date-range backfill against fixture or live archive API
PYTHONPATH=src python3 -m weather_etl --db-url sqlite:///./local_weather.db run --input-file examples/open_meteo_sample.json --start-date 2026-12-21 --end-date 2026-12-21

# Inspect daily city aggregations
PYTHONPATH=src python3 -m weather_etl --db-url sqlite:///./local_weather.db summary

# Export daily analytics to CSV or hourly records to JSON
PYTHONPATH=src python3 -m weather_etl --db-url sqlite:///./local_weather.db export --output outputs/daily_summary.csv --format csv --dataset daily

# Run data-freshness, continuity, and anomaly quality checks
PYTHONPATH=src python3 -m weather_etl --db-url sqlite:///./local_weather.db quality-check --max-age-hours 48 --reference-time 2026-12-21T18:00:00Z

# Inspect pipeline run audit history
PYTHONPATH=src python3 -m weather_etl --db-url sqlite:///./local_weather.db status
```

### Docker Compose + PostgreSQL 16

```bash
cp .env.example .env
# Edit .env to set POSTGRES_PASSWORD before starting
docker compose up --build
```

### Live Open-Meteo API + Local Python Environment

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env

PYTHONPATH=src .venv/bin/python -m weather_etl init-db
PYTHONPATH=src .venv/bin/python -m weather_etl run --cities tirana-al berlin-de
PYTHONPATH=src .venv/bin/python -m weather_etl run --cities tirana-al --start-date 2026-12-01 --end-date 2026-12-07
PYTHONPATH=src .venv/bin/python -m weather_etl summary
PYTHONPATH=src .venv/bin/python -m weather_etl quality-check
```

---

## Running Tests

Run unit, integration, and CLI tests locally (or set `TEST_DATABASE_URL` to verify against PostgreSQL 16):

```bash
python3 -m unittest discover -s tests -t . -v
```
