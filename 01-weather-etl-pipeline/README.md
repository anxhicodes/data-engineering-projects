# Weather ETL Pipeline (`01-weather-etl-pipeline`)

A modular, reproducible **Extract-Transform-Load (ETL)** pipeline ingesting hourly weather forecasts from the public **Open-Meteo API** into **PostgreSQL 16** (or SQLite for local testing) with strict schema validation, idempotent upserts, run-audit tracking, and structured JSON logging.

Built as **Project #1 (Level 2 — Applied Systems)** in [`data-engineering-projects`](../README.md).

---

## Features

- **Resilient Extraction (`extract.py`)**:
  - Live `OpenMeteoClient` with configurable HTTP timeouts and bounded exponential backoff retries.
  - Deterministic `FileWeatherSource` reading local JSON fixtures (`examples/open_meteo_sample.json`) for reproducible offline runs and testing.
- **Schema Validation & Enrichment (`transform.py`)**:
  - Validates required hourly series lengths, normalizes ISO-8601 timestamps to UTC (`YYYY-MM-DDTHH:MM:SSZ`), and enforces physical bounds (`temperature_2m` in `[-90, 60]°C`, `relative_humidity_2m` in `[0, 100]%`, `precipitation >= 0`, `wind_speed_10m >= 0`).
  - Maps numeric WMO weather codes to readable conditions, derives thermal `comfort_band`, and computes a deterministic SHA-256 `record_hash`.
- **Idempotent Relational Loading (`load.py`)**:
  - Supports both **PostgreSQL 16** (`psycopg` v3) and **SQLite** via parameterized `ON CONFLICT (location_key, observed_at) DO UPDATE` upserts—safe to re-run without creating duplicate observations.
  - Tracks execution metadata (`run_id`, `status`, counts, duration, errors) in `pipeline_runs` and serves daily city summaries (`min_temp_c`, `avg_temp_c`, `max_temp_c`, `total_precip_mm`).
- **Observability (`logging_utils.py` & `pipeline.py`)**:
  - Single-line JSON structured logging with `run_id`, `stage`, `event`, `location_key`, `records_count`, and `duration_ms`.
  - Per-location fault isolation recording `succeeded`, `partial`, or `failed` run outcomes.

---

## Architecture

```text
01-weather-etl-pipeline/
├── .env.example
├── pyproject.toml
├── requirements.txt
├── README.md
├── examples/
│   └── open_meteo_sample.json
├── src/
│   └── weather_etl/
│       ├── __init__.py          # Package exports & version
│       ├── __main__.py          # `python -m weather_etl` entrypoint
│       ├── cli.py               # CLI commands (`init-db`, `run`, `summary`, `status`)
│       ├── config.py            # Environment settings & default location catalog
│       ├── extract.py           # Open-Meteo HTTP client & fixture extractor
│       ├── load.py              # PostgreSQL / SQLite schema & idempotent upserts
│       ├── logging_utils.py     # Structured JSON log formatter
│       ├── models.py            # Typed dataclasses & validation exceptions
│       ├── pipeline.py          # ETL orchestration & fault isolation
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

# Inspect daily city aggregations
PYTHONPATH=src python3 -m weather_etl --db-url sqlite:///./local_weather.db summary

# Inspect pipeline run audit history
PYTHONPATH=src python3 -m weather_etl --db-url sqlite:///./local_weather.db status
```

### Live Open-Meteo API + PostgreSQL 16

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env

PYTHONPATH=src .venv/bin/python -m weather_etl init-db
PYTHONPATH=src .venv/bin/python -m weather_etl run --cities tirana-al berlin-de
PYTHONPATH=src .venv/bin/python -m weather_etl summary
```

---

## Running Tests

Run unit, integration, and CLI tests locally (or set `TEST_DATABASE_URL` to verify against PostgreSQL 16):

```bash
python3 -m unittest discover -s tests -t . -v
```
