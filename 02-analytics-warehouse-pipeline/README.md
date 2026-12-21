# Analytics Warehouse Pipeline (`02-analytics-warehouse-pipeline`)

A multi-layer **Bronze / Silver / Gold (Medallion)** analytics warehouse pipeline (`v1.0.0`) built with Python 3.13, SQL, SQLite, PostgreSQL 16, and Docker Compose. Ingests raw operational CSV feeds with SHA-256 lineage hashing, tracks incremental batch watermarks, maintains **SCD Type 2** customer dimension history (`silver_customer_history`), quarantines invalid/orphan records, materializes Gold analytical marts with CSV/JSON export, and enforces automated financial reconciliation quality gates.

Built as **Project #2 (Level 3 — Production Engineering)** in [`data-engineering-projects`](../README.md).

---

## Architecture

```text
raw CSV feeds (customers, orders, order_items, refunds)
   │
   ▼  [Bronze Layer]  bronze.py
raw tables + SHA-256 record_hash + raw_payload JSON (idempotent ON CONFLICT DO NOTHING)
   │
   ▼  [Silver Layer]  silver.py
incremental watermark filtering (`warehouse_watermarks`), SCD Type 2 customer history
(`silver_customer_history`), normalized statuses, integer-cent amounts, FK validation,
invalid/orphan rows quarantined in `silver_rejected_records`
   │
   ▼  [Gold Layer]    gold.py & export.py
`gold_daily_revenue` · `gold_customer_ltv` · `gold_category_performance` (+ CSV/JSON export)
   │
   ▼  [Quality Gate]  quality.py
10 automated checks: non-empty coverage, FK integrity, monetary bounds,
SCD2 active-row sync, watermark tracking, exact Silver-to-Gold net revenue reconciliation
```

---

## Quick Start (SQLite — Zero External Dependencies)

```bash
PYTHONPATH=src python3 -m warehouse_pipeline init-db --database-url sqlite:///data/warehouse.db
PYTHONPATH=src python3 -m warehouse_pipeline run --database-url sqlite:///data/warehouse.db --input-dir examples/raw_feed
PYTHONPATH=src python3 -m warehouse_pipeline query --database-url sqlite:///data/warehouse.db --mart daily_revenue
PYTHONPATH=src python3 -m warehouse_pipeline query --database-url sqlite:///data/warehouse.db --mart customer_history
PYTHONPATH=src python3 -m warehouse_pipeline export --database-url sqlite:///data/warehouse.db --mart customer_ltv --format csv --output exports/customer_ltv.csv
PYTHONPATH=src python3 -m warehouse_pipeline export --database-url sqlite:///data/warehouse.db --mart daily_revenue --format json --output exports/daily_revenue.json
PYTHONPATH=src python3 -m warehouse_pipeline status --database-url sqlite:///data/warehouse.db
```

Use `--full-refresh` on `run` to rebuild Silver state, SCD Type 2 history, and watermarks from all Bronze rows.

## Containerized Execution (Docker Compose + PostgreSQL 16)

```bash
cp .env.example .env
docker compose up --build
```

---

## Running Tests

```bash
python3 -m unittest discover -s tests -t . -v
```
