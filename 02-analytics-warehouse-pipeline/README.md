# Analytics Warehouse Pipeline (`02-analytics-warehouse-pipeline`)

A multi-layer **Bronze / Silver / Gold (Medallion)** analytics warehouse pipeline built with Python 3.13, SQL, SQLite, PostgreSQL 16, and Docker Compose. Ingests raw operational CSV feeds with SHA-256 lineage hashing, cleans and validates relational entities with quarantine tracking, materializes business-ready Gold marts, and enforces automated financial reconciliation quality gates.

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
deduplicated customers (latest updated_at), normalized statuses, integer-cent amounts,
FK validation + invalid/orphan rows quarantined in `silver_rejected_records`
   │
   ▼  [Gold Layer]    gold.py
`gold_daily_revenue` · `gold_customer_ltv` · `gold_category_performance`
   │
   ▼  [Quality Gate]  quality.py
non-empty coverage, FK checks, monetary bounds, exact Silver-to-Gold net revenue reconciliation
```

---

## Quick Start (SQLite — Zero External Dependencies)

```bash
PYTHONPATH=src python3 -m warehouse_pipeline init-db --database-url sqlite:///data/warehouse.db
PYTHONPATH=src python3 -m warehouse_pipeline run --database-url sqlite:///data/warehouse.db --input-dir examples/raw_feed
PYTHONPATH=src python3 -m warehouse_pipeline query --database-url sqlite:///data/warehouse.db --mart daily_revenue
PYTHONPATH=src python3 -m warehouse_pipeline query --database-url sqlite:///data/warehouse.db --mart customer_ltv
PYTHONPATH=src python3 -m warehouse_pipeline query --database-url sqlite:///data/warehouse.db --mart rejected
```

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
