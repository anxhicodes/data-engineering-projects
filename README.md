# Data Engineering Projects

A curated collection of modular, reproducible data engineering pipelines, schema validation frameworks, SQL warehousing models, and operational observability tools built progressively as part of my [`developer-portfolio`](https://github.com/anxhicodes/developer-portfolio).

## Projects

| # | Project | Level | Stack | Status |
| :--- | :--- | :--- | :--- | :--- |
| 01 | [`01-weather-etl-pipeline`](./01-weather-etl-pipeline) | Level 2 — Intermediate | Python 3.13, PostgreSQL 16, SQLite, Docker Compose, JSON Logging, `unittest` | Complete (v1.0 + CI) |
| 02 | [`02-analytics-warehouse-pipeline`](./02-analytics-warehouse-pipeline) | Level 3 — Advanced | Python 3.13, SQL Medallion (Bronze/Silver/Gold), SCD2, PostgreSQL 16, SQLite, Docker Compose, `unittest` | Complete (v1.0 + CI) |

## Repository Conventions

- Each project lives in its own self-contained folder with its own `README.md`, `src/`, `examples/`, and `tests/`.
- All ingestion and load steps are designed to be idempotent, schema-validated, and verifiable locally before pushing to `main`.
- Commits follow [Conventional Commits](https://www.conventionalcommits.org/).

## License

MIT License — see [`LICENSE`](./LICENSE).
