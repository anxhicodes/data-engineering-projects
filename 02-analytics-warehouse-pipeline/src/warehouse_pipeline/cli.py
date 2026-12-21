"""Command-line interface for the Bronze/Silver/Gold analytics warehouse pipeline."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json

from .config import WarehouseSettings
from .db import DatabaseManager
from .pipeline import run_medallion_pipeline
from .quality import run_quality_checks


def build_parser() -> argparse.ArgumentParser:
    """Construct the warehouse-pipeline CLI parser."""
    parser = argparse.ArgumentParser(
        prog="warehouse-pipeline",
        description="Bronze/Silver/Gold analytics warehouse pipeline with automated quality gates.",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="Database connection URL (SQLite path/URL or PostgreSQL URL).",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("init-db", help="Initialize Bronze, Silver, Gold, and audit tables.")

    run_parser = subparsers.add_parser(
        "run",
        help="Execute Bronze ingestion, Silver cleaning, Gold marts, and quality checks.",
    )
    run_parser.add_argument(
        "--input-dir",
        default="examples/raw_feed",
        help="Directory containing raw CSV operational feeds.",
    )
    run_parser.add_argument(
        "--allow-quality-failure",
        action="store_true",
        help="Return exit code 0 even if a quality gate check fails.",
    )

    query_parser = subparsers.add_parser(
        "query",
        help="Inspect materialized Gold marts or quarantined Silver records.",
    )
    query_parser.add_argument(
        "--mart",
        choices=("daily_revenue", "customer_ltv", "category_performance", "rejected"),
        default="daily_revenue",
        help="Gold mart or quarantine table to query.",
    )

    subparsers.add_parser("quality-check", help="Run warehouse quality assertions on current state.")
    subparsers.add_parser("status", help="Display recent warehouse runs and quality check results.")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint returning process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = WarehouseSettings.from_env(database_url=args.database_url)
    db = DatabaseManager(settings)

    if args.command == "init-db":
        db.init_schema()
        print(f"Initialized warehouse schema on {settings.backend} ({settings.database_url}).")
        return 0

    if args.command == "run":
        summary = run_medallion_pipeline(
            db,
            input_dir=args.input_dir,
            fail_on_quality=not args.allow_quality_failure,
        )
        print(json.dumps(summary.to_dict(), indent=2))
        return 0

    if args.command == "quality-check":
        report = run_quality_checks(db, run_id="manual-quality-check")
        print(
            json.dumps(
                {
                    "run_id": report.run_id,
                    "all_passed": report.all_passed,
                    "passed_count": report.passed_count,
                    "total_checks": len(report.checks),
                    "checks": [c.to_dict() for c in report.checks],
                },
                indent=2,
            )
        )
        return 0 if report.all_passed else 1

    if args.command == "query":
        query_map = {
            "daily_revenue": "SELECT * FROM gold_daily_revenue ORDER BY order_date ASC",
            "customer_ltv": "SELECT * FROM gold_customer_ltv ORDER BY net_ltv_cents DESC, customer_id ASC",
            "category_performance": "SELECT * FROM gold_category_performance ORDER BY gross_sales_cents DESC",
            "rejected": "SELECT entity_name, record_key, rejection_reason, rejected_at FROM silver_rejected_records ORDER BY id ASC",
        }
        with db.connect() as conn:
            rows = db.fetch_all(conn, query_map[args.mart])
        print(json.dumps(rows, indent=2))
        return 0

    if args.command == "status":
        with db.connect() as conn:
            runs = db.fetch_all(conn, "SELECT * FROM warehouse_runs ORDER BY id DESC LIMIT 10")
            checks = db.fetch_all(
                conn, "SELECT * FROM warehouse_quality_checks ORDER BY id DESC LIMIT 16"
            )
        print(json.dumps({"runs": runs, "recent_quality_checks": checks}, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
