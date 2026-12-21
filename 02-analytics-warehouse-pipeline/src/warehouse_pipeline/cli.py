"""Command-line interface for the Bronze/Silver/Gold analytics warehouse pipeline."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json

from .config import WarehouseSettings
from .db import DatabaseManager
from .export import MART_QUERIES, export_mart, query_mart_rows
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
        "--full-refresh",
        action="store_true",
        help="Rebuild Silver state, SCD2 history, and watermarks from all Bronze rows.",
    )
    run_parser.add_argument(
        "--allow-quality-failure",
        action="store_true",
        help="Return exit code 0 even if a quality gate check fails.",
    )

    query_parser = subparsers.add_parser(
        "query",
        help="Inspect materialized Gold marts, SCD2 history, watermarks, or quarantined rows.",
    )
    query_parser.add_argument(
        "--mart",
        choices=tuple(MART_QUERIES.keys()),
        default="daily_revenue",
        help="Gold mart or control/history view to query.",
    )

    export_parser = subparsers.add_parser(
        "export",
        help="Export a Gold mart, SCD2 customer history, or audit view to CSV or JSON.",
    )
    export_parser.add_argument(
        "--mart",
        choices=tuple(MART_QUERIES.keys()),
        default="daily_revenue",
        help="Warehouse mart or view to export.",
    )
    export_parser.add_argument(
        "--format",
        choices=("csv", "json"),
        default="csv",
        help="Output file format.",
    )
    export_parser.add_argument(
        "--output",
        required=True,
        help="Destination file path for exported output.",
    )

    subparsers.add_parser("quality-check", help="Run warehouse quality assertions on current state.")
    subparsers.add_parser("status", help="Display recent warehouse runs, watermarks, and quality checks.")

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
            incremental=not args.full_refresh,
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
        rows = query_mart_rows(db, args.mart)
        print(json.dumps(rows, indent=2))
        return 0

    if args.command == "export":
        result = export_mart(db, mart=args.mart, output_path=args.output, fmt=args.format)
        print(json.dumps(result.to_dict(), indent=2))
        return 0

    if args.command == "status":
        with db.connect() as conn:
            runs = db.fetch_all(conn, "SELECT * FROM warehouse_runs ORDER BY id DESC LIMIT 10")
            watermarks = db.fetch_all(
                conn, "SELECT * FROM warehouse_watermarks ORDER BY entity_name ASC"
            )
            checks = db.fetch_all(
                conn, "SELECT * FROM warehouse_quality_checks ORDER BY id DESC LIMIT 20"
            )
        print(
            json.dumps(
                {
                    "runs": runs,
                    "watermarks": watermarks,
                    "recent_quality_checks": checks,
                },
                indent=2,
            )
        )
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
