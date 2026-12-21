"""Command-line interface for running and inspecting the Weather ETL pipeline."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import datetime, timezone
import json
import sys

from .config import DEFAULT_LOCATIONS, Settings, validate_date_range
from .export import export_analytics
from .extract import FileWeatherSource, OpenMeteoClient
from .load import WeatherRepository
from .logging_utils import configure_logging
from .models import QualityStatus, RunStatus
from .pipeline import WeatherETLPipeline
from .quality import run_quality_checks


def build_parser() -> argparse.ArgumentParser:
    """Construct the CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="weather-etl",
        description="Idempotent Weather ETL pipeline loading Open-Meteo data into PostgreSQL or SQLite.",
    )
    parser.add_argument(
        "--db-url",
        default=None,
        help="Override WEATHER_ETL_DATABASE_URL (supports postgresql:// and sqlite:///).",
    )
    parser.add_argument(
        "--log-level",
        default=None,
        help="Override WEATHER_ETL_LOG_LEVEL (DEBUG, INFO, WARNING, ERROR).",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("init-db", help="Initialize database tables and indexes idempotently.")

    run_parser = subparsers.add_parser("run", help="Execute an Extract-Transform-Load pipeline run.")
    run_parser.add_argument(
        "--input-file",
        default=None,
        help="Optional local JSON fixture file instead of live Open-Meteo HTTP API.",
    )
    run_parser.add_argument(
        "--cities",
        nargs="+",
        default=None,
        help="Optional location keys to process (e.g. tirana-al berlin-de).",
    )
    run_parser.add_argument(
        "--start-date",
        default=None,
        help="Optional inclusive backfill start date (YYYY-MM-DD).",
    )
    run_parser.add_argument(
        "--end-date",
        default=None,
        help="Optional inclusive backfill end date (YYYY-MM-DD).",
    )

    summary_parser = subparsers.add_parser(
        "summary",
        help="Print daily aggregated temperature and precipitation metrics.",
    )
    summary_parser.add_argument(
        "--location-key",
        default=None,
        help="Filter summary rows to a specific location_key.",
    )
    summary_parser.add_argument("--start-date", default=None, help="Filter start date (YYYY-MM-DD).")
    summary_parser.add_argument("--end-date", default=None, help="Filter end date (YYYY-MM-DD).")

    export_parser = subparsers.add_parser(
        "export",
        help="Export daily aggregations or hourly observations to CSV or JSON.",
    )
    export_parser.add_argument("--output", required=True, help="Destination file path.")
    export_parser.add_argument(
        "--format",
        choices=("csv", "json"),
        default="csv",
        help="Export file format (default: csv).",
    )
    export_parser.add_argument(
        "--dataset",
        choices=("daily", "hourly"),
        default="daily",
        help="Dataset granularity to export (default: daily).",
    )
    export_parser.add_argument("--location-key", default=None, help="Optional location filter.")
    export_parser.add_argument("--start-date", default=None, help="Filter start date (YYYY-MM-DD).")
    export_parser.add_argument("--end-date", default=None, help="Filter end date (YYYY-MM-DD).")

    quality_parser = subparsers.add_parser(
        "quality-check",
        help="Run data-freshness, continuity, hash integrity, and anomaly checks.",
    )
    quality_parser.add_argument("--location-key", default=None, help="Optional location filter.")
    quality_parser.add_argument(
        "--max-age-hours",
        type=float,
        default=48.0,
        help="Maximum allowed age in hours since latest observation (default: 48.0).",
    )
    quality_parser.add_argument(
        "--max-temp-jump",
        type=float,
        default=15.0,
        help="Maximum allowed hourly temperature jump in °C (default: 15.0).",
    )
    quality_parser.add_argument(
        "--reference-time",
        default=None,
        help="Optional ISO-8601 UTC timestamp used as the freshness reference clock.",
    )
    quality_parser.add_argument(
        "--fail-on-warn",
        action="store_true",
        help="Exit non-zero if any check produces a warning status.",
    )

    status_parser = subparsers.add_parser(
        "status",
        help="List recent pipeline run audit records.",
    )
    status_parser.add_argument("--limit", type=int, default=10, help="Number of runs to display.")

    return parser


def _parse_reference_time(raw_ts: str | None) -> datetime | None:
    if raw_ts is None:
        return None
    cleaned = raw_ts.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    parsed = datetime.fromisoformat(cleaned)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint returning process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    db_url = args.db_url or settings.database_url
    log_level = args.log_level or settings.log_level

    logger = configure_logging(level=log_level)
    repository = WeatherRepository(db_url)

    if args.command == "init-db":
        repository.initialize_schema()
        print(f"Schema initialized ({repository.dialect}).")
        return 0

    if args.command == "run":
        try:
            norm_start, norm_end = validate_date_range(args.start_date, args.end_date)
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 2

        if args.input_file:
            source = FileWeatherSource(args.input_file)
            available_locations = source.locations
            source_name = f"file:{args.input_file}"
        else:
            source = OpenMeteoClient(
                base_url=settings.api_base_url,
                archive_base_url=settings.archive_api_base_url,
                timeout_seconds=settings.timeout_seconds,
                max_retries=settings.max_retries,
            )
            available_locations = DEFAULT_LOCATIONS
            source_name = "open-meteo-archive" if norm_start and norm_end else "open-meteo-api"

        if args.cities:
            requested = set(args.cities)
            locations = tuple(loc for loc in available_locations if loc.location_key in requested)
            if not locations:
                print(
                    f"No matching locations for --cities={args.cities}",
                    file=sys.stderr,
                )
                return 2
        else:
            locations = available_locations

        pipeline = WeatherETLPipeline(source=source, repository=repository, logger=logger)
        summary = pipeline.run(
            locations,
            source_name=source_name,
            start_date=norm_start,
            end_date=norm_end,
        )
        print(
            f"Run {summary.run_id} finished: status={summary.status.value} "
            f"locations={summary.locations_processed} "
            f"extracted={summary.records_extracted} loaded={summary.records_loaded}"
        )
        return 0 if summary.status != RunStatus.FAILED else 1

    if args.command == "summary":
        repository.initialize_schema()
        rows = repository.get_daily_summary(
            location_key=args.location_key,
            start_date=args.start_date,
            end_date=args.end_date,
        )
        print(json.dumps(rows, indent=2, default=float))
        return 0

    if args.command == "export":
        repository.initialize_schema()
        result = export_analytics(
            repository,
            output_path=args.output,
            fmt=args.format,
            dataset=args.dataset,
            location_key=args.location_key,
            start_date=args.start_date,
            end_date=args.end_date,
        )
        print(
            f"Exported {result.row_count} {result.dataset} row(s) "
            f"to {result.output_path} ({result.fmt})."
        )
        return 0

    if args.command == "quality-check":
        repository.initialize_schema()
        report = run_quality_checks(
            repository,
            location_key=args.location_key,
            max_age_hours=args.max_age_hours,
            max_hourly_temp_jump_c=args.max_temp_jump,
            reference_time=_parse_reference_time(args.reference_time),
        )
        payload = {
            "check_id": report.check_id,
            "checked_at": report.checked_at.isoformat(),
            "overall_status": report.overall_status.value,
            "observations_inspected": report.observations_inspected,
            "checks": [
                {
                    "check_name": c.check_name,
                    "status": c.status.value,
                    "location_key": c.location_key,
                    "message": c.message,
                    "metric_value": c.metric_value,
                }
                for c in report.checks
            ],
        }
        print(json.dumps(payload, indent=2))
        if report.overall_status == QualityStatus.FAILED:
            return 1
        if args.fail_on_warn and report.overall_status == QualityStatus.WARN:
            return 1
        return 0

    if args.command == "status":
        repository.initialize_schema()
        runs = repository.list_recent_runs(limit=args.limit)
        print(json.dumps(runs, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
