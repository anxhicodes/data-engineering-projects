"""Command-line interface for running and inspecting the Weather ETL pipeline."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
import sys

from .config import DEFAULT_LOCATIONS, Settings
from .extract import FileWeatherSource, OpenMeteoClient
from .load import WeatherRepository
from .logging_utils import configure_logging
from .models import RunStatus
from .pipeline import WeatherETLPipeline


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

    summary_parser = subparsers.add_parser(
        "summary",
        help="Print daily aggregated temperature and precipitation metrics.",
    )
    summary_parser.add_argument(
        "--location-key",
        default=None,
        help="Filter summary rows to a specific location_key.",
    )

    status_parser = subparsers.add_parser(
        "status",
        help="List recent pipeline run audit records.",
    )
    status_parser.add_argument("--limit", type=int, default=10, help="Number of runs to display.")

    return parser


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
        if args.input_file:
            source = FileWeatherSource(args.input_file)
            available_locations = source.locations
            source_name = f"file:{args.input_file}"
        else:
            source = OpenMeteoClient(
                base_url=settings.api_base_url,
                timeout_seconds=settings.timeout_seconds,
                max_retries=settings.max_retries,
            )
            available_locations = DEFAULT_LOCATIONS
            source_name = "open-meteo-api"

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
        summary = pipeline.run(locations, source_name=source_name)
        print(
            f"Run {summary.run_id} finished: status={summary.status.value} "
            f"locations={summary.locations_processed} "
            f"extracted={summary.records_extracted} loaded={summary.records_loaded}"
        )
        return 0 if summary.status != RunStatus.FAILED else 1

    if args.command == "summary":
        repository.initialize_schema()
        rows = repository.get_daily_summary(location_key=args.location_key)
        print(json.dumps(rows, indent=2))
        return 0

    if args.command == "status":
        repository.initialize_schema()
        runs = repository.list_recent_runs(limit=args.limit)
        print(json.dumps(runs, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
