"""Integration tests for idempotent loading, upsert updates, and pipeline fault isolation."""

from datetime import datetime, timezone
import csv
import io
import json
import os
from pathlib import Path
import tempfile
import unittest

from weather_etl.export import export_analytics
from weather_etl.extract import ExtractionError, FileWeatherSource
from weather_etl.load import WeatherRepository
from weather_etl.logging_utils import configure_logging
from weather_etl.models import LocationConfig, QualityStatus, RawWeatherPayload, RunStatus
from weather_etl.pipeline import WeatherETLPipeline
from weather_etl.quality import run_quality_checks

SAMPLE_JSON = Path(__file__).resolve().parent.parent / "examples" / "open_meteo_sample.json"


class _MutableMappingSource:
    """In-memory WeatherSource for testing idempotent upserts and partial failures."""

    def __init__(self, payloads: dict[str, dict]) -> None:
        self._payloads = payloads

    def fetch(self, location: LocationConfig) -> RawWeatherPayload:
        if location.location_key not in self._payloads:
            raise ExtractionError(f"Simulated outage for {location.location_key}")
        return RawWeatherPayload(
            location=location,
            source_name="memory",
            fetched_at=datetime.now(timezone.utc),
            payload=self._payloads[location.location_key],
        )


class TestLoadAndPipeline(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir: tempfile.TemporaryDirectory[str] | None = None
        ext_db = os.getenv("TEST_DATABASE_URL")
        if ext_db:
            self.db_url = ext_db
        else:
            self._tmpdir = tempfile.TemporaryDirectory()
            self.db_url = f"sqlite:///{Path(self._tmpdir.name) / 'weather_test.db'}"

        self.repo = WeatherRepository(self.db_url)
        self.repo.initialize_schema()
        if ext_db:
            with self.repo._connection() as conn:
                cur = conn.cursor()
                cur.execute("DELETE FROM hourly_weather_observations")
                cur.execute("DELETE FROM pipeline_runs")
                cur.execute("DELETE FROM quality_checks")
                cur.execute("DELETE FROM locations")

    def tearDown(self) -> None:
        if self._tmpdir is not None:
            self._tmpdir.cleanup()

    def test_pipeline_runs_idempotently_and_updates_changed_values(self) -> None:
        loc = LocationConfig("tirana-al", "Tirana", "AL", 41.3275, 19.8187)
        source = _MutableMappingSource(
            {
                "tirana-al": {
                    "hourly": {
                        "time": ["2026-12-21T09:00", "2026-12-21T10:00"],
                        "temperature_2m": [11.0, 12.0],
                        "relative_humidity_2m": [70, 68],
                        "precipitation": [0.0, 0.5],
                        "wind_speed_10m": [6.0, 8.0],
                        "weather_code": [1, 61],
                    }
                }
            }
        )
        log_buffer = io.StringIO()
        logger = configure_logging(level="INFO", stream=log_buffer)
        pipeline = WeatherETLPipeline(source=source, repository=self.repo, logger=logger)

        first = pipeline.run([loc], source_name="test-source")
        self.assertEqual(first.status, RunStatus.SUCCEEDED)
        self.assertEqual(first.records_loaded, 2)
        self.assertEqual(self.repo.count_observations(), 2)

        # Update temperature on second run and verify zero duplicate rows
        source._payloads["tirana-al"]["hourly"]["temperature_2m"] = [13.0, 14.0]
        second = pipeline.run([loc], source_name="test-source")
        self.assertEqual(second.status, RunStatus.SUCCEEDED)
        self.assertEqual(self.repo.count_observations(), 2)

        summary = self.repo.get_daily_summary(location_key="tirana-al")
        self.assertEqual(len(summary), 1)
        self.assertEqual(float(summary[0]["avg_temp_c"]), 13.5)
        self.assertEqual(float(summary[0]["total_precip_mm"]), 0.5)

        # Verify structured JSON logs were emitted
        lines = [json.loads(line) for line in log_buffer.getvalue().strip().splitlines()]
        events = [entry.get("event") for entry in lines]
        self.assertIn("run_started", events)
        self.assertIn("location_succeeded", events)
        self.assertIn("run_finished", events)

    def test_pipeline_isolates_location_failure_and_records_partial_status(self) -> None:
        tirana = LocationConfig("tirana-al", "Tirana", "AL", 41.3275, 19.8187)
        broken = LocationConfig("missing-xx", "Missing", "XX", 0.0, 0.0)
        source = FileWeatherSource(SAMPLE_JSON)
        logger = configure_logging(level="WARNING", stream=io.StringIO())
        pipeline = WeatherETLPipeline(source=source, repository=self.repo, logger=logger)

        result = pipeline.run([tirana, broken], source_name="file-sample")
        self.assertEqual(result.status, RunStatus.PARTIAL)
        self.assertEqual(result.records_loaded, 4)

        runs = self.repo.list_recent_runs(limit=5)
        self.assertEqual(runs[0]["status"], "partial")
        self.assertIn("missing-xx", runs[0]["error_summary"])

    def test_backfill_date_range_and_analytics_exports(self) -> None:
        loc = LocationConfig("tirana-al", "Tirana", "AL", 41.3275, 19.8187)
        source = _MutableMappingSource(
            {
                "tirana-al": {
                    "hourly": {
                        "time": [
                            "2026-12-19T10:00",
                            "2026-12-20T10:00",
                            "2026-12-20T11:00",
                            "2026-12-21T10:00",
                        ],
                        "temperature_2m": [10.0, 12.0, 14.0, 16.0],
                        "relative_humidity_2m": [70, 65, 60, 55],
                        "precipitation": [0.0, 0.4, 0.2, 0.0],
                        "wind_speed_10m": [5.0, 8.0, 9.0, 6.0],
                        "weather_code": [1, 61, 2, 0],
                    }
                }
            }
        )
        pipeline = WeatherETLPipeline(
            source=source,
            repository=self.repo,
            logger=configure_logging(level="ERROR", stream=io.StringIO()),
        )
        summary = pipeline.run(
            [loc],
            source_name="backfill-test",
            start_date="2026-12-20",
            end_date="2026-12-20",
        )
        self.assertEqual(summary.status, RunStatus.SUCCEEDED)
        self.assertEqual(summary.records_loaded, 2)

        with tempfile.TemporaryDirectory() as export_dir:
            csv_path = Path(export_dir) / "daily.csv"
            csv_res = export_analytics(
                self.repo,
                output_path=csv_path,
                fmt="csv",
                dataset="daily",
                start_date="2026-12-20",
                end_date="2026-12-20",
            )
            self.assertEqual(csv_res.row_count, 1)
            with csv_path.open("r", encoding="utf-8") as handle:
                csv_rows = list(csv.DictReader(handle))
            self.assertEqual(len(csv_rows), 1)
            self.assertEqual(csv_rows[0]["observed_date"], "2026-12-20")
            self.assertEqual(float(csv_rows[0]["avg_temp_c"]), 13.0)

            json_path = Path(export_dir) / "hourly.json"
            json_res = export_analytics(
                self.repo,
                output_path=json_path,
                fmt="json",
                dataset="hourly",
                location_key="tirana-al",
            )
            self.assertEqual(json_res.row_count, 2)
            exported = json.loads(json_path.read_text(encoding="utf-8"))
            self.assertEqual(exported["dataset"], "hourly")
            self.assertEqual(exported["row_count"], 2)

    def test_quality_checks_detect_freshness_and_anomalies(self) -> None:
        loc = LocationConfig("berlin-de", "Berlin", "DE", 52.52, 13.405)
        source = _MutableMappingSource(
            {
                "berlin-de": {
                    "hourly": {
                        "time": ["2026-12-21T09:00", "2026-12-21T10:00"],
                        "temperature_2m": [2.0, 22.0],
                        "relative_humidity_2m": [80, 60],
                        "precipitation": [0.0, 0.0],
                        "wind_speed_10m": [10.0, 12.0],
                        "weather_code": [2, 1],
                    }
                }
            }
        )
        pipeline = WeatherETLPipeline(
            source=source,
            repository=self.repo,
            logger=configure_logging(level="ERROR", stream=io.StringIO()),
        )
        pipeline.run([loc], source_name="quality-test")

        # Stale clock and temperature jump (20°C in 1h > 15°C threshold) should fail
        failed_report = run_quality_checks(
            self.repo,
            location_key="berlin-de",
            max_age_hours=6.0,
            max_hourly_temp_jump_c=15.0,
            reference_time=datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(failed_report.overall_status, QualityStatus.FAILED)
        by_name = {c.check_name: c for c in failed_report.checks}
        self.assertEqual(by_name["data_freshness"].status, QualityStatus.FAILED)
        self.assertEqual(by_name["temperature_jump_anomaly"].status, QualityStatus.FAILED)
        self.assertEqual(by_name["record_hash_integrity"].status, QualityStatus.PASSED)

        # Fresh clock + higher jump tolerance should pass all checks
        passed_report = run_quality_checks(
            self.repo,
            location_key="berlin-de",
            max_age_hours=12.0,
            max_hourly_temp_jump_c=25.0,
            reference_time=datetime(2026, 12, 21, 14, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(passed_report.overall_status, QualityStatus.PASSED)
        history = self.repo.list_quality_checks(limit=5)
        self.assertEqual(len(history), 2)


if __name__ == "__main__":
    unittest.main()
