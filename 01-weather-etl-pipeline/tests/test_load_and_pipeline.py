"""Integration tests for idempotent loading, upsert updates, and pipeline fault isolation."""

from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import tempfile
import unittest

from weather_etl.extract import ExtractionError, FileWeatherSource
from weather_etl.load import WeatherRepository
from weather_etl.logging_utils import configure_logging
from weather_etl.models import LocationConfig, RawWeatherPayload, RunStatus
from weather_etl.pipeline import WeatherETLPipeline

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


if __name__ == "__main__":
    unittest.main()
