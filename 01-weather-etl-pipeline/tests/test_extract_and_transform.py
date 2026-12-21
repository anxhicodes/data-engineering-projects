"""Unit tests for Open-Meteo extraction, retries, schema validation, and transformations."""

from datetime import datetime, timezone
import json
import unittest
from urllib.error import URLError

from weather_etl.config import validate_date_range
from weather_etl.extract import ExtractionError, OpenMeteoClient
from weather_etl.models import LocationConfig, RawWeatherPayload, SchemaValidationError
from weather_etl.transform import (
    classify_comfort_band,
    normalize_utc_timestamp,
    transform_weather_payload,
)

TIRANA = LocationConfig("tirana-al", "Tirana", "AL", 41.3275, 19.8187)


class TestExtractAndTransform(unittest.TestCase):
    def test_open_meteo_client_retries_transient_error_then_succeeds(self) -> None:
        attempts = {"count": 0}
        valid_body = json.dumps({"hourly": {"time": []}}).encode("utf-8")

        def flaky_transport(_url: str, _timeout: float) -> bytes:
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise URLError("temporary timeout")
            return valid_body

        client = OpenMeteoClient(max_retries=2, backoff_seconds=0.0, transport=flaky_transport)
        raw = client.fetch(TIRANA)
        self.assertEqual(attempts["count"], 2)
        self.assertEqual(raw.source_name, "open-meteo-api")

    def test_open_meteo_client_raises_extraction_error_after_retries(self) -> None:
        def failing_transport(_url: str, _timeout: float) -> bytes:
            raise TimeoutError("timed out")

        client = OpenMeteoClient(max_retries=1, backoff_seconds=0.0, transport=failing_transport)
        with self.assertRaises(ExtractionError):
            client.fetch(TIRANA)

    def test_transform_normalizes_utc_timestamps_and_deduplicates(self) -> None:
        obs_at, obs_date = normalize_utc_timestamp("2026-12-21T12:00+02:00")
        self.assertEqual(obs_at, "2026-12-21T10:00:00Z")
        self.assertEqual(obs_date, "2026-12-21")

        raw = RawWeatherPayload(
            location=TIRANA,
            source_name="test",
            fetched_at=datetime.now(timezone.utc),
            payload={
                "hourly": {
                    "time": ["2026-12-21T10:00", "2026-12-21T10:00"],
                    "temperature_2m": [14.126, 14.126],
                    "relative_humidity_2m": [65, 65],
                    "precipitation": [0.25, 0.25],
                    "wind_speed_10m": [12.0, 12.0],
                    "weather_code": [61, 61],
                }
            },
        )
        records = transform_weather_payload(raw)
        self.assertEqual(len(records), 1)
        rec = records[0]
        self.assertEqual(rec.observed_at, "2026-12-21T10:00:00Z")
        self.assertEqual(rec.temperature_c, 14.13)
        self.assertEqual(rec.weather_condition, "Slight rain")
        self.assertEqual(rec.comfort_band, "mild")
        self.assertEqual(len(rec.record_hash), 64)

    def test_transform_rejects_out_of_bounds_or_mismatched_payloads(self) -> None:
        bad_humidity = RawWeatherPayload(
            location=TIRANA,
            source_name="test",
            fetched_at=datetime.now(timezone.utc),
            payload={
                "hourly": {
                    "time": ["2026-12-21T10:00"],
                    "temperature_2m": [15.0],
                    "relative_humidity_2m": [145],
                    "precipitation": [0.0],
                    "wind_speed_10m": [5.0],
                    "weather_code": [1],
                }
            },
        )
        with self.assertRaises(SchemaValidationError):
            transform_weather_payload(bad_humidity)

        mismatched = RawWeatherPayload(
            location=TIRANA,
            source_name="test",
            fetched_at=datetime.now(timezone.utc),
            payload={
                "hourly": {
                    "time": ["2026-12-21T10:00", "2026-12-21T11:00"],
                    "temperature_2m": [15.0],
                    "relative_humidity_2m": [50],
                    "precipitation": [0.0],
                    "wind_speed_10m": [5.0],
                    "weather_code": [1],
                }
            },
        )
        with self.assertRaises(SchemaValidationError):
            transform_weather_payload(mismatched)

    def test_comfort_band_classification(self) -> None:
        self.assertEqual(classify_comfort_band(-2.0, 5.0), "freezing")
        self.assertEqual(classify_comfort_band(6.0, 25.0), "cold_breezy")
        self.assertEqual(classify_comfort_band(18.0, 10.0), "mild")
        self.assertEqual(classify_comfort_band(26.0, 5.0), "warm")
        self.assertEqual(classify_comfort_band(34.0, 5.0), "hot")

    def test_backfill_url_uses_archive_endpoint_and_validates_date_range(self) -> None:
        client = OpenMeteoClient(backoff_seconds=0.0)
        forecast_url = client.build_url(TIRANA)
        self.assertIn("https://api.open-meteo.com/v1/forecast?", forecast_url)
        self.assertIn("forecast_days=2", forecast_url)

        archive_url = client.build_url(
            TIRANA,
            start_date="2026-12-01",
            end_date="2026-12-05",
        )
        self.assertIn("https://archive-api.open-meteo.com/v1/archive?", archive_url)
        self.assertIn("start_date=2026-12-01", archive_url)
        self.assertIn("end_date=2026-12-05", archive_url)
        self.assertNotIn("forecast_days", archive_url)

        with self.assertRaises(ValueError):
            validate_date_range("2026-12-05", "2026-12-01")
        with self.assertRaises(ValueError):
            validate_date_range("2026-12-05", None)


if __name__ == "__main__":
    unittest.main()
