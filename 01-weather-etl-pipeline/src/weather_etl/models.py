"""Typed domain models and validation errors for the Weather ETL pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any


class SchemaValidationError(ValueError):
    """Raised when extracted weather data fails structural or bounds validation."""


class RunStatus(str, Enum):
    """Execution lifecycle status of an ETL pipeline run."""

    RUNNING = "running"
    SUCCEEDED = "succeeded"
    PARTIAL = "partial"
    FAILED = "failed"


@dataclass(frozen=True)
class LocationConfig:
    """Configured geographic point tracked by the weather pipeline."""

    location_key: str
    city: str
    country_code: str
    latitude: float
    longitude: float


@dataclass(frozen=True)
class RawWeatherPayload:
    """Raw JSON response captured from an upstream weather API or fixture."""

    location: LocationConfig
    source_name: str
    fetched_at: datetime
    payload: dict[str, Any]


@dataclass(frozen=True)
class HourlyWeatherRecord:
    """Validated and normalized hourly weather observation ready for loading."""

    location_key: str
    observed_at: str
    observed_date: str
    temperature_c: float
    relative_humidity_pct: int
    precipitation_mm: float
    wind_speed_kmh: float
    weather_code: int
    weather_condition: str
    comfort_band: str
    record_hash: str


@dataclass(frozen=True)
class LocationLoadResult:
    """Per-location execution metrics for a single ETL run."""

    location_key: str
    extracted_records: int
    valid_records: int
    upserted_records: int
    status: str
    error_message: str | None = None


@dataclass(frozen=True)
class PipelineRunSummary:
    """Aggregated summary returned after executing an ETL pipeline run."""

    run_id: str
    status: RunStatus
    started_at: datetime
    finished_at: datetime
    locations_processed: int
    records_extracted: int
    records_loaded: int
    location_results: tuple[LocationLoadResult, ...]
