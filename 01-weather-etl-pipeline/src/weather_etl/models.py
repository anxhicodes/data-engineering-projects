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


class QualityStatus(str, Enum):
    """Outcome classification for data-quality and freshness checks."""

    PASSED = "passed"
    WARN = "warn"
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


@dataclass(frozen=True)
class ExportResult:
    """Metadata returned after writing an analytics export file."""

    output_path: str
    fmt: str
    dataset: str
    row_count: int


@dataclass(frozen=True)
class QualityCheckResult:
    """Single data-freshness, continuity, or anomaly check result."""

    check_name: str
    status: QualityStatus
    message: str
    location_key: str | None = None
    metric_value: float | int | str | None = None


@dataclass(frozen=True)
class QualityReport:
    """Aggregated data-quality report across monitored weather locations."""

    check_id: str
    checked_at: datetime
    overall_status: QualityStatus
    observations_inspected: int
    checks: tuple[QualityCheckResult, ...]
