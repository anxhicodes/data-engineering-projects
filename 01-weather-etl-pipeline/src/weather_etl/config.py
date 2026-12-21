"""Environment configuration and default location catalog."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import os

from .models import LocationConfig

DEFAULT_LOCATIONS: tuple[LocationConfig, ...] = (
    LocationConfig(
        location_key="tirana-al",
        city="Tirana",
        country_code="AL",
        latitude=41.3275,
        longitude=19.8187,
    ),
    LocationConfig(
        location_key="berlin-de",
        city="Berlin",
        country_code="DE",
        latitude=52.52,
        longitude=13.405,
    ),
    LocationConfig(
        location_key="london-gb",
        city="London",
        country_code="GB",
        latitude=51.5072,
        longitude=-0.1276,
    ),
)


def normalize_database_url(raw_url: str) -> str:
    """Normalize PostgreSQL and SQLite connection strings."""
    cleaned = raw_url.strip()
    if cleaned.startswith("postgresql+psycopg://"):
        return "postgresql://" + cleaned.removeprefix("postgresql+psycopg://")
    if cleaned.startswith("postgres://"):
        return "postgresql://" + cleaned.removeprefix("postgres://")
    return cleaned


def validate_date_range(
    start_date: str | None,
    end_date: str | None,
) -> tuple[str | None, str | None]:
    """Validate optional YYYY-MM-DD backfill date range parameters."""
    if start_date is None and end_date is None:
        return None, None
    if not start_date or not end_date:
        raise ValueError("Both 'start_date' and 'end_date' must be provided together.")

    try:
        parsed_start = date.fromisoformat(start_date.strip())
        parsed_end = date.fromisoformat(end_date.strip())
    except ValueError as exc:
        raise ValueError(
            f"Invalid date range ({start_date!r}, {end_date!r}); expected YYYY-MM-DD."
        ) from exc

    if parsed_start > parsed_end:
        raise ValueError(
            f"start_date ({parsed_start.isoformat()}) must not exceed end_date ({parsed_end.isoformat()})."
        )
    return parsed_start.isoformat(), parsed_end.isoformat()


@dataclass(frozen=True)
class Settings:
    """Runtime settings for the Weather ETL pipeline."""

    database_url: str = "sqlite:///./weather_etl.db"
    log_level: str = "INFO"
    timeout_seconds: float = 10.0
    max_retries: int = 2
    api_base_url: str = "https://api.open-meteo.com/v1/forecast"
    archive_api_base_url: str = "https://archive-api.open-meteo.com/v1/archive"

    @classmethod
    def from_env(cls) -> Settings:
        """Load pipeline settings from environment variables."""
        raw_url = os.getenv("WEATHER_ETL_DATABASE_URL", "sqlite:///./weather_etl.db")
        log_level = os.getenv("WEATHER_ETL_LOG_LEVEL", "INFO").upper()
        timeout = float(os.getenv("WEATHER_ETL_TIMEOUT_SECONDS", "10.0"))
        max_retries = int(os.getenv("WEATHER_ETL_MAX_RETRIES", "2"))
        api_base = os.getenv(
            "WEATHER_ETL_API_BASE_URL",
            "https://api.open-meteo.com/v1/forecast",
        )
        archive_api_base = os.getenv(
            "WEATHER_ETL_ARCHIVE_API_BASE_URL",
            "https://archive-api.open-meteo.com/v1/archive",
        )
        return cls(
            database_url=normalize_database_url(raw_url),
            log_level=log_level,
            timeout_seconds=timeout,
            max_retries=max_retries,
            api_base_url=api_base,
            archive_api_base_url=archive_api_base,
        )
