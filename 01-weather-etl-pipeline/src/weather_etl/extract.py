"""Weather data extractors supporting Open-Meteo HTTP API and local JSON fixtures."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any, Callable, Protocol
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .config import validate_date_range
from .models import LocationConfig, RawWeatherPayload, SchemaValidationError
from .transform import normalize_utc_timestamp


class ExtractionError(RuntimeError):
    """Raised when upstream extraction fails after exhausting retries."""


class WeatherSource(Protocol):
    """Protocol implemented by live and fixture weather extractors."""

    def fetch(
        self,
        location: LocationConfig,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> RawWeatherPayload:
        """Extract raw weather payload for the given location and optional date window."""


class OpenMeteoClient:
    """HTTP client fetching hourly weather forecasts or historical archive data from Open-Meteo."""

    _HOURLY_FIELDS = (
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
        "weather_code",
    )

    def __init__(
        self,
        *,
        base_url: str = "https://api.open-meteo.com/v1/forecast",
        archive_base_url: str = "https://archive-api.open-meteo.com/v1/archive",
        timeout_seconds: float = 10.0,
        max_retries: int = 2,
        backoff_seconds: float = 0.5,
        transport: Callable[[str, float], bytes] | None = None,
    ) -> None:
        self._base_url = base_url
        self._archive_base_url = archive_base_url
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._backoff_seconds = backoff_seconds
        self._transport = transport or self._default_transport

    @staticmethod
    def _default_transport(url: str, timeout: float) -> bytes:
        request = Request(url, headers={"User-Agent": "weather-etl-pipeline/1.0.0"})
        with urlopen(request, timeout=timeout) as response:
            status = getattr(response, "status", 200)
            if status >= 400:
                raise HTTPError(url, status, "Upstream HTTP error", response.headers, None)
            return response.read()

    def build_url(
        self,
        location: LocationConfig,
        forecast_days: int = 2,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> str:
        """Construct the parameterized Open-Meteo forecast or historical archive URL."""
        norm_start, norm_end = validate_date_range(start_date, end_date)
        query: dict[str, Any] = {
            "latitude": location.latitude,
            "longitude": location.longitude,
            "hourly": ",".join(self._HOURLY_FIELDS),
            "timezone": "UTC",
        }
        if norm_start and norm_end:
            endpoint = self._archive_base_url
            query["start_date"] = norm_start
            query["end_date"] = norm_end
        else:
            endpoint = self._base_url
            query["forecast_days"] = forecast_days

        return f"{endpoint}?{urlencode(query)}"

    def fetch(
        self,
        location: LocationConfig,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> RawWeatherPayload:
        """Fetch raw JSON payload for a location with bounded retry/backoff."""
        url = self.build_url(location, start_date=start_date, end_date=end_date)
        source_name = "open-meteo-archive" if start_date and end_date else "open-meteo-api"
        last_error: Exception | None = None

        for attempt in range(self._max_retries + 1):
            try:
                raw_bytes = self._transport(url, self._timeout_seconds)
                parsed = json.loads(raw_bytes.decode("utf-8"))
                if not isinstance(parsed, dict):
                    raise SchemaValidationError("Upstream payload must be a JSON object.")
                return RawWeatherPayload(
                    location=location,
                    source_name=source_name,
                    fetched_at=datetime.now(timezone.utc),
                    payload=parsed,
                )
            except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
                last_error = exc
                if attempt < self._max_retries and self._backoff_seconds > 0:
                    time.sleep(self._backoff_seconds * (2**attempt))

        raise ExtractionError(
            f"Failed to extract weather data for '{location.location_key}' after "
            f"{self._max_retries + 1} attempt(s): {last_error}"
        )


class FileWeatherSource:
    """Deterministic local JSON fixture extractor for offline runs and tests."""

    def __init__(self, json_path: str | Path) -> None:
        self._path = Path(json_path)
        raw = json.loads(self._path.read_text(encoding="utf-8"))
        entries = raw.get("locations")
        if not isinstance(entries, list):
            raise SchemaValidationError("Fixture JSON must contain a 'locations' list.")
        self._by_key: dict[str, dict[str, Any]] = {}
        self._locations: list[LocationConfig] = []
        for entry in entries:
            loc = LocationConfig(
                location_key=str(entry["location_key"]),
                city=str(entry["city"]),
                country_code=str(entry["country_code"]),
                latitude=float(entry["latitude"]),
                longitude=float(entry["longitude"]),
            )
            self._locations.append(loc)
            self._by_key[loc.location_key] = entry

    @property
    def locations(self) -> tuple[LocationConfig, ...]:
        """Locations discovered inside the fixture file."""
        return tuple(self._locations)

    def fetch(
        self,
        location: LocationConfig,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> RawWeatherPayload:
        """Return fixture payload matching the requested location key and optional date window."""
        norm_start, norm_end = validate_date_range(start_date, end_date)
        entry = self._by_key.get(location.location_key)
        if entry is None:
            raise ExtractionError(
                f"Location '{location.location_key}' not found in fixture '{self._path}'."
            )

        payload = entry
        if norm_start and norm_end:
            hourly = entry.get("hourly")
            if isinstance(hourly, dict) and isinstance(hourly.get("time"), list):
                times = hourly["time"]
                keep_indices = [
                    idx
                    for idx, raw_ts in enumerate(times)
                    if norm_start <= normalize_utc_timestamp(raw_ts)[1] <= norm_end
                ]
                filtered_hourly: dict[str, Any] = {}
                for key, series in hourly.items():
                    if isinstance(series, list) and len(series) == len(times):
                        filtered_hourly[key] = [series[i] for i in keep_indices]
                    else:
                        filtered_hourly[key] = series
                payload = {**entry, "hourly": filtered_hourly}

        return RawWeatherPayload(
            location=location,
            source_name=f"file:{self._path.name}",
            fetched_at=datetime.now(timezone.utc),
            payload=payload,
        )
