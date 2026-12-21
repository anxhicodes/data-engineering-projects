"""Schema validation, normalization, and feature enrichment for weather records."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
from typing import Any

from .models import HourlyWeatherRecord, RawWeatherPayload, SchemaValidationError

_REQUIRED_HOURLY_ARRAYS = (
    "time",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
)

WMO_WEATHER_CODES: dict[int, str] = {
    0: "Clear sky",
    1: "Mainly clear",
    2: "Partly cloudy",
    3: "Overcast",
    45: "Fog",
    48: "Depositing rime fog",
    51: "Light drizzle",
    53: "Moderate drizzle",
    55: "Dense drizzle",
    61: "Slight rain",
    63: "Moderate rain",
    65: "Heavy rain",
    71: "Slight snow",
    73: "Moderate snow",
    75: "Heavy snow",
    80: "Rain showers",
    81: "Moderate rain showers",
    82: "Violent rain showers",
    95: "Thunderstorm",
}


def normalize_utc_timestamp(raw_timestamp: Any) -> tuple[str, str]:
    """Parse an ISO-8601 timestamp into UTC ISO format and YYYY-MM-DD date."""
    if not isinstance(raw_timestamp, str) or not raw_timestamp.strip():
        raise SchemaValidationError(f"Invalid timestamp value: {raw_timestamp!r}")
    cleaned = raw_timestamp.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise SchemaValidationError(f"Unparseable ISO-8601 timestamp: {raw_timestamp!r}") from exc

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)

    return parsed.strftime("%Y-%m-%dT%H:%M:%SZ"), parsed.strftime("%Y-%m-%d")


def classify_comfort_band(temperature_c: float, wind_speed_kmh: float) -> str:
    """Derive a human-readable thermal comfort classification."""
    if temperature_c <= 0.0:
        return "freezing"
    if temperature_c < 10.0:
        return "cold_breezy" if wind_speed_kmh >= 20.0 else "cool"
    if temperature_c <= 22.0:
        return "mild"
    if temperature_c <= 30.0:
        return "warm"
    return "hot"


def _validate_float(value: Any, *, field: str, min_val: float, max_val: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SchemaValidationError(f"Field '{field}' must be numeric, got {value!r}.")
    num = round(float(value), 2)
    if num < min_val or num > max_val:
        raise SchemaValidationError(
            f"Field '{field}' value {num} outside physical range [{min_val}, {max_val}]."
        )
    return num


def _validate_int(value: Any, *, field: str, min_val: int, max_val: int) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SchemaValidationError(f"Field '{field}' must be numeric, got {value!r}.")
    num = int(round(float(value)))
    if num < min_val or num > max_val:
        raise SchemaValidationError(
            f"Field '{field}' value {num} outside valid range [{min_val}, {max_val}]."
        )
    return num


def compute_record_hash(
    *,
    location_key: str,
    observed_at: str,
    temperature_c: float,
    relative_humidity_pct: int,
    precipitation_mm: float,
    wind_speed_kmh: float,
    weather_code: int,
) -> str:
    """Compute a deterministic SHA-256 fingerprint for change detection."""
    canonical = (
        f"{location_key}|{observed_at}|{temperature_c:.2f}|"
        f"{relative_humidity_pct}|{precipitation_mm:.2f}|{wind_speed_kmh:.2f}|{weather_code}"
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def transform_weather_payload(raw: RawWeatherPayload) -> list[HourlyWeatherRecord]:
    """Validate and transform a RawWeatherPayload into normalized hourly records."""
    hourly = raw.payload.get("hourly")
    if not isinstance(hourly, dict):
        raise SchemaValidationError("Payload missing required 'hourly' object.")

    lengths: dict[str, int] = {}
    for field in _REQUIRED_HOURLY_ARRAYS:
        series = hourly.get(field)
        if not isinstance(series, list):
            raise SchemaValidationError(f"Hourly payload missing list field '{field}'.")
        lengths[field] = len(series)

    unique_lengths = set(lengths.values())
    if len(unique_lengths) != 1:
        raise SchemaValidationError(f"Mismatched hourly array lengths: {lengths}")

    row_count = unique_lengths.pop()
    if row_count == 0:
        return []

    records: list[HourlyWeatherRecord] = []
    seen_timestamps: set[str] = set()

    for idx in range(row_count):
        observed_at, observed_date = normalize_utc_timestamp(hourly["time"][idx])
        if observed_at in seen_timestamps:
            continue
        seen_timestamps.add(observed_at)

        temp_c = _validate_float(
            hourly["temperature_2m"][idx],
            field="temperature_2m",
            min_val=-90.0,
            max_val=60.0,
        )
        humidity = _validate_int(
            hourly["relative_humidity_2m"][idx],
            field="relative_humidity_2m",
            min_val=0,
            max_val=100,
        )
        precip_mm = _validate_float(
            hourly["precipitation"][idx],
            field="precipitation",
            min_val=0.0,
            max_val=500.0,
        )
        wind_kmh = _validate_float(
            hourly["wind_speed_10m"][idx],
            field="wind_speed_10m",
            min_val=0.0,
            max_val=400.0,
        )
        code = _validate_int(
            hourly["weather_code"][idx],
            field="weather_code",
            min_val=0,
            max_val=99,
        )
        condition = WMO_WEATHER_CODES.get(code, f"WMO code {code}")
        comfort = classify_comfort_band(temp_c, wind_kmh)
        rec_hash = compute_record_hash(
            location_key=raw.location.location_key,
            observed_at=observed_at,
            temperature_c=temp_c,
            relative_humidity_pct=humidity,
            precipitation_mm=precip_mm,
            wind_speed_kmh=wind_kmh,
            weather_code=code,
        )
        records.append(
            HourlyWeatherRecord(
                location_key=raw.location.location_key,
                observed_at=observed_at,
                observed_date=observed_date,
                temperature_c=temp_c,
                relative_humidity_pct=humidity,
                precipitation_mm=precip_mm,
                wind_speed_kmh=wind_kmh,
                weather_code=code,
                weather_condition=condition,
                comfort_band=comfort,
                record_hash=rec_hash,
            )
        )

    return records
