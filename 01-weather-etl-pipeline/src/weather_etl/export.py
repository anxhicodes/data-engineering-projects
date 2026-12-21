"""Analytics export utilities supporting UTF-8 CSV and structured JSON outputs."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

from .config import validate_date_range
from .load import WeatherRepository
from .models import ExportResult

_DAILY_COLUMNS = (
    "location_key",
    "city",
    "country_code",
    "observed_date",
    "observations",
    "min_temp_c",
    "avg_temp_c",
    "max_temp_c",
    "total_precip_mm",
    "avg_humidity_pct",
    "max_wind_speed_kmh",
)

_HOURLY_COLUMNS = (
    "location_key",
    "city",
    "country_code",
    "observed_at",
    "observed_date",
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "wind_speed_kmh",
    "weather_code",
    "weather_condition",
    "comfort_band",
    "record_hash",
    "ingested_at",
)


def _normalize_row(row: dict[str, Any]) -> dict[str, Any]:
    """Convert database numeric types (e.g. Decimal) to JSON/CSV-safe primitives."""
    normalized: dict[str, Any] = {}
    for key, value in row.items():
        if hasattr(value, "__float__") and not isinstance(value, (int, float, bool)):
            normalized[key] = float(value)
        else:
            normalized[key] = value
    return normalized


def export_analytics(
    repository: WeatherRepository,
    *,
    output_path: str | Path,
    fmt: str = "csv",
    dataset: str = "daily",
    location_key: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
) -> ExportResult:
    """Export daily aggregations or hourly observations to CSV or JSON."""
    fmt_clean = fmt.strip().lower()
    dataset_clean = dataset.strip().lower()
    if fmt_clean not in {"csv", "json"}:
        raise ValueError(f"Unsupported export format '{fmt}'. Expected 'csv' or 'json'.")
    if dataset_clean not in {"daily", "hourly"}:
        raise ValueError(f"Unsupported export dataset '{dataset}'. Expected 'daily' or 'hourly'.")

    norm_start, norm_end = validate_date_range(start_date, end_date)
    if dataset_clean == "daily":
        raw_rows = repository.get_daily_summary(
            location_key=location_key,
            start_date=norm_start,
            end_date=norm_end,
        )
        columns = _DAILY_COLUMNS
    else:
        raw_rows = repository.get_hourly_observations(
            location_key=location_key,
            start_date=norm_start,
            end_date=norm_end,
        )
        columns = _HOURLY_COLUMNS

    rows = [_normalize_row(row) for row in raw_rows]
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)

    if fmt_clean == "csv":
        with target.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(columns))
            writer.writeheader()
            for row in rows:
                writer.writerow({col: row.get(col) for col in columns})
    else:
        payload = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "dataset": dataset_clean,
            "filters": {
                "location_key": location_key,
                "start_date": norm_start,
                "end_date": norm_end,
            },
            "row_count": len(rows),
            "rows": rows,
        }
        target.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    return ExportResult(
        output_path=str(target),
        fmt=fmt_clean,
        dataset=dataset_clean,
        row_count=len(rows),
    )
