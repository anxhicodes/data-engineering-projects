"""Data-freshness, continuity, integrity, and anomaly quality checks."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from typing import Any
import uuid

from .load import WeatherRepository
from .models import QualityCheckResult, QualityReport, QualityStatus
from .transform import compute_record_hash


def _parse_utc(raw_timestamp: str) -> datetime:
    cleaned = raw_timestamp.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    parsed = datetime.fromisoformat(cleaned)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def run_quality_checks(
    repository: WeatherRepository,
    *,
    location_key: str | None = None,
    max_age_hours: float = 48.0,
    max_hourly_temp_jump_c: float = 15.0,
    reference_time: datetime | None = None,
    persist: bool = True,
) -> QualityReport:
    """Evaluate freshness, hourly continuity, hash integrity, and physical anomalies."""
    if max_age_hours <= 0:
        raise ValueError("max_age_hours must be greater than zero.")
    if max_hourly_temp_jump_c <= 0:
        raise ValueError("max_hourly_temp_jump_c must be greater than zero.")

    checked_at = datetime.now(timezone.utc)
    ref_time = (
        reference_time.astimezone(timezone.utc)
        if reference_time is not None
        else checked_at
    )
    rows = repository.get_hourly_observations(location_key=location_key)
    checks: list[QualityCheckResult] = []

    if not rows:
        checks.append(
            QualityCheckResult(
                check_name="dataset_non_empty",
                status=QualityStatus.FAILED,
                location_key=location_key,
                message="No weather observations found for quality evaluation.",
                metric_value=0,
            )
        )
        report = QualityReport(
            check_id=uuid.uuid4().hex[:12],
            checked_at=checked_at,
            overall_status=QualityStatus.FAILED,
            observations_inspected=0,
            checks=tuple(checks),
        )
        if persist:
            repository.record_quality_report(report)
        return report

    checks.append(
        QualityCheckResult(
            check_name="dataset_non_empty",
            status=QualityStatus.PASSED,
            location_key=location_key,
            message=f"Found {len(rows)} hourly observation(s).",
            metric_value=len(rows),
        )
    )

    by_location: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_location[str(row["location_key"])].append(row)

    for loc_key in sorted(by_location):
        loc_rows = sorted(by_location[loc_key], key=lambda item: str(item["observed_at"]))
        timestamps = [_parse_utc(str(item["observed_at"])) for item in loc_rows]

        # 1. Freshness check
        latest_ts = timestamps[-1]
        age_hours = round((ref_time - latest_ts).total_seconds() / 3600.0, 2)
        freshness_status = (
            QualityStatus.PASSED if age_hours <= max_age_hours else QualityStatus.FAILED
        )
        checks.append(
            QualityCheckResult(
                check_name="data_freshness",
                status=freshness_status,
                location_key=loc_key,
                message=(
                    f"Latest observation at {latest_ts.strftime('%Y-%m-%dT%H:%M:%SZ')} "
                    f"is {age_hours}h old (threshold: {max_age_hours}h)."
                ),
                metric_value=age_hours,
            )
        )

        # 2. Hourly continuity check
        gap_hours = 0
        for idx in range(1, len(timestamps)):
            delta_h = (timestamps[idx] - timestamps[idx - 1]).total_seconds() / 3600.0
            if delta_h > 1.0:
                gap_hours += int(round(delta_h)) - 1

        checks.append(
            QualityCheckResult(
                check_name="hourly_continuity",
                status=QualityStatus.PASSED if gap_hours == 0 else QualityStatus.WARN,
                location_key=loc_key,
                message=(
                    "Continuous hourly time series with zero gaps."
                    if gap_hours == 0
                    else f"Detected {gap_hours} missing hour(s) across observation sequence."
                ),
                metric_value=gap_hours,
            )
        )

        # 3. Temperature step-change anomaly check
        max_jump = 0.0
        for idx in range(1, len(loc_rows)):
            delta_h = (timestamps[idx] - timestamps[idx - 1]).total_seconds() / 3600.0
            if delta_h <= 1.5:
                jump = abs(float(loc_rows[idx]["temperature_c"]) - float(loc_rows[idx - 1]["temperature_c"]))
                if jump > max_jump:
                    max_jump = round(jump, 2)

        jump_status = (
            QualityStatus.PASSED
            if max_jump <= max_hourly_temp_jump_c
            else QualityStatus.FAILED
        )
        checks.append(
            QualityCheckResult(
                check_name="temperature_jump_anomaly",
                status=jump_status,
                location_key=loc_key,
                message=(
                    f"Max hourly temperature delta is {max_jump}°C "
                    f"(limit: {max_hourly_temp_jump_c}°C)."
                ),
                metric_value=max_jump,
            )
        )

        # 4. Extreme weather spike & hash integrity checks
        extreme_events = sum(
            1
            for item in loc_rows
            if float(item["precipitation_mm"]) >= 100.0
            or float(item["wind_speed_kmh"]) >= 120.0
            or float(item["temperature_c"]) < -50.0
            or float(item["temperature_c"]) > 50.0
        )
        checks.append(
            QualityCheckResult(
                check_name="extreme_weather_anomaly",
                status=QualityStatus.PASSED if extreme_events == 0 else QualityStatus.WARN,
                location_key=loc_key,
                message=(
                    "No extreme weather threshold anomalies observed."
                    if extreme_events == 0
                    else f"Observed {extreme_events} extreme weather reading(s)."
                ),
                metric_value=extreme_events,
            )
        )

        hash_mismatches = 0
        for item in loc_rows:
            expected_hash = compute_record_hash(
                location_key=str(item["location_key"]),
                observed_at=str(item["observed_at"]),
                temperature_c=float(item["temperature_c"]),
                relative_humidity_pct=int(item["relative_humidity_pct"]),
                precipitation_mm=float(item["precipitation_mm"]),
                wind_speed_kmh=float(item["wind_speed_kmh"]),
                weather_code=int(item["weather_code"]),
            )
            if expected_hash != str(item["record_hash"]):
                hash_mismatches += 1

        checks.append(
            QualityCheckResult(
                check_name="record_hash_integrity",
                status=QualityStatus.PASSED if hash_mismatches == 0 else QualityStatus.FAILED,
                location_key=loc_key,
                message=(
                    "All record hashes match normalized payload values."
                    if hash_mismatches == 0
                    else f"Detected {hash_mismatches} record hash mismatch(es)."
                ),
                metric_value=hash_mismatches,
            )
        )

    statuses = {c.status for c in checks}
    if QualityStatus.FAILED in statuses:
        overall = QualityStatus.FAILED
    elif QualityStatus.WARN in statuses:
        overall = QualityStatus.WARN
    else:
        overall = QualityStatus.PASSED

    report = QualityReport(
        check_id=uuid.uuid4().hex[:12],
        checked_at=checked_at,
        overall_status=overall,
        observations_inspected=len(rows),
        checks=tuple(checks),
    )
    if persist:
        repository.record_quality_report(report)
    return report
