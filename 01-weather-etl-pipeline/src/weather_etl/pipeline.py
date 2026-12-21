"""Orchestration layer coordinating Extract -> Transform -> Load with observability."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
import inspect
import logging
import time
import uuid

from .config import DEFAULT_LOCATIONS, validate_date_range
from .extract import ExtractionError, WeatherSource
from .load import WeatherRepository
from .models import (
    LocationConfig,
    LocationLoadResult,
    PipelineRunSummary,
    RunStatus,
    SchemaValidationError,
)
from .transform import transform_weather_payload


class WeatherETLPipeline:
    """Executes idempotent weather ingestion runs with per-location fault isolation."""

    def __init__(
        self,
        *,
        source: WeatherSource,
        repository: WeatherRepository,
        logger: logging.Logger | None = None,
    ) -> None:
        self._source = source
        self._repository = repository
        self._logger = logger or logging.getLogger("weather_etl")

    def _supports_date_range(self) -> bool:
        params = inspect.signature(self._source.fetch).parameters
        return "start_date" in params and "end_date" in params

    def run(
        self,
        locations: Sequence[LocationConfig] | None = None,
        *,
        source_name: str = "open-meteo",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> PipelineRunSummary:
        """Run Extract -> Transform -> Load across configured locations."""
        target_locations = tuple(locations) if locations is not None else DEFAULT_LOCATIONS
        if not target_locations:
            raise ValueError("At least one location must be provided for an ETL run.")

        norm_start, norm_end = validate_date_range(start_date, end_date)
        effective_source = (
            f"{source_name}:{norm_start}..{norm_end}"
            if norm_start and norm_end
            else source_name
        )

        run_id = uuid.uuid4().hex[:12]
        started_at = datetime.now(timezone.utc)
        self._repository.initialize_schema()
        self._repository.record_run_start(
            run_id=run_id,
            source_name=effective_source,
            started_at=started_at,
        )
        self._logger.info(
            "Pipeline run started",
            extra={
                "run_id": run_id,
                "stage": "orchestrator",
                "event": "run_started",
            },
        )

        results: list[LocationLoadResult] = []
        total_extracted = 0
        total_loaded = 0
        errors: list[str] = []

        for location in target_locations:
            loc_start = time.monotonic()
            try:
                if norm_start and norm_end and self._supports_date_range():
                    raw_payload = self._source.fetch(
                        location,
                        start_date=norm_start,
                        end_date=norm_end,
                    )
                else:
                    raw_payload = self._source.fetch(location)
                records = transform_weather_payload(raw_payload)
                if norm_start and norm_end:
                    records = [
                        rec for rec in records if norm_start <= rec.observed_date <= norm_end
                    ]
                self._repository.upsert_location(location)
                loaded = self._repository.upsert_observations(records)
                duration_ms = round((time.monotonic() - loc_start) * 1000, 2)

                total_extracted += len(records)
                total_loaded += loaded
                results.append(
                    LocationLoadResult(
                        location_key=location.location_key,
                        extracted_records=len(records),
                        valid_records=len(records),
                        upserted_records=loaded,
                        status="succeeded",
                    )
                )
                self._logger.info(
                    "Location ETL completed",
                    extra={
                        "run_id": run_id,
                        "stage": "load",
                        "event": "location_succeeded",
                        "location_key": location.location_key,
                        "records_count": loaded,
                        "duration_ms": duration_ms,
                    },
                )
            except (ExtractionError, SchemaValidationError, ValueError) as exc:
                duration_ms = round((time.monotonic() - loc_start) * 1000, 2)
                err_text = str(exc)
                errors.append(f"{location.location_key}: {err_text}")
                results.append(
                    LocationLoadResult(
                        location_key=location.location_key,
                        extracted_records=0,
                        valid_records=0,
                        upserted_records=0,
                        status="failed",
                        error_message=err_text,
                    )
                )
                self._logger.error(
                    f"Location ETL failed: {err_text}",
                    extra={
                        "run_id": run_id,
                        "stage": "etl",
                        "event": "location_failed",
                        "location_key": location.location_key,
                        "duration_ms": duration_ms,
                    },
                )

        if not errors:
            run_status = RunStatus.SUCCEEDED
        elif total_loaded > 0:
            run_status = RunStatus.PARTIAL
        else:
            run_status = RunStatus.FAILED

        finished_at = datetime.now(timezone.utc)
        error_summary = "; ".join(errors) if errors else None
        self._repository.record_run_finish(
            run_id=run_id,
            status=run_status,
            locations_processed=len(target_locations),
            records_extracted=total_extracted,
            records_loaded=total_loaded,
            finished_at=finished_at,
            error_summary=error_summary,
        )
        self._logger.info(
            f"Pipeline run finished with status '{run_status.value}'",
            extra={
                "run_id": run_id,
                "stage": "orchestrator",
                "event": "run_finished",
                "records_count": total_loaded,
            },
        )
        return PipelineRunSummary(
            run_id=run_id,
            status=run_status,
            started_at=started_at,
            finished_at=finished_at,
            locations_processed=len(target_locations),
            records_extracted=total_extracted,
            records_loaded=total_loaded,
            location_results=tuple(results),
        )
