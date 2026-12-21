"""End-to-end Bronze -> Silver -> Gold warehouse orchestrator with watermark and audit logging."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import uuid

from .bronze import ingest_bronze_feeds
from .db import DatabaseManager
from .gold import GoldBuildResult, build_gold_marts
from .quality import QualityReport, run_quality_checks
from .silver import (
    SilverLoadResult,
    advance_watermarks,
    build_silver_layer,
    get_watermarks,
    restore_watermarks,
)


@dataclass(frozen=True)
class PipelineRunSummary:
    """Complete execution summary across all Medallion layers and quality assertions."""

    run_id: str
    status: str
    incremental: bool
    bronze_inserted: dict[str, int]
    silver: SilverLoadResult
    gold: GoldBuildResult
    quality: QualityReport

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status,
            "incremental": self.incremental,
            "bronze_inserted": self.bronze_inserted,
            "silver": {
                "customers": self.silver.customers,
                "orders": self.silver.orders,
                "order_items": self.silver.order_items,
                "refunds": self.silver.refunds,
                "rejected": self.silver.rejected,
                "scd2_versions_written": self.silver.scd2_versions_written,
            },
            "gold": {
                "daily_revenue_rows": self.gold.daily_revenue_rows,
                "customer_ltv_rows": self.gold.customer_ltv_rows,
                "category_performance_rows": self.gold.category_performance_rows,
            },
            "quality": {
                "all_passed": self.quality.all_passed,
                "passed_count": self.quality.passed_count,
                "total_checks": len(self.quality.checks),
                "checks": [check.to_dict() for check in self.quality.checks],
            },
        }


def run_medallion_pipeline(
    db: DatabaseManager,
    *,
    input_dir: str | Path,
    incremental: bool = True,
    fail_on_quality: bool = True,
) -> PipelineRunSummary:
    """Execute schema init, Bronze ingestion, Silver cleaning, Gold marts, and quality checks."""
    db.init_schema()
    run_id = f"run-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    started_at = datetime.now(timezone.utc).isoformat()
    previous_watermarks = get_watermarks(db)

    with db.connect() as conn:
        db.execute(
            conn,
            """
            INSERT INTO warehouse_runs (run_id, started_at, status, source_dir)
            VALUES (?, ?, 'running', ?)
            """,
            (run_id, started_at, str(input_dir)),
        )

    try:
        bronze_counts = ingest_bronze_feeds(db, input_dir)
        silver_result = build_silver_layer(
            db,
            run_id=run_id,
            incremental=incremental,
            update_watermarks=False,
        )
        gold_result = build_gold_marts(db)

        if incremental:
            advance_watermarks(db, run_id=run_id, advances=silver_result.watermark_advances)
        else:
            restore_watermarks(db, {})
            advance_watermarks(db, run_id=run_id, advances=silver_result.watermark_advances)

        quality_report = run_quality_checks(db, run_id=run_id)
        if not quality_report.all_passed and fail_on_quality:
            restore_watermarks(db, previous_watermarks)

        status = "succeeded" if quality_report.all_passed else "failed_quality"
        finished_at = datetime.now(timezone.utc).isoformat()

        with db.connect() as conn:
            db.execute(
                conn,
                """
                UPDATE warehouse_runs
                SET finished_at = ?,
                    status = ?,
                    bronze_rows = ?,
                    silver_rows = ?,
                    rejected_rows = ?,
                    gold_rows = ?,
                    quality_passed = ?
                WHERE run_id = ?
                """,
                (
                    finished_at,
                    status,
                    sum(bronze_counts.values()),
                    silver_result.total_valid,
                    silver_result.rejected,
                    gold_result.total_rows,
                    1 if quality_report.all_passed else 0,
                    run_id,
                ),
            )
    except Exception as exc:
        restore_watermarks(db, previous_watermarks)
        finished_at = datetime.now(timezone.utc).isoformat()
        with db.connect() as conn:
            db.execute(
                conn,
                """
                UPDATE warehouse_runs
                SET finished_at = ?, status = 'failed', error_message = ?
                WHERE run_id = ?
                """,
                (finished_at, str(exc), run_id),
            )
        raise

    summary = PipelineRunSummary(
        run_id=run_id,
        status=status,
        incremental=incremental,
        bronze_inserted=bronze_counts,
        silver=silver_result,
        gold=gold_result,
        quality=quality_report,
    )
    if fail_on_quality and not quality_report.all_passed:
        raise RuntimeError(f"Warehouse quality gate failed for {run_id}.")
    return summary
