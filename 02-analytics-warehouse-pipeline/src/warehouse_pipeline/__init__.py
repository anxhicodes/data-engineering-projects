"""Bronze/Silver/Gold analytics warehouse pipeline package."""

from .bronze import BRONZE_FEEDS, compute_record_hash, ingest_bronze_feeds
from .config import WarehouseSettings
from .db import DatabaseManager
from .export import MART_QUERIES, MartExportResult, export_mart, query_mart_rows
from .gold import GoldBuildResult, build_gold_marts
from .pipeline import PipelineRunSummary, run_medallion_pipeline
from .quality import QualityCheckResult, QualityReport, run_quality_checks
from .silver import (
    SilverLoadResult,
    WatermarkAdvance,
    advance_watermarks,
    build_silver_layer,
    get_watermarks,
)

__version__ = "1.0.0"

__all__ = [
    "BRONZE_FEEDS",
    "DatabaseManager",
    "GoldBuildResult",
    "MART_QUERIES",
    "MartExportResult",
    "PipelineRunSummary",
    "QualityCheckResult",
    "QualityReport",
    "SilverLoadResult",
    "WarehouseSettings",
    "WatermarkAdvance",
    "__version__",
    "advance_watermarks",
    "build_gold_marts",
    "build_silver_layer",
    "compute_record_hash",
    "export_mart",
    "get_watermarks",
    "ingest_bronze_feeds",
    "query_mart_rows",
    "run_medallion_pipeline",
    "run_quality_checks",
]
