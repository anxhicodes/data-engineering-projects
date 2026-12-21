"""Bronze/Silver/Gold analytics warehouse pipeline package."""

from .bronze import BRONZE_FEEDS, compute_record_hash, ingest_bronze_feeds
from .config import WarehouseSettings
from .db import DatabaseManager
from .gold import GoldBuildResult, build_gold_marts
from .pipeline import PipelineRunSummary, run_medallion_pipeline
from .quality import QualityCheckResult, QualityReport, run_quality_checks
from .silver import SilverLoadResult, build_silver_layer

__version__ = "0.1.0"

__all__ = [
    "BRONZE_FEEDS",
    "DatabaseManager",
    "GoldBuildResult",
    "PipelineRunSummary",
    "QualityCheckResult",
    "QualityReport",
    "SilverLoadResult",
    "WarehouseSettings",
    "__version__",
    "build_gold_marts",
    "build_silver_layer",
    "compute_record_hash",
    "ingest_bronze_feeds",
    "run_medallion_pipeline",
    "run_quality_checks",
]
