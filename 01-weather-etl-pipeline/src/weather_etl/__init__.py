"""Weather ETL pipeline package."""

from .config import DEFAULT_LOCATIONS, Settings, validate_date_range
from .export import export_analytics
from .extract import ExtractionError, FileWeatherSource, OpenMeteoClient
from .load import WeatherRepository
from .models import (
    ExportResult,
    HourlyWeatherRecord,
    LocationConfig,
    PipelineRunSummary,
    QualityCheckResult,
    QualityReport,
    QualityStatus,
    RunStatus,
    SchemaValidationError,
)
from .pipeline import WeatherETLPipeline
from .quality import run_quality_checks
from .transform import transform_weather_payload

__version__ = "1.0.0"

__all__ = [
    "DEFAULT_LOCATIONS",
    "ExportResult",
    "ExtractionError",
    "FileWeatherSource",
    "HourlyWeatherRecord",
    "LocationConfig",
    "OpenMeteoClient",
    "PipelineRunSummary",
    "QualityCheckResult",
    "QualityReport",
    "QualityStatus",
    "RunStatus",
    "SchemaValidationError",
    "Settings",
    "WeatherETLPipeline",
    "WeatherRepository",
    "__version__",
    "export_analytics",
    "run_quality_checks",
    "transform_weather_payload",
    "validate_date_range",
]
