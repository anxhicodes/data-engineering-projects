"""Weather ETL pipeline package."""

from .config import DEFAULT_LOCATIONS, Settings
from .extract import ExtractionError, FileWeatherSource, OpenMeteoClient
from .load import WeatherRepository
from .models import (
    HourlyWeatherRecord,
    LocationConfig,
    PipelineRunSummary,
    RunStatus,
    SchemaValidationError,
)
from .pipeline import WeatherETLPipeline
from .transform import transform_weather_payload

__version__ = "0.1.0"

__all__ = [
    "DEFAULT_LOCATIONS",
    "ExtractionError",
    "FileWeatherSource",
    "HourlyWeatherRecord",
    "LocationConfig",
    "OpenMeteoClient",
    "PipelineRunSummary",
    "RunStatus",
    "SchemaValidationError",
    "Settings",
    "WeatherETLPipeline",
    "WeatherRepository",
    "__version__",
    "transform_weather_payload",
]
