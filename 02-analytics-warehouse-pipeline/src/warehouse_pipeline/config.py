"""Configuration settings for the analytics warehouse pipeline."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path


@dataclass(frozen=True)
class WarehouseSettings:
    """Runtime configuration resolved from environment variables or defaults."""

    database_url: str = "sqlite:///data/analytics_warehouse.db"
    log_level: str = "INFO"

    @property
    def backend(self) -> str:
        """Return normalized database backend identifier ('sqlite' or 'postgres')."""
        lowered = self.database_url.lower()
        if lowered.startswith("postgresql://") or lowered.startswith("postgres://"):
            return "postgres"
        return "sqlite"

    @property
    def sqlite_path(self) -> Path:
        """Extract local filesystem path for SQLite database URLs."""
        if self.database_url == ":memory:" or self.database_url == "sqlite:///:memory:":
            return Path(":memory:")
        if self.database_url.startswith("sqlite:///"):
            return Path(self.database_url.removeprefix("sqlite:///"))
        return Path(self.database_url)

    @classmethod
    def from_env(cls, *, database_url: str | None = None) -> WarehouseSettings:
        """Construct settings from explicit override or environment variables."""
        resolved_url = (
            database_url
            or os.getenv("WAREHOUSE_DATABASE_URL")
            or os.getenv("TEST_DATABASE_URL")
            or "sqlite:///data/analytics_warehouse.db"
        )
        return cls(
            database_url=resolved_url,
            log_level=os.getenv("WAREHOUSE_LOG_LEVEL", "INFO").upper(),
        )
