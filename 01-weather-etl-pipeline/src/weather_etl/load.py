"""Idempotent database storage layer supporting PostgreSQL (psycopg) and SQLite."""

from __future__ import annotations

from collections.abc import Iterable
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from typing import Any, Iterator

from .config import normalize_database_url
from .models import HourlyWeatherRecord, LocationConfig, RunStatus


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class WeatherRepository:
    """Transactional relational store for weather observations and ETL run logs."""

    def __init__(self, database_url: str) -> None:
        self.database_url = normalize_database_url(database_url)
        self.dialect = "postgresql" if self.database_url.startswith("postgresql://") else "sqlite"

    def _sql(self, query: str) -> str:
        """Adapt %s parameter placeholders to ? when running on SQLite."""
        return query.replace("%s", "?") if self.dialect == "sqlite" else query

    @contextmanager
    def _connection(self) -> Iterator[Any]:
        if self.dialect == "sqlite":
            db_target = self._resolve_sqlite_path(self.database_url)
            if db_target != ":memory:":
                Path(db_target).parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(db_target)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        else:
            try:
                import psycopg
                from psycopg.rows import dict_row
            except ImportError as exc:
                raise RuntimeError(
                    "PostgreSQL support requires 'psycopg[binary]'. "
                    "Install dependencies with: pip install -r requirements.txt"
                ) from exc

            conn = psycopg.connect(self.database_url, row_factory=dict_row)
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    @staticmethod
    def _resolve_sqlite_path(database_url: str) -> str:
        if database_url in {"sqlite://", "sqlite:///:memory:"}:
            return ":memory:"
        if database_url.startswith("sqlite:///"):
            return database_url.removeprefix("sqlite:///")
        raise ValueError(f"Unsupported database URL: {database_url}")

    def initialize_schema(self) -> None:
        """Create tables and indexes idempotently across PostgreSQL and SQLite."""
        statements = (
            """
            CREATE TABLE IF NOT EXISTS locations (
                location_key VARCHAR(64) PRIMARY KEY,
                city VARCHAR(120) NOT NULL,
                country_code VARCHAR(8) NOT NULL,
                latitude DOUBLE PRECISION NOT NULL,
                longitude DOUBLE PRECISION NOT NULL,
                updated_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS pipeline_runs (
                run_id VARCHAR(64) PRIMARY KEY,
                source_name VARCHAR(120) NOT NULL,
                status VARCHAR(32) NOT NULL,
                locations_processed INTEGER NOT NULL DEFAULT 0,
                records_extracted INTEGER NOT NULL DEFAULT 0,
                records_loaded INTEGER NOT NULL DEFAULT 0,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                error_summary TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS hourly_weather_observations (
                location_key VARCHAR(64) NOT NULL REFERENCES locations(location_key) ON DELETE CASCADE,
                observed_at VARCHAR(32) NOT NULL,
                observed_date VARCHAR(16) NOT NULL,
                temperature_c DOUBLE PRECISION NOT NULL,
                relative_humidity_pct INTEGER NOT NULL,
                precipitation_mm DOUBLE PRECISION NOT NULL,
                wind_speed_kmh DOUBLE PRECISION NOT NULL,
                weather_code INTEGER NOT NULL,
                weather_condition VARCHAR(80) NOT NULL,
                comfort_band VARCHAR(32) NOT NULL,
                record_hash VARCHAR(64) NOT NULL,
                ingested_at TEXT NOT NULL,
                PRIMARY KEY (location_key, observed_at)
            )
            """,
            """
            CREATE INDEX IF NOT EXISTS ix_weather_observed_date
            ON hourly_weather_observations (observed_date, location_key)
            """,
        )
        with self._connection() as conn:
            cur = conn.cursor()
            for stmt in statements:
                cur.execute(stmt)

    def record_run_start(self, *, run_id: str, source_name: str, started_at: datetime) -> None:
        query = self._sql(
            """
            INSERT INTO pipeline_runs (run_id, source_name, status, started_at)
            VALUES (%s, %s, %s, %s)
            """
        )
        with self._connection() as conn:
            conn.cursor().execute(
                query,
                (run_id, source_name, RunStatus.RUNNING.value, started_at.isoformat()),
            )

    def record_run_finish(
        self,
        *,
        run_id: str,
        status: RunStatus,
        locations_processed: int,
        records_extracted: int,
        records_loaded: int,
        finished_at: datetime,
        error_summary: str | None = None,
    ) -> None:
        query = self._sql(
            """
            UPDATE pipeline_runs
            SET status = %s,
                locations_processed = %s,
                records_extracted = %s,
                records_loaded = %s,
                finished_at = %s,
                error_summary = %s
            WHERE run_id = %s
            """
        )
        with self._connection() as conn:
            conn.cursor().execute(
                query,
                (
                    status.value,
                    locations_processed,
                    records_extracted,
                    records_loaded,
                    finished_at.isoformat(),
                    error_summary,
                    run_id,
                ),
            )

    def upsert_location(self, location: LocationConfig) -> None:
        query = self._sql(
            """
            INSERT INTO locations (
                location_key, city, country_code, latitude, longitude, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_key) DO UPDATE SET
                city = EXCLUDED.city,
                country_code = EXCLUDED.country_code,
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                updated_at = EXCLUDED.updated_at
            """
        )
        with self._connection() as conn:
            conn.cursor().execute(
                query,
                (
                    location.location_key,
                    location.city,
                    location.country_code,
                    location.latitude,
                    location.longitude,
                    _utc_iso(),
                ),
            )

    def upsert_observations(self, records: Iterable[HourlyWeatherRecord]) -> int:
        """Idempotently upsert hourly observations keyed by (location_key, observed_at)."""
        rows = list(records)
        if not rows:
            return 0

        ingested_at = _utc_iso()
        query = self._sql(
            """
            INSERT INTO hourly_weather_observations (
                location_key,
                observed_at,
                observed_date,
                temperature_c,
                relative_humidity_pct,
                precipitation_mm,
                wind_speed_kmh,
                weather_code,
                weather_condition,
                comfort_band,
                record_hash,
                ingested_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_key, observed_at) DO UPDATE SET
                observed_date = EXCLUDED.observed_date,
                temperature_c = EXCLUDED.temperature_c,
                relative_humidity_pct = EXCLUDED.relative_humidity_pct,
                precipitation_mm = EXCLUDED.precipitation_mm,
                wind_speed_kmh = EXCLUDED.wind_speed_kmh,
                weather_code = EXCLUDED.weather_code,
                weather_condition = EXCLUDED.weather_condition,
                comfort_band = EXCLUDED.comfort_band,
                record_hash = EXCLUDED.record_hash,
                ingested_at = EXCLUDED.ingested_at
            """
        )
        params = [
            (
                rec.location_key,
                rec.observed_at,
                rec.observed_date,
                rec.temperature_c,
                rec.relative_humidity_pct,
                rec.precipitation_mm,
                rec.wind_speed_kmh,
                rec.weather_code,
                rec.weather_condition,
                rec.comfort_band,
                rec.record_hash,
                ingested_at,
            )
            for rec in rows
        ]
        with self._connection() as conn:
            conn.cursor().executemany(query, params)
        return len(rows)

    def get_daily_summary(self, *, location_key: str | None = None) -> list[dict[str, Any]]:
        """Aggregate min/avg/max temperature and total precipitation by location and date."""
        where_clause = "WHERE o.location_key = %s" if location_key else ""
        query = self._sql(
            f"""
            SELECT
                o.location_key,
                l.city,
                l.country_code,
                o.observed_date,
                COUNT(*) AS observations,
                ROUND(CAST(MIN(o.temperature_c) AS NUMERIC), 2) AS min_temp_c,
                ROUND(CAST(AVG(o.temperature_c) AS NUMERIC), 2) AS avg_temp_c,
                ROUND(CAST(MAX(o.temperature_c) AS NUMERIC), 2) AS max_temp_c,
                ROUND(CAST(SUM(o.precipitation_mm) AS NUMERIC), 2) AS total_precip_mm
            FROM hourly_weather_observations o
            JOIN locations l ON l.location_key = o.location_key
            {where_clause}
            GROUP BY o.location_key, l.city, l.country_code, o.observed_date
            ORDER BY o.observed_date DESC, o.location_key ASC
            """
        )
        # SQLite does not require CAST(... AS NUMERIC) and ROUND(float, 2) works directly
        if self.dialect == "sqlite":
            query = query.replace("CAST(", "").replace(" AS NUMERIC)", "")

        with self._connection() as conn:
            cur = conn.cursor()
            if location_key:
                cur.execute(query, (location_key,))
            else:
                cur.execute(query)
            return [dict(row) for row in cur.fetchall()]

    def list_recent_runs(self, limit: int = 10) -> list[dict[str, Any]]:
        """Return recent ETL pipeline runs ordered newest first."""
        query = self._sql(
            """
            SELECT run_id, source_name, status, locations_processed,
                   records_extracted, records_loaded, started_at, finished_at, error_summary
            FROM pipeline_runs
            ORDER BY started_at DESC
            LIMIT %s
            """
        )
        with self._connection() as conn:
            cur = conn.cursor()
            cur.execute(query, (limit,))
            return [dict(row) for row in cur.fetchall()]

    def count_observations(self) -> int:
        """Return total number of stored hourly weather observations."""
        with self._connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) AS cnt FROM hourly_weather_observations")
            row = cur.fetchone()
            return int(row["cnt"] if isinstance(row, dict) else row[0])
