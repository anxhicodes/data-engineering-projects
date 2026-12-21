"""Database abstraction supporting SQLite and PostgreSQL 16 Medallion tables."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
import sqlite3
from typing import Any

from .config import WarehouseSettings


def adapt_sql(sql: str, backend: str) -> str:
    """Convert `?` parameter placeholders to `%s` when executing against PostgreSQL."""
    if backend == "postgres":
        return sql.replace("?", "%s")
    return sql


class DatabaseManager:
    """Manages connections, transactions, and Medallion DDL across SQLite and PostgreSQL."""

    def __init__(self, settings: WarehouseSettings | None = None) -> None:
        self.settings = settings or WarehouseSettings.from_env()
        self.backend = self.settings.backend

    @contextmanager
    def connect(self) -> Iterator[Any]:
        """Yield a database connection and commit/rollback cleanly on exit."""
        if self.backend == "postgres":
            try:
                import psycopg
                from psycopg.rows import dict_row
            except ImportError as exc:
                raise RuntimeError(
                    "psycopg is required for PostgreSQL URLs. Install with `pip install -r requirements.txt`."
                ) from exc
            conn = psycopg.connect(self.settings.database_url, row_factory=dict_row)
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        else:
            db_path = self.settings.sqlite_path
            if str(db_path) != ":memory:":
                db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(db_path))
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON;")
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def execute(self, conn: Any, sql: str, params: Sequence[Any] = ()) -> Any:
        """Execute a single parameterized SQL statement."""
        adapted = adapt_sql(sql, self.backend)
        if self.backend == "postgres":
            cur = conn.cursor()
            cur.execute(adapted, tuple(params))
            return cur
        return conn.execute(adapted, tuple(params))

    def fetch_all(self, conn: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        """Execute a SELECT query and return rows as plain dictionaries."""
        cur = self.execute(conn, sql, params)
        rows = cur.fetchall()
        return [dict(row) for row in rows]

    def fetch_one(self, conn: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        """Execute a SELECT query and return the first row as a dictionary or None."""
        cur = self.execute(conn, sql, params)
        row = cur.fetchone()
        return dict(row) if row is not None else None

    def init_schema(self) -> None:
        """Create Bronze, Silver, Gold, and audit tables idempotently."""
        auto_pk = (
            "BIGSERIAL PRIMARY KEY"
            if self.backend == "postgres"
            else "INTEGER PRIMARY KEY AUTOINCREMENT"
        )
        statements = [
            f"""
            CREATE TABLE IF NOT EXISTS warehouse_runs (
                id {auto_pk},
                run_id TEXT NOT NULL UNIQUE,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                status TEXT NOT NULL,
                source_dir TEXT NOT NULL,
                bronze_rows INTEGER NOT NULL DEFAULT 0,
                silver_rows INTEGER NOT NULL DEFAULT 0,
                rejected_rows INTEGER NOT NULL DEFAULT 0,
                gold_rows INTEGER NOT NULL DEFAULT 0,
                quality_passed INTEGER NOT NULL DEFAULT 0,
                error_message TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS bronze_customers (
                record_hash TEXT PRIMARY KEY,
                customer_id TEXT,
                email TEXT,
                full_name TEXT,
                country TEXT,
                signup_date TEXT,
                segment_hint TEXT,
                updated_at TEXT,
                source_file TEXT NOT NULL,
                ingested_at TEXT NOT NULL,
                raw_payload TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS bronze_orders (
                record_hash TEXT PRIMARY KEY,
                order_id TEXT,
                customer_id TEXT,
                order_timestamp TEXT,
                status TEXT,
                currency TEXT,
                gross_amount TEXT,
                discount_amount TEXT,
                source_file TEXT NOT NULL,
                ingested_at TEXT NOT NULL,
                raw_payload TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS bronze_order_items (
                record_hash TEXT PRIMARY KEY,
                order_item_id TEXT,
                order_id TEXT,
                sku TEXT,
                product_name TEXT,
                category TEXT,
                quantity TEXT,
                unit_price TEXT,
                source_file TEXT NOT NULL,
                ingested_at TEXT NOT NULL,
                raw_payload TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS bronze_refunds (
                record_hash TEXT PRIMARY KEY,
                refund_id TEXT,
                order_id TEXT,
                refund_timestamp TEXT,
                refund_amount TEXT,
                reason TEXT,
                source_file TEXT NOT NULL,
                ingested_at TEXT NOT NULL,
                raw_payload TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS silver_customers (
                customer_id TEXT PRIMARY KEY,
                email TEXT NOT NULL,
                full_name TEXT NOT NULL,
                country TEXT NOT NULL,
                signup_date TEXT NOT NULL,
                segment_hint TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                record_hash TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS silver_customer_history (
                history_id {auto_pk},
                customer_id TEXT NOT NULL,
                email TEXT NOT NULL,
                full_name TEXT NOT NULL,
                country TEXT NOT NULL,
                signup_date TEXT NOT NULL,
                segment_hint TEXT NOT NULL,
                attribute_hash TEXT NOT NULL,
                valid_from TEXT NOT NULL,
                valid_to TEXT,
                is_current INTEGER NOT NULL,
                run_id TEXT NOT NULL,
                record_hash TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS warehouse_watermarks (
                entity_name TEXT PRIMARY KEY,
                last_ingested_at TEXT NOT NULL,
                last_event_timestamp TEXT NOT NULL,
                last_run_id TEXT NOT NULL,
                records_processed INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS silver_orders (
                order_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                order_date TEXT NOT NULL,
                order_timestamp TEXT NOT NULL,
                status TEXT NOT NULL,
                currency TEXT NOT NULL,
                gross_amount_cents INTEGER NOT NULL,
                discount_cents INTEGER NOT NULL,
                net_before_refund_cents INTEGER NOT NULL,
                record_hash TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS silver_order_items (
                order_item_id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                sku TEXT NOT NULL,
                product_name TEXT NOT NULL,
                category TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                unit_price_cents INTEGER NOT NULL,
                line_total_cents INTEGER NOT NULL,
                record_hash TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS silver_refunds (
                refund_id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                refund_date TEXT NOT NULL,
                refund_timestamp TEXT NOT NULL,
                refund_amount_cents INTEGER NOT NULL,
                reason TEXT NOT NULL,
                record_hash TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS silver_rejected_records (
                id {auto_pk},
                run_id TEXT NOT NULL,
                entity_name TEXT NOT NULL,
                record_key TEXT,
                rejection_reason TEXT NOT NULL,
                raw_payload TEXT NOT NULL,
                rejected_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS gold_daily_revenue (
                order_date TEXT PRIMARY KEY,
                order_count INTEGER NOT NULL,
                unique_customers INTEGER NOT NULL,
                gross_revenue_cents INTEGER NOT NULL,
                discount_cents INTEGER NOT NULL,
                refund_amount_cents INTEGER NOT NULL,
                net_revenue_cents INTEGER NOT NULL,
                avg_order_value_cents INTEGER NOT NULL,
                rebuilt_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS gold_customer_ltv (
                customer_id TEXT PRIMARY KEY,
                full_name TEXT NOT NULL,
                country TEXT NOT NULL,
                customer_tier TEXT NOT NULL,
                total_orders INTEGER NOT NULL,
                gross_spend_cents INTEGER NOT NULL,
                refund_total_cents INTEGER NOT NULL,
                net_ltv_cents INTEGER NOT NULL,
                avg_order_value_cents INTEGER NOT NULL,
                first_order_date TEXT,
                last_order_date TEXT,
                rebuilt_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS gold_category_performance (
                category TEXT PRIMARY KEY,
                order_count INTEGER NOT NULL,
                units_sold INTEGER NOT NULL,
                gross_sales_cents INTEGER NOT NULL,
                avg_unit_price_cents INTEGER NOT NULL,
                rebuilt_at TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS warehouse_quality_checks (
                id {auto_pk},
                run_id TEXT NOT NULL,
                check_name TEXT NOT NULL,
                layer TEXT NOT NULL,
                passed INTEGER NOT NULL,
                observed_value TEXT NOT NULL,
                expected_rule TEXT NOT NULL,
                checked_at TEXT NOT NULL
            )
            """,
        ]

        with self.connect() as conn:
            for ddl in statements:
                self.execute(conn, ddl)
