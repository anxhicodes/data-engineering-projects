"""Bronze layer ingestion: raw CSV feed extraction with SHA-256 lineage hashing."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any

from .db import DatabaseManager


@dataclass(frozen=True)
class BronzeFeedSpec:
    """Mapping between a raw feed filename, Bronze table, and expected columns."""

    filename: str
    table_name: str
    columns: tuple[str, ...]


BRONZE_FEEDS: tuple[BronzeFeedSpec, ...] = (
    BronzeFeedSpec(
        filename="customers.csv",
        table_name="bronze_customers",
        columns=(
            "customer_id",
            "email",
            "full_name",
            "country",
            "signup_date",
            "segment_hint",
            "updated_at",
        ),
    ),
    BronzeFeedSpec(
        filename="orders.csv",
        table_name="bronze_orders",
        columns=(
            "order_id",
            "customer_id",
            "order_timestamp",
            "status",
            "currency",
            "gross_amount",
            "discount_amount",
        ),
    ),
    BronzeFeedSpec(
        filename="order_items.csv",
        table_name="bronze_order_items",
        columns=(
            "order_item_id",
            "order_id",
            "sku",
            "product_name",
            "category",
            "quantity",
            "unit_price",
        ),
    ),
    BronzeFeedSpec(
        filename="refunds.csv",
        table_name="bronze_refunds",
        columns=(
            "refund_id",
            "order_id",
            "refund_timestamp",
            "refund_amount",
            "reason",
        ),
    ),
)


def compute_record_hash(table_name: str, row: dict[str, Any]) -> str:
    """Compute deterministic SHA-256 hash of a raw source record."""
    canonical = json.dumps({"table": table_name, "row": row}, sort_keys=True, ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _read_csv_rows(csv_path: Path, expected_columns: tuple[str, ...]) -> list[dict[str, str]]:
    """Load raw CSV rows as strings without modifying source values."""
    if not csv_path.exists():
        raise FileNotFoundError(f"Missing raw feed file: {csv_path}")

    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError(f"Empty CSV header in {csv_path}")
        missing = [col for col in expected_columns if col not in reader.fieldnames]
        if missing:
            raise ValueError(f"Feed {csv_path.name} missing columns: {missing}")

        rows: list[dict[str, str]] = []
        for raw_row in reader:
            rows.append({col: (raw_row.get(col) or "") for col in expected_columns})
        return rows


def ingest_bronze_feeds(
    db: DatabaseManager,
    input_dir: str | Path,
    *,
    ingested_at: str | None = None,
) -> dict[str, int]:
    """Ingest raw CSV feeds into Bronze tables idempotently by SHA-256 record_hash."""
    base_dir = Path(input_dir)
    if not base_dir.exists():
        raise FileNotFoundError(f"Input feed directory not found: {base_dir}")

    batch_ingested_at = ingested_at or datetime.now(timezone.utc).isoformat()
    counts: dict[str, int] = {}

    with db.connect() as conn:
        for spec in BRONZE_FEEDS:
            file_path = base_dir / spec.filename
            raw_rows = _read_csv_rows(file_path, spec.columns)
            col_list = ("record_hash", *spec.columns, "source_file", "ingested_at", "raw_payload")
            placeholders = ", ".join(["?"] * len(col_list))
            sql = (
                f"INSERT INTO {spec.table_name} ({', '.join(col_list)}) "
                f"VALUES ({placeholders}) ON CONFLICT (record_hash) DO NOTHING"
            )

            inserted_for_table = 0
            for row in raw_rows:
                rec_hash = compute_record_hash(spec.table_name, row)
                payload_json = json.dumps(row, sort_keys=True)
                params = (
                    rec_hash,
                    *[row[col] for col in spec.columns],
                    spec.filename,
                    batch_ingested_at,
                    payload_json,
                )
                cur = db.execute(conn, sql, params)
                if getattr(cur, "rowcount", 0) and cur.rowcount > 0:
                    inserted_for_table += int(cur.rowcount)

            counts[spec.table_name] = inserted_for_table

    return counts
