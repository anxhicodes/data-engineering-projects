"""CSV and JSON export utilities for Gold marts, SCD2 customer history, and audit tables."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

from .db import DatabaseManager

MART_QUERIES: dict[str, str] = {
    "daily_revenue": "SELECT * FROM gold_daily_revenue ORDER BY order_date ASC",
    "customer_ltv": "SELECT * FROM gold_customer_ltv ORDER BY net_ltv_cents DESC, customer_id ASC",
    "category_performance": "SELECT * FROM gold_category_performance ORDER BY gross_sales_cents DESC, category ASC",
    "customer_history": "SELECT * FROM silver_customer_history ORDER BY customer_id ASC, valid_from ASC, history_id ASC",
    "rejected": "SELECT entity_name, record_key, rejection_reason, rejected_at FROM silver_rejected_records ORDER BY id ASC",
    "watermarks": "SELECT * FROM warehouse_watermarks ORDER BY entity_name ASC",
}


@dataclass(frozen=True)
class MartExportResult:
    """Metadata describing an exported warehouse mart file."""

    mart: str
    fmt: str
    output_path: Path
    row_count: int
    exported_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "mart": self.mart,
            "format": self.fmt,
            "output_path": str(self.output_path),
            "row_count": self.row_count,
            "exported_at": self.exported_at,
        }


def query_mart_rows(db: DatabaseManager, mart: str) -> list[dict[str, Any]]:
    """Fetch rows for a supported warehouse mart or audit view."""
    if mart not in MART_QUERIES:
        supported = ", ".join(sorted(MART_QUERIES))
        raise ValueError(f"Unsupported mart '{mart}'. Expected one of: {supported}")
    with db.connect() as conn:
        return db.fetch_all(conn, MART_QUERIES[mart])


def export_mart(
    db: DatabaseManager,
    *,
    mart: str,
    output_path: str | Path,
    fmt: str = "csv",
) -> MartExportResult:
    """Export a warehouse mart or history table to UTF-8 CSV or structured JSON."""
    normalized_fmt = fmt.strip().lower()
    if normalized_fmt not in {"csv", "json"}:
        raise ValueError(f"Unsupported export format '{fmt}'. Expected 'csv' or 'json'.")

    rows = query_mart_rows(db, mart)
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    exported_at = datetime.now(timezone.utc).isoformat()

    if normalized_fmt == "json":
        payload = {
            "mart": mart,
            "exported_at": exported_at,
            "row_count": len(rows),
            "rows": rows,
        }
        target.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    else:
        with target.open("w", encoding="utf-8", newline="") as handle:
            if rows:
                writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
                writer.writeheader()
                writer.writerows(rows)
            else:
                writer = csv.writer(handle)
                writer.writerow(["empty"])

    return MartExportResult(
        mart=mart,
        fmt=normalized_fmt,
        output_path=target,
        row_count=len(rows),
        exported_at=exported_at,
    )
