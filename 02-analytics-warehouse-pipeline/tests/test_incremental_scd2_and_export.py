"""Integration tests for incremental watermarks, SCD Type 2 history, failure recovery, and exports."""

import contextlib
import csv
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from warehouse_pipeline.cli import main
from warehouse_pipeline.config import WarehouseSettings
from warehouse_pipeline.db import DatabaseManager
from warehouse_pipeline.export import export_mart
from warehouse_pipeline.pipeline import run_medallion_pipeline
from warehouse_pipeline.silver import get_watermarks

SAMPLE_FEED_DIR = Path(__file__).resolve().parent.parent / "examples" / "raw_feed"


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _create_batch_two(batch_dir: Path) -> None:
    _write_csv(
        batch_dir / "customers.csv",
        ["customer_id", "email", "full_name", "country", "signup_date", "segment_hint", "updated_at"],
        [
            {
                "customer_id": "CUST-001",
                "email": "alice@example.com",
                "full_name": "Alice Hoxha",
                "country": "DE",
                "signup_date": "2026-01-10",
                "segment_hint": "vip",
                "updated_at": "2026-12-22T09:00:00Z",
            },
            {
                "customer_id": "CUST-006",
                "email": "frank@example.com",
                "full_name": "Frank Duka",
                "country": "CH",
                "signup_date": "2026-12-22",
                "segment_hint": "standard",
                "updated_at": "2026-12-22T09:15:00Z",
            },
        ],
    )
    _write_csv(
        batch_dir / "orders.csv",
        ["order_id", "customer_id", "order_timestamp", "status", "currency", "gross_amount", "discount_amount"],
        [
            {
                "order_id": "ORD-1008",
                "customer_id": "CUST-006",
                "order_timestamp": "2026-12-22T10:00:00Z",
                "status": "completed",
                "currency": "USD",
                "gross_amount": "200.00",
                "discount_amount": "20.00",
            }
        ],
    )
    _write_csv(
        batch_dir / "order_items.csv",
        ["order_item_id", "order_id", "sku", "product_name", "category", "quantity", "unit_price"],
        [
            {
                "order_item_id": "ITEM-1008-1",
                "order_id": "ORD-1008",
                "sku": "SKU-PRO-1",
                "product_name": "Analytics Pro Seat",
                "category": "Software",
                "quantity": "1",
                "unit_price": "200.00",
            }
        ],
    )
    _write_csv(
        batch_dir / "refunds.csv",
        ["refund_id", "order_id", "refund_timestamp", "refund_amount", "reason"],
        [
            {
                "refund_id": "REF-1008",
                "order_id": "ORD-1008",
                "refund_timestamp": "2026-12-22T12:00:00Z",
                "refund_amount": "30.00",
                "reason": "partial_credit",
            }
        ],
    )


class TestIncrementalSCD2AndExport(unittest.TestCase):
    def test_incremental_batches_scd2_history_and_full_refresh(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            db_url = f"sqlite:///{tmp_path / 'warehouse.db'}"
            db = DatabaseManager(WarehouseSettings(database_url=db_url))

            # Batch 1: Initial load
            run1 = run_medallion_pipeline(db, input_dir=SAMPLE_FEED_DIR, incremental=True)
            self.assertEqual(run1.status, "succeeded")
            self.assertEqual(run1.silver.scd2_versions_written, 6)
            self.assertEqual(run1.silver.rejected, 4)

            # Re-running identical Batch 1 must insert 0 bronze rows and 0 duplicate rejections
            rerun = run_medallion_pipeline(db, input_dir=SAMPLE_FEED_DIR, incremental=True)
            self.assertEqual(sum(rerun.bronze_inserted.values()), 0)
            self.assertEqual(rerun.silver.rejected, 0)
            self.assertEqual(rerun.silver.scd2_versions_written, 0)
            self.assertTrue(rerun.quality.all_passed)

            # Batch 2: Customer update (CUST-001 AL->DE, standard->vip) + new CUST-006 + ORD-1008
            batch2_dir = tmp_path / "batch_2"
            _create_batch_two(batch2_dir)
            run2 = run_medallion_pipeline(db, input_dir=batch2_dir, incremental=True)
            self.assertEqual(run2.status, "succeeded")
            self.assertEqual(run2.bronze_inserted["bronze_customers"], 2)
            self.assertEqual(run2.silver.scd2_versions_written, 2)
            self.assertTrue(run2.quality.all_passed)

            with db.connect() as conn:
                cust1_history = db.fetch_all(
                    conn,
                    """
                    SELECT country, segment_hint, valid_from, valid_to, is_current
                    FROM silver_customer_history
                    WHERE customer_id = 'CUST-001'
                    ORDER BY valid_from ASC
                    """,
                )
                self.assertEqual(len(cust1_history), 2)
                self.assertEqual(cust1_history[0]["country"], "AL")
                self.assertEqual(cust1_history[0]["is_current"], 0)
                self.assertEqual(cust1_history[0]["valid_to"], "2026-12-22T09:00:00+00:00")
                self.assertEqual(cust1_history[1]["country"], "DE")
                self.assertEqual(cust1_history[1]["segment_hint"], "vip")
                self.assertEqual(cust1_history[1]["is_current"], 1)
                self.assertIsNone(cust1_history[1]["valid_to"])

                cust2_history = db.fetch_all(
                    conn,
                    "SELECT segment_hint, is_current FROM silver_customer_history WHERE customer_id = 'CUST-002' ORDER BY valid_from ASC",
                )
                self.assertEqual(len(cust2_history), 2)
                self.assertEqual([r["segment_hint"] for r in cust2_history], ["premium", "vip"])

                daily_total = db.fetch_one(
                    conn, "SELECT SUM(net_revenue_cents) AS total FROM gold_daily_revenue"
                )
                # Batch 1 net (91000) + Batch 2 net (20000 - 2000 - 3000 = 15000) = 106000
                self.assertEqual(daily_total["total"], 106000)

            watermarks = get_watermarks(db)
            self.assertEqual(watermarks["customers"]["records_processed"], 9)
            self.assertEqual(watermarks["orders"]["records_processed"], 10)

            # Full refresh rebuilds clean SCD2 history from all Bronze rows without duplicates
            full_refresh = run_medallion_pipeline(db, input_dir=batch2_dir, incremental=False)
            self.assertEqual(full_refresh.status, "succeeded")
            self.assertEqual(full_refresh.silver.scd2_versions_written, 8)
            self.assertTrue(full_refresh.quality.all_passed)

    def test_failure_recovery_preserves_watermarks_and_logs_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            db_url = f"sqlite:///{tmp_path / 'recovery.db'}"
            db = DatabaseManager(WarehouseSettings(database_url=db_url))

            run1 = run_medallion_pipeline(db, input_dir=SAMPLE_FEED_DIR, incremental=True)
            self.assertEqual(run1.status, "succeeded")
            baseline_watermarks = get_watermarks(db)

            batch2_dir = tmp_path / "batch_2"
            _create_batch_two(batch2_dir)

            with patch(
                "warehouse_pipeline.pipeline.build_gold_marts",
                side_effect=RuntimeError("simulated gold build failure"),
            ):
                with self.assertRaises(RuntimeError):
                    run_medallion_pipeline(db, input_dir=batch2_dir, incremental=True)

            # Watermarks must stay at Batch 1 baseline and failed run must be audited
            self.assertEqual(get_watermarks(db), baseline_watermarks)
            with db.connect() as conn:
                last_run = db.fetch_one(conn, "SELECT status, error_message FROM warehouse_runs ORDER BY id DESC LIMIT 1")
                self.assertEqual(last_run["status"], "failed")
                self.assertIn("simulated gold build failure", last_run["error_message"])

            # Recovery run (full-refresh after partial Silver write) succeeds cleanly
            recovered = run_medallion_pipeline(db, input_dir=batch2_dir, incremental=False)
            self.assertEqual(recovered.status, "succeeded")
            self.assertTrue(recovered.quality.all_passed)

    def test_export_mart_csv_and_json_and_cli_export(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            db_url = f"sqlite:///{tmp_path / 'export.db'}"
            db = DatabaseManager(WarehouseSettings(database_url=db_url))
            run_medallion_pipeline(db, input_dir=SAMPLE_FEED_DIR)

            csv_path = tmp_path / "exports" / "daily_revenue.csv"
            csv_res = export_mart(db, mart="daily_revenue", output_path=csv_path, fmt="csv")
            self.assertEqual(csv_res.row_count, 4)
            with csv_path.open("r", encoding="utf-8", newline="") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 4)
            self.assertEqual(rows[0]["order_date"], "2026-12-18")

            json_path = tmp_path / "exports" / "customer_history.json"
            cli_out = io.StringIO()
            with contextlib.redirect_stdout(cli_out):
                code = main(
                    [
                        "--database-url",
                        db_url,
                        "export",
                        "--mart",
                        "customer_history",
                        "--format",
                        "json",
                        "--output",
                        str(json_path),
                    ]
                )
            self.assertEqual(code, 0)
            payload = json.loads(json_path.read_text(encoding="utf-8"))
            self.assertEqual(payload["mart"], "customer_history")
            self.assertEqual(payload["row_count"], 6)
            self.assertEqual(len(payload["rows"]), 6)


if __name__ == "__main__":
    unittest.main()
