"""Integration tests for Gold marts, financial reconciliation, and pipeline audit runs."""

from pathlib import Path
import tempfile
import unittest

from warehouse_pipeline.config import WarehouseSettings
from warehouse_pipeline.db import DatabaseManager
from warehouse_pipeline.pipeline import run_medallion_pipeline

SAMPLE_FEED_DIR = Path(__file__).resolve().parent.parent / "examples" / "raw_feed"


class TestGoldAndQuality(unittest.TestCase):
    def test_full_medallion_pipeline_reconciles_gold_marts_and_passes_quality_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_url = f"sqlite:///{Path(tmpdir) / 'warehouse.db'}"
            db = DatabaseManager(WarehouseSettings(database_url=db_url))

            summary = run_medallion_pipeline(db, input_dir=SAMPLE_FEED_DIR, fail_on_quality=True)
            self.assertEqual(summary.status, "succeeded")
            self.assertTrue(summary.quality.all_passed)
            self.assertEqual(summary.quality.passed_count, 10)
            self.assertEqual(summary.silver.scd2_versions_written, 6)
            self.assertEqual(summary.gold.daily_revenue_rows, 4)
            self.assertEqual(summary.gold.customer_ltv_rows, 5)
            self.assertEqual(summary.gold.category_performance_rows, 3)

            with db.connect() as conn:
                daily = db.fetch_all(conn, "SELECT * FROM gold_daily_revenue ORDER BY order_date ASC")
                total_net = sum(row["net_revenue_cents"] for row in daily)
                # Non-cancelled orders net:
                # ORD-1001: 11000, ORD-1002: 24000 - 4000 = 20000, ORD-1003: 16000,
                # ORD-1004: 9500 - 9500 = 0, ORD-1005: 29500, ORD-1007: 14500
                # Total = 91000 cents ($910.00)
                self.assertEqual(total_net, 91000)

                ltv = db.fetch_all(conn, "SELECT * FROM gold_customer_ltv ORDER BY net_ltv_cents DESC")
                ltv_by_cust = {row["customer_id"]: row for row in ltv}
                self.assertEqual(ltv_by_cust["CUST-002"]["net_ltv_cents"], 36000)
                self.assertEqual(ltv_by_cust["CUST-002"]["customer_tier"], "vip")
                self.assertEqual(ltv_by_cust["CUST-001"]["customer_tier"], "repeat")
                self.assertEqual(ltv_by_cust["CUST-005"]["total_orders"], 0)
                self.assertEqual(ltv_by_cust["CUST-005"]["net_ltv_cents"], 0)

                categories = db.fetch_all(
                    conn, "SELECT * FROM gold_category_performance ORDER BY gross_sales_cents DESC"
                )
                cat_map = {row["category"]: row for row in categories}
                # Cancelled ORD-1006 (Accessories $75) must be excluded
                self.assertEqual(cat_map["Software"]["gross_sales_cents"], 55000)
                self.assertEqual(cat_map["Hardware"]["gross_sales_cents"], 36500)
                self.assertEqual(cat_map["Accessories"]["gross_sales_cents"], 18000)


if __name__ == "__main__":
    unittest.main()
