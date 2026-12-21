"""Unit and integration tests for Bronze ingestion and Silver cleansing/quarantine."""

from pathlib import Path
import tempfile
import unittest

from warehouse_pipeline.bronze import ingest_bronze_feeds
from warehouse_pipeline.config import WarehouseSettings
from warehouse_pipeline.db import DatabaseManager
from warehouse_pipeline.silver import build_silver_layer

SAMPLE_FEED_DIR = Path(__file__).resolve().parent.parent / "examples" / "raw_feed"


class TestBronzeAndSilver(unittest.TestCase):
    def test_bronze_ingestion_is_idempotent_and_silver_quarantines_invalid_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_url = f"sqlite:///{Path(tmpdir) / 'warehouse.db'}"
            db = DatabaseManager(WarehouseSettings(database_url=db_url))
            db.init_schema()

            first_counts = ingest_bronze_feeds(db, SAMPLE_FEED_DIR)
            self.assertEqual(first_counts["bronze_customers"], 7)
            self.assertEqual(first_counts["bronze_orders"], 9)
            self.assertEqual(first_counts["bronze_order_items"], 8)
            self.assertEqual(first_counts["bronze_refunds"], 2)

            # Re-ingesting identical raw feeds must insert zero duplicates
            second_counts = ingest_bronze_feeds(db, SAMPLE_FEED_DIR)
            self.assertEqual(sum(second_counts.values()), 0)

            silver = build_silver_layer(db, run_id="test-run-1")
            self.assertEqual(silver.customers, 5)
            self.assertEqual(silver.orders, 7)
            self.assertEqual(silver.order_items, 7)
            self.assertEqual(silver.refunds, 2)
            # 1 missing-id customer + 2 invalid/orphan orders + 1 orphan order item = 4 rejected
            self.assertEqual(silver.rejected, 4)

            with db.connect() as conn:
                cust2 = db.fetch_one(
                    conn,
                    "SELECT country, segment_hint FROM silver_customers WHERE customer_id = 'CUST-002'",
                )
                self.assertIsNotNone(cust2)
                self.assertEqual(cust2["country"], "XK")
                self.assertEqual(cust2["segment_hint"], "vip")

                rejected = db.fetch_all(
                    conn,
                    "SELECT entity_name, record_key, rejection_reason FROM silver_rejected_records ORDER BY id ASC",
                )
                reasons = {(r["entity_name"], r["record_key"]): r["rejection_reason"] for r in rejected}
                self.assertEqual(reasons[("orders", "ORD-BAD-NEG")], "invalid_order_monetary_amounts")
                self.assertEqual(reasons[("orders", "ORD-BAD-ORPHAN")], "orphan_customer_id")
                self.assertEqual(reasons[("order_items", "ITEM-BAD")], "orphan_order_id")


if __name__ == "__main__":
    unittest.main()
