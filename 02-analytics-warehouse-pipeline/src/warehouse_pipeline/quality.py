"""Automated Bronze, Silver, Gold, and revenue-reconciliation data quality checks."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .db import DatabaseManager


@dataclass(frozen=True)
class QualityCheckResult:
    """Outcome of a single warehouse data quality assertion."""

    check_name: str
    layer: str
    passed: bool
    observed_value: str
    expected_rule: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "check_name": self.check_name,
            "layer": self.layer,
            "passed": self.passed,
            "observed_value": self.observed_value,
            "expected_rule": self.expected_rule,
        }


@dataclass(frozen=True)
class QualityReport:
    """Summary of all warehouse quality gate checks for a run."""

    run_id: str
    checks: list[QualityCheckResult]

    @property
    def all_passed(self) -> bool:
        return all(c.passed for c in self.checks)

    @property
    def passed_count(self) -> int:
        return sum(1 for c in self.checks if c.passed)


def run_quality_checks(db: DatabaseManager, *, run_id: str) -> QualityReport:
    """Execute Medallion layer integrity and financial reconciliation checks."""
    checked_at = datetime.now(timezone.utc).isoformat()
    results: list[QualityCheckResult] = []

    with db.connect() as conn:
        bronze_orders = int((db.fetch_one(conn, "SELECT COUNT(*) AS cnt FROM bronze_orders") or {"cnt": 0})["cnt"])
        results.append(
            QualityCheckResult(
                check_name="bronze_orders_non_empty",
                layer="bronze",
                passed=bronze_orders > 0,
                observed_value=str(bronze_orders),
                expected_rule="row_count > 0",
            )
        )

        silver_customers = int(
            (db.fetch_one(conn, "SELECT COUNT(*) AS cnt FROM silver_customers") or {"cnt": 0})["cnt"]
        )
        silver_orders = int(
            (db.fetch_one(conn, "SELECT COUNT(*) AS cnt FROM silver_orders") or {"cnt": 0})["cnt"]
        )
        results.append(
            QualityCheckResult(
                check_name="silver_entities_populated",
                layer="silver",
                passed=silver_customers > 0 and silver_orders > 0,
                observed_value=f"customers={silver_customers},orders={silver_orders}",
                expected_rule="customers > 0 and orders > 0",
            )
        )

        orphan_orders = int(
            (
                db.fetch_one(
                    conn,
                    """
                    SELECT COUNT(*) AS cnt
                    FROM silver_orders AS o
                    LEFT JOIN silver_customers AS c ON c.customer_id = o.customer_id
                    WHERE c.customer_id IS NULL
                    """,
                )
                or {"cnt": 0}
            )["cnt"]
        )
        results.append(
            QualityCheckResult(
                check_name="silver_orders_customer_fk",
                layer="silver",
                passed=orphan_orders == 0,
                observed_value=str(orphan_orders),
                expected_rule="orphan_orders == 0",
            )
        )

        orphan_items = int(
            (
                db.fetch_one(
                    conn,
                    """
                    SELECT COUNT(*) AS cnt
                    FROM silver_order_items AS i
                    LEFT JOIN silver_orders AS o ON o.order_id = i.order_id
                    WHERE o.order_id IS NULL
                    """,
                )
                or {"cnt": 0}
            )["cnt"]
        )
        results.append(
            QualityCheckResult(
                check_name="silver_items_order_fk",
                layer="silver",
                passed=orphan_items == 0,
                observed_value=str(orphan_items),
                expected_rule="orphan_items == 0",
            )
        )

        negative_orders = int(
            (
                db.fetch_one(
                    conn,
                    """
                    SELECT COUNT(*) AS cnt
                    FROM silver_orders
                    WHERE gross_amount_cents <= 0
                       OR discount_cents < 0
                       OR net_before_refund_cents < 0
                    """,
                )
                or {"cnt": 0}
            )["cnt"]
        )
        results.append(
            QualityCheckResult(
                check_name="silver_non_negative_monetary_amounts",
                layer="silver",
                passed=negative_orders == 0,
                observed_value=str(negative_orders),
                expected_rule="invalid_monetary_rows == 0",
            )
        )

        gold_days = int(
            (db.fetch_one(conn, "SELECT COUNT(*) AS cnt FROM gold_daily_revenue") or {"cnt": 0})["cnt"]
        )
        results.append(
            QualityCheckResult(
                check_name="gold_daily_revenue_non_empty",
                layer="gold",
                passed=gold_days > 0,
                observed_value=str(gold_days),
                expected_rule="day_count > 0",
            )
        )

        silver_net_row = db.fetch_one(
            conn,
            """
            SELECT COALESCE(SUM(o.net_before_refund_cents - COALESCE(r.refund_cents, 0)), 0) AS total_cents
            FROM silver_orders AS o
            LEFT JOIN (
                SELECT order_id, SUM(refund_amount_cents) AS refund_cents
                FROM silver_refunds
                GROUP BY order_id
            ) AS r ON r.order_id = o.order_id
            WHERE o.status != 'cancelled'
            """,
        )
        gold_daily_net_row = db.fetch_one(
            conn,
            "SELECT COALESCE(SUM(net_revenue_cents), 0) AS total_cents FROM gold_daily_revenue",
        )
        gold_ltv_net_row = db.fetch_one(
            conn,
            "SELECT COALESCE(SUM(net_ltv_cents), 0) AS total_cents FROM gold_customer_ltv",
        )

        silver_net = int(silver_net_row["total_cents"]) if silver_net_row else 0
        gold_daily_net = int(gold_daily_net_row["total_cents"]) if gold_daily_net_row else 0
        gold_ltv_net = int(gold_ltv_net_row["total_cents"]) if gold_ltv_net_row else 0

        results.append(
            QualityCheckResult(
                check_name="gold_daily_revenue_reconciles_with_silver",
                layer="gold",
                passed=silver_net == gold_daily_net,
                observed_value=f"silver={silver_net},gold_daily={gold_daily_net}",
                expected_rule="silver_net_cents == gold_daily_net_cents",
            )
        )
        results.append(
            QualityCheckResult(
                check_name="gold_customer_ltv_reconciles_with_silver",
                layer="gold",
                passed=silver_net == gold_ltv_net,
                observed_value=f"silver={silver_net},gold_ltv={gold_ltv_net}",
                expected_rule="silver_net_cents == gold_ltv_net_cents",
            )
        )

        scd_current = int(
            (
                db.fetch_one(
                    conn,
                    "SELECT COUNT(*) AS cnt FROM silver_customer_history WHERE is_current = 1",
                )
                or {"cnt": 0}
            )["cnt"]
        )
        scd_multi_active = int(
            (
                db.fetch_one(
                    conn,
                    """
                    SELECT COUNT(*) AS cnt
                    FROM (
                        SELECT customer_id
                        FROM silver_customer_history
                        WHERE is_current = 1
                        GROUP BY customer_id
                        HAVING COUNT(*) > 1
                    ) AS dupes
                    """,
                )
                or {"cnt": 0}
            )["cnt"]
        )
        results.append(
            QualityCheckResult(
                check_name="silver_customer_history_current_sync",
                layer="silver",
                passed=(scd_current == silver_customers) and (scd_multi_active == 0),
                observed_value=f"silver={silver_customers},scd_current={scd_current},multi={scd_multi_active}",
                expected_rule="scd_current == silver_customers and multi_active == 0",
            )
        )

        watermark_count = int(
            (db.fetch_one(conn, "SELECT COUNT(*) AS cnt FROM warehouse_watermarks") or {"cnt": 0})["cnt"]
        )
        results.append(
            QualityCheckResult(
                check_name="warehouse_watermarks_tracked",
                layer="control",
                passed=watermark_count == 4,
                observed_value=str(watermark_count),
                expected_rule="watermark_entities == 4",
            )
        )

        for check in results:
            db.execute(
                conn,
                """
                INSERT INTO warehouse_quality_checks
                    (run_id, check_name, layer, passed, observed_value, expected_rule, checked_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    check.check_name,
                    check.layer,
                    1 if check.passed else 0,
                    check.observed_value,
                    check.expected_rule,
                    checked_at,
                ),
            )

    return QualityReport(run_id=run_id, checks=results)
