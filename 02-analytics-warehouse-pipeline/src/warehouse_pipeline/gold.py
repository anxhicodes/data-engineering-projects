"""Gold layer dimensional & aggregated marts built deterministically in SQL."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from .db import DatabaseManager


@dataclass(frozen=True)
class GoldBuildResult:
    """Row counts materialized across Gold analytics marts."""

    daily_revenue_rows: int
    customer_ltv_rows: int
    category_performance_rows: int

    @property
    def total_rows(self) -> int:
        return self.daily_revenue_rows + self.customer_ltv_rows + self.category_performance_rows


def build_gold_marts(db: DatabaseManager) -> GoldBuildResult:
    """Rebuild all Gold marts inside an atomic transaction from Silver entities."""
    rebuilt_at = datetime.now(timezone.utc).isoformat()

    with db.connect() as conn:
        db.execute(conn, "DELETE FROM gold_daily_revenue")
        db.execute(
            conn,
            """
            INSERT INTO gold_daily_revenue (
                order_date,
                order_count,
                unique_customers,
                gross_revenue_cents,
                discount_cents,
                refund_amount_cents,
                net_revenue_cents,
                avg_order_value_cents,
                rebuilt_at
            )
            SELECT
                o.order_date,
                COUNT(o.order_id) AS order_count,
                COUNT(DISTINCT o.customer_id) AS unique_customers,
                COALESCE(SUM(o.gross_amount_cents), 0) AS gross_revenue_cents,
                COALESCE(SUM(o.discount_cents), 0) AS discount_cents,
                COALESCE(SUM(COALESCE(r.refund_cents, 0)), 0) AS refund_amount_cents,
                COALESCE(SUM(o.net_before_refund_cents - COALESCE(r.refund_cents, 0)), 0) AS net_revenue_cents,
                CAST(
                    ROUND(AVG(o.net_before_refund_cents - COALESCE(r.refund_cents, 0)))
                    AS INTEGER
                ) AS avg_order_value_cents,
                ? AS rebuilt_at
            FROM silver_orders AS o
            LEFT JOIN (
                SELECT order_id, SUM(refund_amount_cents) AS refund_cents
                FROM silver_refunds
                GROUP BY order_id
            ) AS r ON r.order_id = o.order_id
            WHERE o.status != 'cancelled'
            GROUP BY o.order_date
            ORDER BY o.order_date ASC
            """,
            (rebuilt_at,),
        )

        db.execute(conn, "DELETE FROM gold_customer_ltv")
        db.execute(
            conn,
            """
            INSERT INTO gold_customer_ltv (
                customer_id,
                full_name,
                country,
                customer_tier,
                total_orders,
                gross_spend_cents,
                refund_total_cents,
                net_ltv_cents,
                avg_order_value_cents,
                first_order_date,
                last_order_date,
                rebuilt_at
            )
            SELECT
                c.customer_id,
                c.full_name,
                c.country,
                CASE
                    WHEN COALESCE(SUM(o.net_before_refund_cents - COALESCE(r.refund_cents, 0)), 0) >= 30000 THEN 'vip'
                    WHEN COUNT(o.order_id) >= 2 THEN 'repeat'
                    ELSE 'standard'
                END AS customer_tier,
                COUNT(o.order_id) AS total_orders,
                COALESCE(SUM(o.gross_amount_cents), 0) AS gross_spend_cents,
                COALESCE(SUM(COALESCE(r.refund_cents, 0)), 0) AS refund_total_cents,
                COALESCE(SUM(o.net_before_refund_cents - COALESCE(r.refund_cents, 0)), 0) AS net_ltv_cents,
                CASE
                    WHEN COUNT(o.order_id) > 0 THEN CAST(
                        ROUND(AVG(o.net_before_refund_cents - COALESCE(r.refund_cents, 0)))
                        AS INTEGER
                    )
                    ELSE 0
                END AS avg_order_value_cents,
                MIN(o.order_date) AS first_order_date,
                MAX(o.order_date) AS last_order_date,
                ? AS rebuilt_at
            FROM silver_customers AS c
            LEFT JOIN silver_orders AS o
                ON o.customer_id = c.customer_id
               AND o.status != 'cancelled'
            LEFT JOIN (
                SELECT order_id, SUM(refund_amount_cents) AS refund_cents
                FROM silver_refunds
                GROUP BY order_id
            ) AS r ON r.order_id = o.order_id
            GROUP BY c.customer_id, c.full_name, c.country
            ORDER BY net_ltv_cents DESC, c.customer_id ASC
            """,
            (rebuilt_at,),
        )

        db.execute(conn, "DELETE FROM gold_category_performance")
        db.execute(
            conn,
            """
            INSERT INTO gold_category_performance (
                category,
                order_count,
                units_sold,
                gross_sales_cents,
                avg_unit_price_cents,
                rebuilt_at
            )
            SELECT
                i.category,
                COUNT(DISTINCT i.order_id) AS order_count,
                COALESCE(SUM(i.quantity), 0) AS units_sold,
                COALESCE(SUM(i.line_total_cents), 0) AS gross_sales_cents,
                CAST(ROUND(AVG(i.unit_price_cents)) AS INTEGER) AS avg_unit_price_cents,
                ? AS rebuilt_at
            FROM silver_order_items AS i
            INNER JOIN silver_orders AS o
                ON o.order_id = i.order_id
               AND o.status != 'cancelled'
            GROUP BY i.category
            ORDER BY gross_sales_cents DESC, i.category ASC
            """,
            (rebuilt_at,),
        )

        daily_count = db.fetch_one(conn, "SELECT COUNT(*) AS cnt FROM gold_daily_revenue")
        ltv_count = db.fetch_one(conn, "SELECT COUNT(*) AS cnt FROM gold_customer_ltv")
        cat_count = db.fetch_one(conn, "SELECT COUNT(*) AS cnt FROM gold_category_performance")

    return GoldBuildResult(
        daily_revenue_rows=int(daily_count["cnt"]) if daily_count else 0,
        customer_ltv_rows=int(ltv_count["cnt"]) if ltv_count else 0,
        category_performance_rows=int(cat_count["cnt"]) if cat_count else 0,
    )
