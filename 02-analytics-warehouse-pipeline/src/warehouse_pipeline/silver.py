"""Silver layer transformations: normalization, deduplication, referential checks, and quarantine."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from .db import DatabaseManager

_STATUS_MAP = {
    "completed": "completed",
    "complete": "completed",
    "paid": "completed",
    "settled": "completed",
    "refunded": "refunded",
    "cancelled": "cancelled",
    "canceled": "cancelled",
    "void": "cancelled",
}


@dataclass(frozen=True)
class SilverLoadResult:
    """Counts of valid Silver entities and quarantined malformed/orphan rows."""

    customers: int
    orders: int
    order_items: int
    refunds: int
    rejected: int

    @property
    def total_valid(self) -> int:
        return self.customers + self.orders + self.order_items + self.refunds


def _parse_cents(raw_value: str, *, allow_zero: bool = True) -> int | None:
    """Parse a decimal dollar string into non-negative integer cents."""
    text = (raw_value or "").strip()
    if not text:
        return None
    try:
        dec = Decimal(text)
    except InvalidOperation:
        return None
    if dec < 0 or (not allow_zero and dec == 0):
        return None
    return int((dec * 100).quantize(Decimal("1")))


def _parse_iso_date(raw_value: str) -> tuple[str, str] | None:
    """Validate ISO-8601 date or timestamp and return (YYYY-MM-DD, normalized_iso)."""
    text = (raw_value or "").strip()
    if not text:
        return None
    normalized = text.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    return (dt.date().isoformat(), dt.isoformat())


def _record_rejection(
    db: DatabaseManager,
    conn: Any,
    *,
    run_id: str,
    entity_name: str,
    record_key: str,
    reason: str,
    raw_payload: str,
    rejected_at: str,
) -> None:
    """Persist an invalid or orphaned source row into silver_rejected_records."""
    db.execute(
        conn,
        """
        INSERT INTO silver_rejected_records
            (run_id, entity_name, record_key, rejection_reason, raw_payload, rejected_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (run_id, entity_name, record_key, reason, raw_payload, rejected_at),
    )


def build_silver_layer(db: DatabaseManager, *, run_id: str) -> SilverLoadResult:
    """Transform Bronze raw feeds into deduplicated, validated Silver entities."""
    now_iso = datetime.now(timezone.utc).isoformat()
    rejected_count = 0

    with db.connect() as conn:
        # 1. Deduplicate and validate customers (latest updated_at wins per customer_id)
        raw_customers = db.fetch_all(conn, "SELECT * FROM bronze_customers")
        latest_customers: dict[str, dict[str, Any]] = {}
        for row in raw_customers:
            cid = row["customer_id"].strip().upper()
            email = row["email"].strip().lower()
            full_name = row["full_name"].strip()
            country = row["country"].strip().upper()
            signup_parsed = _parse_iso_date(row["signup_date"])
            updated_parsed = _parse_iso_date(row["updated_at"])
            segment = (row["segment_hint"] or "standard").strip().lower()

            if not cid or not email or "@" not in email or not full_name:
                _record_rejection(
                    db,
                    conn,
                    run_id=run_id,
                    entity_name="customers",
                    record_key=cid or "<missing>",
                    reason="missing_required_customer_fields",
                    raw_payload=row["raw_payload"],
                    rejected_at=now_iso,
                )
                rejected_count += 1
                continue
            if not country or len(country) != 2 or signup_parsed is None or updated_parsed is None:
                _record_rejection(
                    db,
                    conn,
                    run_id=run_id,
                    entity_name="customers",
                    record_key=cid,
                    reason="invalid_country_or_dates",
                    raw_payload=row["raw_payload"],
                    rejected_at=now_iso,
                )
                rejected_count += 1
                continue

            candidate = {
                "customer_id": cid,
                "email": email,
                "full_name": full_name,
                "country": country,
                "signup_date": signup_parsed[0],
                "segment_hint": segment,
                "updated_at": updated_parsed[1],
                "record_hash": row["record_hash"],
            }
            existing = latest_customers.get(cid)
            if existing is None or candidate["updated_at"] >= existing["updated_at"]:
                latest_customers[cid] = candidate

        for cust in latest_customers.values():
            db.execute(
                conn,
                """
                INSERT INTO silver_customers
                    (customer_id, email, full_name, country, signup_date, segment_hint, updated_at, record_hash)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (customer_id) DO UPDATE SET
                    email = excluded.email,
                    full_name = excluded.full_name,
                    country = excluded.country,
                    signup_date = excluded.signup_date,
                    segment_hint = excluded.segment_hint,
                    updated_at = excluded.updated_at,
                    record_hash = excluded.record_hash
                """,
                (
                    cust["customer_id"],
                    cust["email"],
                    cust["full_name"],
                    cust["country"],
                    cust["signup_date"],
                    cust["segment_hint"],
                    cust["updated_at"],
                    cust["record_hash"],
                ),
            )

        valid_customer_ids = {
            row["customer_id"]
            for row in db.fetch_all(conn, "SELECT customer_id FROM silver_customers")
        }

        # 2. Validate orders against business bounds and customer referential integrity
        raw_orders = db.fetch_all(conn, "SELECT * FROM bronze_orders")
        valid_orders = 0
        for row in raw_orders:
            oid = row["order_id"].strip().upper()
            cid = row["customer_id"].strip().upper()
            ts_parsed = _parse_iso_date(row["order_timestamp"])
            status = _STATUS_MAP.get(row["status"].strip().lower())
            currency = row["currency"].strip().upper()
            gross_cents = _parse_cents(row["gross_amount"], allow_zero=False)
            discount_cents = _parse_cents(row["discount_amount"], allow_zero=True)

            rejection_reason: str | None = None
            if not oid or not cid or ts_parsed is None or status is None or currency != "USD":
                rejection_reason = "invalid_order_metadata"
            elif gross_cents is None or discount_cents is None or discount_cents > gross_cents:
                rejection_reason = "invalid_order_monetary_amounts"
            elif cid not in valid_customer_ids:
                rejection_reason = "orphan_customer_id"

            if rejection_reason is not None:
                _record_rejection(
                    db,
                    conn,
                    run_id=run_id,
                    entity_name="orders",
                    record_key=oid or "<missing>",
                    reason=rejection_reason,
                    raw_payload=row["raw_payload"],
                    rejected_at=now_iso,
                )
                rejected_count += 1
                continue

            net_before_refund = int(gross_cents) - int(discount_cents)
            db.execute(
                conn,
                """
                INSERT INTO silver_orders
                    (order_id, customer_id, order_date, order_timestamp, status, currency,
                     gross_amount_cents, discount_cents, net_before_refund_cents, record_hash)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (order_id) DO UPDATE SET
                    customer_id = excluded.customer_id,
                    order_date = excluded.order_date,
                    order_timestamp = excluded.order_timestamp,
                    status = excluded.status,
                    currency = excluded.currency,
                    gross_amount_cents = excluded.gross_amount_cents,
                    discount_cents = excluded.discount_cents,
                    net_before_refund_cents = excluded.net_before_refund_cents,
                    record_hash = excluded.record_hash
                """,
                (
                    oid,
                    cid,
                    ts_parsed[0],
                    ts_parsed[1],
                    status,
                    currency,
                    gross_cents,
                    discount_cents,
                    net_before_refund,
                    row["record_hash"],
                ),
            )
            valid_orders += 1

        valid_order_ids = {
            row["order_id"]
            for row in db.fetch_all(conn, "SELECT order_id FROM silver_orders")
        }

        # 3. Validate order items against valid silver_orders
        raw_items = db.fetch_all(conn, "SELECT * FROM bronze_order_items")
        valid_items = 0
        for row in raw_items:
            item_id = row["order_item_id"].strip().upper()
            oid = row["order_id"].strip().upper()
            sku = row["sku"].strip().upper()
            product_name = row["product_name"].strip()
            category = row["category"].strip().title()
            unit_price_cents = _parse_cents(row["unit_price"], allow_zero=False)
            try:
                quantity = int(row["quantity"].strip())
            except ValueError:
                quantity = 0

            if (
                not item_id
                or not oid
                or not sku
                or not product_name
                or not category
                or quantity <= 0
                or unit_price_cents is None
            ):
                _record_rejection(
                    db,
                    conn,
                    run_id=run_id,
                    entity_name="order_items",
                    record_key=item_id or "<missing>",
                    reason="invalid_order_item_fields",
                    raw_payload=row["raw_payload"],
                    rejected_at=now_iso,
                )
                rejected_count += 1
                continue
            if oid not in valid_order_ids:
                _record_rejection(
                    db,
                    conn,
                    run_id=run_id,
                    entity_name="order_items",
                    record_key=item_id,
                    reason="orphan_order_id",
                    raw_payload=row["raw_payload"],
                    rejected_at=now_iso,
                )
                rejected_count += 1
                continue

            line_total_cents = quantity * int(unit_price_cents)
            db.execute(
                conn,
                """
                INSERT INTO silver_order_items
                    (order_item_id, order_id, sku, product_name, category,
                     quantity, unit_price_cents, line_total_cents, record_hash)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (order_item_id) DO UPDATE SET
                    order_id = excluded.order_id,
                    sku = excluded.sku,
                    product_name = excluded.product_name,
                    category = excluded.category,
                    quantity = excluded.quantity,
                    unit_price_cents = excluded.unit_price_cents,
                    line_total_cents = excluded.line_total_cents,
                    record_hash = excluded.record_hash
                """,
                (
                    item_id,
                    oid,
                    sku,
                    product_name,
                    category,
                    quantity,
                    unit_price_cents,
                    line_total_cents,
                    row["record_hash"],
                ),
            )
            valid_items += 1

        # 4. Validate refunds against valid non-cancelled orders
        non_cancelled_orders = {
            row["order_id"]
            for row in db.fetch_all(
                conn, "SELECT order_id FROM silver_orders WHERE status != 'cancelled'"
            )
        }
        raw_refunds = db.fetch_all(conn, "SELECT * FROM bronze_refunds")
        valid_refunds = 0
        for row in raw_refunds:
            rid = row["refund_id"].strip().upper()
            oid = row["order_id"].strip().upper()
            ts_parsed = _parse_iso_date(row["refund_timestamp"])
            refund_cents = _parse_cents(row["refund_amount"], allow_zero=False)
            reason = (row["reason"] or "unspecified").strip().lower()

            if not rid or not oid or ts_parsed is None or refund_cents is None:
                _record_rejection(
                    db,
                    conn,
                    run_id=run_id,
                    entity_name="refunds",
                    record_key=rid or "<missing>",
                    reason="invalid_refund_fields",
                    raw_payload=row["raw_payload"],
                    rejected_at=now_iso,
                )
                rejected_count += 1
                continue
            if oid not in non_cancelled_orders:
                _record_rejection(
                    db,
                    conn,
                    run_id=run_id,
                    entity_name="refunds",
                    record_key=rid,
                    reason="orphan_or_cancelled_order_refund",
                    raw_payload=row["raw_payload"],
                    rejected_at=now_iso,
                )
                rejected_count += 1
                continue

            db.execute(
                conn,
                """
                INSERT INTO silver_refunds
                    (refund_id, order_id, refund_date, refund_timestamp,
                     refund_amount_cents, reason, record_hash)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (refund_id) DO UPDATE SET
                    order_id = excluded.order_id,
                    refund_date = excluded.refund_date,
                    refund_timestamp = excluded.refund_timestamp,
                    refund_amount_cents = excluded.refund_amount_cents,
                    reason = excluded.reason,
                    record_hash = excluded.record_hash
                """,
                (
                    rid,
                    oid,
                    ts_parsed[0],
                    ts_parsed[1],
                    refund_cents,
                    reason,
                    row["record_hash"],
                ),
            )
            valid_refunds += 1

    return SilverLoadResult(
        customers=len(latest_customers),
        orders=valid_orders,
        order_items=valid_items,
        refunds=valid_refunds,
        rejected=rejected_count,
    )
