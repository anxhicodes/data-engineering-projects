"""Silver layer transformations: normalization, SCD Type 2 history, referential checks, and quarantine."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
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

WAREHOUSE_ENTITIES: tuple[str, ...] = ("customers", "orders", "order_items", "refunds")


@dataclass(frozen=True)
class WatermarkAdvance:
    """Batch watermark advancement metadata for a single warehouse entity."""

    entity_name: str
    last_ingested_at: str
    last_event_timestamp: str
    records_processed: int


@dataclass(frozen=True)
class SilverLoadResult:
    """Counts of valid Silver entities, SCD2 history versions, and quarantined rows."""

    customers: int
    orders: int
    order_items: int
    refunds: int
    rejected: int
    scd2_versions_written: int = 0
    watermark_advances: dict[str, WatermarkAdvance] = field(default_factory=dict)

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


def _compute_customer_attribute_hash(candidate: dict[str, Any]) -> str:
    """Hash tracked SCD Type 2 customer attributes for change detection."""
    payload = {
        "email": candidate["email"],
        "full_name": candidate["full_name"],
        "country": candidate["country"],
        "signup_date": candidate["signup_date"],
        "segment_hint": candidate["segment_hint"],
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()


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


def get_watermarks(db: DatabaseManager) -> dict[str, dict[str, Any]]:
    """Return current stored high-watermarks keyed by entity_name."""
    with db.connect() as conn:
        rows = db.fetch_all(conn, "SELECT * FROM warehouse_watermarks ORDER BY entity_name ASC")
    return {row["entity_name"]: row for row in rows}


def restore_watermarks(db: DatabaseManager, snapshot: dict[str, dict[str, Any]]) -> None:
    """Restore warehouse_watermarks to a prior snapshot after a failed run."""
    with db.connect() as conn:
        db.execute(conn, "DELETE FROM warehouse_watermarks")
        for row in snapshot.values():
            db.execute(
                conn,
                """
                INSERT INTO warehouse_watermarks
                    (entity_name, last_ingested_at, last_event_timestamp,
                     last_run_id, records_processed, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    row["entity_name"],
                    row["last_ingested_at"],
                    row["last_event_timestamp"],
                    row["last_run_id"],
                    row["records_processed"],
                    row["updated_at"],
                ),
            )


def advance_watermarks(
    db: DatabaseManager,
    *,
    run_id: str,
    advances: dict[str, WatermarkAdvance],
) -> None:
    """Persist monotonic entity watermarks for successfully processed batches."""
    now_iso = datetime.now(timezone.utc).isoformat()
    with db.connect() as conn:
        _advance_watermarks_in_conn(db, conn, run_id=run_id, advances=advances, updated_at=now_iso)


def _advance_watermarks_in_conn(
    db: DatabaseManager,
    conn: Any,
    *,
    run_id: str,
    advances: dict[str, WatermarkAdvance],
    updated_at: str,
) -> None:
    """Upsert entity watermarks inside an existing database transaction."""
    existing_rows = {
        row["entity_name"]: row
        for row in db.fetch_all(conn, "SELECT * FROM warehouse_watermarks")
    }
    for entity_name in WAREHOUSE_ENTITIES:
        adv = advances.get(entity_name)
        existing = existing_rows.get(entity_name)
        if adv is None and existing is None:
            continue
        if adv is None and existing is not None:
            db.execute(
                conn,
                """
                UPDATE warehouse_watermarks
                SET last_run_id = ?, updated_at = ?
                WHERE entity_name = ?
                """,
                (run_id, updated_at, entity_name),
            )
            continue

        assert adv is not None
        prev_ingested = existing["last_ingested_at"] if existing else ""
        prev_event = existing["last_event_timestamp"] if existing else ""
        prev_count = int(existing["records_processed"]) if existing else 0

        new_ingested = max(prev_ingested, adv.last_ingested_at)
        new_event = max(prev_event, adv.last_event_timestamp)
        new_total = prev_count + adv.records_processed

        db.execute(
            conn,
            """
            INSERT INTO warehouse_watermarks
                (entity_name, last_ingested_at, last_event_timestamp,
                 last_run_id, records_processed, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (entity_name) DO UPDATE SET
                last_ingested_at = excluded.last_ingested_at,
                last_event_timestamp = excluded.last_event_timestamp,
                last_run_id = excluded.last_run_id,
                records_processed = excluded.records_processed,
                updated_at = excluded.updated_at
            """,
            (entity_name, new_ingested, new_event, run_id, new_total, updated_at),
        )


def _fetch_bronze_rows(
    db: DatabaseManager,
    conn: Any,
    *,
    table_name: str,
    last_ingested_at: str | None,
    incremental: bool,
) -> list[dict[str, Any]]:
    """Fetch either newly ingested Bronze rows since watermark or the full Bronze table."""
    if incremental and last_ingested_at:
        return db.fetch_all(
            conn,
            f"SELECT * FROM {table_name} WHERE ingested_at > ? ORDER BY ingested_at ASC",
            (last_ingested_at,),
        )
    return db.fetch_all(conn, f"SELECT * FROM {table_name} ORDER BY ingested_at ASC")


def build_silver_layer(
    db: DatabaseManager,
    *,
    run_id: str,
    incremental: bool = True,
    update_watermarks: bool = True,
) -> SilverLoadResult:
    """Transform Bronze raw feeds into deduplicated, SCD2-tracked, validated Silver entities."""
    now_iso = datetime.now(timezone.utc).isoformat()
    rejected_count = 0
    scd2_versions_written = 0
    advances: dict[str, WatermarkAdvance] = {}

    with db.connect() as conn:
        if not incremental:
            db.execute(conn, "DELETE FROM silver_refunds")
            db.execute(conn, "DELETE FROM silver_order_items")
            db.execute(conn, "DELETE FROM silver_orders")
            db.execute(conn, "DELETE FROM silver_customer_history")
            db.execute(conn, "DELETE FROM silver_customers")
            db.execute(conn, "DELETE FROM warehouse_watermarks")

        existing_watermarks = {
            row["entity_name"]: row
            for row in db.fetch_all(conn, "SELECT * FROM warehouse_watermarks")
        }

        # 1. Validate customers, maintain SCD Type 2 history, and update current snapshot
        cust_wm = existing_watermarks.get("customers", {}).get("last_ingested_at")
        raw_customers = _fetch_bronze_rows(
            db, conn, table_name="bronze_customers", last_ingested_at=cust_wm, incremental=incremental
        )
        cust_versions_by_id: dict[str, list[dict[str, Any]]] = {}
        max_cust_ingested = ""
        max_cust_event = ""

        for row in raw_customers:
            if row["ingested_at"] > max_cust_ingested:
                max_cust_ingested = row["ingested_at"]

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

            if updated_parsed[1] > max_cust_event:
                max_cust_event = updated_parsed[1]

            candidate = {
                "customer_id": cid,
                "email": email,
                "full_name": full_name,
                "country": country,
                "signup_date": signup_parsed[0],
                "segment_hint": segment,
                "updated_at": updated_parsed[1],
                "ingested_at": row["ingested_at"],
                "record_hash": row["record_hash"],
            }
            candidate["attribute_hash"] = _compute_customer_attribute_hash(candidate)
            cust_versions_by_id.setdefault(cid, []).append(candidate)

        for cid, versions in cust_versions_by_id.items():
            versions.sort(key=lambda item: (item["updated_at"], item["ingested_at"]))
            current_scd = db.fetch_one(
                conn,
                """
                SELECT history_id, attribute_hash, valid_from
                FROM silver_customer_history
                WHERE customer_id = ? AND is_current = 1
                """,
                (cid,),
            )

            latest_applied: dict[str, Any] | None = None
            for candidate in versions:
                if current_scd is None:
                    db.execute(
                        conn,
                        """
                        INSERT INTO silver_customer_history
                            (customer_id, email, full_name, country, signup_date, segment_hint,
                             attribute_hash, valid_from, valid_to, is_current, run_id, record_hash)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 1, ?, ?)
                        """,
                        (
                            cid,
                            candidate["email"],
                            candidate["full_name"],
                            candidate["country"],
                            candidate["signup_date"],
                            candidate["segment_hint"],
                            candidate["attribute_hash"],
                            candidate["updated_at"],
                            run_id,
                            candidate["record_hash"],
                        ),
                    )
                    scd2_versions_written += 1
                    current_scd = {
                        "history_id": None,
                        "attribute_hash": candidate["attribute_hash"],
                        "valid_from": candidate["updated_at"],
                    }
                    # Re-fetch assigned history_id in case a second version follows in same batch
                    fetched = db.fetch_one(
                        conn,
                        """
                        SELECT history_id, attribute_hash, valid_from
                        FROM silver_customer_history
                        WHERE customer_id = ? AND is_current = 1
                        """,
                        (cid,),
                    )
                    if fetched is not None:
                        current_scd = fetched
                    latest_applied = candidate
                elif candidate["updated_at"] < current_scd["valid_from"]:
                    # Ignore stale out-of-order updates older than current active version
                    continue
                elif candidate["attribute_hash"] != current_scd["attribute_hash"]:
                    db.execute(
                        conn,
                        """
                        UPDATE silver_customer_history
                        SET valid_to = ?, is_current = 0
                        WHERE history_id = ?
                        """,
                        (candidate["updated_at"], current_scd["history_id"]),
                    )
                    db.execute(
                        conn,
                        """
                        INSERT INTO silver_customer_history
                            (customer_id, email, full_name, country, signup_date, segment_hint,
                             attribute_hash, valid_from, valid_to, is_current, run_id, record_hash)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 1, ?, ?)
                        """,
                        (
                            cid,
                            candidate["email"],
                            candidate["full_name"],
                            candidate["country"],
                            candidate["signup_date"],
                            candidate["segment_hint"],
                            candidate["attribute_hash"],
                            candidate["updated_at"],
                            run_id,
                            candidate["record_hash"],
                        ),
                    )
                    scd2_versions_written += 1
                    fetched = db.fetch_one(
                        conn,
                        """
                        SELECT history_id, attribute_hash, valid_from
                        FROM silver_customer_history
                        WHERE customer_id = ? AND is_current = 1
                        """,
                        (cid,),
                    )
                    if fetched is not None:
                        current_scd = fetched
                    latest_applied = candidate
                elif candidate["updated_at"] > current_scd["valid_from"]:
                    latest_applied = candidate

            if latest_applied is not None:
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
                        latest_applied["customer_id"],
                        latest_applied["email"],
                        latest_applied["full_name"],
                        latest_applied["country"],
                        latest_applied["signup_date"],
                        latest_applied["segment_hint"],
                        latest_applied["updated_at"],
                        latest_applied["record_hash"],
                    ),
                )

        if raw_customers:
            advances["customers"] = WatermarkAdvance(
                entity_name="customers",
                last_ingested_at=max_cust_ingested,
                last_event_timestamp=max_cust_event or max_cust_ingested,
                records_processed=len(raw_customers),
            )

        valid_customer_ids = {
            row["customer_id"]
            for row in db.fetch_all(conn, "SELECT customer_id FROM silver_customers")
        }

        # 2. Validate orders against business bounds and customer referential integrity
        orders_wm = existing_watermarks.get("orders", {}).get("last_ingested_at")
        raw_orders = _fetch_bronze_rows(
            db, conn, table_name="bronze_orders", last_ingested_at=orders_wm, incremental=incremental
        )
        valid_orders = 0
        max_order_ingested = ""
        max_order_event = ""

        for row in raw_orders:
            if row["ingested_at"] > max_order_ingested:
                max_order_ingested = row["ingested_at"]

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

            assert ts_parsed is not None
            assert gross_cents is not None
            assert discount_cents is not None
            if ts_parsed[1] > max_order_event:
                max_order_event = ts_parsed[1]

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

        if raw_orders:
            advances["orders"] = WatermarkAdvance(
                entity_name="orders",
                last_ingested_at=max_order_ingested,
                last_event_timestamp=max_order_event or max_order_ingested,
                records_processed=len(raw_orders),
            )

        valid_order_ids = {
            row["order_id"]
            for row in db.fetch_all(conn, "SELECT order_id FROM silver_orders")
        }

        # 3. Validate order items against valid silver_orders
        items_wm = existing_watermarks.get("order_items", {}).get("last_ingested_at")
        raw_items = _fetch_bronze_rows(
            db, conn, table_name="bronze_order_items", last_ingested_at=items_wm, incremental=incremental
        )
        valid_items = 0
        max_item_ingested = ""

        for row in raw_items:
            if row["ingested_at"] > max_item_ingested:
                max_item_ingested = row["ingested_at"]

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

        if raw_items:
            advances["order_items"] = WatermarkAdvance(
                entity_name="order_items",
                last_ingested_at=max_item_ingested,
                last_event_timestamp=max_item_ingested,
                records_processed=len(raw_items),
            )

        # 4. Validate refunds against valid non-cancelled orders
        non_cancelled_orders = {
            row["order_id"]
            for row in db.fetch_all(
                conn, "SELECT order_id FROM silver_orders WHERE status != 'cancelled'"
            )
        }
        refunds_wm = existing_watermarks.get("refunds", {}).get("last_ingested_at")
        raw_refunds = _fetch_bronze_rows(
            db, conn, table_name="bronze_refunds", last_ingested_at=refunds_wm, incremental=incremental
        )
        valid_refunds = 0
        max_refund_ingested = ""
        max_refund_event = ""

        for row in raw_refunds:
            if row["ingested_at"] > max_refund_ingested:
                max_refund_ingested = row["ingested_at"]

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

            if ts_parsed[1] > max_refund_event:
                max_refund_event = ts_parsed[1]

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

        if raw_refunds:
            advances["refunds"] = WatermarkAdvance(
                entity_name="refunds",
                last_ingested_at=max_refund_ingested,
                last_event_timestamp=max_refund_event or max_refund_ingested,
                records_processed=len(raw_refunds),
            )

        if update_watermarks and advances:
            _advance_watermarks_in_conn(
                db, conn, run_id=run_id, advances=advances, updated_at=now_iso
            )

    return SilverLoadResult(
        customers=len(cust_versions_by_id),
        orders=valid_orders,
        order_items=valid_items,
        refunds=valid_refunds,
        rejected=rejected_count,
        scd2_versions_written=scd2_versions_written,
        watermark_advances=advances,
    )
