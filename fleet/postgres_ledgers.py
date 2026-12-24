"""Normalized PostgreSQL writes for courier orders and transactions."""

import hashlib
import json
from decimal import Decimal
from typing import Any


async def persist_courier_orders(
    *,
    pool,
    park: dict[str, str],
    driver_id: str,
    orders: list[dict[str, Any]],
    extract_order_distance_km,
    parse_order_dt,
    extract_order_price,
) -> None:
    if pool is None or not orders:
        return
    park_id = str(park.get("park_id") or "")
    rows: list[tuple[Any, ...]] = []
    for order in orders:
        order_id = str(order.get("id") or "").strip()
        if not order_id:
            raw = json.dumps(
                order, ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), default=str,
            )
            order_id = "hash:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()
        distance = extract_order_distance_km(order)
        rows.append((
            park_id, str(driver_id), order_id, parse_order_dt(order),
            str(order.get("status") or ""),
            Decimal(str(round(extract_order_price(order), 2))),
            Decimal(str(round(distance, 3))) if distance > 0 else None,
            str(order.get("eats_courier_type") or ""),
            json.dumps(order, ensure_ascii=False, separators=(",", ":"), default=str),
        ))
    for offset in range(0, len(rows), 500):
        await pool.executemany(
            """
            INSERT INTO fleet_courier_orders
                (park_id, driver_id, order_id, ended_at, status, order_amount_rub,
                 distance_km, courier_type, payload, synced_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,NOW())
            ON CONFLICT (park_id, driver_id, order_id) DO UPDATE SET
                ended_at=EXCLUDED.ended_at,
                status=EXCLUDED.status,
                order_amount_rub=EXCLUDED.order_amount_rub,
                distance_km=CASE
                    WHEN EXCLUDED.distance_km IS NOT NULL AND EXCLUDED.distance_km > 0
                    THEN EXCLUDED.distance_km
                    ELSE fleet_courier_orders.distance_km
                END,
                courier_type=EXCLUDED.courier_type,
                payload=EXCLUDED.payload,
                synced_at=NOW()
            """,
            rows[offset:offset + 500],
        )


async def persist_courier_transactions(
    *,
    pool,
    park: dict[str, str],
    driver_id: str,
    transactions: list[dict[str, Any]],
    safe_float,
    transaction_key,
    parse_tx_dt,
) -> None:
    if pool is None or not transactions:
        return
    park_id = str(park.get("park_id") or "")
    rows: list[tuple[Any, ...]] = []
    for tx in transactions:
        if not isinstance(tx, dict):
            continue
        amount = safe_float(
            tx.get("amount") if tx.get("amount") is not None else tx.get("value")
        )
        rows.append((
            park_id, str(driver_id), transaction_key(tx),
            parse_tx_dt(tx),
            Decimal(str(amount)),
            str(tx.get("category_id") or ""),
            str(tx.get("category_name") or ""),
            str(tx.get("description") or tx.get("comment") or tx.get("reason") or ""),
            json.dumps(tx, ensure_ascii=False, separators=(",", ":"), default=str),
        ))
    for offset in range(0, len(rows), 500):
        await pool.executemany(
            """
            INSERT INTO fleet_courier_transactions
                (park_id, driver_id, transaction_key, event_at, amount_rub,
                 category_id, category_name, description, payload, synced_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,NOW())
            ON CONFLICT (park_id, driver_id, transaction_key) DO UPDATE SET
                event_at=EXCLUDED.event_at,
                amount_rub=EXCLUDED.amount_rub,
                category_id=EXCLUDED.category_id,
                category_name=EXCLUDED.category_name,
                description=EXCLUDED.description,
                payload=EXCLUDED.payload,
                synced_at=NOW()
            """,
            rows[offset:offset + 500],
        )
