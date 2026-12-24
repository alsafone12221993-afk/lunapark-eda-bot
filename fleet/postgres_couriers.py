"""PostgreSQL persistence and hydration for courier snapshots and month archives."""
from __future__ import annotations

import json
import time
from decimal import Decimal
from datetime import datetime, timedelta, timezone

async def persist_courier_snapshot(*, pool, monthly_summaries, safe_float, park, driver, telegram_id="", last_seen_at=None) -> None:
    _POSTGRES_POOL = pool
    MONTHLY_COURIER_SUMMARIES = monthly_summaries
    _safe_float = safe_float
    driver: dict[str, Any],
    telegram_id: str = "",
    last_seen_at: datetime | None = None,
) -> None:
    if _POSTGRES_POOL is None:
        return
    park_id = str(park.get("park_id") or "")
    driver_id = str(driver.get("id") or "")
    if not (park_id and driver_id):
        return

    prefix = f"{park_id}:{driver_id}:"
    monthly_rows = [
        item for key, item in MONTHLY_COURIER_SUMMARIES.items()
        if key.startswith(prefix) and isinstance(item, dict)
    ]
    profile_payload = json.dumps(driver, ensure_ascii=False, separators=(",", ":"), default=str)
    async with _POSTGRES_POOL.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """
                INSERT INTO fleet_couriers
                    (park_id, driver_id, telegram_id, phone, full_name, city, transport_type,
                     work_status, balance_rub, profile_payload, last_seen_at, last_synced_at, updated_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11,NOW(),NOW())
                ON CONFLICT (park_id, driver_id) DO UPDATE SET
                    telegram_id=EXCLUDED.telegram_id,
                    phone=EXCLUDED.phone,
                    full_name=EXCLUDED.full_name,
                    city=EXCLUDED.city,
                    transport_type=EXCLUDED.transport_type,
                    work_status=EXCLUDED.work_status,
                    balance_rub=EXCLUDED.balance_rub,
                    profile_payload=EXCLUDED.profile_payload,
                    last_seen_at=COALESCE(EXCLUDED.last_seen_at, fleet_couriers.last_seen_at),
                    last_synced_at=NOW(),
                    updated_at=NOW()
                """,
                park_id, driver_id, str(telegram_id or ""),
                str(driver.get("phone") or ""),
                str(driver.get("full_name") or ""),
                str(driver.get("city") or ""),
                str(driver.get("category") or driver.get("transport_hint") or ""),
                str(driver.get("work_status") or ""),
                Decimal(str(round(_safe_float(driver.get("balance")), 2))),
                profile_payload, last_seen_at,
            )
            for monthly in monthly_rows:
                month_key = str(monthly.get("month") or "")
                if not month_key:
                    continue
                await conn.execute(
                    """
                    INSERT INTO fleet_courier_monthly_summaries
                        (park_id, driver_id, month, orders_count, earned_rub, order_amount_rub,
                         distance_km, distance_missing_orders, distance_estimated_orders,
                         transport_type, distance_verb, orders_collected, income_collected,
                         orders_stale, income_stale, updated_at)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,NOW())
                    ON CONFLICT (park_id, driver_id, month) DO UPDATE SET
                        orders_count=COALESCE(EXCLUDED.orders_count, fleet_courier_monthly_summaries.orders_count),
                        earned_rub=COALESCE(EXCLUDED.earned_rub, fleet_courier_monthly_summaries.earned_rub),
                        order_amount_rub=COALESCE(EXCLUDED.order_amount_rub, fleet_courier_monthly_summaries.order_amount_rub),
                        distance_km=COALESCE(EXCLUDED.distance_km, fleet_courier_monthly_summaries.distance_km),
                        distance_missing_orders=COALESCE(EXCLUDED.distance_missing_orders, fleet_courier_monthly_summaries.distance_missing_orders),
                        distance_estimated_orders=COALESCE(EXCLUDED.distance_estimated_orders, fleet_courier_monthly_summaries.distance_estimated_orders),
                        transport_type=COALESCE(EXCLUDED.transport_type, fleet_courier_monthly_summaries.transport_type),
                        distance_verb=COALESCE(EXCLUDED.distance_verb, fleet_courier_monthly_summaries.distance_verb),
                        orders_collected=fleet_courier_monthly_summaries.orders_collected OR EXCLUDED.orders_collected,
                        income_collected=fleet_courier_monthly_summaries.income_collected OR EXCLUDED.income_collected,
                        orders_stale=EXCLUDED.orders_stale,
                        income_stale=EXCLUDED.income_stale,
                        updated_at=NOW()
                    """,
                    park_id, driver_id, month_key,
                    int(monthly["orders"]) if monthly.get("orders") is not None else None,
                    Decimal(str(round(_safe_float(monthly.get("earned_rub")), 2))) if monthly.get("earned_rub") is not None else None,
                    Decimal(str(round(_safe_float(monthly.get("order_amount_rub")), 2))) if monthly.get("order_amount_rub") is not None else None,
                    Decimal(str(round(_safe_float(monthly.get("distance_km")), 2))) if monthly.get("distance_km") is not None else None,
                    int(monthly["distance_missing_orders"]) if monthly.get("distance_missing_orders") is not None else None,
                    int(monthly["distance_estimated_orders"]) if monthly.get("distance_estimated_orders") is not None else None,
                    str(monthly.get("transport_type") or ""),
                    str(monthly.get("distance_verb") or ""),
                    bool(monthly.get("orders_collected")),
                    bool(monthly.get("income_collected")),
                    bool(monthly.get("orders_stale")),
                    bool(monthly.get("income_stale")),
                )

async def merge_order_distances(*, pool, park, driver_id, orders, known_distances) -> None:
    _POSTGRES_POOL = pool
    driver_id: str,
    orders: list[dict[str, Any]],
    known_distances: dict[str, Any],
) -> None:
    if _POSTGRES_POOL is None:
        return
    order_ids = [str(order.get("id") or "").strip() for order in orders if order.get("id")]
    if not order_ids:
        return
    rows = await _POSTGRES_POOL.fetch(
        """
        SELECT order_id, distance_km, synced_at
        FROM fleet_courier_orders
        WHERE park_id=$1 AND driver_id=$2
          AND order_id = ANY($3::text[])
          AND distance_km > 0
        """,
        str(park["park_id"]), str(driver_id), order_ids,
    )
    for row in rows:
        known_distances[f"{park['park_id']}:{row['order_id']}"] = {
            "km": float(row["distance_km"]),
            "ts": row["synced_at"].timestamp() if row["synced_at"] else time.time(),
        }

async def hydrate_courier_cache(*, pool, park, driver_id, transactions_cache, month_orders_cache, monthly_summaries, msk_tz) -> None:
    _POSTGRES_POOL = pool
    DRIVER_TRANSACTIONS_CACHE = transactions_cache
    DRIVER_MONTH_ORDERS_CACHE = month_orders_cache
    MONTHLY_COURIER_SUMMARIES = monthly_summaries
    MSK_TZ = msk_tz
    driver_id: str,
) -> None:
    if _POSTGRES_POOL is None:
        return
    park_id = str(park["park_id"])
    cache_key = f"{park_id}:{driver_id}"
    now_ts = time.time()
    now_utc = datetime.now(timezone.utc)

    if cache_key not in DRIVER_TRANSACTIONS_CACHE:
        rows = await _POSTGRES_POOL.fetch(
            """
            SELECT payload
            FROM fleet_courier_transactions
            WHERE park_id=$1 AND driver_id=$2
              AND (event_at IS NULL OR event_at >= NOW() - INTERVAL '60 days')
            ORDER BY event_at ASC NULLS FIRST
            """,
            park_id, driver_id,
        )
        transactions = []
        for row in rows:
            payload = row["payload"]
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except ValueError:
                    payload = None
            if isinstance(payload, dict):
                transactions.append(payload)
        sync_stamp = await _POSTGRES_POOL.fetchval(
            """
            SELECT last_transactions_sync_at
            FROM fleet_courier_sync_state
            WHERE park_id=$1 AND driver_id=$2
            """,
            park_id, driver_id,
        )
        if rows or sync_stamp:
            last_full_sync = sync_stamp.timestamp() if sync_stamp else now_ts
            DRIVER_TRANSACTIONS_CACHE[cache_key] = {
                "month": datetime.now(MSK_TZ).strftime("%Y-%m"),
                "updated_at": now_ts,
                "stale": False,
                "last_full_sync": last_full_sync,
                "items": transactions,
            }

    current_local = datetime.now(MSK_TZ).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    previous_local = (current_local - timedelta(days=1)).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    for month_start in (previous_local, current_local):
        month_key = month_start.strftime("%Y-%m")
        month_cache_key = f"{park_id}:{driver_id}:{month_key}"
        if month_cache_key in DRIVER_MONTH_ORDERS_CACHE:
            continue
        month_end = (
            month_start.replace(year=month_start.year + 1, month=1)
            if month_start.month == 12
            else month_start.replace(month=month_start.month + 1)
        )
        rows = await _POSTGRES_POOL.fetch(
            """
            SELECT payload
            FROM fleet_courier_orders
            WHERE park_id=$1 AND driver_id=$2
              AND ended_at >= $3 AND ended_at < $4
            ORDER BY ended_at ASC
            """,
            park_id, driver_id,
            month_start.astimezone(timezone.utc),
            month_end.astimezone(timezone.utc),
        )
        orders = []
        for row in rows:
            payload = row["payload"]
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except ValueError:
                    payload = None
            if isinstance(payload, dict):
                orders.append(payload)
        sync_stamp = await _POSTGRES_POOL.fetchval(
            """
            SELECT last_orders_sync_at
            FROM fleet_courier_sync_state
            WHERE park_id=$1 AND driver_id=$2
            """,
            park_id, driver_id,
        )
        if rows or sync_stamp:
            # A successful orders sync may legitimately contain zero orders;
            # the separate sync timestamp preserves that empty snapshot.
            month_end_utc = month_end.astimezone(timezone.utc)
            last_full_sync = (
                month_end_utc.timestamp()
                if month_end_utc <= now_utc
                else (sync_stamp.timestamp() if sync_stamp else now_ts)
            )
            DRIVER_MONTH_ORDERS_CACHE[month_cache_key] = {
                "month": month_key,
                "updated_at": now_ts,
                "last_full_sync": last_full_sync,
                "stale": False,
                "items": orders,
            }

    summary_rows = await _POSTGRES_POOL.fetch(
        """
        SELECT month, orders_count, earned_rub, order_amount_rub, distance_km,
               distance_verb, transport_type, distance_missing_orders,
               distance_estimated_orders, orders_collected, income_collected,
               orders_stale, income_stale, updated_at
        FROM fleet_courier_monthly_summaries
        WHERE park_id=$1 AND driver_id=$2
        """,
        park_id, driver_id,
    )
    for row in summary_rows:
        month_key = str(row["month"])
        key = f"{park_id}:{driver_id}:{month_key}"
        MONTHLY_COURIER_SUMMARIES[key] = {
            "month": month_key,
            "orders": row["orders_count"],
            "earned_rub": float(row["earned_rub"]) if row["earned_rub"] is not None else None,
            "order_amount_rub": float(row["order_amount_rub"]) if row["order_amount_rub"] is not None else None,
            "distance_km": float(row["distance_km"]) if row["distance_km"] is not None else None,
            "distance_verb": row["distance_verb"],
            "transport_type": row["transport_type"],
            "distance_missing_orders": row["distance_missing_orders"],
            "distance_estimated_orders": row["distance_estimated_orders"],
            "orders_collected": bool(row["orders_collected"]),
            "income_collected": bool(row["income_collected"]),
            "orders_stale": bool(row["orders_stale"]),
            "income_stale": bool(row["income_stale"]),
            "updated_at": row["updated_at"].isoformat() if row["updated_at"] else None,
        }

async def persist_monthly_summaries(*, pool, monthly_summaries, safe_float, park_id, driver_id) -> None:
    _POSTGRES_POOL = pool
    MONTHLY_COURIER_SUMMARIES = monthly_summaries
    _safe_float = safe_float
    driver_id: str,
) -> None:
    if _POSTGRES_POOL is None:
        return
    prefix = f"{park_id}:{driver_id}:"
    async with _POSTGRES_POOL.acquire() as conn:
        for key, monthly in MONTHLY_COURIER_SUMMARIES.items():
            if not key.startswith(prefix) or not isinstance(monthly, dict):
                continue
            month_key = str(monthly.get("month") or key.rsplit(":", 1)[-1])
            await conn.execute(
                """
                INSERT INTO fleet_courier_monthly_summaries
                    (park_id, driver_id, month, orders_count, earned_rub, order_amount_rub,
                     distance_km, distance_missing_orders, distance_estimated_orders,
                     transport_type, distance_verb, orders_collected, income_collected,
                     orders_stale, income_stale, updated_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,NOW())
                ON CONFLICT (park_id, driver_id, month) DO UPDATE SET
                    orders_count=COALESCE(EXCLUDED.orders_count, fleet_courier_monthly_summaries.orders_count),
                    earned_rub=COALESCE(EXCLUDED.earned_rub, fleet_courier_monthly_summaries.earned_rub),
                    order_amount_rub=COALESCE(EXCLUDED.order_amount_rub, fleet_courier_monthly_summaries.order_amount_rub),
                    distance_km=COALESCE(EXCLUDED.distance_km, fleet_courier_monthly_summaries.distance_km),
                    distance_missing_orders=COALESCE(EXCLUDED.distance_missing_orders, fleet_courier_monthly_summaries.distance_missing_orders),
                    distance_estimated_orders=COALESCE(EXCLUDED.distance_estimated_orders, fleet_courier_monthly_summaries.distance_estimated_orders),
                    transport_type=COALESCE(EXCLUDED.transport_type, fleet_courier_monthly_summaries.transport_type),
                    distance_verb=COALESCE(EXCLUDED.distance_verb, fleet_courier_monthly_summaries.distance_verb),
                    orders_collected=fleet_courier_monthly_summaries.orders_collected OR EXCLUDED.orders_collected,
                    income_collected=fleet_courier_monthly_summaries.income_collected OR EXCLUDED.income_collected,
                    orders_stale=EXCLUDED.orders_stale,
                    income_stale=EXCLUDED.income_stale,
                    updated_at=NOW()
                """,
                park_id, driver_id, month_key,
                int(monthly["orders"]) if monthly.get("orders") is not None else None,
                Decimal(str(round(_safe_float(monthly.get("earned_rub")), 2))) if monthly.get("earned_rub") is not None else None,
                Decimal(str(round(_safe_float(monthly.get("order_amount_rub")), 2))) if monthly.get("order_amount_rub") is not None else None,
                Decimal(str(round(_safe_float(monthly.get("distance_km")), 2))) if monthly.get("distance_km") is not None else None,
                int(monthly["distance_missing_orders"]) if monthly.get("distance_missing_orders") is not None else None,
                int(monthly["distance_estimated_orders"]) if monthly.get("distance_estimated_orders") is not None else None,
                str(monthly.get("transport_type") or ""),
                str(monthly.get("distance_verb") or ""),
                bool(monthly.get("orders_collected")),
                bool(monthly.get("income_collected")),
                bool(monthly.get("orders_stale")),
                bool(monthly.get("income_stale")),
            )
