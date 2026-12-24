"""PostgreSQL recovery orchestration for the Fleet cache.

All application state and business-specific parsing are injected by bot.py.
This module owns only replay order, migration locking and recovery sequencing.
"""
from __future__ import annotations

from typing import Any, Callable


async def migrate_legacy_fleet_cache(
    *,
    pool: Any,
    transactions_cache: dict,
    orders_cache: dict,
    monthly_summaries: dict,
    get_park_by_id: Callable,
    persist_transactions: Callable,
    persist_orders: Callable,
    persist_monthly: Callable,
    logger: Any,
) -> None:
    if pool is None:
        return
    migration_key = "legacy_fleet_json_to_normalized_v1"
    async with pool.acquire() as lock_conn:
        locked = await lock_conn.fetchval(
            "SELECT pg_try_advisory_lock(hashtext($1))", migration_key
        )
        if not locked:
            logger.info("Fleet legacy cache migration is already running in another instance")
            return
        try:
            if await lock_conn.fetchval(
                "SELECT 1 FROM fleet_schema_migrations WHERE migration_key=$1", migration_key
            ):
                return
            migrated_orders = migrated_transactions = migrated_months = 0
            for cache_key, item in list(transactions_cache.items()):
                if not isinstance(item, dict) or not isinstance(item.get("items"), list):
                    continue
                parts = str(cache_key).split(":", 1)
                if len(parts) != 2:
                    continue
                park_id, driver_id = parts
                await persist_transactions(get_park_by_id(park_id), driver_id, item["items"])
                migrated_transactions += len(item["items"])
            for cache_key, item in list(orders_cache.items()):
                if not isinstance(item, dict) or not isinstance(item.get("items"), list):
                    continue
                parts = str(cache_key).split(":", 2)
                if len(parts) != 3:
                    continue
                park_id, driver_id, _month = parts
                await persist_orders(get_park_by_id(park_id), driver_id, item["items"])
                migrated_orders += len(item["items"])
            drivers = set()
            for cache_key in monthly_summaries:
                parts = str(cache_key).split(":", 2)
                if len(parts) == 3:
                    drivers.add((parts[0], parts[1]))
            for park_id, driver_id in drivers:
                await persist_monthly(park_id, driver_id)
                migrated_months += 1
            await lock_conn.execute(
                """INSERT INTO fleet_schema_migrations (migration_key, completed_at)
                   VALUES ($1, NOW())
                   ON CONFLICT (migration_key) DO UPDATE SET completed_at=NOW()""",
                migration_key,
            )
            logger.info(
                "Fleet legacy JSON migration completed: transactions=%s orders=%s courier_month_archives=%s",
                migrated_transactions, migrated_orders, migrated_months,
            )
        finally:
            await lock_conn.execute("SELECT pg_advisory_unlock(hashtext($1))", migration_key)


async def replay_local_fleet_cache(
    *,
    pool: Any,
    transactions_cache: dict,
    orders_cache: dict,
    monthly_summaries: dict,
    sync_state_cache: dict,
    get_park_by_id: Callable,
    persist_transactions: Callable,
    persist_orders: Callable,
    persist_monthly: Callable,
    datetime_from_cache: Callable,
    persist_fleet_cache: Callable,
    logger: Any,
    datetime_now: Callable,
) -> None:
    """Replay local writes after a database outage; each ledger is isolated."""
    if pool is None:
        return
    for cache_key, item in list(transactions_cache.items()):
        if not isinstance(item, dict) or not isinstance(item.get("items"), list):
            continue
        parts = str(cache_key).split(":", 1)
        if len(parts) != 2:
            continue
        try:
            await persist_transactions(get_park_by_id(parts[0]), parts[1], item["items"])
        except Exception as exc:
            logger.warning("PostgreSQL recovery: transactions merge failed driver=%s error=%s", parts[1][:10], type(exc).__name__)
    for cache_key, item in list(orders_cache.items()):
        if not isinstance(item, dict) or not isinstance(item.get("items"), list):
            continue
        parts = str(cache_key).split(":", 2)
        if len(parts) != 3:
            continue
        try:
            await persist_orders(get_park_by_id(parts[0]), parts[1], item["items"])
        except Exception as exc:
            logger.warning("PostgreSQL recovery: orders merge failed driver=%s month=%s error=%s", parts[1][:10], parts[2], type(exc).__name__)
    drivers = set()
    for cache_key in monthly_summaries:
        parts = str(cache_key).split(":", 2)
        if len(parts) == 3:
            drivers.add((parts[0], parts[1]))
    for park_id, driver_id in drivers:
        try:
            await persist_monthly(park_id, driver_id)
        except Exception as exc:
            logger.warning("PostgreSQL recovery: monthly summaries merge failed driver=%s error=%s", driver_id[:10], type(exc).__name__)
    if sync_state_cache:
        async with pool.acquire() as conn:
            for cache_key, state in list(sync_state_cache.items()):
                if not isinstance(state, dict):
                    continue
                parts = str(cache_key).split(":", 1)
                if len(parts) != 2:
                    continue
                park_id, driver_id = parts
                await conn.execute(
                    """INSERT INTO fleet_courier_sync_state
                       (park_id, driver_id, telegram_id, phone, work_status, last_seen_at,
                        next_sync_at, last_sync_at, fail_count, last_error, updated_at)
                       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,NOW())
                       ON CONFLICT (park_id, driver_id) DO UPDATE SET
                         telegram_id=COALESCE(NULLIF(EXCLUDED.telegram_id,''), fleet_courier_sync_state.telegram_id),
                         phone=COALESCE(NULLIF(EXCLUDED.phone,''), fleet_courier_sync_state.phone),
                         work_status=COALESCE(NULLIF(EXCLUDED.work_status,''), fleet_courier_sync_state.work_status),
                         last_seen_at=COALESCE(EXCLUDED.last_seen_at, fleet_courier_sync_state.last_seen_at),
                         next_sync_at=EXCLUDED.next_sync_at,
                         last_sync_at=COALESCE(EXCLUDED.last_sync_at, fleet_courier_sync_state.last_sync_at),
                         fail_count=EXCLUDED.fail_count, last_error=EXCLUDED.last_error, updated_at=NOW()""",
                    park_id, driver_id, str(state.get("telegram_id") or ""),
                    str(state.get("phone") or ""), str(state.get("work_status") or ""),
                    datetime_from_cache(state.get("last_seen_at")) if state.get("last_seen_at") else None,
                    datetime_from_cache(state.get("next_sync_at")) or datetime_now(),
                    datetime_from_cache(state.get("last_sync_at")) if state.get("last_sync_at") else None,
                    int(state.get("fail_count") or 0), str(state.get("last_error") or "")[:300],
                )
    await persist_fleet_cache()
    logger.info(
        "PostgreSQL recovery: локальные данные объединены с БД (transactions=%s month_order_caches=%s monthly_summaries=%s sync_states=%s)",
        len(transactions_cache), len(orders_cache), len(monthly_summaries), len(sync_state_cache),
    )
