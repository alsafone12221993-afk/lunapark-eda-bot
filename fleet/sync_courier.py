"""One-courier Fleet synchronization pipeline."""
from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable


async def sync_one_registered_courier(
    job: dict[str, Any], *,
    normalize_phone: Callable,
    get_park_by_id: Callable,
    get_http_session: Callable,
    fetch_driver_profile: Callable,
    profile_cache: dict,
    get_pool: Callable,
    save_local_cache: Callable,
    hydrate_cache: Callable,
    get_driver_income: Callable,
    get_driver_orders_stats: Callable,
    get_goal_start_dt: Callable,
    goal_days: int,
    store_monthly_summaries: Callable,
    parse_iso: Callable,
    persist_snapshot: Callable,
    sync_state_cache: dict,
    transactions_cache: dict,
    month_orders_cache: dict,
    logger: Any,
    wait_for: Callable = asyncio.wait_for,
    create_task: Callable = asyncio.create_task,
    wait: Callable = asyncio.wait,
    gather: Callable = asyncio.gather,
    now: Callable = time.time,
) -> dict[str, Any]:
    park_id = str(job.get("park_id") or "")
    driver_id = str(job.get("driver_id") or "")
    phone = normalize_phone(str(job.get("phone") or ""))
    telegram_id = str(job.get("telegram_id") or "")
    if not all((park_id, driver_id, phone)):
        raise RuntimeError("sync roster entry is missing park_id, driver_id or verified phone")

    park = get_park_by_id(park_id)
    session = await get_http_session()
    driver = await wait_for(fetch_driver_profile(session, park, driver_id, phone), timeout=18)
    if not driver:
        raise RuntimeError("verified driver profile was not returned by Fleet API")

    profile_cache[f"{park_id}:{driver_id}"] = {"ts": now(), "data": driver}
    if get_pool() is None:
        save_local_cache()
    await hydrate_cache(park, driver_id)

    income_task = create_task(get_driver_income(session, park, driver_id, force_refresh=True))
    stats_task = create_task(get_driver_orders_stats(
        session, park, driver_id,
        goal_start_dt=get_goal_start_dt(telegram_id) if telegram_id else datetime.now(timezone.utc) - timedelta(days=goal_days),
        force_refresh=True,
    ))
    done, pending = await wait({income_task, stats_task}, timeout=85)
    for task in pending:
        task.cancel()
    if pending:
        await gather(*pending, return_exceptions=True)

    def completed_result(task: asyncio.Task) -> Any:
        if task not in done:
            return None
        try:
            return task.result()
        except BaseException:
            return None

    income_result, stats_result = completed_result(income_task), completed_result(stats_task)
    income = income_result if isinstance(income_result, dict) else {}
    stats = stats_result if isinstance(stats_result, dict) else {}
    income_available, stats_available = bool(income), bool(stats.get("ok"))
    income_ok = income_available and not bool(income.get("stale"))
    stats_ok = stats_available and not bool(stats.get("stale"))

    if not income_available and not stats_available:
        reasons = []
        if income_task not in done:
            reasons.append("income_timeout")
        elif income_task.exception():
            reasons.append(type(income_task.exception()).__name__)
        if stats_task not in done:
            reasons.append("orders_timeout")
        elif stats_task.exception():
            reasons.append(type(stats_task.exception()).__name__)
        raise RuntimeError("both courier data sources failed: " + ",".join(reasons or ["empty_response"]))
    if not income_ok and not stats_ok:
        raise RuntimeError("no fresh Fleet snapshot available; saved stale data will remain visible")

    if stats.get("monthly") or income.get("monthly_totals"):
        store_monthly_summaries(park, driver, stats, income)

    pool = get_pool()
    if pool is not None:
        await pool.execute(
            """UPDATE fleet_courier_sync_state
               SET last_orders_sync_at=CASE WHEN $3 THEN NOW() ELSE last_orders_sync_at END,
                   last_transactions_sync_at=CASE WHEN $4 THEN NOW() ELSE last_transactions_sync_at END,
                   updated_at=NOW() WHERE park_id=$1 AND driver_id=$2""",
            park_id, driver_id, stats_ok, income_ok,
        )

    last_seen_at = parse_iso(job.get("last_seen_at"))
    await persist_snapshot(park, driver, telegram_id=telegram_id, last_seen_at=last_seen_at)

    pool = get_pool()
    if pool is not None:
        await pool.execute(
            """UPDATE fleet_courier_sync_state SET work_status=$3, updated_at=NOW()
               WHERE park_id=$1 AND driver_id=$2""",
            park_id, driver_id, str(driver.get("work_status") or ""),
        )
    else:
        key = str(job.get("_cache_key") or f"{park_id}:{driver_id}")
        state = sync_state_cache.setdefault(key, dict(job))
        state["work_status"] = str(driver.get("work_status") or "")
        sync_state_cache[key] = state

    return {
        "driver_id": driver_id,
        "income_ok": income_ok,
        "orders_ok": stats_ok,
        "transactions": len((transactions_cache.get(f"{park_id}:{driver_id}") or {}).get("items") or []),
        "orders": sum(
            len(item.get("items") or [])
            for key, item in month_orders_cache.items()
            if key.startswith(f"{park_id}:{driver_id}:") and isinstance(item, dict)
        ),
    }
