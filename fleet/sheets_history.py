"""Resumable month-by-month historical order import into Google Sheets."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable


def _month_start(raw: str) -> datetime:
    parsed = datetime.strptime(raw, "%Y-%m")
    # Fleet order windows in this project are defined by Moscow calendar months.
    return parsed.replace(tzinfo=timezone(timedelta(hours=3)))


def _next_month(value: datetime) -> datetime:
    if value.month == 12:
        return value.replace(year=value.year + 1, month=1, day=1)
    return value.replace(month=value.month + 1, day=1)


async def sheets_history_import_worker(
    *,
    store: Any,
    get_couriers: Callable[[], list[dict[str, Any]]],
    get_park: Callable[[str], dict[str, str]],
    get_session: Callable[[], Awaitable[Any]],
    fetch_profile: Callable[[Any, dict[str, str], str, str], Awaitable[dict[str, Any] | None]],
    fetch_orders: Callable[[Any, dict[str, str], str, datetime, datetime], Awaitable[list[dict[str, Any]]]],
    parse_profile_start: Callable[[dict[str, Any]], str | None],
    build_order_rows: Callable[[dict[str, str], str, list[dict[str, Any]], str], list[list[Any]]],
    build_monthly_row: Callable[[dict[str, str], str, str, list[dict[str, Any]], str], list[Any]],
    save_state: Callable[[dict[str, dict[str, Any]]], None],
    state_cache: dict[str, dict[str, Any]],
    fallback_start_month: str,
    current_month: Callable[[], str],
    logger: Any,
    interval_sec: float = 20.0,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> None:
    """Import one historical month per linked courier per cycle.

    Each month is committed to the local JSON state and the Sheets IMPORT_STATE
    outbox only after all pages for that month have been fetched successfully.
    Order writes are idempotent by park_id + order_id.
    """
    while True:
        try:
            couriers = get_couriers()
            if not couriers:
                await sleep(interval_sec)
                continue

            session = await get_session()
            current = current_month()

            for courier in couriers:
                park_id = str(courier.get("park_id") or "")
                driver_id = str(courier.get("driver_id") or "")
                phone = str(courier.get("phone") or "")
                if not (park_id and driver_id and phone):
                    continue

                key = f"{park_id}:{driver_id}"
                state = state_cache.get(key)

                if not isinstance(state, dict):
                    remote = await store.import_state_for_courier(park_id, driver_id)
                    if remote:
                        state = {
                            "park_id": park_id,
                            "driver_id": driver_id,
                            "start_month": str(remote[3] or fallback_start_month),
                            "next_month": str(remote[4] or remote[3] or fallback_start_month),
                            "status": str(remote[5] or "pending"),
                            "months_completed": int(remote[6] or 0),
                            "last_error": str(remote[7] or ""),
                        }
                        state_cache[key] = state

                if not isinstance(state, dict):
                    park = get_park(park_id)
                    profile = await fetch_profile(session, park, driver_id, phone)
                    if not profile:
                        logger.warning(
                            "Sheets history: профиль не найден, импорт отложен driver=%s",
                            driver_id[:10],
                        )
                        continue
                    start_month = parse_profile_start(profile) or fallback_start_month
                    state = {
                        "park_id": park_id,
                        "driver_id": driver_id,
                        "start_month": start_month,
                        "next_month": start_month,
                        "status": "pending",
                        "transport_type": str(profile.get("category") or profile.get("transport_hint") or "Курьер"),
                        "months_completed": 0,
                        "last_error": "",
                    }
                    state_cache[key] = state
                    save_state(state_cache)
                    await store.enqueue_rows("IMPORT_STATE", [[
                        key, park_id, driver_id, start_month, start_month,
                        "pending", 0, "", datetime.now(timezone.utc).isoformat(),
                    ]])

                if state.get("status") == "completed":
                    continue

                next_month = str(state.get("next_month") or state.get("start_month") or fallback_start_month)
                if next_month > current:
                    state["status"] = "completed"
                    state["last_error"] = ""
                    state["updated_at"] = datetime.now(timezone.utc).isoformat()
                    save_state(state_cache)
                    await store.enqueue_rows("IMPORT_STATE", [[
                        key, park_id, driver_id, str(state.get("start_month") or ""),
                        next_month, "completed", int(state.get("months_completed") or 0),
                        "", state["updated_at"],
                    ]])
                    continue

                park = get_park(park_id)
                month_from = _month_start(next_month)
                month_to = _next_month(month_from)
                if next_month == current:
                    month_to = datetime.now(timezone.utc)
                if month_to <= month_from:
                    continue

                try:
                    orders = await fetch_orders(session, park, driver_id, month_from, month_to)
                    transport_type = str(state.get("transport_type") or courier.get("transport_type") or "Курьер")
                    order_rows = build_order_rows(park, driver_id, orders, transport_type)
                    monthly_row = build_monthly_row(park, driver_id, next_month, orders, transport_type)

                    if order_rows:
                        await store.enqueue_rows("ORDERS", order_rows)
                    await store.enqueue_rows("MONTHLY_STATS", [monthly_row])

                    next_value = _next_month(month_from).strftime("%Y-%m")
                    completed = int(state.get("months_completed") or 0) + 1
                    state.update({
                        "next_month": next_value,
                        "status": "completed" if next_value > current else "pending",
                        "months_completed": completed,
                        "last_error": "",
                        "updated_at": datetime.now(timezone.utc).isoformat(),
                    })
                    save_state(state_cache)
                    await store.enqueue_rows("IMPORT_STATE", [[
                        key, park_id, driver_id, str(state.get("start_month") or ""),
                        next_value, str(state["status"]), completed, "", state["updated_at"],
                    ]])
                    logger.info(
                        "Sheets history: month imported driver=%s month=%s orders=%s progress_months=%s status=%s",
                        driver_id[:10], next_month, len(orders), completed, state["status"],
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    state["status"] = "pending"
                    state["last_error"] = type(exc).__name__
                    state["updated_at"] = datetime.now(timezone.utc).isoformat()
                    save_state(state_cache)
                    await store.enqueue_rows("IMPORT_STATE", [[
                        key, park_id, driver_id, str(state.get("start_month") or ""),
                        next_month, "pending", int(state.get("months_completed") or 0),
                        type(exc).__name__, state["updated_at"],
                    ]])
                    logger.warning(
                        "Sheets history: month import failed driver=%s month=%s error=%s",
                        driver_id[:10], next_month, type(exc).__name__,
                    )
                    # Avoid spinning repeatedly on one failed API window.
                    await sleep(2.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception(
                "Sheets history worker error: %s",
                type(exc).__name__,
            )
        await sleep(max(5.0, interval_sec))
