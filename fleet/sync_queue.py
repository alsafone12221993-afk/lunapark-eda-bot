"""Fleet courier sync queue persistence and lease management."""
from __future__ import annotations

import random
import time
from datetime import datetime, timezone
from typing import Any, Callable


async def refresh_roster(
    *, pool: Any, couriers: list[dict], state_cache: dict,
    lock: Any, last_refresh: float, interval_sec: int,
    parse_iso: Callable, save_cache: Callable, logger: Any,
    monotonic: Callable = time.monotonic, now: Callable = time.time,
) -> float:
    current = monotonic()
    if current - last_refresh < interval_sec:
        return last_refresh
    async with lock:
        current = monotonic()
        if current - last_refresh < interval_sec:
            return last_refresh
        if pool is not None:
            rows = [(x["park_id"], x["driver_id"], x["telegram_id"], x["phone"], x["work_status"], x["last_seen_at"]) for x in couriers]
            async with pool.acquire() as conn:
                # Requeue jobs that were stranded by the old text * interval SQL bug.
                await conn.execute(
                    """UPDATE fleet_courier_sync_state
                       SET next_sync_at=NOW(), lease_until=NULL, fail_count=0,
                           last_error=NULL, updated_at=NOW()
                       WHERE last_error LIKE '%operator does not exist: text * interval%'"""
                )
                if rows:
                    await conn.executemany(
                        """INSERT INTO fleet_courier_sync_state
                           (park_id, driver_id, telegram_id, phone, work_status, last_seen_at)
                           VALUES ($1,$2,$3,$4,$5,$6)
                           ON CONFLICT (park_id, driver_id) DO UPDATE SET
                             telegram_id=EXCLUDED.telegram_id, phone=EXCLUDED.phone,
                             work_status=COALESCE(NULLIF(EXCLUDED.work_status,''), fleet_courier_sync_state.work_status),
                             next_sync_at=CASE WHEN EXCLUDED.last_seen_at IS DISTINCT FROM fleet_courier_sync_state.last_seen_at
                               THEN LEAST(fleet_courier_sync_state.next_sync_at, NOW())
                               ELSE fleet_courier_sync_state.next_sync_at END,
                             last_seen_at=EXCLUDED.last_seen_at, updated_at=NOW()""", rows)
        else:
            stamp = now()
            for item in couriers:
                key = f"{item['park_id']}:{item['driver_id']}"
                state = state_cache.get(key)
                if not isinstance(state, dict):
                    state = {"next_sync_at": 0.0, "lease_until": 0.0, "fail_count": 0, "last_sync_at": 0.0}
                old_seen, new_seen = parse_iso(state.get("last_seen_at")), item.get("last_seen_at")
                if new_seen and (old_seen is None or new_seen > old_seen):
                    state["next_sync_at"] = min(float(state.get("next_sync_at") or stamp), stamp)
                state.update({"park_id": item["park_id"], "driver_id": item["driver_id"],
                              "telegram_id": item["telegram_id"], "phone": item["phone"],
                              "work_status": item["work_status"] or state.get("work_status", ""),
                              "last_seen_at": new_seen.isoformat() if new_seen else None})
                state_cache[key] = state
            save_cache()
        logger.info("Fleet sync roster: linked_couriers=%s storage=%s", len(couriers), "postgres" if pool is not None else "local_json")
        return current


async def claim_sync_job(
    *, pool: Any, state_cache: dict, lock: Any, lease_sec: int,
    parse_iso: Callable, save_cache: Callable, now: Callable = time.time,
) -> dict | None:
    if pool is not None:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """WITH candidate AS (
                     SELECT park_id, driver_id FROM fleet_courier_sync_state
                     WHERE next_sync_at <= NOW() AND (lease_until IS NULL OR lease_until < NOW())
                     ORDER BY CASE WHEN last_seen_at >= NOW() - INTERVAL '2 hours' THEN 0 ELSE 1 END,
                              next_sync_at ASC
                     LIMIT 1 FOR UPDATE SKIP LOCKED
                   )
                   UPDATE fleet_courier_sync_state AS state
                   SET lease_until=NOW()+make_interval(secs => $1::double precision), updated_at=NOW()
                   FROM candidate WHERE state.park_id=candidate.park_id AND state.driver_id=candidate.driver_id
                   RETURNING state.*""", lease_sec)
            return dict(row) if row else None
    async with lock:
        stamp = now()
        due = []
        for key, state in state_cache.items():
            if not isinstance(state, dict) or float(state.get("next_sync_at") or 0) > stamp or float(state.get("lease_until") or 0) > stamp:
                continue
            seen = parse_iso(state.get("last_seen_at"))
            recent = bool(seen and (datetime.now(timezone.utc)-seen).total_seconds() <= 7200)
            due.append((0 if recent else 1, float(state.get("next_sync_at") or 0), key, state))
        if not due:
            return None
        due.sort(key=lambda x: (x[0], x[1]))
        _, _, key, state = due[0]
        state["lease_until"] = stamp + lease_sec
        save_cache()
        return dict(state, _cache_key=key)


async def finish_sync_job(
    *, pool: Any, state_cache: dict, job: dict, success: bool, error: str,
    active_interval: int, idle_interval: int, save_cache: Callable,
    parse_iso: Callable | None = None,
    now: Callable = time.time, rand: Callable = random.uniform,
) -> None:
    park_id, driver_id = str(job.get("park_id") or ""), str(job.get("driver_id") or "")
    if not park_id or not driver_id:
        return
    if pool is not None:
        async with pool.acquire() as conn:
            if success:
                await conn.execute(
                    """UPDATE fleet_courier_sync_state SET last_sync_at=NOW(), fail_count=0, last_error=NULL,
                       lease_until=NULL, next_sync_at=NOW()+make_interval(secs => CASE
                         WHEN last_seen_at >= NOW()-INTERVAL '2 hours'
                           OR LOWER(COALESCE(work_status,'')) IN ('working','работает') THEN $3::double precision ELSE $4::double precision END),
                       updated_at=NOW() WHERE park_id=$1 AND driver_id=$2""",
                    park_id, driver_id, int(active_interval*rand(.9,1.1)), int(idle_interval*rand(.9,1.1)))
            else:
                count = int(await conn.fetchval("SELECT fail_count FROM fleet_courier_sync_state WHERE park_id=$1 AND driver_id=$2", park_id, driver_id) or 0)+1
                delay = min(6*3600, 300*(2**min(count-1,6)))+rand(0,60)
                await conn.execute(
                    """UPDATE fleet_courier_sync_state SET fail_count=$3,last_error=$4,lease_until=NULL,
                       next_sync_at=NOW()+make_interval(secs => $5::double precision),updated_at=NOW()
                       WHERE park_id=$1 AND driver_id=$2""",
                    park_id, driver_id, count, str(error)[:300], int(delay))
        return
    key = str(job.get("_cache_key") or f"{park_id}:{driver_id}")
    state = state_cache.setdefault(key, dict(job))
    state["lease_until"] = 0.0
    if success:
        state.update({"last_sync_at": now(), "fail_count": 0, "last_error": ""})
        seen = state.get("last_seen_at")
        seen_dt = parse_iso(seen) if parse_iso else (seen if isinstance(seen, datetime) else None)
        recent = bool(seen_dt and (datetime.now(timezone.utc)-seen_dt).total_seconds() <= 7200)
        interval = active_interval if recent or str(state.get("work_status") or "").lower() in ("working","работает") else idle_interval
        state["next_sync_at"] = now()+int(interval*rand(.9,1.1))
    else:
        count = int(state.get("fail_count") or 0)+1
        state.update({"fail_count":count,"last_error":str(error)[:300],
                      "next_sync_at":now()+min(6*3600,300*(2**min(count-1,6)))+rand(0,60)})
    state_cache[key] = state
    save_cache()
