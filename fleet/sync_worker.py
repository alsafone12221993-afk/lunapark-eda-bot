"""Fleet courier background worker loop."""
from __future__ import annotations

import asyncio
from typing import Any, Callable


async def fleet_courier_sync_worker(
    worker_number: int, *, postgres_enabled: Callable, active_interval: int,
    idle_interval: int, refresh_roster: Callable, claim_job: Callable,
    sync_one: Callable, finish_job: Callable, logger: Any,
    sleep: Callable = asyncio.sleep,
) -> None:
    logger.info(
        "Fleet background sync worker started: worker=%s postgres=%s active_interval=%ss idle_interval=%ss",
        worker_number, postgres_enabled(), active_interval, idle_interval,
    )
    while True:
        try:
            await refresh_roster()
            job = await claim_job()
            if not job:
                await sleep(8)
                continue
            park_id, driver_id = str(job.get("park_id") or ""), str(job.get("driver_id") or "")
            try:
                result = await sync_one(job)
                fully_synced = bool(result["income_ok"] and result["orders_ok"])
                if fully_synced:
                    await finish_job(job, True)
                    logger.info(
                        "Fleet background sync OK: worker=%s driver=%s income=%s orders=%s transactions=%s cached_orders=%s",
                        worker_number, result["driver_id"], result["income_ok"],
                        result["orders_ok"], result["transactions"], result["orders"],
                    )
                else:
                    partial_error = (
                        "partial sync: " + ("" if result["income_ok"] else "transactions_unavailable ")
                        + ("" if result["orders_ok"] else "orders_unavailable")
                    ).strip()
                    await finish_job(job, False, partial_error)
                    logger.warning(
                        "Fleet background sync partial: worker=%s driver=%s income=%s orders=%s; retry scheduled with backoff",
                        worker_number, driver_id, result["income_ok"], result["orders_ok"],
                    )
            except asyncio.CancelledError:
                await finish_job(job, False, "worker_cancelled")
                raise
            except Exception as exc:
                await finish_job(job, False, f"{type(exc).__name__}: {exc}")
                logger.warning(
                    "Fleet background sync failed: worker=%s park=%s driver=%s error=%s",
                    worker_number, park_id, driver_id, type(exc).__name__,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Fleet background sync worker loop error: worker=%s", worker_number)
            await sleep(10)
