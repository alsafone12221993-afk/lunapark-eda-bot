"""PostgreSQL background workers with injected bot dependencies."""

import asyncio
import os


async def postgres_cache_worker(
    *,
    get_pool,
    persist_cache,
    cache_file: str,
    interval_sec: int,
    logger,
) -> None:
    """Periodically mirror the local Fleet JSON cache into PostgreSQL."""
    last_mtime = -1.0
    while True:
        try:
            await asyncio.sleep(interval_sec)
            if get_pool() is None:
                continue
            try:
                mtime = os.path.getmtime(cache_file)
            except OSError:
                continue
            if mtime != last_mtime and await persist_cache():
                last_mtime = mtime
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("PostgreSQL cache worker error")


async def postgres_connection_worker(
    *,
    database_url: str,
    get_pool,
    set_pool,
    healthcheck_interval_sec: int,
    reconnect_interval_sec: int,
    init_cache,
    refresh_roster,
    save_local_cache,
    logger,
) -> None:
    """Monitor PostgreSQL and reconnect while preserving the local JSON fallback."""
    if not database_url:
        logger.info(
            "PostgreSQL reconnect worker: DATABASE_URL отсутствует, повторное подключение отключено"
        )
        return

    while True:
        try:
            await asyncio.sleep(healthcheck_interval_sec)
            pool = get_pool()
            if pool is not None:
                try:
                    async with pool.acquire(timeout=5) as conn:
                        await asyncio.wait_for(conn.fetchval("SELECT 1"), timeout=5)
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning(
                        "PostgreSQL health check failed; переключаемся на локальный резерв: %s",
                        type(exc).__name__,
                    )
                    if get_pool() is pool:
                        set_pool(None)
                    save_local_cache()
                    try:
                        await asyncio.wait_for(pool.close(), timeout=5)
                    except Exception:
                        try:
                            pool.terminate()
                        except Exception:
                            pass

            if get_pool() is None:
                try:
                    logger.warning(
                        "PostgreSQL reconnect: следующая попытка подключения через проверку (интервал=%ss)",
                        reconnect_interval_sec,
                    )
                    recovered = await init_cache()
                    if recovered:
                        await refresh_roster(force=True)
                        logger.info(
                            "PostgreSQL reconnect: соединение восстановлено, локальные данные объединены с БД"
                        )
                    else:
                        await asyncio.sleep(
                            max(0, reconnect_interval_sec - healthcheck_interval_sec)
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.exception(
                        "PostgreSQL reconnect worker error: %s", type(exc).__name__
                    )
                    await asyncio.sleep(reconnect_interval_sec)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("PostgreSQL connection monitor loop error")
            await asyncio.sleep(healthcheck_interval_sec)
