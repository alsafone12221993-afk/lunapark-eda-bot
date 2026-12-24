"""PostgreSQL connection lifecycle orchestration."""
from __future__ import annotations

import json
from typing import Any, Callable


async def initialize_postgres_cache(
    *,
    get_pool: Callable,
    set_pool: Callable,
    database_url: str,
    diagnose_network: Callable,
    create_pool: Callable,
    schema_ddl: list[str],
    cache_key: str,
    read_json: Callable,
    write_json: Callable,
    cache_file: str,
    merge_payloads: Callable,
    clear_caches: list[dict],
    reset_admin_cache: Callable,
    load_cache: Callable,
    persist_cache: Callable,
    migrate_legacy: Callable,
    replay_local: Callable,
    logger: Any,
) -> bool:
    if get_pool() is not None:
        return True
    if not database_url:
        logger.warning("DATABASE_URL не задан: PostgreSQL отключён, используется локальный JSON-кэш")
        load_cache()
        return False
    network_ok, network_stage = await diagnose_network()
    if not network_ok:
        logger.error(
            "PostgreSQL: соединение остановлено на сетевом этапе (%s); проверь адрес/порт и сетевой доступ Bothost. Продолжаем с JSON-кэшем",
            network_stage,
        )
        load_cache()
        return False
    stage = "postgres_create_pool"
    pool = None
    try:
        logger.info("PostgreSQL: TCP доступен, проверяем SSL и авторизацию")
        pool = await create_pool(dsn=database_url, min_size=1, max_size=5, command_timeout=15, timeout=15)
        set_pool(pool)
        stage = "postgres_schema"
        async with pool.acquire() as conn:
            await conn.execute(
                """CREATE TABLE IF NOT EXISTS bot_state (
                    state_key TEXT PRIMARY KEY, payload JSONB NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )"""
            )
            for statement in schema_ddl:
                await conn.execute(statement)
            stored = await conn.fetchval(
                "SELECT payload::text FROM bot_state WHERE state_key = $1", cache_key
            )
        stage = "postgres_restore_cache"
        if stored:
            database_snapshot = json.loads(stored)
            local_snapshot = read_json(cache_file, {})
            merged_snapshot = merge_payloads(database_snapshot, local_snapshot)
            write_json(cache_file, merged_snapshot)
            logger.info(
                "PostgreSQL: восстановлен Fleet cache из базы; локальный резерв объединён (database_keys=%s local_keys=%s)",
                len(database_snapshot) if isinstance(database_snapshot, dict) else 0,
                len(local_snapshot) if isinstance(local_snapshot, dict) else 0,
            )
        else:
            logger.info("PostgreSQL: сохранённая копия Fleet cache не найдена; выполняется первичная миграция JSON")
            await persist_cache()
        for cache in clear_caches:
            cache.clear()
        reset_admin_cache()
        load_cache()
        stage = "postgres_legacy_migration"
        await migrate_legacy()
        stage = "postgres_local_recovery_merge"
        await replay_local()
        return True
    except Exception as exc:
        logger.error("PostgreSQL: ошибка на этапе %s (%s); продолжаем с JSON-кэшем", stage, type(exc).__name__)
        logger.debug("PostgreSQL traceback", exc_info=True)
        if pool is not None:
            try:
                await pool.close()
            finally:
                set_pool(None)
        load_cache()
        return False


async def close_postgres_cache(*, get_pool: Callable, set_pool: Callable, persist_cache: Callable) -> None:
    pool = get_pool()
    if pool is None:
        return
    try:
        await persist_cache()
    finally:
        try:
            await pool.close()
        finally:
            set_pool(None)
