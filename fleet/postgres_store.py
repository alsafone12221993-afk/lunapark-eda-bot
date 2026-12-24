"""PostgreSQL persistence primitives for the Fleet cache."""

import json


async def persist_fleet_cache(
    *,
    pool,
    cache_file: str,
    cache_key: str,
    read_json,
    logger,
) -> bool:
    """Persist the compact local Fleet snapshot into bot_state."""
    if pool is None:
        return False
    try:
        payload = read_json(cache_file, {})
        if not isinstance(payload, dict):
            return False
        encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO bot_state (state_key, payload, updated_at)
                   VALUES ($1, $2::jsonb, NOW())
                   ON CONFLICT (state_key) DO UPDATE
                   SET payload = EXCLUDED.payload, updated_at = NOW()""",
                cache_key,
                encoded,
            )
        return True
    except Exception:
        logger.exception("PostgreSQL: не удалось сохранить Fleet cache")
        return False
