"""Normalized PostgreSQL schema for persistent Fleet courier data."""

FLEET_RELIABILITY_DDL = (
    """
    CREATE TABLE IF NOT EXISTS fleet_couriers (
        park_id TEXT NOT NULL,
        driver_id TEXT NOT NULL,
        telegram_id TEXT,
        phone TEXT,
        full_name TEXT,
        city TEXT,
        transport_type TEXT,
        work_status TEXT,
        balance_rub NUMERIC(14,2),
        profile_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
        last_seen_at TIMESTAMPTZ,
        last_synced_at TIMESTAMPTZ,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (park_id, driver_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_courier_orders (
        park_id TEXT NOT NULL,
        driver_id TEXT NOT NULL,
        order_id TEXT NOT NULL,
        ended_at TIMESTAMPTZ,
        status TEXT,
        order_amount_rub NUMERIC(14,2),
        distance_km NUMERIC(12,3),
        courier_type TEXT,
        payload JSONB NOT NULL,
        synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (park_id, driver_id, order_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_courier_transactions (
        park_id TEXT NOT NULL,
        driver_id TEXT NOT NULL,
        transaction_key TEXT NOT NULL,
        event_at TIMESTAMPTZ,
        amount_rub NUMERIC(14,4),
        category_id TEXT,
        category_name TEXT,
        description TEXT,
        payload JSONB NOT NULL,
        synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (park_id, driver_id, transaction_key)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_courier_monthly_summaries (
        park_id TEXT NOT NULL,
        driver_id TEXT NOT NULL,
        month TEXT NOT NULL,
        orders_count INTEGER,
        earned_rub NUMERIC(14,2),
        order_amount_rub NUMERIC(14,2),
        distance_km NUMERIC(14,2),
        distance_missing_orders INTEGER,
        distance_estimated_orders INTEGER,
        transport_type TEXT,
        distance_verb TEXT,
        orders_collected BOOLEAN NOT NULL DEFAULT FALSE,
        income_collected BOOLEAN NOT NULL DEFAULT FALSE,
        orders_stale BOOLEAN NOT NULL DEFAULT FALSE,
        income_stale BOOLEAN NOT NULL DEFAULT FALSE,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (park_id, driver_id, month)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_courier_sync_state (
        park_id TEXT NOT NULL,
        driver_id TEXT NOT NULL,
        telegram_id TEXT,
        phone TEXT,
        work_status TEXT,
        last_seen_at TIMESTAMPTZ,
        next_sync_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        lease_until TIMESTAMPTZ,
        last_sync_at TIMESTAMPTZ,
        last_orders_sync_at TIMESTAMPTZ,
        last_transactions_sync_at TIMESTAMPTZ,
        fail_count INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (park_id, driver_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fleet_orders_driver_ended ON fleet_courier_orders (park_id, driver_id, ended_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_fleet_transactions_driver_event ON fleet_courier_transactions (park_id, driver_id, event_at DESC)",
    "ALTER TABLE fleet_courier_sync_state ADD COLUMN IF NOT EXISTS last_orders_sync_at TIMESTAMPTZ",
    "ALTER TABLE fleet_courier_sync_state ADD COLUMN IF NOT EXISTS last_transactions_sync_at TIMESTAMPTZ",
    "CREATE INDEX IF NOT EXISTS idx_fleet_sync_due ON fleet_courier_sync_state (next_sync_at, lease_until)",
    "CREATE INDEX IF NOT EXISTS idx_fleet_monthly_driver_month ON fleet_courier_monthly_summaries (park_id, driver_id, month DESC)",
    """
    CREATE TABLE IF NOT EXISTS fleet_schema_migrations (
        migration_key TEXT PRIMARY KEY,
        completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
)
