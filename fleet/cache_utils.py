"""Pure helpers for Fleet cache timestamps and merge semantics."""

from datetime import datetime, timezone
import hashlib
import json
from typing import Any


def fleet_parse_iso(raw: Any) -> datetime | None:
    if not raw:
        return None
    try:
        value = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def fleet_cache_entry_timestamp(item: Any) -> float:
    if not isinstance(item, dict):
        return 0.0
    timestamps: list[float] = []
    for field in (
        "ts", "updated_at", "last_sync_at", "last_orders_sync_at",
        "last_transactions_sync_at", "last_full_sync", "next_sync_at",
    ):
        value = item.get(field)
        if isinstance(value, (int, float)):
            timestamps.append(float(value))
        elif value:
            parsed = fleet_parse_iso(value)
            if parsed:
                timestamps.append(parsed.timestamp())
    return max(timestamps, default=0.0)


def merge_fleet_cache_payloads(database_payload: Any, local_payload: Any) -> dict[str, Any]:
    """Merge local fallback data without replacing newer database entries."""
    merged = dict(database_payload) if isinstance(database_payload, dict) else {}
    if not isinstance(local_payload, dict):
        return merged
    for cache_name, local_value in local_payload.items():
        database_value = merged.get(cache_name)
        if not isinstance(local_value, dict):
            if cache_name not in merged:
                merged[cache_name] = local_value
            continue
        if cache_name == "orders" and "data" in local_value:
            if (
                not isinstance(database_value, dict)
                or fleet_cache_entry_timestamp(local_value) >= fleet_cache_entry_timestamp(database_value)
            ):
                merged[cache_name] = local_value
            continue
        if isinstance(database_value, dict):
            combined = dict(database_value)
            for key, local_item in local_value.items():
                database_item = combined.get(key)
                if (
                    key not in combined
                    or fleet_cache_entry_timestamp(local_item) >= fleet_cache_entry_timestamp(database_item)
                ):
                    combined[key] = local_item
            merged[cache_name] = combined
        else:
            merged[cache_name] = local_value
    return merged


def fleet_datetime_from_cache(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        if value <= 0:
            return None
        try:
            return datetime.fromtimestamp(float(value), tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    return fleet_parse_iso(value)


def transaction_cache_item_key(tx: dict[str, Any]) -> str:
    """Return a stable transaction key, hashing content when Fleet omits an ID."""
    for field in ("id", "transaction_id", "transactionId", "event_id"):
        value = str(tx.get(field) or "").strip()
        if value:
            return f"id:{value}"
    raw = json.dumps(tx, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return "hash:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()
