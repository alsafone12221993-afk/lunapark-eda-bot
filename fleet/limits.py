"""Fleet API request grouping and concurrency routing."""
from __future__ import annotations

import asyncio


def fleet_request_group(path: str) -> str:
    """Return the concurrency/metrics group for a Fleet API endpoint."""
    if path == "/v1/parks/orders/track":
        return "tracks"
    if path in (
        "/v2/parks/transactions/list",
        "/v2/parks/driver-profiles/transactions/list",
    ):
        return "transactions"
    if path == "/v2/parks/orders/list":
        return "orders"
    return "misc"


def fleet_semaphore_for_path(
    path: str,
    *,
    tracks: asyncio.Semaphore,
    transactions: asyncio.Semaphore,
    orders: asyncio.Semaphore,
    misc: asyncio.Semaphore,
) -> asyncio.Semaphore:
    """Select the pre-created semaphore for an endpoint without owning its lifecycle."""
    group = fleet_request_group(path)
    return {
        "tracks": tracks,
        "transactions": transactions,
        "orders": orders,
    }.get(group, misc)
