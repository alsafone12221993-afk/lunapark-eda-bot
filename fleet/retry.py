"""Retry delay policy for Fleet API requests."""

import asyncio
import random


async def fleet_retry_sleep(
    delay: float,
    attempt: int,
    respect_retry_after: bool = False,
) -> None:
    # Use full jitter for generic failures; never retry earlier than Retry-After.
    ceiling = max(0.5, min(float(delay), 300.0))
    if respect_retry_after:
        extra_jitter = random.uniform(0.0, min(max(ceiling * 0.15, 0.5), 5.0))
        wait_seconds = ceiling + extra_jitter
    else:
        wait_seconds = random.uniform(ceiling * 0.5, ceiling)
    await asyncio.sleep(wait_seconds)

