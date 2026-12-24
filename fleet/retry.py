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




class FleetRequestPacer:
    """Process-wide request pacing and shared cooldown for Fleet API calls.

    Yandex documents HTTP 429 as a rate-limit response but does not publish
    one universal numeric requests-per-second quota for all Fleet endpoints.
    The configured interval is therefore a conservative client-side policy.
    """

    def __init__(
        self,
        min_interval_sec: float = 0.75,
        max_interval_sec: float = 10.0,
    ) -> None:
        import time

        self._time = time.monotonic
        self._sleep = asyncio.sleep
        self.base_interval = max(0.1, min(float(min_interval_sec), 10.0))
        self.interval = self.base_interval
        self.max_interval = max(self.base_interval, min(float(max_interval_sec), 60.0))
        self._next_request_at = 0.0
        self._cooldown_until = 0.0
        self._lock = asyncio.Lock()

    async def wait_turn(self) -> None:
        """Space request starts globally and honor shared 429 cooldown."""
        async with self._lock:
            now = self._time()
            wait_for = max(
                0.0,
                self._next_request_at - now,
                self._cooldown_until - now,
            )
            if wait_for:
                await self._sleep(wait_for)
            now = self._time()
            self._next_request_at = max(now, self._next_request_at) + self.interval

    async def on_rate_limit(self, retry_after_sec: float = 0.0) -> None:
        """Slow all Fleet requests after a 429, not only the failing endpoint."""
        async with self._lock:
            now = self._time()
            self.interval = min(
                self.max_interval,
                max(self.base_interval, self.interval * 2.0),
            )
            cooldown = max(1.0, min(float(retry_after_sec or 0.0), 300.0))
            self._cooldown_until = max(self._cooldown_until, now + cooldown)

    async def on_success(self) -> None:
        """Gradually return to the configured baseline after successful calls."""
        async with self._lock:
            self.interval = max(self.base_interval, self.interval * 0.9)
