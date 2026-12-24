"""Shared aiohttp session lifecycle for Yandex Fleet API."""
from __future__ import annotations

import asyncio
import logging

import aiohttp


class FleetHttpClient:
    """Owns one bounded keep-alive session and its lifecycle lock."""

    def __init__(self, logger: logging.Logger | None = None) -> None:
        self.logger = logger or logging.getLogger(__name__)
        self.session: aiohttp.ClientSession | None = None
        self.lock = asyncio.Lock()

    async def get_session(
        self, fallback: aiohttp.ClientSession | None = None
    ) -> aiohttp.ClientSession:
        if self.session is not None and not self.session.closed:
            return self.session
        async with self.lock:
            if self.session is None or self.session.closed:
                connector = aiohttp.TCPConnector(
                    limit=20,
                    limit_per_host=8,
                    ttl_dns_cache=300,
                    keepalive_timeout=30,
                    enable_cleanup_closed=True,
                )
                self.session = aiohttp.ClientSession(
                    connector=connector,
                    timeout=aiohttp.ClientTimeout(total=70, connect=15, sock_read=60),
                    headers={"Connection": "keep-alive"},
                )
        return self.session

    async def recover(self, expected_session: aiohttp.ClientSession) -> None:
        """Clear cached DNS only for the currently owned, still-open session."""
        async with self.lock:
            if self.session is not expected_session or expected_session.closed:
                return
            connector = expected_session.connector
            if connector is not None:
                try:
                    connector.clear_dns_cache()
                except Exception:
                    self.logger.debug("Fleet DNS cache clear failed", exc_info=True)

    async def close(self) -> None:
        async with self.lock:
            if self.session is not None and not self.session.closed:
                await self.session.close()
            self.session = None
