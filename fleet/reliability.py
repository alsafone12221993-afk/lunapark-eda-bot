"""Fleet API resilience primitives.

This module owns circuit-breaker state independently from Telegram handlers,
Mini Apps and courier business logic.
"""
from __future__ import annotations

import logging
import time
from typing import Any


class FleetCircuitBreaker:
    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        cooldown_sec: int = 45,
        max_cooldown_sec: int = 300,
        alert_cooldown_sec: int = 900,
        logger: logging.Logger | None = None,
    ) -> None:
        self.failure_threshold = max(3, int(failure_threshold))
        self.cooldown_sec = max(15, int(cooldown_sec))
        self.max_cooldown_sec = max(60, int(max_cooldown_sec))
        self.alert_cooldown_sec = max(300, int(alert_cooldown_sec))
        self.state: dict[str, dict[str, Any]] = {}
        self.last_alert: dict[str, float] = {}
        self.logger = logger or logging.getLogger(__name__)

    def is_open(self, group: str) -> tuple[bool, float]:
        state = self.state.get(group) or {}
        until = float(state.get("opened_until") or 0)
        remaining = until - time.monotonic()
        if remaining > 0:
            return True, remaining
        if until:
            state["opened_until"] = 0.0
            state["failures"] = 0
            self.state[group] = state
        return False, 0.0

    def success(self, group: str) -> None:
        state = self.state.setdefault(group, {})
        state["failures"] = 0
        state["open_count"] = 0
        state["opened_until"] = 0.0
        state["cooldown"] = self.cooldown_sec

    def failure(self, group: str, reason: str) -> None:
        state = self.state.setdefault(group, {})
        failures = int(state.get("failures") or 0) + 1
        state["failures"] = failures
        if failures < self.failure_threshold:
            return
        open_count = int(state.get("open_count") or 0) + 1
        cooldown = min(
            self.max_cooldown_sec,
            self.cooldown_sec * (2 ** min(open_count - 1, 6)),
        )
        state["open_count"] = open_count
        state["cooldown"] = cooldown
        state["opened_until"] = time.monotonic() + cooldown
        state["last_reason"] = reason
        self.logger.error(
            "Fleet circuit OPEN: group=%s cooldown_sec=%s failures=%s reason=%s",
            group, cooldown, failures, reason,
        )
        now_wall = time.time()
        if now_wall - self.last_alert.get(group, 0.0) >= self.alert_cooldown_sec:
            self.last_alert[group] = now_wall
