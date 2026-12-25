"""Small, deterministic state machine for courier end-of-slot notifications."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

DEFAULT_SLOT_NOTIFICATIONS_ENABLED = True
SLOT_EXIT_CONFIRMATION_SECONDS = 20 * 60


def parse_slot_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def slot_notifications_enabled(record: dict[str, Any] | None) -> bool:
    """Existing couriers are enabled by default; only explicit false disables."""
    if not isinstance(record, dict):
        return DEFAULT_SLOT_NOTIFICATIONS_ENABLED
    return record.get("slot_notifications_enabled") is not False


def normalize_slot_work_status(value: Any) -> str:
    raw = str(value or "").strip().casefold()
    normalized = raw.replace("-", "_").replace(" ", "_")
    if normalized in {"working", "работает", "на_линии"}:
        return "working"
    if normalized in {"not_working", "notworking", "offline", "не_на_линии", "не_работает"}:
        return "not_working"
    if normalized in {"fired", "blocked", "уволен", "заблокирован"}:
        return "terminal"
    return "unknown"


def observe_slot_status(
    current_state: dict[str, Any] | None,
    work_status: Any,
    now: datetime,
    confirmation_seconds: int = SLOT_EXIT_CONFIRMATION_SECONDS,
) -> tuple[dict[str, Any], str, bool]:
    """Return (new_state, action, keep_fast_polling).

    Only an explicit transition to not_working can start the exit debounce.
    Unknown, blocked and fired statuses never generate a shift report.
    """
    state = dict(current_state) if isinstance(current_state, dict) else {}
    now_aware = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    observed_at = now_aware.astimezone(timezone.utc).isoformat(timespec="seconds")
    status = normalize_slot_work_status(work_status)
    state["last_status"] = status
    state["last_observed_at"] = observed_at

    if status == "working":
        if not state.get("started_at"):
            state["started_at"] = observed_at
            state["session_id"] = observed_at
        state.pop("pending_exit_at", None)
        return state, "working", True

    if status == "not_working":
        if not state.get("started_at"):
            return state, "idle", False
        pending_at = parse_slot_datetime(state.get("pending_exit_at"))
        if pending_at is None:
            state["pending_exit_at"] = observed_at
            return state, "pending_exit", True
        elapsed = (now_aware - pending_at).total_seconds()
        if elapsed >= max(0, int(confirmation_seconds)):
            return state, "confirmed_exit", False
        return state, "pending_exit", True

    if status == "terminal":
        return state, "terminal", False

    return state, "unknown", False


def complete_slot_state(
    current_state: dict[str, Any],
    completed_at: datetime,
    notification_result: str,
) -> dict[str, Any]:
    state = dict(current_state)
    session_id = str(state.get("session_id") or state.get("started_at") or "")
    if session_id:
        state["last_completed_session_id"] = session_id
    state["last_completed_at"] = (
        completed_at if completed_at.tzinfo else completed_at.replace(tzinfo=timezone.utc)
    ).astimezone(timezone.utc).isoformat(timespec="seconds")
    state["last_notification_result"] = str(notification_result)[:40]
    for key in ("started_at", "session_id", "pending_exit_at", "notification_attempted_at"):
        state.pop(key, None)
    state["last_status"] = "not_working"
    return state


def format_slot_duration(seconds: int | float | None) -> str:
    total = max(0, int(seconds or 0))
    hours, remainder = divmod(total, 3600)
    minutes = remainder // 60
    if hours:
        return f"{hours} ч {minutes} мин"
    return f"{minutes} мин"
