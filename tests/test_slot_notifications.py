import unittest
from datetime import datetime, timedelta, timezone

from fleet.slot_notifications import (
    DEFAULT_SLOT_NOTIFICATIONS_ENABLED,
    SLOT_EXIT_CONFIRMATION_SECONDS,
    complete_slot_state,
    format_slot_duration,
    observe_slot_status,
    slot_notifications_enabled,
)


class SlotNotificationStateTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 25, 12, 0, tzinfo=timezone.utc)

    def test_notifications_are_enabled_by_default(self):
        self.assertTrue(DEFAULT_SLOT_NOTIFICATIONS_ENABLED)
        self.assertTrue(slot_notifications_enabled({}))
        self.assertTrue(slot_notifications_enabled(None))
        self.assertFalse(slot_notifications_enabled({"slot_notifications_enabled": False}))
        self.assertTrue(slot_notifications_enabled({"slot_notifications_enabled": True}))

    def test_not_working_on_first_observation_does_not_send(self):
        state, action, keep_polling = observe_slot_status({}, "not_working", self.now)
        self.assertEqual(action, "idle")
        self.assertFalse(keep_polling)
        self.assertNotIn("started_at", state)

    def test_only_working_starts_a_session(self):
        state, action, keep_polling = observe_slot_status({}, "working", self.now)
        self.assertEqual(action, "working")
        self.assertTrue(keep_polling)
        self.assertEqual(state["started_at"], self.now.isoformat(timespec="seconds"))

    def test_exit_is_debounced_for_twenty_minutes(self):
        state, _, _ = observe_slot_status({}, "working", self.now)
        state, action, keep_polling = observe_slot_status(state, "not_working", self.now + timedelta(minutes=5))
        self.assertEqual(action, "pending_exit")
        self.assertTrue(keep_polling)
        state, action, keep_polling = observe_slot_status(
            state, "not_working", self.now + timedelta(minutes=20)
        )
        self.assertEqual(action, "pending_exit")
        self.assertTrue(keep_polling)
        state, action, keep_polling = observe_slot_status(
            state, "not_working", self.now + timedelta(minutes=25)
        )
        self.assertEqual(action, "confirmed_exit")
        self.assertFalse(keep_polling)
        self.assertEqual(SLOT_EXIT_CONFIRMATION_SECONDS, 1200)

    def test_returning_to_line_cancels_pending_exit_without_new_session(self):
        state, _, _ = observe_slot_status({}, "working", self.now)
        original_start = state["started_at"]
        state, action, keep_polling = observe_slot_status(
            state, "not_working", self.now + timedelta(minutes=5)
        )
        self.assertEqual(action, "pending_exit")
        state, action, keep_polling = observe_slot_status(
            state, "working", self.now + timedelta(minutes=15)
        )
        self.assertEqual(action, "working")
        self.assertTrue(keep_polling)
        self.assertEqual(state["started_at"], original_start)
        self.assertNotIn("pending_exit_at", state)

    def test_unknown_or_terminal_status_never_confirms_exit(self):
        state, _, _ = observe_slot_status({}, "working", self.now)
        state, action, keep_polling = observe_slot_status(
            state, "blocked", self.now + timedelta(minutes=5)
        )
        self.assertEqual(action, "terminal")
        self.assertFalse(keep_polling)
        state, action, keep_polling = observe_slot_status(
            state, "unknown", self.now + timedelta(minutes=30)
        )
        self.assertEqual(action, "unknown")
        self.assertFalse(keep_polling)

    def test_completed_session_is_cleared_and_remembers_result(self):
        state, _, _ = observe_slot_status({}, "working", self.now)
        state, _, _ = observe_slot_status(state, "not_working", self.now + timedelta(minutes=5))
        completed = complete_slot_state(
            state, self.now + timedelta(minutes=25), "sent"
        )
        self.assertEqual(completed["last_completed_session_id"], state["session_id"])
        self.assertEqual(completed["last_notification_result"], "sent")
        self.assertNotIn("started_at", completed)
        self.assertNotIn("pending_exit_at", completed)

    def test_duration_format(self):
        self.assertEqual(format_slot_duration(0), "0 мин")
        self.assertEqual(format_slot_duration(275 * 60), "4 ч 35 мин")


if __name__ == "__main__":
    unittest.main()
