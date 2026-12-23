import os
import tempfile
import unittest

os.environ.setdefault(
    "DATA_DIR",
    os.path.join(tempfile.gettempdir(), "lunapark-fleet-sync-tests"),
)

import bot


class FleetReliabilityTests(unittest.TestCase):
    def test_completed_order_statuses(self):
        self.assertTrue(bot._is_completed_order_status("complete"))
        self.assertTrue(bot._is_completed_order_status("delivered"))
        self.assertFalse(bot._is_completed_order_status("cancelled"))

    def test_distance_verb_uses_courier_mode(self):
        self.assertEqual(bot._courier_distance_verb("пеший курьер"), "прошёл")
        self.assertEqual(bot._courier_distance_verb("bicycle"), "проехал")
        self.assertEqual(bot._courier_distance_verb("пеший велосипед"), "прошёл и проехал")

    def test_transaction_deduplication_key_is_stable(self):
        tx = {"event_at": "2026-12-23T09:00:00Z", "amount": "250.00", "description": "test"}
        first = bot._transaction_cache_item_key(tx)
        second = bot._transaction_cache_item_key(dict(reversed(list(tx.items()))))
        self.assertEqual(first, second)
        self.assertTrue(first.startswith("hash:"))

    def test_transaction_key_prefers_fleet_id(self):
        self.assertEqual(
            bot._transaction_cache_item_key({"id": "tx-123", "amount": "100"}),
            "id:tx-123",
        )

    def test_circuit_breaker_opens_and_closes(self):
        group = "unit-test-circuit"
        bot.FLEET_CIRCUIT_STATE.pop(group, None)
        for _ in range(bot.FLEET_CIRCUIT_FAILURE_THRESHOLD):
            bot._fleet_circuit_failure(group, "test")
        is_open, remaining = bot._fleet_circuit_is_open(group)
        self.assertTrue(is_open)
        self.assertGreater(remaining, 0)
        bot._fleet_circuit_success(group)
        is_open, remaining = bot._fleet_circuit_is_open(group)
        self.assertFalse(is_open)
        self.assertEqual(remaining, 0)
        bot.FLEET_CIRCUIT_STATE.pop(group, None)

    def test_sync_intervals_have_safe_minimums(self):
        self.assertGreaterEqual(bot.FLEET_SYNC_ACTIVE_INTERVAL_SEC, 300)
        self.assertGreaterEqual(bot.FLEET_SYNC_IDLE_INTERVAL_SEC, 900)
        self.assertGreaterEqual(bot.FLEET_SYNC_LEASE_SEC, 90)

    def test_normalized_schema_contains_core_tables(self):
        schema = "\n".join(bot.FLEET_RELIABILITY_DDL)
        for table in (
            "fleet_couriers",
            "fleet_courier_orders",
            "fleet_courier_transactions",
            "fleet_courier_monthly_summaries",
            "fleet_courier_sync_state",
        ):
            self.assertIn(table, schema)


if __name__ == "__main__":
    unittest.main()
