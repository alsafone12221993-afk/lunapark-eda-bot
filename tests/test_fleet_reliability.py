import os
import tempfile
import unittest

os.environ.setdefault(
    "DATA_DIR",
    os.path.join(tempfile.gettempdir(), "lunapark-fleet-sync-tests"),
)

import bot
from fleet.reliability import FleetCircuitBreaker


class FleetReliabilityModuleTests(unittest.TestCase):
    def test_module_circuit_breaker_opens_and_recovers(self):
        breaker = FleetCircuitBreaker(
            failure_threshold=3,
            cooldown_sec=15,
            max_cooldown_sec=60,
            alert_cooldown_sec=300,
        )
        for _ in range(3):
            breaker.failure("orders", "unit-test")
        opened, remaining = breaker.is_open("orders")
        self.assertTrue(opened)
        self.assertGreater(remaining, 0)
        breaker.success("orders")
        opened, remaining = breaker.is_open("orders")
        self.assertFalse(opened)
        self.assertEqual(remaining, 0)

    def test_module_keeps_groups_isolated(self):
        breaker = FleetCircuitBreaker()
        breaker.failure("orders", "unit-test")
        self.assertEqual(breaker.state["orders"]["failures"], 1)
        self.assertNotIn("transactions", breaker.state)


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

    def test_local_cache_merge_keeps_database_only_entries(self):
        database = {
            "income": {
                "park:driver-a": {"ts": 200, "data": {"month": 200}},
                "park:driver-b": {"ts": 100, "data": {"month": 100}},
            }
        }
        local = {
            "income": {
                "park:driver-a": {"ts": 150, "data": {"month": 150}},
                "park:driver-b": {"ts": 250, "data": {"month": 250}},
                "park:driver-c": {"ts": 300, "data": {"month": 300}},
            }
        }
        merged = bot._merge_fleet_cache_payloads(database, local)
        self.assertEqual(merged["income"]["park:driver-a"]["data"]["month"], 200)
        self.assertEqual(merged["income"]["park:driver-b"]["data"]["month"], 250)
        self.assertEqual(merged["income"]["park:driver-c"]["data"]["month"], 300)

    def test_local_cache_merge_preserves_newer_admin_orders_snapshot(self):
        database = {"orders": {"ts": 200, "data": {"count": 20}}}
        local = {"orders": {"ts": 150, "data": {"count": 15}}}
        merged = bot._merge_fleet_cache_payloads(database, local)
        self.assertEqual(merged["orders"]["data"]["count"], 20)

        newer_local = {"orders": {"ts": 250, "data": {"count": 25}}}
        merged = bot._merge_fleet_cache_payloads(database, newer_local)
        self.assertEqual(merged["orders"]["data"]["count"], 25)

    def test_cache_datetime_accepts_epoch_and_iso_values(self):
        epoch = 1798030800
        from_epoch = bot._fleet_datetime_from_cache(epoch)
        from_iso = bot._fleet_datetime_from_cache("2026-12-23T12:00:00Z")
        self.assertIsNotNone(from_epoch)
        self.assertIsNotNone(from_iso)
        self.assertEqual(from_epoch.tzinfo, from_iso.tzinfo)


if __name__ == "__main__":
    unittest.main()
