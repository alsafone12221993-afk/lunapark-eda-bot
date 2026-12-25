import unittest
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from fleet.recommendations import build_city_shift_recommendations


class CityShiftRecommendationTests(unittest.TestCase):
    def _observations(self):
        zone = ZoneInfo("Europe/Moscow")
        dates = [
            datetime(2026, 12, 5, tzinfo=zone).date(),
            datetime(2026, 12, 12, tzinfo=zone).date(),
            datetime(2026, 12, 19, tzinfo=zone).date(),
        ]
        rows = []
        for observed_date in dates:
            for hour in range(10, 14):
                local = datetime(observed_date.year, observed_date.month, observed_date.day, hour, tzinfo=zone)
                rows.append({
                    "city": "Москва",
                    "hour_start_utc": local.astimezone(timezone.utc).isoformat(),
                    "income_per_line_hour": 900 + hour,
                    "orders": 7,
                })
        return rows

    def test_recommends_future_four_hour_window_from_matching_weekdays(self):
        zone = ZoneInfo("Europe/Moscow")
        now = datetime(2026, 12, 26, 9, 30, tzinfo=zone)
        result = build_city_shift_recommendations("Москва", self._observations(), now=now)
        self.assertTrue(result["available"])
        self.assertEqual(result["target_date"], "2026-12-26")
        self.assertEqual(result["options"][0]["start_label"], "10:00")
        self.assertEqual(result["options"][0]["end_label"], "14:00")
        self.assertEqual(result["options"][0]["observed_days"], 3)

    def test_requires_three_complete_matching_days(self):
        zone = ZoneInfo("Europe/Moscow")
        now = datetime(2026, 12, 26, 9, 30, tzinfo=zone)
        result = build_city_shift_recommendations("Москва", self._observations()[:8], now=now)
        self.assertFalse(result["available"])
        self.assertIn("недостаточно", result["message"].lower())

    def test_unknown_city_is_explicitly_marked_as_moscow_time(self):
        zone = ZoneInfo("Europe/Moscow")
        result = build_city_shift_recommendations(
            "Незнакомый город", self._observations(),
            now=datetime(2026, 12, 26, 9, 30, tzinfo=zone),
        )
        self.assertTrue(result["timezone_fallback"])


if __name__ == "__main__":
    unittest.main()
