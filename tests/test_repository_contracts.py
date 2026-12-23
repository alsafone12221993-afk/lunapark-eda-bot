from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class RepositoryContracts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bot = (ROOT / "bot.py").read_text(encoding="utf-8")
        cls.app_js = (ROOT / "miniapp" / "app.js").read_text(encoding="utf-8")
        cls.app_css = (ROOT / "miniapp" / "app.css").read_text(encoding="utf-8")
        cls.app_html = (ROOT / "miniapp" / "index.html").read_text(encoding="utf-8")

    def test_miniapp_api_routes_exist(self):
        self.assertIn('app.router.add_post("/api/miniapp/bootstrap"', self.bot)
        self.assertIn('app.router.add_post("/api/miniapp/stats"', self.bot)
        self.assertIn('app.router.add_post("/api/miniapp/monthly-history"', self.bot)
        self.assertIn('app.router.add_post("/api/miniapp/ask"', self.bot)

    def test_single_cabinet_entry_button(self):
        self.assertIn('Открой личный кабинет: здесь твой баланс', self.bot)
        self.assertIn('"text": "Открыть личный кабинет"', self.bot)
        self.assertNotIn("Выбери раздел личного кабинета:", self.bot)
        self.assertIn('callback_data": "cabinet_back_start"', self.bot)

    def test_per_courier_fleet_endpoints(self):
        self.assertIn("_fetch_driver_profile_by_id", self.bot)
        self.assertIn("/v2/parks/driver-profiles/transactions/list", self.bot)
        self.assertIn("/v2/parks/orders/list", self.bot)
        self.assertIn("eats_courier_type", self.bot)

    def test_background_sync_and_database_tables(self):
        self.assertIn("fleet_courier_sync_worker", self.bot)
        self.assertIn("fleet_courier_sync_state", self.bot)
        self.assertIn("fleet_courier_monthly_summaries", self.bot)
        self.assertIn("LIMIT 1\\n                    FOR UPDATE SKIP LOCKED", self.bot)
        self.assertIn("circuit OPEN", self.bot)
        self.assertIn('"http_429"', self.bot)
        self.assertIn('"🔄 Синхронизация Fleet"', self.bot)
        migration = ROOT / "migrations" / "001_fleet_reliability.sql"
        self.assertTrue(migration.is_file() and migration.stat().st_size > 0)

    def test_miniapp_refresh_and_back_navigation(self):
        self.assertIn("void loadStats(false)", self.app_js)
        self.assertIn("5 * 60 * 1000", self.app_js)
        self.assertIn("refreshOpenCabinet", self.app_js)
        self.assertIn("tg.BackButton.onClick", self.app_js)
        self.assertIn('data-action="back"', self.app_js)

    def test_brand_fonts_are_loaded(self):
        self.assertIn("Instrument Serif", self.app_css)
        self.assertIn("DM Mono", self.app_css)
        self.assertIn("Manrope", self.app_html)

    def test_assets_exist(self):
        for name in ("index.html", "app.css", "app.js"):
            path = ROOT / "miniapp" / name
            self.assertTrue(path.is_file() and path.stat().st_size > 0, name)


if __name__ == "__main__":
    unittest.main()
