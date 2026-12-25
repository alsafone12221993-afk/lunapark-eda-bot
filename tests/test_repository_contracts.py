from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class FleetLimitsTests(unittest.TestCase):
    def test_request_groups(self):
        from fleet.limits import fleet_request_group

        self.assertEqual(fleet_request_group("/v1/parks/orders/track"), "tracks")
        self.assertEqual(fleet_request_group("/v2/parks/transactions/list"), "transactions")
        self.assertEqual(fleet_request_group("/v2/parks/driver-profiles/transactions/list"), "transactions")
        self.assertEqual(fleet_request_group("/v2/parks/orders/list"), "orders")
        self.assertEqual(fleet_request_group("/v1/parks/driver-profiles/list"), "misc")

    def test_semaphore_routing_reuses_injected_instances(self):
        import asyncio
        from fleet.limits import fleet_semaphore_for_path

        semaphores = {
            "tracks": asyncio.Semaphore(1),
            "transactions": asyncio.Semaphore(2),
            "orders": asyncio.Semaphore(3),
            "misc": asyncio.Semaphore(4),
        }
        self.assertIs(
            fleet_semaphore_for_path("/v1/parks/orders/track", **semaphores),
            semaphores["tracks"],
        )
        self.assertIs(
            fleet_semaphore_for_path("/v2/parks/orders/list", **semaphores),
            semaphores["orders"],
        )
        self.assertIs(
            fleet_semaphore_for_path("/unknown", **semaphores),
            semaphores["misc"],
        )


class FleetSyncQueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_finish_job_parses_iso_last_seen_for_active_interval(self):
        from datetime import datetime, timezone
        from fleet.sync_queue import finish_sync_job

        state_cache = {
            "park:driver": {
                "park_id": "park",
                "driver_id": "driver",
                "last_seen_at": datetime.now(timezone.utc).isoformat(),
                "work_status": "",
                "fail_count": 2,
            }
        }
        await finish_sync_job(
            pool=None,
            state_cache=state_cache,
            job={"park_id": "park", "driver_id": "driver", "_cache_key": "park:driver"},
            success=True,
            error="",
            active_interval=100,
            idle_interval=1000,
            save_cache=lambda: None,
            parse_iso=lambda value: datetime.fromisoformat(value).astimezone(timezone.utc),
            now=lambda: 1000.0,
            rand=lambda low, high: 1.0,
        )
        self.assertEqual(state_cache["park:driver"]["next_sync_at"], 1100.0)
        self.assertEqual(state_cache["park:driver"]["fail_count"], 0)


class RepositoryContracts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bot = (ROOT / "bot.py").read_text(encoding="utf-8")
        cls.app_js = (ROOT / "miniapp" / "app.js").read_text(encoding="utf-8")
        cls.app_css = (ROOT / "miniapp" / "app.css").read_text(encoding="utf-8")
        cls.app_html = (ROOT / "miniapp" / "index.html").read_text(encoding="utf-8")
        cls.admin_js = (ROOT / "miniapp" / "admin.js").read_text(encoding="utf-8")
        cls.admin_css = (ROOT / "miniapp" / "admin.css").read_text(encoding="utf-8")
        cls.admin_html = (ROOT / "miniapp" / "admin.html").read_text(encoding="utf-8")

    def test_miniapp_api_routes_exist(self):
        self.assertIn('app.router.add_post("/api/miniapp/bootstrap"', self.bot)
        self.assertIn('app.router.add_post("/api/miniapp/stats"', self.bot)
        self.assertIn('app.router.add_post("/api/miniapp/monthly-history"', self.bot)
        self.assertIn('app.router.add_post("/api/miniapp/ask"', self.bot)

    def test_single_cabinet_entry_button(self):
        self.assertIn('"text": "📱 Открыть личный кабинет"', self.bot)
        self.assertIn('"web_app": {"url": MINI_APP_URL}', self.bot)
        self.assertIn('"type": "web_app", "text": "Кабинет"', self.bot)
        self.assertNotIn('Открой личный кабинет: здесь твой баланс', self.bot)
        self.assertIn('async def show_courier_welcome', self.bot)
        self.assertNotIn("Выбери раздел личного кабинета:", self.bot)

    def test_notification_preferences_are_managed_only_inside_miniapp(self):
        self.assertIn('app.router.add_post("/api/miniapp/settings", handle_miniapp_settings)', self.bot)
        self.assertIn('action != "slot_notifications"', self.bot)
        self.assertIn('set_slot_notifications_enabled(chat_id, enabled)', self.bot)
        self.assertNotIn("def slot_notification_keyboard(", self.bot)
        self.assertNotIn("async def show_slot_notification_settings(", self.bot)
        self.assertNotIn("reply_markup=slot_notification_keyboard", self.bot)
        self.assertIn('data-action="toggle-notifications"', self.app_js)
        self.assertIn('data-action="toggle-notifications"', self.app_js)

    def test_admin_permissions_use_only_authenticated_telegram_user_id(self):
        admin_check = self.bot.split("def is_admin_user(", 1)[1].split("def get_admin_period_days(", 1)[0]
        super_check = self.bot.split("def is_superadmin_user(", 1)[1].split("def is_admin_user(", 1)[0]
        self.assertIn('candidate in set(load_admin_config()["admins"])', admin_check)
        self.assertNotIn("chat_id) in", admin_check)
        self.assertIn("candidate == SUPERADMIN_ID", super_check)
        self.assertNotIn("chat_id) ==", super_check)
        self.assertIn("auth_date", self.bot)
        self.assertIn("hmac.compare_digest", self.bot)
        self.assertIn("X-Telegram-Bot-Api-Secret-Token", self.bot)

    def test_admin_access_fails_closed_without_explicit_superadmin_id(self):
        self.assertIn('SUPERADMIN_ID = os.getenv("SUPERADMIN_ID", "").strip()', self.bot)
        self.assertIn('if not SUPERADMIN_ID or not SUPERADMIN_ID.isdigit():', self.bot)
        self.assertIn('admin_set: set[str] = set()', self.bot)
        self.assertNotIn('SUPERADMIN_ID = os.getenv("SUPERADMIN_ID", "673430213")', self.bot)

    def test_admin_can_return_to_start_from_cabinet_and_miniapp(self):
        self.assertIn("force_start: bool = False", self.bot)
        self.assertIn("force_start=True", self.bot)
        self.assertIn('if action == "start":', self.bot)
        self.assertIn('data-action="start"', self.admin_js)
        self.assertIn('tg.close()', self.admin_js)

    def test_net_income_maps_fleet_fee_category_groups(self):
        self.assertIn('"/v2/parks/transactions/categories/list"', self.bot)
        self.assertIn('category_groups.get(category_id)', self.bot)
        self.assertIn('"platform_fees"', self.bot)
        self.assertIn('"partner_fees"', self.bot)
        self.assertIn('"is_affecting_driver_balance": True', self.bot)

    def test_admin_init_data_has_shorter_replay_window(self):
        self.assertIn("max_age_sec: int | None = None", self.bot)
        self.assertIn('ADMIN_MINI_APP_MAX_INIT_AGE_SEC", "900"', self.bot)
        self.assertIn("max_age_sec=admin_max_age", self.bot)
        self.assertIn("now_ts - auth_date > allowed_age", self.bot)

    def test_income_uses_signed_tax_and_commission_transactions_to_kopecks(self):
        self.assertIn('Decimal("0.01")', self.bot)
        self.assertIn("ROUND_HALF_UP", self.bot)
        self.assertIn("def _decimal_transaction_amount(", self.bot)
        skip_terms = self.bot.split("_INCOME_SKIP_ALWAYS =", 1)[1].splitlines()[0]
        self.assertNotIn('"налог"', skip_terms)
        self.assertNotIn('"ндфл"', skip_terms)
        self.assertIn('_round_money_decimal(totals["month"])', self.bot)
        self.assertIn("_fmt_rub_exact", self.bot)
        self.assertIn("minimumFractionDigits: 2", self.app_js)
        self.assertIn("Чистый доход", self.app_js)

    def test_admin_miniapp_is_authenticated_and_routed(self):
        self.assertIn('app.router.add_get("/adminapp"', self.bot)
        self.assertIn('app.router.add_post("/api/adminapp/dashboard"', self.bot)
        self.assertIn('_validate_miniapp_init_data', self.bot)
        self.assertIn('is_admin_user(admin_id, admin_id)', self.bot)
        self.assertIn('last_reason', self.bot)
        self.assertIn('data-action="reload"', self.admin_js)
        self.assertIn('period-select', self.admin_js)

    def test_fleet_circuit_does_not_send_telegram_alerts(self):
        circuit_block = self.bot.split('def _fleet_circuit_failure', 1)[1].split('async def _fleet_retry_sleep', 1)[0]
        self.assertNotIn('create_task(_notify_fleet_circuit_open', circuit_block)
        self.assertNotIn('await tg_send_text(', circuit_block)


    def test_fleet_request_client_is_extracted_and_wired(self):
        client_path = ROOT / "fleet" / "client.py"
        self.assertTrue(client_path.is_file())
        client = client_path.read_text(encoding="utf-8")
        self.assertIn("async def post_fleet_with_retry(", client)
        self.assertIn('if resp.status == 429:', client)
        self.assertIn("respect_retry_after=respect_retry_after", client)
        self.assertIn("circuit_failure(group, last_err)", client)
        self.assertIn("await recover_http_session(http_session)", client)
        self.assertIn("return await post_fleet_with_retry(", self.bot)
        self.assertIn("from fleet.client import post_fleet_with_retry", self.bot)


    def test_fleet_retry_policy_is_extracted_and_wired(self):
        retry_path = ROOT / "fleet" / "retry.py"
        self.assertTrue(retry_path.is_file())
        retry = retry_path.read_text(encoding="utf-8")
        self.assertIn("async def fleet_retry_sleep(", retry)
        self.assertIn("respect_retry_after", retry)
        self.assertIn("random.uniform", retry)
        self.assertIn("await asyncio.sleep(wait_seconds)", retry)
        self.assertIn("await fleet_retry_sleep(delay, attempt, respect_retry_after)", self.bot)
        self.assertIn("from fleet.retry import fleet_retry_sleep", self.bot)


    def test_fleet_metrics_worker_is_extracted_and_wired(self):
        metrics_path = ROOT / "fleet" / "metrics.py"
        self.assertTrue(metrics_path.is_file())
        metrics = metrics_path.read_text(encoding="utf-8")
        self.assertIn("async def fleet_metrics_worker(", metrics)
        self.assertIn("async with metrics_lock:", metrics)
        self.assertIn("request_metrics.items()", metrics)
        self.assertIn("await asyncio.sleep(interval_sec)", metrics)
        self.assertIn("await run_fleet_metrics_worker(", self.bot)
        self.assertIn("from fleet.metrics import fleet_metrics_worker as run_fleet_metrics_worker", self.bot)


    def test_fleet_auth_headers_are_extracted_and_wired(self):
        auth_path = ROOT / "fleet" / "auth.py"
        self.assertTrue(auth_path.is_file())
        auth = auth_path.read_text(encoding="utf-8")
        for header in ("X-Park-ID", "X-Client-ID", "X-API-Key", "Content-Type", "Accept-Language"):
            self.assertIn(header, auth)
        self.assertIn("return yandex_headers(park)", self.bot)
        self.assertIn("from fleet.auth import yandex_headers", self.bot)


    def test_fleet_cache_utils_are_extracted_and_wired(self):
        cache_path = ROOT / "fleet" / "cache_utils.py"
        self.assertTrue(cache_path.is_file())
        cache = cache_path.read_text(encoding="utf-8")
        for symbol in (
            "def fleet_parse_iso(",
            "def fleet_cache_entry_timestamp(",
            "def merge_fleet_cache_payloads(",
            "def fleet_datetime_from_cache(",
        ):
            self.assertIn(symbol, cache)
        self.assertIn("return fleet_parse_iso(raw)", self.bot)
        self.assertIn("return fleet_cache_entry_timestamp(item)", self.bot)
        self.assertIn("return merge_fleet_cache_payloads(database_payload, local_payload)", self.bot)
        self.assertIn("from fleet.cache_utils import", self.bot)


    def test_fleet_transaction_cache_key_is_extracted_and_wired(self):
        cache_path = ROOT / "fleet" / "cache_utils.py"
        cache = cache_path.read_text(encoding="utf-8")
        self.assertIn("def transaction_cache_item_key(", cache)
        self.assertIn("hashlib.sha256(raw.encode", cache)
        self.assertIn("return transaction_cache_item_key(tx)", self.bot)
        self.assertIn("    transaction_cache_item_key,", self.bot)


    def test_fleet_postgres_schema_is_extracted_and_wired(self):
        schema_path = ROOT / "fleet" / "schema.py"
        self.assertTrue(schema_path.is_file())
        schema = schema_path.read_text(encoding="utf-8")
        for table in (
            "fleet_couriers",
            "fleet_courier_orders",
            "fleet_courier_transactions",
            "fleet_courier_monthly_summaries",
            "fleet_courier_sync_state",
            "fleet_schema_migrations",
        ):
            self.assertIn(table, schema)
        self.assertIn("FLEET_RELIABILITY_DDL = FLEET_SCHEMA_DDL", self.bot)
        self.assertIn("from fleet.schema import FLEET_SCHEMA_DDL", self.bot)


    def test_fleet_postgres_ledgers_are_extracted_and_wired(self):
        ledger_path = ROOT / "fleet" / "postgres_ledgers.py"
        self.assertTrue(ledger_path.is_file())
        ledgers = ledger_path.read_text(encoding="utf-8")
        self.assertIn("async def persist_courier_orders(", ledgers)
        self.assertIn("async def persist_courier_transactions(", ledgers)
        self.assertIn("ON CONFLICT (park_id, driver_id, order_id)", ledgers)
        self.assertIn("ON CONFLICT (park_id, driver_id, transaction_key)", ledgers)
        self.assertIn("await persist_courier_orders(", self.bot)
        self.assertIn("await persist_courier_transactions(", self.bot)
        self.assertIn("from fleet.postgres_ledgers import", self.bot)

    def test_fleet_postgres_store_is_extracted_and_wired(self):
        store_path = ROOT / "fleet" / "postgres_store.py"
        self.assertTrue(store_path.is_file())
        store = store_path.read_text(encoding="utf-8")
        self.assertIn("async def persist_fleet_cache(", store)
        self.assertIn("INSERT INTO bot_state", store)
        self.assertIn("pool=_POSTGRES_POOL,", self.bot)
        self.assertIn("from fleet.postgres_store import persist_fleet_cache", self.bot)

    def test_fleet_postgres_workers_are_extracted_and_wired(self):
        workers_path = ROOT / "fleet" / "postgres_workers.py"
        self.assertTrue(workers_path.is_file())
        workers = workers_path.read_text(encoding="utf-8")
        self.assertIn("async def postgres_cache_worker(", workers)
        self.assertIn("async def postgres_connection_worker(", workers)
        self.assertIn("await asyncio.wait_for(pool.close(), timeout=5)", workers)
        self.assertIn("pool.terminate()", workers)
        self.assertIn("await refresh_roster(force=True)", workers)
        self.assertIn("await run_postgres_cache_worker(", self.bot)
        self.assertIn("await run_postgres_connection_worker(", self.bot)
        self.assertIn("from fleet.postgres_workers import", self.bot)

    def test_fleet_postgres_diagnostics_are_extracted_and_wired(self):
        postgres_path = ROOT / "fleet" / "postgres.py"
        self.assertTrue(postgres_path.is_file())
        postgres = postgres_path.read_text(encoding="utf-8")
        self.assertIn("async def diagnose_postgres_network(database_url: str, logger)", postgres)
        self.assertIn("urllib.parse.urlsplit(database_url)", postgres)
        self.assertIn("return await diagnose_postgres_network(DATABASE_URL, logger)", self.bot)
        self.assertIn("from fleet.postgres import diagnose_postgres_network", self.bot)

    def test_admin_demand_report_is_city_level_and_hourly(self):
        self.assertIn("async def collect_city_hourly_income_snapshot(", self.bot)
        self.assertIn("def build_city_hourly_income_report(", self.bot)
        self.assertIn('"/v2/parks/orders/transactions/list"', self.bot)
        self.assertIn('"/v2/parks/contractors/supply-hours"', self.bot)
        self.assertIn('date_field="ended_at",', self.bot)
        self.assertIn("DEMAND_REPORT_HOURS", self.bot)
        self.assertIn("income_per_line_hour", self.bot)
        self.assertIn("Разбивки по районам и геоячейкам нет", self.bot)
        self.assertNotIn("DEMAND_GEO_CELL_KM", self.bot)
        self.assertNotIn("def _demand_geo_cell(", self.bot)

    def test_hourly_income_alerts_are_admin_only_and_deduplicated(self):
        self.assertIn("async def demand_hourly_monitor_worker(", self.bot)
        self.assertIn("async def notify_admins_about_hourly_income_spikes(", self.bot)
        self.assertIn('DEMAND_RATE_RUB_PER_HOUR", "550"', self.bot)
        notify = self.bot.split("async def notify_admins_about_hourly_income_spikes", 1)[1].split("async def demand_hourly_monitor_worker", 1)[0]
        self.assertIn('load_admin_config().get("admins")', notify)
        self.assertIn("DEMAND_HOURLY_ALERTS_FILE", notify)
        self.assertNotIn("send_broadcast_campaign", notify)
        self.assertIn('app["demand_hourly_worker"] = asyncio.create_task', self.bot)
        self.assertIn('"demand_hourly_worker"', self.bot.split("async def on_cleanup", 1)[1].split("def create_app", 1)[0])
        self.assertIn("['demand','Проверка спроса']", self.admin_js)
        self.assertIn("только администраторам", self.admin_js)

    def test_city_hourly_manual_demand_entrypoint_does_not_broadcast(self):
        endpoint = self.bot.split('if action == "demand":', 1)[1].split('if action == "users":', 1)[0]
        self.assertIn("collect_city_hourly_income_snapshot()", endpoint)
        self.assertIn("build_city_hourly_income_report", endpoint)
        self.assertNotIn("send_broadcast_campaign", endpoint)
        command = self.bot.split('if is_adm and norm_cmd in ("проверить спрос", "спрос"):', 1)[1]
        command = command.split('if is_super and norm_cmd in ("админы", "список админов"):', 1)[0]
        self.assertIn("build_city_hourly_income_report", command)
        self.assertNotIn("send_broadcast_campaign", command)

    def test_legacy_demand_approval_cannot_send_courier_messages(self):
        callback = self.bot.split('if data.startswith("demand_approve:")', 1)[1].split('await answer_callback_query(callback_id, "Кнопка уже неактуальна.")', 1)[0]
        self.assertNotIn("send_broadcast_campaign", callback)
        self.assertIn("Рассылки по спросу отключены", callback)
        self.assertIn("async def notify_superadmin_about_demand", self.bot)
        notify = self.bot.split("async def notify_superadmin_about_demand", 1)[1].split("# ================= ЭКРАНЫ И СЦЕНАРИИ", 1)[0]
        self.assertNotIn("tg_send_text", notify)
        self.assertNotIn("send_broadcast_campaign", notify)

    def test_per_courier_fleet_endpoints(self):
        self.assertIn("_fetch_driver_profile_by_id", self.bot)
        self.assertIn("/v2/parks/driver-profiles/transactions/list", self.bot)
        self.assertIn("/v2/parks/orders/list", self.bot)
        self.assertIn("eats_courier_type", self.bot)

    def test_postgres_sync_intervals_use_explicit_numeric_seconds(self):
        sync_queue = (ROOT / "fleet" / "sync_queue.py").read_text(encoding="utf-8")
        self.assertEqual(sync_queue.count("make_interval(secs =>"), 3)
        self.assertEqual(sync_queue.count("::double precision"), 4)
        self.assertNotIn("*INTERVAL '1 second'", sync_queue)
        self.assertNotIn("* INTERVAL '1 second'", sync_queue)

    def test_bonus_window_uses_park_profile_creation_date(self):
        self.assertIn('def _parse_park_added_at(', self.bot)
        self.assertIn('"park_added_at": _parse_park_added_at(profile)', self.bot)
        self.assertIn('rec.get("park_added_at")', self.bot)
        self.assertIn('timedelta(days=GOAL_DAYS)', self.bot)
        self.assertIn('if is_admin_user(chat_id, chat_id):', self.bot)
        self.assertIn('bonus_button_is_available(chat_id, driver)', self.bot)

    def test_referral_bonus_is_reachable_from_courier_cabinet(self):
        self.assertIn('🎁 Реферальный бонус', self.bot)
        self.assertIn('REFERRAL_BONUS_TEXT', self.bot)
        self.assertIn('id: "referral"', self.app_js)
        self.assertIn('data-guide="referral"', self.app_js)

    def test_linked_courier_start_keyboard_keeps_authenticated_cabinet_entry(self):
        cabinet = self.bot.split("def kb_courier_cabinet(", 1)[1].split("def kb_courier_cabinet_inline(", 1)[0]
        inline_cabinet = self.bot.split("def kb_courier_cabinet_inline(", 1)[1].split("def kb_admin_menu(", 1)[0]
        self.assertIn('return {"remove_keyboard": True}', cabinet)
        self.assertNotIn('"web_app": {"url": MINI_APP_URL}', cabinet)
        self.assertIn('"web_app": {"url": MINI_APP_URL}', inline_cabinet)
        self.assertNotIn('"text": "🛠 Админ-панель"', inline_cabinet)
        self.assertNotIn('"callback_data": "cabinet_back_start"', inline_cabinet)
        self.assertIn('"type": "web_app", "text": "Кабинет"', self.bot)
        welcome = self.bot.split("async def show_courier_welcome(", 1)[1].split("def _support_inline_kb(", 1)[0]
        self.assertIn('reply_markup={"remove_keyboard": True}', welcome)
        self.assertIn('reply_markup=kb_courier_cabinet_inline(chat_id)', welcome)
        wazzup_welcome = welcome.split("if MINI_APP_URL and WAZZUP_ENABLED:", 1)[1].split("if MINI_APP_URL:", 1)[0]
        self.assertIn('reply_markup={"remove_keyboard": True}', wazzup_welcome)
        self.assertIn("telegram_only=True", wazzup_welcome)
        self.assertIn("kb_courier_cabinet_inline(telegram_chat_id)", wazzup_welcome)
        self.assertNotIn('"url": MINI_APP_URL', wazzup_welcome)
        self.assertNotIn('"web_app": {"url": MINI_APP_URL}', wazzup_welcome)
        self.assertIn('через кнопку «Кабинет» в меню Telegram', welcome)

    def test_background_sync_and_database_tables(self):
        self.assertIn("fleet_courier_sync_worker", self.bot)
        sync_module = (ROOT / "fleet" / "sync_courier.py").read_text(encoding="utf-8")
        self.assertIn("async def sync_one_registered_courier(", sync_module)
        self.assertIn("await sync_one_registered_courier(", self.bot)
        self.assertIn("from fleet.sync_courier import", self.bot)
        self.assertIn("fleet_courier_sync_state", self.bot)
        self.assertIn("fleet_courier_monthly_summaries", self.bot)
        self.assertIn("LIMIT 1 FOR UPDATE SKIP LOCKED", (ROOT / "fleet" / "sync_queue.py").read_text(encoding="utf-8"))
        reliability = (ROOT / "fleet" / "reliability.py").read_text(encoding="utf-8")
        self.assertIn("circuit OPEN", reliability)
        self.assertIn('"http_429"', self.bot)
        self.assertIn('"🔄 Синхронизация Fleet"', self.bot)
        migration = ROOT / "migrations" / "001_fleet_reliability.sql"
        self.assertTrue(migration.is_file() and migration.stat().st_size > 0)

    def test_miniapp_refresh_and_back_navigation(self):
        self.assertIn("void loadStats(false)", self.app_js)
        self.assertIn("2 * 60 * 1000", self.app_js)
        self.assertIn("refreshOpenCabinet", self.app_js)
        self.assertIn("tg.BackButton.onClick", self.app_js)
        self.assertIn('data-action="back"', self.app_js)

    def test_brand_fonts_are_loaded(self):
        self.assertIn("Instrument Serif", self.app_css)
        self.assertIn("DM Mono", self.app_css)
        self.assertIn("Manrope", self.app_html)

    def test_assets_exist(self):
        for name in ("index.html", "app.css", "app.js", "admin.html", "admin.css", "admin.js"):
            path = ROOT / "miniapp" / name
            self.assertTrue(path.is_file() and path.stat().st_size > 0, name)


if __name__ == "__main__":
    unittest.main()
