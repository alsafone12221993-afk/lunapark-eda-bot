import unittest

from fleet.city_groups import infer_order_city, normalize_demand_city_key, resolve_profile_city_for_order


class DemandCityGroupingTests(unittest.TestCase):
    def test_moscow_and_moscow_oblast_are_separate(self):
        self.assertEqual(normalize_demand_city_key("Москва"), "Москва")
        self.assertEqual(normalize_demand_city_key("г. Москва, Россия"), "Москва")
        self.assertEqual(
            normalize_demand_city_key("Московская область, Одинцово"),
            "Московская область",
        )
        self.assertEqual(normalize_demand_city_key("Одинцово"), "Московская область")
        self.assertEqual(normalize_demand_city_key("Домодедово"), "Московская область")
        self.assertEqual(normalize_demand_city_key("Химки"), "Московская область")
        self.assertEqual(normalize_demand_city_key("МСК область"), "Московская область")

    def test_moscow_districts_roll_up_to_moscow(self):
        self.assertEqual(normalize_demand_city_key("Зеленоград"), "Москва")
        self.assertEqual(normalize_demand_city_key("Щербинка"), "Москва")
        self.assertEqual(normalize_demand_city_key("Троицк"), "Москва")

    def test_saint_petersburg_districts_roll_up_to_city(self):
        self.assertEqual(normalize_demand_city_key("Санкт-Петербург"), "Санкт-Петербург")
        self.assertEqual(normalize_demand_city_key("СПб"), "Санкт-Петербург")
        self.assertEqual(normalize_demand_city_key("Колпино"), "Санкт-Петербург")
        self.assertEqual(normalize_demand_city_key("Шушары"), "Санкт-Петербург")

    def test_other_cities_remain_separate(self):
        self.assertEqual(normalize_demand_city_key("Мурино"), "Мурино")
        self.assertEqual(normalize_demand_city_key("Всеволожск"), "Всеволожск")
        self.assertEqual(normalize_demand_city_key("Новосибирск"), "Новосибирск")

    def test_unknown_city_is_empty(self):
        self.assertEqual(normalize_demand_city_key(""), "")
        self.assertEqual(normalize_demand_city_key("—"), "")


class OrderCityInferenceTests(unittest.TestCase):
    def test_prefers_yandex_eats_courier_city(self):
        self.assertEqual(
            infer_order_city({
                "eats_courier_city": "Великий Новгород",
                "address_from": {"address": "Российская Федерация, Санкт-Петербург, ..."},
            }),
            "Великий Новгород",
        )

    def test_infers_city_from_yandex_order_address(self):
        self.assertEqual(
            infer_order_city({
                "address_from": {
                    "address": "Российская Федерация, Великий Новгород, Россия, Великий Новгород, Чудинцева улица"
                }
            }),
            "Великий Новгород",
        )

    def test_infers_saint_petersburg_from_full_address(self):
        self.assertEqual(
            infer_order_city({
                "address_from": {
                    "address": "Российская Федерация, Санкт-Петербург, Россия, Санкт-Петербург, набережная Чёрной речки"
                }
            }),
            "Санкт-Петербург",
        )


class DemandIncomeCitySourceTests(unittest.TestCase):
    def test_roster_profile_city_overrides_order_city_fields(self):
        order = {
            "city": "Москва",
            "city_name": "Москва",
            "eats_courier_city": "Москва",
            "driver_profile": {"id": "courier-1", "city": "Москва"},
        }
        self.assertEqual(
            resolve_profile_city_for_order(order, {"courier-1": "Одинцово"}),
            "Московская область",
        )

    def test_cached_roster_city_is_same_source_as_supply_hours(self):
        order = {
            "city": "Москва",
            "driver_profile": {"id": "courier-2", "city": "Домодедово"},
        }
        self.assertEqual(
            resolve_profile_city_for_order(order, {"courier-2": "Химки"}),
            "Московская область",
        )

    def test_embedded_driver_profile_city_is_fallback(self):
        order = {
            "city": "Москва",
            "driver_profile": {"id": "courier-3", "city": "Домодедово"},
        }
        self.assertEqual(
            resolve_profile_city_for_order(order, {}),
            "Московская область",
        )

    def test_order_city_is_not_used_without_profile_city(self):
        order = {
            "city": "Москва",
            "city_name": "Москва",
            "eats_courier_city": "Москва",
            "driver_id": "courier-4",
        }
        self.assertEqual(resolve_profile_city_for_order(order, {}), "")

    def test_driver_id_fallback_finds_roster_profile(self):
        order = {
            "city": "Москва",
            "driver_id": "courier-5",
        }
        self.assertEqual(
            resolve_profile_city_for_order(order, {"courier-5": "Одинцово"}),
            "Московская область",
        )


if __name__ == "__main__":
    unittest.main()
