import unittest

from fleet.city_groups import normalize_demand_city_key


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


if __name__ == "__main__":
    unittest.main()
