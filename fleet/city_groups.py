"""Canonical location grouping for the hourly courier-income monitor."""
from __future__ import annotations

import re

MOSCOW_OBLAST_CITIES = frozenset({
    "балашиха", "видное", "белоозерский", "белоозёрский", "бронницы",
    "воскресенск", "дедовск", "долгопрудный", "домодедово", "дмитров",
    "дзержинский", "егорьевск", "железнодорожный", "жуковский",
    "звенигород", "ивантеевка", "истра", "кашира", "клин", "коломна",
    "королев", "королёв", "красногорск", "красноармейск", "кубинка",
    "лобня", "люберцы", "можайск", "мытищи", "наро-фоминск", "ногинск",
    "одинцово", "орехово-зуево", "подольск", "пушкино", "раменское",
    "реутов", "руза", "сергиев посад", "серпухов", "солнечногорск",
    "старая купавна", "ступино", "химки", "хотьково", "черноголовка",
    "чехов", "щелково", "щёлково", "электросталь", "яхрома",
    "андреевка", "апрелевка", "ильинский", "свердловский",
})

MOSCOW_CITY_PARTS = frozenset({
    "москва", "мск", "зеленоград", "щербинка", "троицк",
})

SAINT_PETERSBURG_PARTS = frozenset({
    "санкт петербург", "санкт-петербург", "спб", "питер",
    "колпино", "пушкин", "шушары",
})


def normalize_demand_city_key(city_raw: str | None) -> str:
    """Group Moscow districts and suburbs correctly for hourly income alerts."""
    raw = str(city_raw or "").strip().casefold().replace("ё", "е")
    if not raw or raw in {"—", "-", "не указан", "неизвестно"}:
        return ""

    text = re.sub(r"[^\w\s-]", " ", raw, flags=re.UNICODE)
    text = re.sub(r"\s+", " ", text).strip()
    if not text:
        return ""

    # Explicit regional markers take priority over a mention of Moscow.
    if (
        re.search(r"\bмосковск\w*\s+обл\w*\b", text)
        or re.search(r"\bмоск\s+обл\w*\b", text)
        or re.search(r"\bмск\s+обл\w*\b", text)
        or "подмосков" in text
        or re.search(r"\bмосква\b.*\bобласть\b", text)
        or raw.strip().upper() in {"МО", "МОСКОВСКАЯ ОБЛАСТЬ", "МОСКОВСКАЯ ОБЛ."}
    ):
        return "Московская область"

    def contains_alias(aliases: frozenset[str]) -> bool:
        for alias in sorted(aliases, key=len, reverse=True):
            if re.search(rf"(?<!\w){re.escape(alias)}(?!\w)", text):
                return True
        return False

    if contains_alias(SAINT_PETERSBURG_PARTS):
        return "Санкт-Петербург"
    if contains_alias(MOSCOW_OBLAST_CITIES):
        return "Московская область"
    if contains_alias(MOSCOW_CITY_PARTS):
        return "Москва"

    candidate = re.split(r"[,;/|]", text, maxsplit=1)[0].strip()
    candidate = re.sub(r"^(?:г(?:ород)?\.?\s+)", "", candidate).strip()
    candidate = re.sub(r"\s+", " ", candidate)
    return candidate.title() if candidate else ""



def resolve_profile_city_for_order(
    order: dict,
    city_by_driver: dict[str, str],
) -> str:
    """Resolve the order's courier city from the courier profile, never order city fields.

    The canonical roster profile is preferred because it is also the source used
    to build the supply-hours denominator. The embedded driver_profile.city is
    a fallback for orders whose courier is absent from the cached roster.
    """
    profile = order.get("driver_profile") or {}
    if not isinstance(profile, dict):
        profile = {}

    driver_id = str(
        profile.get("id")
        or order.get("driver_id")
        or order.get("eats_courier_id")
        or ""
    ).strip()

    roster_city = normalize_demand_city_key(city_by_driver.get(driver_id, ""))
    if roster_city:
        return roster_city

    return normalize_demand_city_key(str(profile.get("city") or ""))



def infer_order_city(order: dict) -> str:
    """Infer courier work city from Fleet courier-city fields, then order addresses."""
    profile = order.get("driver_profile") or order.get("driver") or {}
    if not isinstance(profile, dict):
        profile = {}

    # Prefer fields belonging to this specific order; the profile city can be stale
    # or empty when a courier works outside the city saved in Yandex Pro.
    for raw in (
        order.get("eats_courier_city"),
        order.get("city"),
        order.get("city_name"),
        profile.get("eats_courier_city"),
    ):
        city = normalize_demand_city_key(str(raw or ""))
        if city:
            return city

    ignored = {
        "россия", "российская федерация", "russia", "г", "город",
        "санкт-петербург", "москва",
    }
    for field in ("address_to", "address_from"):
        address = order.get(field)
        if isinstance(address, dict):
            address = address.get("address") or address.get("full_address") or ""
        raw_address = str(address or "").strip()
        if not raw_address:
            continue

        # Known metropolitan aliases can be recognized in the full address.
        city = normalize_demand_city_key(raw_address)
        if city in {"Москва", "Московская область", "Санкт-Петербург"}:
            return city

        # Yandex addresses commonly look like:
        # "Российская Федерация, Великий Новгород, Россия, ..."
        parts = [re.sub(r"\s+", " ", part).strip(" .") for part in raw_address.split(",")]
        for part in parts:
            normalized = part.casefold().replace("ё", "е")
            if not part or normalized in ignored:
                continue
            if normalized.startswith(("российская федерация", "россия", "russian federation")):
                continue
            candidate = normalize_demand_city_key(part)
            if candidate and candidate.casefold() not in ignored and len(candidate) > 2:
                return candidate

    # Last resort only: use the profile city if the order itself has no location.
    return normalize_demand_city_key(str(profile.get("city") or ""))
