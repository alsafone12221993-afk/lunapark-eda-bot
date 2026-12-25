"""Historical city-hour analysis for courier shift recommendations."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo


# Curated IANA zones for cities commonly present in Russian park rosters.
# Unmapped cities fall back to Moscow time and are explicitly labelled in the UI.
CITY_TIMEZONES = {
    "Калининград": "Europe/Kaliningrad",
    "Москва": "Europe/Moscow",
    "Московская область": "Europe/Moscow",
    "Санкт-Петербург": "Europe/Moscow",
    "Мурино": "Europe/Moscow",
    "Всеволожск": "Europe/Moscow",
    "Гатчина": "Europe/Moscow",
    "Великий Новгород": "Europe/Moscow",
    "Псков": "Europe/Moscow",
    "Минск": "Europe/Minsk",
    "Самара": "Europe/Samara",
    "Саратов": "Europe/Saratov",
    "Астрахань": "Europe/Astrakhan",
    "Ижевск": "Europe/Samara",
    "Ульяновск": "Europe/Ulyanovsk",
    "Екатеринбург": "Asia/Yekaterinburg",
    "Пермь": "Asia/Yekaterinburg",
    "Уфа": "Asia/Yekaterinburg",
    "Челябинск": "Asia/Yekaterinburg",
    "Тюмень": "Asia/Yekaterinburg",
    "Оренбург": "Asia/Yekaterinburg",
    "Курган": "Asia/Yekaterinburg",
    "Омск": "Asia/Omsk",
    "Новосибирск": "Asia/Novosibirsk",
    "Барнаул": "Asia/Barnaul",
    "Томск": "Asia/Tomsk",
    "Кемерово": "Asia/Novokuznetsk",
    "Новокузнецк": "Asia/Novokuznetsk",
    "Красноярск": "Asia/Krasnoyarsk",
    "Абакан": "Asia/Krasnoyarsk",
    "Кызыл": "Asia/Krasnoyarsk",
    "Иркутск": "Asia/Irkutsk",
    "Улан-Удэ": "Asia/Irkutsk",
    "Чита": "Asia/Chita",
    "Якутск": "Asia/Yakutsk",
    "Благовещенск": "Asia/Yakutsk",
    "Владивосток": "Asia/Vladivostok",
    "Хабаровск": "Asia/Vladivostok",
    "Южно-Сахалинск": "Asia/Sakhalin",
    "Магадан": "Asia/Magadan",
    "Петропавловск-Камчатский": "Asia/Kamchatka",
}

WEEKDAYS_RU = (
    "понедельник", "вторник", "среда", "четверг",
    "пятница", "суббота", "воскресенье",
)


def _parse_observation_time(raw: Any) -> datetime | None:
    if not raw:
        return None
    try:
        value = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
    except (TypeError, ValueError):
        return None


def build_city_shift_recommendations(
    city: str,
    observations: list[dict[str, Any]],
    *,
    now: datetime | None = None,
    shift_hours: int = 4,
    min_days: int = 3,
    history_days: int = 42,
    max_options: int = 3,
) -> dict[str, Any]:
    """Rank future four-hour blocks using same-weekday historical per-line income."""
    zone_name = CITY_TIMEZONES.get(city)
    timezone_fallback = zone_name is None
    zone = ZoneInfo(zone_name or "Europe/Moscow")
    now_local = (now or datetime.now(timezone.utc)).astimezone(zone)
    cutoff = now_local.astimezone(timezone.utc) - timedelta(days=max(7, history_days))

    by_date: dict[date, dict[int, dict[str, float]]] = {}
    history_count = 0
    for item in observations or []:
        if not isinstance(item, dict) or str(item.get("city") or "") != city:
            continue
        stamp = _parse_observation_time(item.get("hour_start_utc"))
        if stamp is None or stamp.astimezone(timezone.utc) < cutoff:
            continue
        try:
            income_per_hour = float(item.get("income_per_line_hour"))
            if income_per_hour < 0:
                continue
            orders = max(0.0, float(item.get("orders") or 0))
        except (TypeError, ValueError):
            continue
        local_stamp = stamp.astimezone(zone)
        by_date.setdefault(local_stamp.date(), {})[local_stamp.hour] = {
            "income": income_per_hour,
            "orders": orders,
        }
        history_count += 1

    if history_count == 0:
        return {
            "available": False,
            "city": city,
            "message": "Пока нет накопленной почасовой статистики по этому городу. Рекомендации появятся после сбора достоверной истории.",
            "history_days": 0,
            "timezone": zone.key,
            "timezone_fallback": timezone_fallback,
        }

    earliest_today = now_local.hour + (1 if now_local.minute or now_local.second else 0)
    target_date = now_local.date()
    selected_options: list[dict[str, Any]] = []

    for day_offset in range(0, 4):
        candidate_date = target_date + timedelta(days=day_offset)
        earliest_hour = earliest_today if day_offset == 0 else 0
        candidates: list[dict[str, Any]] = []
        for start_hour in range(max(0, earliest_hour), 24 - shift_hours + 1):
            matching_days: list[tuple[date, float, float]] = []
            for observed_date, observed_hours in by_date.items():
                if observed_date >= candidate_date or observed_date.weekday() != candidate_date.weekday():
                    continue
                block = [observed_hours.get(hour) for hour in range(start_hour, start_hour + shift_hours)]
                if any(value is None for value in block):
                    continue
                avg_income = sum(value["income"] for value in block) / shift_hours
                avg_orders = sum(value["orders"] for value in block)
                matching_days.append((observed_date, avg_income, avg_orders))

            if len(matching_days) < min_days:
                continue
            candidates.append({
                "start_hour": start_hour,
                "end_hour": start_hour + shift_hours,
                "avg_income_per_line_hour": round(float(median(value[1] for value in matching_days)), 2),
                "avg_orders_per_shift": round(float(median(value[2] for value in matching_days)), 1),
                "observed_days": len(matching_days),
            })

        candidates.sort(key=lambda item: (-item["avg_income_per_line_hour"], item["start_hour"]))
        chosen: list[dict[str, Any]] = []
        for candidate in candidates:
            start, end = candidate["start_hour"], candidate["end_hour"]
            if any(not (end <= item["start_hour"] or start >= item["end_hour"]) for item in chosen):
                continue
            chosen.append(candidate)
            if len(chosen) >= max_options:
                break
        if chosen:
            selected_options = sorted(chosen, key=lambda item: item["start_hour"])
            target_date = candidate_date
            break

    if not selected_options:
        return {
            "available": False,
            "city": city,
            "message": (
                "Пока недостаточно повторяющихся наблюдений для надёжной рекомендации. "
                f"Нужно не менее {min_days} сопоставимых дней с полными данными по каждому часу смены."
            ),
            "history_days": len(by_date),
            "timezone": zone.key,
            "timezone_fallback": timezone_fallback,
        }

    return {
        "available": True,
        "city": city,
        "target_date": target_date.isoformat(),
        "target_date_label": target_date.strftime("%d.%m.%Y"),
        "weekday": WEEKDAYS_RU[target_date.weekday()],
        "shift_hours": shift_hours,
        "options": [
            {
                **item,
                "start_label": f"{item['start_hour']:02d}:00",
                "end_label": f"{item['end_hour'] % 24:02d}:00",
            }
            for item in selected_options
        ],
        "timezone": zone.key,
        "timezone_fallback": timezone_fallback,
        "history_records": history_count,
        "history_days": len(by_date),
        "min_days_required": min_days,
        "note": "Показан медианный фактический доход на час линии за сопоставимые дни недели. Это ориентир по истории, а не гарантия заказов или заработка.",
    }
