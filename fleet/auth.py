"""Yandex Fleet API request header construction."""


def yandex_headers(park: dict[str, str]) -> dict[str, str]:
    """Build the standard authenticated headers for one configured park."""
    return {
        "X-Park-ID": park["park_id"],
        "X-Client-ID": park["client_id"],
        "X-API-Key": park["api_key"],
        "Content-Type": "application/json",
        "Accept-Language": "ru",
    }
