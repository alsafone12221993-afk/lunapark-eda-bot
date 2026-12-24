"""Async Google Sheets storage with a durable local outbox.

Google Sheets is used as an external ledger for courier profiles, orders and
monthly summaries. The outbox remains on the BotHost data volume, so transient
Google API outages do not block Fleet synchronization or Telegram handlers.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import quote

import aiohttp


SHEETS_API = "https://sheets.googleapis.com/v4/spreadsheets"
SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

HEADERS: dict[str, list[str]] = {
    "COURIERS": [
        "row_key", "park_id", "driver_id", "telegram_id", "phone",
        "full_name", "city", "transport_type", "work_status", "balance_rub",
        "last_seen_at", "last_synced_at", "payload_json",
    ],
    "ORDERS": [
        "row_key", "park_id", "driver_id", "order_id", "created_at",
        "ended_at", "status", "order_amount_rub", "distance_km",
        "transport_type", "payload_json", "updated_at",
    ],
    "MONTHLY_STATS": [
        "row_key", "park_id", "driver_id", "month", "orders_count",
        "order_amount_rub", "earned_rub", "distance_km",
        "distance_missing_orders", "distance_estimated_orders",
        "transport_type", "distance_verb", "orders_collected",
        "income_collected", "orders_stale", "income_stale", "updated_at",
    ],
    "SYNC_QUEUE": [
        "row_key", "park_id", "driver_id", "telegram_id", "phone",
        "work_status", "last_seen_at", "next_sync_at", "last_sync_at",
        "lease_until", "fail_count", "last_error", "updated_at",
    ],
    "IMPORT_STATE": [
        "row_key", "park_id", "driver_id", "start_month", "next_month",
        "status", "months_completed", "last_error", "updated_at",
    ],
    "SYNC_LOG": [
        "timestamp", "park_id", "driver_id", "operation", "result",
        "records_count", "duration_ms", "details",
    ],
}

COLUMN_END = {
    name: chr(ord("A") + len(columns) - 1)
    for name, columns in HEADERS.items()
}


class GoogleSheetsError(RuntimeError):
    """Raised when Google Sheets returns an API or transport error."""


class GoogleSheetsStore:
    def __init__(
        self,
        *,
        spreadsheet_id: str,
        service_account_json: str,
        outbox_path: str,
        request_timeout_sec: float = 20.0,
        batch_size: int = 150,
        logger: Any,
    ) -> None:
        self.spreadsheet_id = spreadsheet_id.strip()
        self.raw_service_account = service_account_json.strip()
        self.outbox_path = Path(outbox_path)
        self.request_timeout_sec = max(5.0, float(request_timeout_sec))
        self.batch_size = max(1, min(int(batch_size), 500))
        self.logger = logger
        self.session: aiohttp.ClientSession | None = None
        self.credentials: Any = None
        self._token_lock = asyncio.Lock()
        self._outbox_lock = asyncio.Lock()
        self._row_indices: dict[str, dict[str, int]] = {}
        self._ready = False
        self._outbox: dict[str, dict[str, list[Any]]] = self._read_outbox()

    @staticmethod
    def _range_path(range_name: str) -> str:
        return quote(range_name, safe="")

    @staticmethod
    def _service_account_info(raw: str) -> dict[str, Any]:
        text = raw.strip()
        if not text:
            raise GoogleSheetsError("GOOGLE_SERVICE_ACCOUNT_JSON не задан")
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            try:
                decoded = base64.b64decode(text, validate=True).decode("utf-8")
                parsed = json.loads(decoded)
            except Exception as exc:
                raise GoogleSheetsError(
                    "GOOGLE_SERVICE_ACCOUNT_JSON должен содержать JSON или Base64(JSON)"
                ) from exc
        if not isinstance(parsed, dict) or not parsed.get("client_email") or not parsed.get("private_key"):
            raise GoogleSheetsError("В Service Account JSON отсутствуют client_email/private_key")
        return parsed

    def _read_outbox(self) -> dict[str, dict[str, list[Any]]]:
        try:
            if not self.outbox_path.exists():
                return {}
            raw = json.loads(self.outbox_path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return {}
            result: dict[str, dict[str, list[Any]]] = {}
            for tab, rows in raw.items():
                if tab not in HEADERS or not isinstance(rows, dict):
                    continue
                result[tab] = {
                    str(key): value
                    for key, value in rows.items()
                    if isinstance(value, list) and value
                }
            return result
        except Exception as exc:
            self.logger.error(
                "Google Sheets: не удалось прочитать outbox (%s); файл не удалён",
                type(exc).__name__,
            )
            return {}

    def _write_outbox(self) -> None:
        self.outbox_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=self.outbox_path.name + ".",
            suffix=".tmp",
            dir=str(self.outbox_path.parent),
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as file:
                json.dump(self._outbox, file, ensure_ascii=False, separators=(",", ":"), default=str)
                file.flush()
                os.fsync(file.fileno())
            os.replace(tmp_name, self.outbox_path)
        finally:
            try:
                if os.path.exists(tmp_name):
                    os.unlink(tmp_name)
            except OSError:
                pass

    async def initialize(self) -> None:
        if self._ready:
            return
        try:
            from google.auth.transport.requests import Request
            from google.oauth2.service_account import Credentials
        except ImportError as exc:
            raise GoogleSheetsError(
                "Не установлен google-auth. Добавьте google-auth в requirements.txt"
            ) from exc

        info = self._service_account_info(self.raw_service_account)
        self.credentials = Credentials.from_service_account_info(info, scopes=SCOPES)
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.request_timeout_sec)
        )
        self._auth_request = Request()
        try:
            metadata = await self._request(
                "GET",
                f"/{quote(self.spreadsheet_id, safe='')}",
                params={"fields": "sheets.properties(sheetId,title)"},
            )
            existing = {
                str(item.get("properties", {}).get("title") or "")
                for item in metadata.get("sheets", [])
            }
            missing = [name for name in HEADERS if name not in existing]
            if missing:
                await self._request(
                    "POST",
                    f"/{quote(self.spreadsheet_id, safe='')}:batchUpdate",
                    body={
                        "requests": [
                            {"addSheet": {"properties": {"title": name}}}
                            for name in missing
                        ]
                    },
                )
            for tab, columns in HEADERS.items():
                header = await self._request(
                    "GET",
                    f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(tab + '!A1:' + COLUMN_END[tab] + '1')}",
                )
                values = header.get("values") or []
                if not values or values[0] != columns:
                    await self._request(
                        "PUT",
                        f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(tab + '!A1:' + COLUMN_END[tab] + '1')}",
                        params={"valueInputOption": "RAW"},
                        body={"values": [columns]},
                    )
            self._ready = True
            pending = sum(len(rows) for rows in self._outbox.values())
            self.logger.info(
                "Google Sheets: подключение готово; листов=%s отложенных строк=%s",
                len(HEADERS), pending,
            )
        except Exception:
            await self.close()
            raise

    async def _access_token(self) -> str:
        if self.credentials is None:
            raise GoogleSheetsError("Google Sheets store не инициализирован")
        async with self._token_lock:
            if not self.credentials.valid or self.credentials.expired or not self.credentials.token:
                await asyncio.to_thread(self.credentials.refresh, self._auth_request)
            if not self.credentials.token:
                raise GoogleSheetsError("Google OAuth не вернул access token")
            return str(self.credentials.token)

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if self.session is None:
            raise GoogleSheetsError("HTTP-сессия Google Sheets не создана")
        url = SHEETS_API + path
        last_error = "unknown"
        for attempt in range(4):
            try:
                token = await self._access_token()
                async with self.session.request(
                    method,
                    url,
                    params=params,
                    json=body,
                    headers={"Authorization": f"Bearer {token}"},
                ) as response:
                    response_text = await response.text()
                    if 200 <= response.status < 300:
                        if not response_text:
                            return {}
                        try:
                            result = json.loads(response_text)
                            return result if isinstance(result, dict) else {}
                        except json.JSONDecodeError as exc:
                            raise GoogleSheetsError("Google API вернул некорректный JSON") from exc
                    last_error = f"HTTP {response.status}: {response_text[:400]}"
                    if response.status not in (408, 429, 500, 502, 503, 504):
                        raise GoogleSheetsError(last_error)
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                last_error = type(exc).__name__
            if attempt < 3:
                await asyncio.sleep(min(2 ** attempt, 8))
        raise GoogleSheetsError(f"Google Sheets request failed: {last_error}")

    async def enqueue_rows(self, tab: str, rows: list[list[Any]]) -> None:
        if tab not in HEADERS or not rows:
            return
        expected = len(HEADERS[tab])
        async with self._outbox_lock:
            target = self._outbox.setdefault(tab, {})
            for row in rows:
                if not isinstance(row, list) or len(row) != expected:
                    self.logger.warning(
                        "Google Sheets: пропущена строка неверной длины tab=%s expected=%s",
                        tab, expected,
                    )
                    continue
                key = str(row[0] or "").strip()
                if not key:
                    continue
                target[key] = row
            await asyncio.to_thread(self._write_outbox)

    async def _load_row_index(self, tab: str) -> dict[str, int]:
        if tab in self._row_indices:
            return self._row_indices[tab]
        range_name = tab + "!A2:A"
        data = await self._request(
            "GET",
            f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(range_name)}",
        )
        index: dict[str, int] = {}
        for offset, row in enumerate(data.get("values") or [], start=2):
            if row and str(row[0]).strip():
                index[str(row[0]).strip()] = offset
        self._row_indices[tab] = index
        return index

    async def _upsert_rows(self, tab: str, rows: list[list[Any]]) -> None:
        index = await self._load_row_index(tab)
        existing: list[dict[str, Any]] = []
        new_rows: list[list[Any]] = []
        for row in rows:
            key = str(row[0]).strip()
            row_number = index.get(key)
            if row_number:
                existing.append({
                    "range": f"{tab}!A{row_number}:{COLUMN_END[tab]}{row_number}",
                    "values": [row],
                })
            else:
                new_rows.append(row)

        if existing:
            for start in range(0, len(existing), self.batch_size):
                await self._request(
                    "POST",
                    f"/{quote(self.spreadsheet_id, safe='')}/values:batchUpdate",
                    body={
                        "valueInputOption": "RAW",
                        "data": existing[start:start + self.batch_size],
                    },
                )

        if new_rows:
            range_name = tab + "!A1:" + COLUMN_END[tab]
            try:
                result = await self._request(
                    "POST",
                    f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(range_name)}:append",
                    params={
                        "valueInputOption": "RAW",
                        "insertDataOption": "INSERT_ROWS",
                    },
                    body={"values": new_rows},
                )
                updated_range = str(
                    (result.get("updates") or {}).get("updatedRange") or ""
                )
                match = re.search(r"!A(\d+):", updated_range)
                if match:
                    first_row = int(match.group(1))
                    for offset, row in enumerate(new_rows):
                        index[str(row[0]).strip()] = first_row + offset
                else:
                    self._row_indices.pop(tab, None)
            except Exception:
                # The server may have accepted an append even if its response
                # was lost. Re-read keys before retrying to prevent duplicates.
                self._row_indices.pop(tab, None)
                raise

    async def flush_outbox(self) -> int:
        written = 0
        async with self._outbox_lock:
            for tab in list(self._outbox):
                table = self._outbox.get(tab, {})
                keys = list(table)[: self.batch_size]
                if not keys:
                    continue
                rows = [table[key] for key in keys]
                await self._upsert_rows(tab, rows)
                for key, sent_row in zip(keys, rows):
                    if table.get(key) == sent_row:
                        table.pop(key, None)
                        written += 1
                if not table:
                    self._outbox.pop(tab, None)
                await asyncio.to_thread(self._write_outbox)
        return written

    async def monthly_stats_for_courier(self, park_id: str, driver_id: str) -> list[list[Any]]:
        range_name = "MONTHLY_STATS!A2:Q"
        data = await self._request(
            "GET",
            f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(range_name)}",
        )
        result = []
        for row in data.get("values") or []:
            padded = row + [""] * (17 - len(row))
            if str(padded[1]) == str(park_id) and str(padded[2]) == str(driver_id):
                result.append(padded)
        return result

    async def import_state_for_courier(self, park_id: str, driver_id: str) -> list[Any] | None:
        key = f"{park_id}:{driver_id}"
        index = await self._load_row_index("IMPORT_STATE")
        row_number = index.get(key)
        if not row_number:
            return None
        range_name = f"IMPORT_STATE!A{row_number}:I{row_number}"
        data = await self._request(
            "GET",
            f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(range_name)}",
        )
        values = data.get("values") or []
        return (values[0] + [""] * 9)[:9] if values else None

    async def worker(self, *, interval_sec: float = 30.0) -> None:
        while True:
            try:
                count = await self.flush_outbox()
                if count:
                    self.logger.info("Google Sheets: записано строк из outbox=%s", count)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(
                    "Google Sheets: outbox пока не отправлен; данные сохранены локально; error=%s",
                    type(exc).__name__,
                )
            await asyncio.sleep(max(5.0, interval_sec))

    async def close(self) -> None:
        if self.session is not None and not self.session.closed:
            await self.session.close()
        self.session = None
        self._ready = False
")

    @staticmethod
    def _service_account_info(raw: str) -> dict[str, Any]:
        text = raw.strip()
        if not text:
            raise GoogleSheetsError("GOOGLE_SERVICE_ACCOUNT_JSON не задан")
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            try:
                decoded = base64.b64decode(text, validate=True).decode("utf-8")
                parsed = json.loads(decoded)
            except Exception as exc:
                raise GoogleSheetsError(
                    "GOOGLE_SERVICE_ACCOUNT_JSON должен содержать JSON или Base64(JSON)"
                ) from exc
        if not isinstance(parsed, dict) or not parsed.get("client_email") or not parsed.get("private_key"):
            raise GoogleSheetsError("В Service Account JSON отсутствуют client_email/private_key")
        return parsed

    def _read_outbox(self) -> dict[str, dict[str, list[Any]]]:
        try:
            if not self.outbox_path.exists():
                return {}
            raw = json.loads(self.outbox_path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return {}
            result: dict[str, dict[str, list[Any]]] = {}
            for tab, rows in raw.items():
                if tab not in HEADERS or not isinstance(rows, dict):
                    continue
                result[tab] = {
                    str(key): value
                    for key, value in rows.items()
                    if isinstance(value, list) and value
                }
            return result
        except Exception as exc:
            self.logger.error(
                "Google Sheets: не удалось прочитать outbox (%s); файл не удалён",
                type(exc).__name__,
            )
            return {}

    def _write_outbox(self) -> None:
        self.outbox_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=self.outbox_path.name + ".",
            suffix=".tmp",
            dir=str(self.outbox_path.parent),
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as file:
                json.dump(self._outbox, file, ensure_ascii=False, separators=(",", ":"), default=str)
                file.flush()
                os.fsync(file.fileno())
            os.replace(tmp_name, self.outbox_path)
        finally:
            try:
                if os.path.exists(tmp_name):
                    os.unlink(tmp_name)
            except OSError:
                pass

    async def initialize(self) -> None:
        if self._ready:
            return
        try:
            from google.auth.transport.requests import Request
            from google.oauth2.service_account import Credentials
        except ImportError as exc:
            raise GoogleSheetsError(
                "Не установлен google-auth. Добавьте google-auth в requirements.txt"
            ) from exc

        info = self._service_account_info(self.raw_service_account)
        self.credentials = Credentials.from_service_account_info(info, scopes=SCOPES)
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.request_timeout_sec)
        )
        self._auth_request = Request()
        try:
            metadata = await self._request(
                "GET",
                f"/{quote(self.spreadsheet_id, safe='')}",
                params={"fields": "sheets.properties(sheetId,title)"},
            )
            existing = {
                str(item.get("properties", {}).get("title") or "")
                for item in metadata.get("sheets", [])
            }
            missing = [name for name in HEADERS if name not in existing]
            if missing:
                await self._request(
                    "POST",
                    f"/{quote(self.spreadsheet_id, safe='')}:batchUpdate",
                    body={
                        "requests": [
                            {"addSheet": {"properties": {"title": name}}}
                            for name in missing
                        ]
                    },
                )
            for tab, columns in HEADERS.items():
                header = await self._request(
                    "GET",
                    f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(tab + '!A1:' + COLUMN_END[tab] + '1')}",
                )
                values = header.get("values") or []
                if not values or values[0] != columns:
                    await self._request(
                        "PUT",
                        f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(tab + '!A1:' + COLUMN_END[tab] + '1')}",
                        params={"valueInputOption": "RAW"},
                        body={"values": [columns]},
                    )
            self._ready = True
            pending = sum(len(rows) for rows in self._outbox.values())
            self.logger.info(
                "Google Sheets: подключение готово; листов=%s отложенных строк=%s",
                len(HEADERS), pending,
            )
        except Exception:
            await self.close()
            raise

    async def _access_token(self) -> str:
        if self.credentials is None:
            raise GoogleSheetsError("Google Sheets store не инициализирован")
        async with self._token_lock:
            if not self.credentials.valid or self.credentials.expired or not self.credentials.token:
                await asyncio.to_thread(self.credentials.refresh, self._auth_request)
            if not self.credentials.token:
                raise GoogleSheetsError("Google OAuth не вернул access token")
            return str(self.credentials.token)

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if self.session is None:
            raise GoogleSheetsError("HTTP-сессия Google Sheets не создана")
        url = SHEETS_API + path
        last_error = "unknown"
        for attempt in range(4):
            try:
                token = await self._access_token()
                async with self.session.request(
                    method,
                    url,
                    params=params,
                    json=body,
                    headers={"Authorization": f"Bearer {token}"},
                ) as response:
                    response_text = await response.text()
                    if 200 <= response.status < 300:
                        if not response_text:
                            return {}
                        try:
                            result = json.loads(response_text)
                            return result if isinstance(result, dict) else {}
                        except json.JSONDecodeError as exc:
                            raise GoogleSheetsError("Google API вернул некорректный JSON") from exc
                    last_error = f"HTTP {response.status}: {response_text[:400]}"
                    if response.status not in (408, 429, 500, 502, 503, 504):
                        raise GoogleSheetsError(last_error)
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                last_error = type(exc).__name__
            if attempt < 3:
                await asyncio.sleep(min(2 ** attempt, 8))
        raise GoogleSheetsError(f"Google Sheets request failed: {last_error}")

    async def enqueue_rows(self, tab: str, rows: list[list[Any]]) -> None:
        if tab not in HEADERS or not rows:
            return
        expected = len(HEADERS[tab])
        async with self._outbox_lock:
            target = self._outbox.setdefault(tab, {})
            for row in rows:
                if not isinstance(row, list) or len(row) != expected:
                    self.logger.warning(
                        "Google Sheets: пропущена строка неверной длины tab=%s expected=%s",
                        tab, expected,
                    )
                    continue
                key = str(row[0] or "").strip()
                if not key:
                    continue
                target[key] = row
            await asyncio.to_thread(self._write_outbox)

    async def _load_row_index(self, tab: str) -> dict[str, int]:
        if tab in self._row_indices:
            return self._row_indices[tab]
        range_name = tab + "!A2:A"
        data = await self._request(
            "GET",
            f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(range_name)}",
        )
        index: dict[str, int] = {}
        for offset, row in enumerate(data.get("values") or [], start=2):
            if row and str(row[0]).strip():
                index[str(row[0]).strip()] = offset
        self._row_indices[tab] = index
        return index

    async def _upsert_rows(self, tab: str, rows: list[list[Any]]) -> None:
        index = await self._load_row_index(tab)
        existing: list[dict[str, Any]] = []
        new_rows: list[list[Any]] = []
        for row in rows:
            key = str(row[0]).strip()
            row_number = index.get(key)
            if row_number:
                existing.append({
                    "range": f"{tab}!A{row_number}:{COLUMN_END[tab]}{row_number}",
                    "values": [row],
                })
            else:
                new_rows.append(row)

        if existing:
            for start in range(0, len(existing), self.batch_size):
                await self._request(
                    "POST",
                    f"/{quote(self.spreadsheet_id, safe='')}/values:batchUpdate",
                    body={
                        "valueInputOption": "RAW",
                        "data": existing[start:start + self.batch_size],
                    },
                )

        if new_rows:
            range_name = tab + "!A1:" + COLUMN_END[tab]
            try:
                result = await self._request(
                    "POST",
                    f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(range_name)}:append",
                    params={
                        "valueInputOption": "RAW",
                        "insertDataOption": "INSERT_ROWS",
                    },
                    body={"values": new_rows},
                )
                updated_range = str(
                    (result.get("updates") or {}).get("updatedRange") or ""
                )
                match = re.search(r"!A(\d+):", updated_range)
                if match:
                    first_row = int(match.group(1))
                    for offset, row in enumerate(new_rows):
                        index[str(row[0]).strip()] = first_row + offset
                else:
                    self._row_indices.pop(tab, None)
            except Exception:
                # The server may have accepted an append even if its response
                # was lost. Re-read keys before retrying to prevent duplicates.
                self._row_indices.pop(tab, None)
                raise

    async def flush_outbox(self) -> int:
        written = 0
        async with self._outbox_lock:
            for tab in list(self._outbox):
                table = self._outbox.get(tab, {})
                keys = list(table)[: self.batch_size]
                if not keys:
                    continue
                rows = [table[key] for key in keys]
                await self._upsert_rows(tab, rows)
                for key, sent_row in zip(keys, rows):
                    if table.get(key) == sent_row:
                        table.pop(key, None)
                        written += 1
                if not table:
                    self._outbox.pop(tab, None)
                await asyncio.to_thread(self._write_outbox)
        return written

    async def monthly_stats_for_courier(self, park_id: str, driver_id: str) -> list[list[Any]]:
        range_name = "MONTHLY_STATS!A2:Q"
        data = await self._request(
            "GET",
            f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(range_name)}",
        )
        result = []
        for row in data.get("values") or []:
            padded = row + [""] * (17 - len(row))
            if str(padded[1]) == str(park_id) and str(padded[2]) == str(driver_id):
                result.append(padded)
        return result

    async def import_state_for_courier(self, park_id: str, driver_id: str) -> list[Any] | None:
        key = f"{park_id}:{driver_id}"
        index = await self._load_row_index("IMPORT_STATE")
        row_number = index.get(key)
        if not row_number:
            return None
        range_name = f"IMPORT_STATE!A{row_number}:I{row_number}"
        data = await self._request(
            "GET",
            f"/{quote(self.spreadsheet_id, safe='')}/values/{self._range_path(range_name)}",
        )
        values = data.get("values") or []
        return (values[0] + [""] * 9)[:9] if values else None

    async def worker(self, *, interval_sec: float = 30.0) -> None:
        while True:
            try:
                count = await self.flush_outbox()
                if count:
                    self.logger.info("Google Sheets: записано строк из outbox=%s", count)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(
                    "Google Sheets: outbox пока не отправлен; данные сохранены локально; error=%s",
                    type(exc).__name__,
                )
            await asyncio.sleep(max(5.0, interval_sec))

    async def close(self) -> None:
        if self.session is not None and not self.session.closed:
            await self.session.close()
        self.session = None
        self._ready = False
