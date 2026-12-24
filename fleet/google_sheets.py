"""Google Apps Script-backed Google Sheets storage with a durable local outbox.

The Apps Script web app owns the spreadsheet and performs batched upserts.
This adapter deliberately keeps the existing GoogleSheetsStore interface so
the history importer and bot persistence hooks do not need a second rewrite.
"""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import aiohttp


HEADERS: dict[str, list[str]] = {
    "COURIERS": ["row_key", "park_id", "driver_id", "telegram_id", "phone", "full_name", "city", "transport_type", "work_status", "balance_rub", "last_seen_at", "last_synced_at", "payload_json"],
    "ORDERS": ["row_key", "park_id", "driver_id", "order_id", "created_at", "ended_at", "status", "order_amount_rub", "distance_km", "transport_type", "payload_json", "updated_at"],
    "MONTHLY_STATS": ["row_key", "park_id", "driver_id", "month", "orders_count", "order_amount_rub", "earned_rub", "distance_km", "distance_missing_orders", "distance_estimated_orders", "transport_type", "distance_verb", "orders_collected", "income_collected", "orders_stale", "income_stale", "updated_at"],
    "SYNC_QUEUE": ["row_key", "park_id", "driver_id", "telegram_id", "phone", "work_status", "last_seen_at", "next_sync_at", "last_sync_at", "lease_until", "fail_count", "last_error", "updated_at"],
    "IMPORT_STATE": ["row_key", "park_id", "driver_id", "start_month", "next_month", "status", "months_completed", "last_error", "updated_at"],
    "SYNC_LOG": ["timestamp", "park_id", "driver_id", "operation", "result", "records_count", "duration_ms", "details"],
}


class GoogleSheetsError(RuntimeError):
    """Raised when the Apps Script endpoint rejects a request."""


class GoogleSheetsStore:
    def __init__(
        self,
        *,
        spreadsheet_id: str = "",
        apps_script_url: str,
        apps_script_secret: str,
        outbox_path: str,
        request_timeout_sec: float = 25.0,
        batch_size: int = 150,
        logger: Any,
    ) -> None:
        self.spreadsheet_id = str(spreadsheet_id or "").strip()
        self.url = str(apps_script_url or "").strip()
        self.secret = str(apps_script_secret or "").strip()
        self.outbox_path = Path(outbox_path)
        self.request_timeout_sec = max(8.0, float(request_timeout_sec))
        self.batch_size = max(1, min(int(batch_size), 500))
        self.logger = logger
        self.session: aiohttp.ClientSession | None = None
        self._outbox_lock = asyncio.Lock()
        self._ready = False
        self._outbox: dict[str, dict[str, list[Any]]] = self._read_outbox()

    def _read_outbox(self) -> dict[str, dict[str, list[Any]]]:
        try:
            if not self.outbox_path.exists():
                return {}
            raw = json.loads(self.outbox_path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return {}
            return {
                tab: {str(k): v for k, v in rows.items() if isinstance(v, list)}
                for tab, rows in raw.items()
                if tab in HEADERS and isinstance(rows, dict)
            }
        except Exception as exc:
            self.logger.error("Google Sheets: не удалось прочитать outbox (%s)", type(exc).__name__)
            return {}

    def _write_outbox(self) -> None:
        self.outbox_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=self.outbox_path.name + ".", suffix=".tmp", dir=str(self.outbox_path.parent))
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

    async def _open_session(self) -> None:
        if self.session is None or self.session.closed:
            self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.request_timeout_sec))

    async def _read_response(self, response: aiohttp.ClientResponse) -> dict[str, Any]:
        raw = await response.text()
        if response.status >= 400:
            raise GoogleSheetsError(f"HTTP {response.status}: {raw[:400]}")
        try:
            value = json.loads(raw) if raw else {}
        except json.JSONDecodeError as exc:
            raise GoogleSheetsError("Apps Script вернул некорректный JSON") from exc
        if not isinstance(value, dict):
            raise GoogleSheetsError("Apps Script вернул неожиданный формат ответа")
        if value.get("ok") is False:
            raise GoogleSheetsError(str(value.get("error") or value.get("message") or "Apps Script вернул ok=false")[:400])
        return value

    async def _request(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        await self._open_session()
        assert self.session is not None
        last_error = "unknown"
        for attempt in range(4):
            try:
                if payload is None:
                    async with self.session.get(self.url, allow_redirects=True) as response:
                        return await self._read_response(response)

                body = dict(payload)
                body["secret"] = self.secret
                # Apps Script ContentService may answer POST with a 302 to a
                # one-time googleusercontent URL. Fetch that URL explicitly.
                async with self.session.post(self.url, json=body, allow_redirects=False) as response:
                    if response.status in (301, 302, 303) and response.headers.get("Location"):
                        redirected = urljoin(self.url, response.headers["Location"])
                        async with self.session.get(redirected, allow_redirects=True) as final_response:
                            return await self._read_response(final_response)
                    if response.status in (307, 308) and response.headers.get("Location"):
                        redirected = urljoin(self.url, response.headers["Location"])
                        async with self.session.post(redirected, json=body, allow_redirects=True) as final_response:
                            return await self._read_response(final_response)
                    return await self._read_response(response)
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, GoogleSheetsError) as exc:
                last_error = str(exc)[:400] or type(exc).__name__
                if isinstance(exc, GoogleSheetsError) and not any(x in last_error for x in ("HTTP 408", "HTTP 429", "HTTP 500", "HTTP 502", "HTTP 503", "HTTP 504")):
                    raise
            if attempt < 3:
                await asyncio.sleep(min(2 ** attempt, 8))
        raise GoogleSheetsError(f"Apps Script request failed: {last_error}")

    async def initialize(self) -> None:
        if self._ready:
            return
        if not self.url.startswith("https://script.google.com/macros/s/") or not self.url.endswith("/exec"):
            raise GoogleSheetsError("GOOGLE_APPS_SCRIPT_URL должен быть опубликованным URL вида https://script.google.com/macros/s/.../exec")
        if not self.secret:
            raise GoogleSheetsError("GOOGLE_APPS_SCRIPT_SECRET не задан")
        health = await self._request()
        if health.get("ok") is False:
            raise GoogleSheetsError("Apps Script health check вернул ok=false")
        result = await self._request({"action": "initialize"})
        if result.get("ok") is not True:
            raise GoogleSheetsError("Apps Script initialize не подтвердил ok=true")
        self._ready = True
        pending = sum(len(rows) for rows in self._outbox.values())
        self.logger.info("Google Sheets: Apps Script подключён; ожидающих строк outbox=%s", pending)

    async def enqueue_rows(self, tab: str, rows: list[list[Any]]) -> None:
        if tab not in HEADERS or not rows:
            return
        expected = len(HEADERS[tab])
        async with self._outbox_lock:
            target = self._outbox.setdefault(tab, {})
            for row in rows:
                if not isinstance(row, list) or len(row) != expected:
                    self.logger.warning("Google Sheets: строка пропущена; tab=%s ожидается колонок=%s", tab, expected)
                    continue
                key = str(row[0] or "").strip()
                if key:
                    target[key] = row
            await asyncio.to_thread(self._write_outbox)

    async def _upsert(self, tab: str, rows: list[list[Any]]) -> None:
        if not rows:
            return
        # The Apps Script layer applies the same stable row_key upsert and
        # preserves collected income fields in MONTHLY_STATS.
        result = await self._request({"action": "upsert", "tab": tab, "rows": rows})
        if result.get("ok") is not True:
            raise GoogleSheetsError(f"Apps Script upsert failed for {tab}")
        reported = int(result.get("records_count") or (int(result.get("updated") or 0) + int(result.get("inserted") or 0)))
        if reported < 0:
            raise GoogleSheetsError(f"Apps Script returned invalid record count for {tab}")

    async def flush_outbox(self) -> int:
        written = 0
        async with self._outbox_lock:
            for tab in list(self._outbox):
                table = self._outbox.get(tab, {})
                keys = list(table)[:self.batch_size]
                if not keys:
                    continue
                rows = [table[key] for key in keys]
                await self._upsert(tab, rows)
                for key, sent_row in zip(keys, rows):
                    if table.get(key) == sent_row:
                        table.pop(key, None)
                        written += 1
                if not table:
                    self._outbox.pop(tab, None)
                await asyncio.to_thread(self._write_outbox)
        return written

    async def monthly_stats_for_courier(self, park_id: str, driver_id: str) -> list[list[Any]]:
        result = await self._request({
            "action": "get_monthly_stats",
            "park_id": str(park_id),
            "driver_id": str(driver_id),
        })
        records = result.get("records") or []
        return [row for row in records if isinstance(row, list)]

    async def import_state_for_courier(self, park_id: str, driver_id: str) -> list[Any] | None:
        result = await self._request({
            "action": "get_import_state",
            "park_id": str(park_id),
            "driver_id": str(driver_id),
        })
        state = result.get("state")
        return state if isinstance(state, list) else None

    async def worker(self, *, interval_sec: float = 30.0) -> None:
        while True:
            try:
                count = await self.flush_outbox()
                if count:
                    self.logger.info("Google Sheets: записано строк из outbox=%s", count)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning("Google Sheets: outbox сохранён локально; отправка не удалась (%s)", type(exc).__name__)
            await asyncio.sleep(max(5.0, interval_sec))

    async def close(self) -> None:
        if self.session is not None and not self.session.closed:
            await self.session.close()
        self.session = None
        self._ready = False
