"""Reliable asynchronous Yandex Fleet API request execution."""

import asyncio
import json
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

import aiohttp


async def post_fleet_with_retry(
    session: aiohttp.ClientSession,
    park: dict[str, str],
    path: str,
    payload: dict[str, Any],
    max_attempts: int = 4,
    request_timeout_sec: int = 25,
    *,
    api_url: str,
    get_http_session: Any,
    request_group: Any,
    get_semaphore: Any,
    circuit_is_open: Any,
    circuit_success: Any,
    circuit_failure: Any,
    retry_sleep: Any,
    metrics_lock: Any,
    request_metrics: Any,
    headers_factory: Any,
    recover_http_session: Any,
    logger: Any,
    rate_limit_wait: Any,
    rate_limit_feedback: Any,
) -> dict[str, Any]:
    url = f"{api_url}{path}"
    http_session = await get_http_session(session)
    group = request_group(path)
    semaphore = get_semaphore(path)
    max_attempts = max(1, min(int(max_attempts), 6))
    last_err = "Fleet API request failed"
    retry_delay = 1.5

    is_open, remaining = circuit_is_open(group)
    if is_open:
        raise RuntimeError(
            f"Fleet API circuit is open for {group}; retry in {remaining:.1f}s"
        )

    for attempt in range(max_attempts):
        request_params = None
        request_payload = payload
        if path == "/v1/parks/orders/track":
            request_params = {
                "order_id": str(payload.get("order_id") or ""),
                "park_id": str(park.get("park_id") or ""),
            }
            request_payload = None

        retryable = False
        retry_after = 0.0
        respect_retry_after = False
        try:
            semaphore_wait_started = time.monotonic()
            async with semaphore:
                semaphore_wait_ms = int((time.monotonic() - semaphore_wait_started) * 1000)
                # One shared pacer covers every Fleet endpoint and background worker.
                await rate_limit_wait()
                request_started = time.monotonic()
                async with metrics_lock:
                    metric = request_metrics[group]
                    metric["active"] += 1
                    metric["requests"] += 1
                    metric["semaphore_wait_ms"] += semaphore_wait_ms
                    metric["peak"] = max(metric["peak"], metric["active"])
                    active_now = metric["active"]
                    peak_now = metric["peak"]
                try:
                    total_timeout = max(8, float(request_timeout_sec))
                    async with http_session.post(
                        url,
                        params=request_params,
                        headers=headers_factory(park),
                        json=request_payload,
                        timeout=aiohttp.ClientTimeout(
                            total=total_timeout,
                            connect=min(10.0, total_timeout),
                            sock_connect=min(8.0, total_timeout),
                            sock_read=max(5.0, total_timeout - min(5.0, total_timeout / 3)),
                        ),
                    ) as resp:
                        response_text = await resp.text()
                        request_elapsed_ms = int((time.monotonic() - request_started) * 1000)
                        async with metrics_lock:
                            request_metrics[group]["request_time_ms"] += request_elapsed_ms

                        logger.info(
                            "Fleet API response: group=%s active=%s peak=%s endpoint=%s status=%s attempt=%s/%s semaphore_wait_ms=%s request_ms=%s body_preview=%r",
                            group, active_now, peak_now, path, resp.status, attempt + 1,
                            max_attempts, semaphore_wait_ms, request_elapsed_ms, response_text[:350],
                        )

                        if resp.status == 429:
                            async with metrics_lock:
                                request_metrics[group]["http_429"] += 1
                            header = resp.headers.get("Retry-After", "").strip()
                            respect_retry_after = bool(header)
                            if header:
                                try:
                                    retry_after = max(1.0, float(header))
                                except (TypeError, ValueError):
                                    try:
                                        retry_at = parsedate_to_datetime(header)
                                        if retry_at.tzinfo is None:
                                            retry_at = retry_at.replace(tzinfo=timezone.utc)
                                        retry_after = max(
                                            1.0,
                                            (retry_at - datetime.now(timezone.utc)).total_seconds(),
                                        )
                                    except (TypeError, ValueError, OverflowError):
                                        retry_after = retry_delay
                                        respect_retry_after = False
                            else:
                                retry_after = retry_delay
                            retryable = True
                            last_err = "HTTP 429"
                            await rate_limit_feedback(retry_after)
                        elif 500 <= resp.status <= 599:
                            retryable = True
                            retry_after = retry_delay
                            last_err = f"HTTP {resp.status}"
                            async with metrics_lock:
                                request_metrics[group]["http_5xx"] += 1
                        elif resp.status == 403:
                            logger.error(
                                "Fleet API authorization rejected: endpoint=%s park_id_present=%s client_id_present=%s fleet_key_present=%s",
                                path, bool(park.get("park_id")), bool(park.get("client_id")), bool(park.get("api_key")),
                            )
                            raise RuntimeError(
                                f"Fleet API HTTP 403 on {path}: access denied; response={response_text[:350]!r}"
                            )
                        elif resp.status != 200:
                            raise RuntimeError(
                                f"Fleet API HTTP {resp.status} on {path}: {response_text[:350]!r}"
                            )
                        else:
                            try:
                                result = json.loads(response_text)
                            except (json.JSONDecodeError, TypeError) as exc:
                                raise RuntimeError(
                                    f"Fleet API invalid JSON on {path}: {type(exc).__name__}: {exc!r}"
                                ) from exc
                            circuit_success(group)
                            await rate_limit_feedback(0.0)
                            if attempt:
                                async with metrics_lock:
                                    request_metrics[group]["retry_success"] += 1
                                logger.info(
                                    "Fleet API retry succeeded: group=%s endpoint=%s attempt=%s/%s",
                                    group, path, attempt + 1, max_attempts,
                                )
                            return result
                finally:
                    async with metrics_lock:
                        request_metrics[group]["active"] = max(
                            0, request_metrics[group]["active"] - 1
                        )
        except (asyncio.TimeoutError, aiohttp.ClientError) as exc:
            retryable = True
            retry_after = retry_delay
            elapsed_ms = int((time.monotonic() - request_started) * 1000) if "request_started" in locals() else 0
            last_err = f"{type(exc).__name__}: {str(exc)[:160]}"
            async with metrics_lock:
                request_metrics[group]["timeouts"] += 1
            logger.warning(
                "Fleet API transport failure: group=%s endpoint=%s attempt=%s/%s exception_type=%s elapsed_ms=%s detail=%r",
                group, path, attempt + 1, max_attempts, type(exc).__name__, elapsed_ms, str(exc)[:160],
            )
            try:
                # Includes asyncio TimeoutError: the failure may be in DNS/socket connect,
                # not only in a fully established HTTP request.
                await recover_http_session(http_session)
            except Exception:
                logger.debug("Fleet DNS/session recovery failed", exc_info=True)

        if retryable:
            if attempt + 1 >= max_attempts:
                circuit_failure(group, last_err)
                break
            # The semaphore has already been released before sleeping.
            await retry_sleep(
                retry_after or retry_delay,
                attempt,
                respect_retry_after=respect_retry_after,
            )
            retry_delay = min(retry_delay * 2, 20.0)
            continue

    raise RuntimeError(last_err)

