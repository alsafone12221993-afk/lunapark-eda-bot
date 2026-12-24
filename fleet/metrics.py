"""Periodic Fleet API metrics reporting."""

import asyncio


async def fleet_metrics_worker(metrics_lock, request_metrics, logger, interval_sec: int = 300) -> None:
    """Периодически выводит агрегированную статистику Fleet API без пользовательских данных."""
    while True:
        try:
            await asyncio.sleep(interval_sec)
            async with metrics_lock:
                snapshot = {name: dict(values) for name, values in request_metrics.items()}
            for group, metric in snapshot.items():
                requests = metric.get("requests", 0)
                avg_wait = metric.get("semaphore_wait_ms", 0) / requests if requests else 0
                avg_request = metric.get("request_time_ms", 0) / requests if requests else 0
                logger.info(
                    "Fleet API metrics: group=%s requests=%s timeouts=%s http_429=%s http_5xx=%s retry_success=%s peak=%s active=%s avg_semaphore_wait_ms=%.1f avg_request_ms=%.1f",
                    group, requests, metric.get("timeouts", 0), metric.get("http_429", 0),
                    metric.get("http_5xx", 0), metric.get("retry_success", 0), metric.get("peak", 0),
                    metric.get("active", 0), avg_wait, avg_request,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Fleet API metrics worker error")

