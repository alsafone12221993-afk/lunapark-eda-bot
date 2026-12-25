import asyncio
import json
import logging
import unittest
from collections import defaultdict
from contextlib import asynccontextmanager

from fleet.client import post_fleet_with_retry


class FakeResponse:
    def __init__(self, status, payload=None, headers=None):
        self.status = status
        self._payload = payload
        self.headers = headers or {}

    async def text(self):
        if isinstance(self._payload, str):
            return self._payload
        return json.dumps(self._payload or {})


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        response = self.responses.pop(0)

        @asynccontextmanager
        async def manager():
            yield response

        return manager()


class FleetClientTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.metrics = defaultdict(lambda: {
            "active": 0, "peak": 0, "requests": 0, "timeouts": 0,
            "retry_success": 0, "http_5xx": 0, "http_429": 0,
            "semaphore_wait_ms": 0, "request_time_ms": 0,
        })
        self.metrics_lock = asyncio.Lock()
        self.semaphore = asyncio.Semaphore(1)
        self.circuit_failures = []
        self.circuit_successes = []
        self.sleep_calls = []
        self.recovered = []
        self.http_session = None

    async def _get_http_session(self, fallback):
        return self.http_session

    async def _retry_sleep(self, delay, attempt, respect_retry_after=False):
        self.sleep_calls.append((delay, attempt, respect_retry_after))

    async def _recover(self, session):
        self.recovered.append(session)

    async def _rate_limit_wait(self):
        return None

    async def _rate_limit_feedback(self, wait_seconds):
        return None

    async def _request(self, session, path="/v2/parks/orders/list", payload=None, attempts=3):
        return await post_fleet_with_retry(
            session,
            {"park_id": "park-1", "client_id": "client-1", "api_key": "secret"},
            path,
            payload or {"limit": 10},
            max_attempts=attempts,
            api_url="https://fleet.example",
            get_http_session=self._get_http_session,
            request_group=lambda _: "orders",
            get_semaphore=lambda _: self.semaphore,
            circuit_is_open=lambda _: (False, 0.0),
            circuit_success=lambda group: self.circuit_successes.append(group),
            circuit_failure=lambda group, reason: self.circuit_failures.append((group, reason)),
            retry_sleep=self._retry_sleep,
            metrics_lock=self.metrics_lock,
            request_metrics=self.metrics,
            headers_factory=lambda park: {"X-Park-ID": park["park_id"]},
            recover_http_session=self._recover,
            logger=logging.getLogger("fleet.client.tests"),
            rate_limit_wait=self._rate_limit_wait,
            rate_limit_feedback=self._rate_limit_feedback,
        )

    async def test_successful_request_updates_metrics_and_circuit(self):
        self.http_session = FakeSession([FakeResponse(200, {"orders": []})])
        result = await self._request(self.http_session)

        self.assertEqual(result, {"orders": []})
        self.assertEqual(self.metrics["orders"]["requests"], 1)
        self.assertEqual(self.metrics["orders"]["active"], 0)
        self.assertEqual(self.circuit_successes, ["orders"])
        self.assertEqual(self.circuit_failures, [])

    async def test_429_respects_retry_after_then_succeeds(self):
        self.http_session = FakeSession([
            FakeResponse(429, {"message": "rate limited"}, {"Retry-After": "3"}),
            FakeResponse(200, {"orders": [1]}),
        ])
        result = await self._request(self.http_session)

        self.assertEqual(result, {"orders": [1]})
        self.assertEqual(self.metrics["orders"]["http_429"], 1)
        self.assertEqual(self.metrics["orders"]["retry_success"], 1)
        self.assertEqual(self.sleep_calls, [(3.0, 0, True)])

    async def test_track_endpoint_uses_query_parameters_without_json_body(self):
        self.http_session = FakeSession([FakeResponse(200, {"points": []})])
        await self._request(
            self.http_session,
            path="/v1/parks/orders/track",
            payload={"order_id": "order-7"},
        )

        _, kwargs = self.http_session.calls[0]
        self.assertEqual(kwargs["params"], {"order_id": "order-7", "park_id": "park-1"})
        self.assertIsNone(kwargs["json"])

    async def test_exhausted_server_errors_open_circuit(self):
        self.http_session = FakeSession([
            FakeResponse(503, {"error": "unavailable"}),
            FakeResponse(503, {"error": "unavailable"}),
        ])
        with self.assertRaisesRegex(RuntimeError, "HTTP 503"):
            await self._request(self.http_session, attempts=2)

        self.assertEqual(self.metrics["orders"]["http_5xx"], 2)
        self.assertEqual(self.circuit_failures[0][0], "orders")
        self.assertEqual(self.metrics["orders"]["active"], 0)


if __name__ == "__main__":
    unittest.main()
