"""Pipeline regressions and actual collector/API integration using offline transports.

Protocol frames here are artificial test fixtures. Only in-memory or temporary
databases are used; none is exported as market history or performance evidence.
"""
from __future__ import annotations

import asyncio
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import httpx

from apex_intel.api import create_app
from apex_intel.config import validate_settings
from apex_intel.models import MarketEvent, Settings, now_ms
from apex_intel.runtime import Runtime
from apex_intel.storage import EventStore


def market_event(identity: str, timestamp: int, *, source: str = "live", price=100.0) -> MarketEvent:
    return MarketEvent(identity, "binance", "BTC/USDT", "trade", timestamp, timestamp,
                       {"price": price, "quantity": 1.0, "quote_quantity": 100.0,
                        "side": "buy", "quantity_verified": True}, source=source)


async def eventually(predicate, timeout: float = 2.0):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(.005)


class OfflineSocket:
    def __init__(self, messages: list[dict]):
        self.queue = asyncio.Queue()
        for message in messages:
            self.queue.put_nowait(json.dumps(message))

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None

    async def recv(self):
        result = await self.queue.get()
        if isinstance(result, BaseException):
            raise result
        return result


class RuntimeRegressionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.runtime = Runtime(Settings(database_path=":memory:", enable_binance=False, enable_delta=False))
        await self.runtime.start(collectors=False)

    async def asyncTearDown(self):
        await self.runtime.close()

    async def test_imports_and_fixtures_are_journal_only(self):
        timestamp = now_ms()
        for source in ("fixture", "import"):
            self.runtime.process(market_event(source, timestamp, source=source))
        self.assertEqual(len(list(self.runtime.store.replay())), 2)
        self.assertEqual(self.runtime.intelligence.snapshot(timestamp), [])
        self.assertEqual(self.runtime.paper.snapshot()["fills_count"], 0)
        self.assertEqual(self.runtime.feed_status["binance"]["events"], 0)

    async def test_metadata_cannot_make_a_feed_look_live(self):
        timestamp = now_ms()
        event = MarketEvent("universe", "binance", "*", "universe", timestamp, timestamp, {"markets": []})
        self.runtime.process(event)
        status = self.runtime.feed_status["binance"]
        self.assertNotEqual(status["status"], "live")
        self.assertTrue(status["metadata_verified"])
        self.assertIsNone(status["last_received_ts_ms"])
        self.assertIsNone(status["transport_lag_ms"])

    async def test_recovered_market_frame_clears_current_transport_error(self):
        timestamp = now_ms()
        self.runtime.process(self.runtime.quality_event("binance", "test_disconnect", "Fixture disconnect"))
        self.assertEqual(self.runtime.feed_status["binance"]["status"], "error")
        self.runtime.process(market_event("recovered", timestamp))
        self.assertEqual(self.runtime.feed_status["binance"]["status"], "live")
        self.assertIsNone(self.runtime.feed_status["binance"]["last_error"])

    async def test_queue_delay_creates_auditable_fault_with_processing_clock(self):
        received = now_ms() - 10_000
        processing = received + 6_000
        self.runtime.process(market_event("delayed", received), processing_ts_ms=processing)
        faults = list(self.runtime.store.replay(kind="quality"))
        self.assertEqual(faults[-1].event_ts_ms, processing)
        self.assertEqual(faults[-1].payload["rejected_event_id"], "delayed")
        self.assertEqual(faults[-1].payload["reason"], "processing_backlog")
        self.assertEqual(self.runtime.intelligence.snapshot(processing), [])
        self.assertEqual(self.runtime.feed_status["binance"]["status"], "error")

    async def test_future_receipt_and_delayed_exchange_timestamp_are_blocked(self):
        processing = now_ms()
        future = market_event("future", processing + 3_000)
        self.runtime.process(future, processing_ts_ms=processing)
        delayed = replace(market_event("late_exchange", processing), event_ts_ms=processing - 6_000)
        self.runtime.process(delayed, processing_ts_ms=processing)
        reasons = {event.payload["reason"] for event in self.runtime.store.replay(kind="quality")}
        self.assertEqual(reasons, {"receive_clock_ahead", "delayed_event"})
        self.assertEqual(self.runtime.intelligence.snapshot(processing), [])

    async def test_invalid_boolean_price_is_never_added_to_chart(self):
        timestamp = now_ms()
        self.runtime.process(market_event("bad-price", timestamp, price=True))
        self.assertFalse(self.runtime.prices)
        json.dumps(self.runtime.snapshot(), allow_nan=False)

    async def test_runtime_cannot_start_twice(self):
        with self.assertRaisesRegex(RuntimeError, "started once"):
            await self.runtime.start(collectors=False)

    async def test_clean_shutdown_drains_accepted_queue_before_closing_database(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "shutdown.sqlite3")
            runtime = Runtime(Settings(database_path=path, enable_binance=False, enable_delta=False))
            await runtime.start(collectors=False)
            timestamp = now_ms()
            # No yield between enqueue and close: this used to cancel the consumer
            # before any of these accepted events reached the journal.
            for index in range(20):
                await runtime.emit(market_event(f"queued-{index}", timestamp))
            await runtime.close()
            with EventStore(path) as journal:
                self.assertEqual(len(list(journal.replay(kind="trade"))), 20)
            self.assertIsNone(runtime.fatal_error)
            self.assertEqual(runtime.queue.qsize(), 0)

    async def test_startup_failure_preserves_invalid_state_for_diagnosis(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "startup.sqlite3")
            original = {"version": 999, "diagnostic": "Artificial incompatible test checkpoint"}
            with EventStore(path) as journal:
                journal.save_state("paper_account", original)
            runtime = Runtime(Settings(database_path=path, enable_binance=False, enable_delta=False))
            with self.assertRaisesRegex(ValueError, "Unsupported paper state"):
                await runtime.start(collectors=False)
            self.assertIsNone(runtime.store)
            self.assertTrue(runtime.fatal_error)
            with EventStore(path) as journal:
                self.assertEqual(journal.load_state("paper_account"), original)


class ConfigurationFeasibilityTests(unittest.TestCase):
    def test_baseline_must_contain_actual_comparison_window(self):
        with self.assertRaisesRegex(ValueError, "plus min_window_seconds"):
            validate_settings(Settings(feature_window_seconds=120, baseline_window_seconds=120))

    def test_requested_trade_count_cannot_exceed_real_buffer_capacity(self):
        with self.assertRaises(ValueError):
            validate_settings(Settings(min_trades=20_001))


class CollectorAPIIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_actual_collector_queue_journal_and_api_then_transport_failure(self):
        stamp = now_ms()
        metadata = {"symbols": [{"symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT",
                                 "status": "TRADING", "isSpotTradingAllowed": True}]}
        frames = [
            {"stream": "btcusdt@aggTrade", "data": {"e": "aggTrade", "s": "BTCUSDT", "a": 1,
                "E": stamp, "T": stamp, "p": "100", "q": "2", "m": False}},
            {"stream": "btcusdt@depth20", "data": {"lastUpdateId": 10,
                "bids": [["99.99", "100"]], "asks": [["100.01", "100"]]}},
            {"stream": "btcusdt@aggTrade", "data": {"e": "aggTrade", "s": "BTCUSDT", "a": 2,
                "E": stamp, "T": stamp, "p": "100", "q": "1", "m": True}},
        ]
        socket = OfflineSocket(frames)
        requests = []
        real_client = httpx.AsyncClient

        def handle(request):
            requests.append(request)
            self.assertEqual(request.url.host, "data-api.binance.vision")
            self.assertEqual(request.url.path, "/api/v3/exchangeInfo")
            return httpx.Response(200, json=metadata)

        def fixture_client(*args, **kwargs):
            return real_client(transport=httpx.MockTransport(handle), trust_env=False)

        app = create_app(Settings(database_path=":memory:", enable_delta=False, binance_symbols=["BTCUSDT"], enable_history_seed=False, enable_discovery=False, enable_incremental_books=False))
        api_client = real_client(transport=httpx.ASGITransport(app=app), base_url="http://localhost", trust_env=False)
        with patch("apex_intel.feeds.common.httpx.AsyncClient", side_effect=fixture_client), \
             patch("apex_intel.feeds.common.websockets.connect", return_value=socket):
            async with app.router.lifespan_context(app), api_client:
                runtime = app.state.runtime
                await eventually(lambda: runtime.feed_status["binance"]["events"] == 3)
                response = await api_client.get("/api/snapshot")
                self.assertEqual(response.status_code, 200)
                body = response.json()
                feed = next(row for row in body["feeds"] if row["venue"] == "binance")
                self.assertEqual(feed["status"], "live")
                self.assertTrue(feed["metadata_verified"])
                self.assertEqual(len(list(runtime.store.replay(kind="trade"))), 2)
                self.assertEqual(len(list(runtime.store.replay(kind="book"))), 1)
                self.assertEqual(body["paper"]["fills_count"], 0)
                self.assertEqual(body["alerts"], [])
                self.assertIsNone(body["candidates"][0]["probability"])
                socket.queue.put_nowait(ConnectionError("Artificial offline transport failure"))
                await eventually(lambda: runtime.feed_status["binance"]["status"] == "error")
                status = (await api_client.get("/api/status")).json()
                feed = next(row for row in status["feeds"] if row["venue"] == "binance")
                self.assertIn("Artificial offline transport failure", feed["last_error"])
                self.assertEqual(list(runtime.store.replay(kind="quality"))[-1].payload["code"], "DISCONNECTED")
        self.assertEqual(len(requests), 1)
        self.assertIsNone(app.state.runtime.store)

    async def test_actual_collector_proxy_dependency_failure_never_reports_live(self):
        app = create_app(Settings(database_path=":memory:", enable_delta=False, binance_symbols=["BTCUSDT"], enable_history_seed=False, enable_discovery=False))
        real_client = httpx.AsyncClient
        api_client = real_client(transport=httpx.ASGITransport(app=app), base_url="http://localhost", trust_env=False)
        with patch("apex_intel.feeds.common.httpx.AsyncClient", side_effect=ImportError("Fixture missing SOCKS transport")), \
             patch("apex_intel.feeds.common.websockets.connect") as websocket:
            async with app.router.lifespan_context(app), api_client:
                runtime = app.state.runtime
                await eventually(lambda: runtime.feed_status["binance"]["status"] == "error")
                status = (await api_client.get("/api/status")).json()
                feed = next(row for row in status["feeds"] if row["venue"] == "binance")
                self.assertEqual(feed["status"], "error")
                self.assertEqual(feed["events"], 0)
                self.assertIsNone(feed["last_received_ts_ms"])
                self.assertFalse(feed["metadata_verified"])
                self.assertIn("SOCKS", feed["last_error"])
                websocket.assert_not_called()


if __name__ == "__main__":
    unittest.main()
