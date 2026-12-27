"""Historical-display parsing and read-only transport tests on synthetic data."""

from __future__ import annotations

import asyncio
import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import httpx

from apex_intel.feeds.history import parse_binance_history_rows, seed_binance_timeframes
from apex_intel.models import Settings
from apex_intel.timeframes import TIMEFRAMES, timeframe_bounds


ASOF = int(datetime(2025, 1, 1, 12, 0, 15, tzinfo=timezone.utc).timestamp() * 1000)
METADATA = {"symbols": [
    {"symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT", "status": "TRADING", "isSpotTradingAllowed": True},
    {"symbol": "ETHUSDT", "baseAsset": "ETH", "quoteAsset": "USDT", "status": "TRADING", "isSpotTradingAllowed": True},
]}


def row(opened, interval="1m"):
    start, end = timeframe_bounds(opened, interval)
    return [start, "100", "102", "99", "101", "4", end - 1, "404", 2, "2", "202", "0"]


def previous_rows(interval, cursor, count):
    result = []
    opened = timeframe_bounds(cursor, interval)[0]
    for _ in range(count):
        result.append(row(opened, interval))
        opened = timeframe_bounds(opened - 1, interval)[0]
    return list(reversed(result))


class HistoryParsingTests(unittest.TestCase):
    def test_all_eight_native_intervals_preserve_actual_receipt_and_provenance(self):
        for interval in TIMEFRAMES:
            with self.subTest(interval=interval):
                cursor = timeframe_bounds(ASOF, interval)[0] - 1
                raw = previous_rows(interval, cursor, 2)
                events = parse_binance_history_rows(raw, "BTCUSDT", "BTC/USDT", interval, ASOF)
                self.assertEqual(len(events), 2)
                for event in events:
                    self.assertEqual(event.kind, "history_candle")
                    self.assertEqual(event.source, "import")
                    self.assertEqual(event.received_ts_ms, ASOF)
                    self.assertEqual(event.event_ts_ms, event.payload["close_ts_ms"])
                    self.assertGreater(event.received_ts_ms, event.event_ts_ms)
                    self.assertTrue(event.payload["display_only"])
                    self.assertTrue(event.payload["historical_availability_unknown"])
                    self.assertFalse(event.payload["event_time_verified"])
                    self.assertIsInstance(event.payload["close"], float)
                    self.assertEqual(event.payload["raw"][4], "101")

    def test_current_unclosed_bar_is_omitted(self):
        current, _ = timeframe_bounds(ASOF, "1m")
        events = parse_binance_history_rows([row(current - 60_000), row(current)], "BTCUSDT", "BTC/USDT", "1m", ASOF)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].payload["open_ts_ms"], current - 60_000)

    def test_calendar_month_and_monday_week_are_validated(self):
        february = int(datetime(2024, 2, 1, tzinfo=timezone.utc).timestamp() * 1000)
        event = parse_binance_history_rows([row(february, "1M")], "BTCUSDT", "BTC/USDT", "1M", ASOF)[0]
        self.assertEqual(event.payload["interval_ms"], 29 * 86_400_000)
        invalid = row(february, "1M")
        invalid[6] = february + 30 * 86_400_000 - 1
        with self.assertRaises(ValueError):
            parse_binance_history_rows([invalid], "BTCUSDT", "BTC/USDT", "1M", ASOF)
        week = previous_rows("1w", ASOF, 1)[0]
        week[0] += 86_400_000
        with self.assertRaises(ValueError):
            parse_binance_history_rows([week], "BTCUSDT", "BTC/USDT", "1w", ASOF)

    def test_malformed_and_duplicate_rows_are_rejected(self):
        opened = timeframe_bounds(ASOF, "1m")[0] - 60_000
        for position, value in ((0, True), (4, "NaN"), (2, "1"), (5, "-1"), (7, None), (8, True), (6, opened + 60_000)):
            with self.subTest(position=position, value=value):
                malformed = row(opened)
                malformed[position] = value
                with self.assertRaises(ValueError):
                    parse_binance_history_rows([malformed], "BTCUSDT", "BTC/USDT", "1m", ASOF)
        with self.assertRaises(ValueError):
            parse_binance_history_rows([row(opened), row(opened)], "BTCUSDT", "BTC/USDT", "1m", ASOF)
        with self.assertRaises(ValueError):
            parse_binance_history_rows([row(opened), row(opened - 60_000)], "BTCUSDT", "BTC/USDT", "1m", ASOF)
        with self.assertRaises(ValueError):
            parse_binance_history_rows([[1, 2]], "BTCUSDT", "BTC/USDT", "1m", ASOF)

    def test_refetch_is_a_new_observation_without_backdating(self):
        opened = timeframe_bounds(ASOF, "1m")[0] - 60_000
        first = parse_binance_history_rows([row(opened)], "BTCUSDT", "BTC/USDT", "1m", ASOF)[0]
        later = parse_binance_history_rows([row(opened)], "BTCUSDT", "BTC/USDT", "1m", ASOF + 1000)[0]
        self.assertNotEqual(first.event_id, later.event_id)
        self.assertEqual(first.event_ts_ms, later.event_ts_ms)
        self.assertEqual(later.received_ts_ms, ASOF + 1000)


class HistoryTransportTests(unittest.IsolatedAsyncioTestCase):
    async def run_seed(self, handler, *, settings=None, **kwargs):
        captured = []
        async def emit(event):
            captured.append(event)
        settings = settings or Settings(binance_symbols=["BTCUSDT"], indicator_bars=240)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler), trust_env=False) as client:
            with patch("apex_intel.feeds.common.pause", new_callable=AsyncMock), patch("apex_intel.feeds.history.now_ms", return_value=ASOF):
                report = await seed_binance_timeframes(settings, emit, asyncio.Event(), client=client, **kwargs)
        return report, captured

    def successful_handler(self, requests):
        def handle(request):
            requests.append(request)
            if request.url.path == "/api/v3/exchangeInfo":
                return httpx.Response(200, json=METADATA)
            params = request.url.params
            return httpx.Response(200, json=previous_rows(params["interval"], int(params["endTime"]), int(params["limit"])))
        return handle

    async def test_all_native_intervals_use_public_gets_and_only_configured_symbols(self):
        requests = []
        report, events = await self.run_seed(self.successful_handler(requests), bars_per_interval=2)
        self.assertEqual(report["status"], "complete")
        self.assertEqual(report["requests"], 9)
        self.assertEqual(report["events"], 16)
        self.assertEqual({event.payload["interval"] for event in events}, set(TIMEFRAMES))
        self.assertTrue(all(event.kind == "history_candle" for event in events))
        self.assertTrue(all(event.symbol == "BTC/USDT" for event in events))
        self.assertTrue(all(request.method == "GET" for request in requests))
        self.assertTrue(all(request.url.host == "data-api.binance.vision" for request in requests))
        self.assertTrue(all("authorization" not in request.headers and "x-mbx-apikey" not in request.headers for request in requests))
        self.assertTrue(all(request.url.params["timeZone"] == "0" for request in requests[1:]))

    async def test_targeted_refresh_requests_only_requested_intervals(self):
        requests = []
        report, events = await self.run_seed(self.successful_handler(requests), intervals=["1d", "1M", "1d"], bars_per_interval=2)
        self.assertEqual(report["requests"], 3)
        self.assertEqual(report["events"], 4)
        self.assertEqual({event.payload["interval"] for event in events}, {"1d", "1M"})
        self.assertEqual([request.url.params["interval"] for request in requests[1:]], ["1d", "1M"])

    async def test_large_rolling_budget_paginates_below_provider_per_request_limit(self):
        requests = []
        report, events = await self.run_seed(self.successful_handler(requests),
                                            settings=Settings(binance_symbols=["BTCUSDT"], indicator_bars=1100),
                                            intervals=["1m"], bars_per_interval=1005)
        self.assertEqual(report["status"], "complete")
        self.assertEqual(len(events), 1005)
        self.assertEqual([int(request.url.params["limit"]) for request in requests[1:]], [1000, 5])
        starts = [event.payload["open_ts_ms"] for event in events]
        self.assertEqual(starts, sorted(set(starts)))
        self.assertEqual(starts[-1] - starts[0], 1004 * 60_000)
        self.assertLess(int(requests[2].url.params["endTime"]), int(requests[1].url.params["endTime"]))

    async def test_failed_interval_is_isolated_from_other_frames_and_live_quality(self):
        requests = []
        success = self.successful_handler(requests)
        def handle(request):
            if request.url.params.get("interval") == "1h":
                requests.append(request)
                return httpx.Response(400, json={"code": -1, "msg": "synthetic failure"})
            return success(request)
        report, events = await self.run_seed(handle, bars_per_interval=2)
        self.assertEqual(report["status"], "partial")
        self.assertEqual(report["events"], 14)
        diagnostic = [event for event in events if event.kind == "quality"]
        self.assertEqual(len(diagnostic), 1)
        self.assertEqual(diagnostic[0].payload["channel"], "history")
        self.assertTrue(diagnostic[0].payload["display_only"])
        self.assertEqual(diagnostic[0].payload["interval"], "1h")
        self.assertEqual(diagnostic[0].payload["severity"], "warning")

    async def test_metadata_failure_never_guesses_pair_identity(self):
        report, events = await self.run_seed(lambda request: httpx.Response(400, json={"msg": "synthetic failure"}))
        self.assertEqual(report["status"], "error")
        self.assertEqual(report["events"], 0)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].payload["code"], "HISTORY_METADATA_UNAVAILABLE")

    async def test_unverified_market_is_unavailable_not_symbol_split_guess(self):
        report, events = await self.run_seed(lambda request: httpx.Response(200, json=METADATA),
                                            settings=Settings(binance_symbols=["MISSINGUSDT"]))
        self.assertEqual(report["status"], "error")
        self.assertEqual(report["events"], 0)
        self.assertEqual(events[0].payload["code"], "HISTORY_MARKET_UNVERIFIED")

    async def test_no_native_history_is_reported_not_filled(self):
        def handle(request):
            return httpx.Response(200, json=METADATA if request.url.path.endswith("exchangeInfo") else [])
        report, events = await self.run_seed(handle, intervals=["1M"], bars_per_interval=2)
        self.assertEqual(report["status"], "error")
        self.assertEqual(report["events"], 0)
        self.assertEqual(report["intervals"][0]["bars"], 0)
        self.assertEqual(events[0].payload["code"], "HISTORY_INTERVAL_UNAVAILABLE")

    async def test_rows_outside_requested_cursor_are_rejected(self):
        def handle(request):
            if request.url.path.endswith("exchangeInfo"):
                return httpx.Response(200, json=METADATA)
            # A malformed pagination response repeats a newer bar on page two.
            params = request.url.params
            cursor = timeframe_bounds(ASOF, "1m")[0] - 1
            return httpx.Response(200, json=previous_rows("1m", cursor, int(params["limit"])))
        report, events = await self.run_seed(handle, settings=Settings(binance_symbols=["BTCUSDT"], indicator_bars=1001),
                                            intervals=["1m"], bars_per_interval=1001)
        self.assertEqual(report["status"], "error")
        self.assertEqual(report["events"], 0)
        self.assertEqual(len(events), 1)
        self.assertIn("cursor", events[0].payload["detail"])

    async def test_disabled_mode_and_empty_interval_selection_make_no_network_calls(self):
        def reject(request):
            raise AssertionError("No request should be made")
        for settings, intervals in [(Settings(enable_history_seed=False), None),
                                    (Settings(enable_advanced_intelligence=False), None),
                                    (Settings(enable_binance=False), None), (Settings(), [])]:
            with self.subTest(intervals=intervals, enabled=settings.enable_history_seed):
                report, events = await self.run_seed(reject, settings=settings, intervals=intervals)
                self.assertEqual(report["status"], "disabled")
                self.assertEqual(events, [])

    async def test_stop_interrupts_emission_without_turning_into_feed_failure(self):
        stop, captured, requests = asyncio.Event(), [], []
        async def emit(event):
            captured.append(event)
            stop.set()
        async with httpx.AsyncClient(transport=httpx.MockTransport(self.successful_handler(requests)), trust_env=False) as client:
            with patch("apex_intel.feeds.common.pause", new_callable=AsyncMock), patch("apex_intel.feeds.history.now_ms", return_value=ASOF):
                with self.assertRaises(asyncio.CancelledError):
                    await seed_binance_timeframes(Settings(binance_symbols=["BTCUSDT"]), emit, stop,
                                                  client=client, intervals=["1m"], bars_per_interval=2)
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0].kind, "history_candle")
        self.assertEqual(len(requests), 2)

    async def test_bad_refresh_options_are_rejected_before_network(self):
        def reject(request):
            raise AssertionError("No request should be made")
        for options in [{"intervals": "1m"}, {"intervals": ["2m"]}, {"bars_per_interval": True},
                        {"bars_per_interval": 0}, {"bars_per_interval": 241}]:
            with self.subTest(options=options):
                with self.assertRaises(ValueError):
                    await self.run_seed(reject, **options)


if __name__ == "__main__":
    unittest.main()
