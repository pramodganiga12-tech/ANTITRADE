"""Delta display-history correctness tests; no backtests or strategy search."""
from __future__ import annotations

import asyncio
import copy
from datetime import datetime, timezone
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from apex_intel.models import Settings
from apex_intel.feeds.delta_history import (NATIVE_INTERVALS, aggregate_delta_months,
                                           parse_delta_history_rows, seed_delta_timeframes)
from apex_intel.timeframes import FIXED_INTERVALS_MS, event_bar

UTC = timezone.utc
STAMP = int(datetime(2026, 4, 1, tzinfo=UTC).timestamp() * 1000)
PRODUCT = {"id": 27, "symbol": "BTCUSD", "underlying_asset": {"symbol": "BTC"},
           "quoting_asset": {"symbol": "USD"}, "contract_type": "perpetual_futures", "state": "live",
           "trading_status": "operational", "notional_type": "vanilla", "is_quanto": False,
           "contract_unit_currency": "BTC", "contract_value": "0.001"}


def row(opened, *, close=101, volume=10):
    return {"time": opened // 1000, "open": 100, "high": 102, "low": 99, "close": close, "volume": volume}


class NativeHistoryTests(unittest.TestCase):
    def test_reverse_order_is_sorted_and_open_bar_is_not_imported(self):
        rows = [row(STAMP), row(STAMP - 60_000), row(STAMP - 120_000)]
        events = parse_delta_history_rows(rows, "BTCUSD", "BTC/USD:PERP", "1m", STAMP)
        self.assertEqual([event.payload["open_ts_ms"] for event in events], [STAMP - 120_000, STAMP - 60_000])
        self.assertEqual(events[-1].event_ts_ms, STAMP - 1)
        self.assertTrue(all(event.kind == "history_candle" and event.source == "import" for event in events))
        self.assertTrue(all(event.received_ts_ms == STAMP for event in events))
        self.assertTrue(events[0].payload["historical_availability_unknown"])
        self.assertFalse(events[0].payload["live_gate_eligible"])

    def test_unknown_volume_units_are_preserved_without_contract_multiplier(self):
        event = parse_delta_history_rows([row(STAMP - 60_000, volume=1200)], "BTCUSD", "BTC/USD:PERP", "1m", STAMP)[0]
        self.assertEqual(event.payload["volume"], 1200)
        self.assertFalse(event.payload["quantity_verified"])
        self.assertIsNone(event.payload["quote_volume"])
        self.assertEqual(event.payload["volume_unit"], "provider_native_unverified")

    def test_receipt_is_actual_import_time_and_changes_identity_on_refresh(self):
        data = [row(STAMP - 60_000)]
        first = parse_delta_history_rows(data, "BTCUSD", "BTC/USD:PERP", "1m", STAMP)[0]
        second = parse_delta_history_rows(data, "BTCUSD", "BTC/USD:PERP", "1m", STAMP + 10_000)[0]
        self.assertEqual(first.event_ts_ms, second.event_ts_ms)
        self.assertNotEqual(first.event_id, second.event_id)
        self.assertEqual(second.received_ts_ms, STAMP + 10_000)

    def test_duplicates_bad_ohlc_and_wrong_utc_boundaries_fail_closed(self):
        bad_rows = [[row(STAMP - 60_000), row(STAMP - 60_000)], [row(STAMP - 59_000)],
                    [dict(row(STAMP - 60_000), high=90)], [dict(row(STAMP - 60_000), volume="NaN")],
                    [dict(row(STAMP - 60_000), time=True)]]
        for rows in bad_rows:
            with self.subTest(rows=rows), self.assertRaises((ValueError, TypeError)):
                parse_delta_history_rows(rows, "BTCUSD", "BTC/USD:PERP", "1m", STAMP)

    def test_mark_funding_oi_symbols_cannot_enter_traded_price_history(self):
        for native in ("MARK:BTCUSD", "OI:BTCUSD", "FUNDING:BTCUSD"):
            with self.subTest(native=native), self.assertRaises(ValueError):
                parse_delta_history_rows([row(STAMP - 60_000)], native, "BTC/USD:PERP", "1m", STAMP)
        with self.assertRaises(ValueError):
            parse_delta_history_rows([], "BTCUSD", "BTC/USD:PERP", "1M", STAMP)

    def test_week_is_accepted_only_when_it_matches_utc_monday(self):
        monday = int(datetime(2026, 3, 23, tzinfo=UTC).timestamp() * 1000)
        event = parse_delta_history_rows([row(monday)], "BTCUSD", "BTC/USD:PERP", "1w", STAMP)[0]
        self.assertEqual(event_bar(event)[0], "1w")
        with self.assertRaises(ValueError):
            parse_delta_history_rows([row(monday - 86_400_000)], "BTCUSD", "BTC/USD:PERP", "1w", STAMP)


class MonthlyHistoryTests(unittest.TestCase):
    def test_leap_month_requires_all_29_days(self):
        opened = int(datetime(2024, 2, 1, tzinfo=UTC).timestamp() * 1000)
        rows = [row(opened + i * 86_400_000, volume=i + 1) for i in range(29)]
        daily = parse_delta_history_rows(rows, "BTCUSD", "BTC/USD:PERP", "1d", STAMP)
        complete, incomplete = aggregate_delta_months(daily)
        self.assertEqual(len(complete), 1)
        self.assertEqual(incomplete, [])
        event = complete[0]
        self.assertEqual(event.payload["component_bars"], 29)
        self.assertEqual(event.payload["volume"], sum(range(1, 30)))
        self.assertFalse(event.payload["native_bar"])
        self.assertEqual(event.received_ts_ms, STAMP)
        self.assertEqual(event_bar(event)[0], "1M")
        complete, incomplete = aggregate_delta_months(daily[:14] + daily[15:])
        self.assertEqual(complete, [])
        self.assertEqual(incomplete[0]["missing_days"], 1)

    def test_duplicate_daily_components_are_not_silently_summed(self):
        opened = int(datetime(2026, 2, 1, tzinfo=UTC).timestamp() * 1000)
        daily = parse_delta_history_rows([row(opened)], "BTCUSD", "BTC/USD:PERP", "1d", STAMP)
        with self.assertRaises(ValueError):
            aggregate_delta_months(daily + daily)


class HistoryTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_paced_native_imports_use_seconds_and_only_closed_windows(self):
        requests, emitted = [], []
        def respond(request):
            requests.append(request)
            if request.url.path == "/v2/products":
                return httpx.Response(200, json={"success": True, "result": [PRODUCT]})
            self.assertEqual(request.method, "GET")
            self.assertEqual(request.url.path, "/v2/history/candles")
            params = request.url.params
            self.assertEqual(params["symbol"], "BTCUSD")
            start, end = int(params["start"]) * 1000, int(params["end"]) * 1000
            self.assertLess(end, STAMP)
            duration = FIXED_INTERVALS_MS[params["resolution"]]
            return httpx.Response(200, json={"success": True, "result": [row(opened) for opened in range(start, end + 1, duration)]})
        async def emit(event):
            emitted.append(event)
        settings = Settings(enable_delta=True, delta_symbols=["BTCUSD"], indicator_bars=2)
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            with patch("apex_intel.feeds.delta_history.now_ms", return_value=STAMP), patch("apex_intel.feeds.common.pause", new=AsyncMock()):
                report = await seed_delta_timeframes(settings, emit, asyncio.Event(), client=client, intervals=NATIVE_INTERVALS)
        self.assertEqual(report["status"], "complete")
        self.assertEqual(report["events"], 14)
        self.assertEqual(report["requests"], 8)
        self.assertTrue(all(event.received_ts_ms == STAMP and event.source == "import" for event in emitted))
        self.assertEqual(report["context_history"]["funding"]["status"], "unavailable")

    async def test_monthly_seed_reuses_daily_imports_and_reports_incomplete_edges(self):
        history_calls, emitted = [], []
        def respond(request):
            if request.url.path == "/v2/products":
                return httpx.Response(200, json={"success": True, "result": [PRODUCT]})
            history_calls.append(request)
            self.assertEqual(request.url.params["resolution"], "1d")
            start, end = int(request.url.params["start"]) * 1000, int(request.url.params["end"]) * 1000
            return httpx.Response(200, json={"success": True, "result": [row(opened) for opened in range(start, end + 1, 86_400_000)]})
        async def emit(event):
            emitted.append(event)
        settings = Settings(enable_delta=True, delta_symbols=["BTCUSD"], indicator_bars=65)
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            with patch("apex_intel.feeds.delta_history.now_ms", return_value=STAMP), patch("apex_intel.feeds.common.pause", new=AsyncMock()):
                report = await seed_delta_timeframes(settings, emit, asyncio.Event(), client=client, intervals=["1M", "1d"])
        self.assertEqual(len(history_calls), 1)
        monthly = [event for event in emitted if event.payload["interval"] == "1M"]
        self.assertEqual(len(monthly), 2)
        self.assertEqual(len({event.event_id for event in emitted}), len(emitted))
        by_id = {event.event_id: index for index, event in enumerate(emitted)}
        for aggregate in monthly:
            self.assertTrue(all(by_id[identity] < by_id[aggregate.event_id]
                                for identity in aggregate.payload["component_event_ids"]))
        self.assertEqual(report["intervals"][0]["incomplete_months"][0]["status"], "incomplete")

    async def test_unverified_contract_is_not_requested(self):
        bad = dict(PRODUCT, notional_type="inverse")
        requests, emitted = [], []
        def respond(request):
            requests.append(request)
            return httpx.Response(200, json={"success": True, "result": [bad]})
        async def emit(event):
            emitted.append(event)
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            report = await seed_delta_timeframes(Settings(delta_symbols=["BTCUSD"]), emit, asyncio.Event(), client=client, intervals=["1m"])
        self.assertEqual(len(requests), 1)
        self.assertEqual(report["events"], 0)
        self.assertEqual(emitted[0].payload["code"], "HISTORY_MARKET_UNVERIFIED")
        self.assertEqual(emitted[0].payload["channel"], "history")

    async def test_disabled_and_cancelled_history_perform_no_requests(self):
        report = await seed_delta_timeframes(Settings(enable_delta=False), AsyncMock(), asyncio.Event())
        self.assertEqual(report["status"], "disabled")
        stop = asyncio.Event()
        stop.set()
        with self.assertRaises(asyncio.CancelledError):
            await seed_delta_timeframes(Settings(), AsyncMock(), stop)

    async def test_response_beyond_requested_window_is_not_emitted(self):
        emitted = []
        def respond(request):
            return httpx.Response(200, json={"success": True, "result": [PRODUCT] if request.url.path == "/v2/products" else [row(STAMP - 600_000)]})
        async def emit(event):
            emitted.append(event)
        settings = Settings(delta_symbols=["BTCUSD"], indicator_bars=2)
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            with patch("apex_intel.feeds.delta_history.now_ms", return_value=STAMP), patch("apex_intel.feeds.common.pause", new=AsyncMock()):
                report = await seed_delta_timeframes(settings, emit, asyncio.Event(), client=client, intervals=["1m"])
        self.assertEqual(report["events"], 0)
        self.assertEqual(emitted[0].payload["code"], "HISTORY_INTERVAL_FAILED")


if __name__ == "__main__":
    unittest.main()
