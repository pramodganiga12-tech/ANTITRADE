"""Offline exchange protocol fixtures, not real market validation or performance."""
from __future__ import annotations

import asyncio
import copy
import json
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from apex_intel.models import Settings
from apex_intel.feeds.binance import (BinanceCollector, discover_binance_symbols,
                                     fetch_binance_candles, parse_exchange_info)
from apex_intel.feeds.common import PublicHTTP, microseconds_to_ms, pause, retry_after
from apex_intel.feeds.delta import DeltaCollector, discover_delta_products, normalize_product

STAMP = 1_800_000_060_000
PRODUCT = {"id": 27, "symbol": "BTCUSD", "underlying_asset": {"symbol": "BTC"},
           "quoting_asset": {"symbol": "USD"}, "contract_type": "perpetual_futures",
           "state": "live", "trading_status": "operational", "notional_type": "vanilla",
           "is_quanto": False, "contract_unit_currency": "BTC", "contract_value": "0.001"}


def binance_collector() -> BinanceCollector:
    collector = BinanceCollector(Settings(binance_symbols=["BTCUSDT"], enable_incremental_books=False))
    collector.symbols = {"BTCUSDT": {"symbol": "BTC/USDT", "quantity_verified": True}}
    return collector


def binance_trade(identity=1, maker=False) -> dict:
    return {"stream": "btcusdt@aggTrade", "data": {"e": "aggTrade", "s": "BTCUSDT",
            "E": STAMP, "T": STAMP - 1, "a": identity, "p": "60000", "q": "0.02", "m": maker}}


def delta_collector() -> DeltaCollector:
    collector = DeltaCollector(Settings(delta_symbols=["BTCUSD"], enable_incremental_books=False))
    collector.symbols = {"BTCUSD": normalize_product(PRODUCT)}
    return collector


def delta_trade(role="m") -> dict:
    return {"type": "trades", "sy": "BTCUSD", "p": "60000", "s": 2.0, "r": role,
            "t": (STAMP - 1) * 1000 + 123, "ts": STAMP * 1000}


class BinanceProtocolTests(unittest.TestCase):
    def test_maker_flag_maps_to_aggressor_side_and_exact_quote_units(self):
        collector = binance_collector()
        buy = collector.parse_message(binance_trade(1, False), STAMP)[0]
        sell = collector.parse_message(binance_trade(2, True), STAMP)[0]
        self.assertEqual((buy.symbol, buy.payload["side"], buy.payload["quote_quantity"]),
                         ("BTC/USDT", "buy", 1200.0))
        self.assertEqual(sell.payload["side"], "sell")
        self.assertEqual(buy.event_ts_ms, STAMP - 1)

    def test_duplicate_and_out_of_order_aggregate_ids_do_not_double_count(self):
        collector = binance_collector()
        collector.parse_message(binance_trade(3), STAMP)
        self.assertEqual(collector.parse_message(binance_trade(3), STAMP + 1), [])
        self.assertEqual(collector.parse_message(binance_trade(2), STAMP + 2), [])

    def test_trade_gap_emits_quality_before_new_trade(self):
        collector = binance_collector()
        collector.parse_message(binance_trade(2), STAMP)
        events = collector.parse_message(binance_trade(4), STAMP + 1)
        self.assertEqual([event.kind for event in events], ["quality", "trade"])
        self.assertEqual(events[0].payload["code"], "TRADE_SEQUENCE_GAP")
        self.assertEqual(events[0].symbol, "BTC/USDT")

    def test_non_boolean_trade_side_and_non_finite_price_are_rejected(self):
        for field, value in (("m", "true"), ("p", "NaN"), ("q", "-1"), ("a", 1.5)):
            payload = binance_trade()
            payload["data"][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                binance_collector().parse_message(payload, STAMP)

    def test_top20_snapshot_is_receive_time_only_and_not_delta_sequence(self):
        collector = binance_collector()
        message = {"stream": "btcusdt@depth20", "data": {"lastUpdateId": 3,
                   "bids": [["59999", "0.2"]], "asks": [["60001", "0.3"]]}}
        first = collector.parse_message(message, STAMP)[0]
        second = collector.parse_message(message, STAMP + 1000)[0]
        self.assertFalse(first.payload["event_time_verified"])
        self.assertFalse(first.payload["sequence_contiguous"])
        self.assertIsNone(first.payload["latency_ms"])
        self.assertEqual(first.payload["scope"], "top_20_snapshot")
        self.assertNotEqual(first.event_id, second.event_id)
        message["data"]["lastUpdateId"] = 100
        self.assertEqual(collector.parse_message(message, STAMP + 2000)[0].kind, "book")

    def test_book_regression_and_crossing_fail_closed(self):
        collector = binance_collector()
        message = {"stream": "btcusdt@depth20", "data": {"lastUpdateId": 3,
                   "bids": [["59999", "0.2"]], "asks": [["60001", "0.3"]]}}
        collector.parse_message(message, STAMP)
        message["data"]["lastUpdateId"] = 2
        self.assertEqual(collector.parse_message(message, STAMP + 1)[0].kind, "quality")
        message["data"]["lastUpdateId"] = 4
        message["data"]["asks"] = [["59998", "0.3"]]
        with self.assertRaises(ValueError):
            collector.parse_message(message, STAMP + 2)

    def test_only_closed_consistent_one_minute_candles_are_accepted(self):
        collector = binance_collector()
        message = {"data": {"e": "kline", "s": "BTCUSDT", "E": STAMP,
                   "k": {"x": False, "i": "1m", "t": STAMP - 60_000, "T": STAMP - 1,
                         "o": "100", "h": "102", "l": "99", "c": "101", "v": "1", "q": "101"}}}
        self.assertEqual(collector.parse_message(message, STAMP), [])
        message["data"]["k"]["x"] = True
        event = collector.parse_message(message, STAMP)[0]
        self.assertEqual(event.payload["close_ts_ms"], STAMP - 1)
        message["data"]["k"]["h"] = "99"
        with self.assertRaises(ValueError):
            collector.parse_message(message, STAMP)

    def test_exchange_metadata_filters_inactive_and_nonspot_markets(self):
        row = {"symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT",
               "status": "TRADING", "isSpotTradingAllowed": True}
        rows = [row, dict(row, symbol="STOPUSDT", status="HALT"),
                dict(row, symbol="NOSPOTUSDT", isSpotTradingAllowed=False)]
        self.assertEqual([item["native_symbol"] for item in parse_exchange_info({"symbols": rows})], ["BTCUSDT"])

    def test_subscription_cap_and_url_are_fixed_public(self):
        with self.assertRaises(ValueError):
            BinanceCollector(Settings(max_symbols=1, binance_symbols=["BTCUSDT", "ETHUSDT"]))
        self.assertEqual(binance_collector().websocket_url(),
                         "wss://data-stream.binance.vision/stream?streams=btcusdt@aggTrade/btcusdt@depth20/btcusdt@kline_1m")


class DeltaProtocolTests(unittest.TestCase):
    def test_contract_count_is_converted_to_base_and_quote(self):
        event = delta_collector().parse_message(delta_trade(), STAMP)[0]
        self.assertEqual(event.symbol, "BTC/USD:PERP")
        self.assertAlmostEqual(event.payload["quantity"], .002)
        self.assertAlmostEqual(event.payload["quote_quantity"], 120)
        self.assertEqual(event.payload["side"], "sell")
        self.assertEqual(event.event_ts_ms, STAMP - 1)
        self.assertIsNone(event.payload["trade_id"])

    def test_unknown_buyer_role_is_not_imputed(self):
        events = delta_collector().parse_message(delta_trade("bad"), STAMP)
        self.assertEqual([event.kind for event in events], ["quality", "trade"])
        self.assertEqual(events[-1].payload["side"], "unknown")
        self.assertFalse(events[-1].payload["side_verified"])

    def test_fingerprint_duplicate_is_excluded(self):
        collector = delta_collector()
        collector.parse_message(delta_trade(), STAMP)
        self.assertEqual(collector.parse_message(delta_trade(), STAMP + 1), [])

    def test_unsupported_and_unverified_contract_units_are_ineligible(self):
        for field, value in (("is_quanto", True), ("contract_unit_currency", "USD"),
                             ("contract_value", "nan"), ("trading_status", "disrupted_cancel_only")):
            with self.subTest(field=field):
                result = normalize_product(dict(PRODUCT, **{field: value}))
                self.assertFalse(result["eligible"])
                self.assertTrue(result["ineligibility_reasons"])

    def test_ob_l2_published_timestamp_and_contract_depth(self):
        event = delta_collector().parse_message({"type": "ob_l2", "sy": "BTCUSD",
                    "a": [["60001", "100"]], "b": [["59999", "50"]],
                    "lts": (STAMP - 5) * 1000, "ts": STAMP * 1000}, STAMP + 10)[0]
        self.assertAlmostEqual(event.payload["asks"][0][1], .1)
        self.assertTrue(event.payload["event_time_verified"])
        self.assertEqual(event.payload["scope"], "top_15_snapshot")
        self.assertIsNone(event.payload["sequence"])
        self.assertEqual(event.event_ts_ms, STAMP)

    def test_ticker_oi_is_normalized_and_index_is_associated_correctly(self):
        message = {"type": "ticker", "ts": STAMP * 1000, "sy": "BTCUSD", "sp": "60000",
                   "d": [{"s": "BTCUSD", "m": "60030", "oi": ["2000", "0"], "to": [10, 10]}]}
        event = delta_collector().parse_message(message, STAMP)[0]
        self.assertEqual(event.payload["open_interest_base"], 2.0)
        self.assertAlmostEqual(event.payload["basis_bps"], 5.0)

    def test_orderbook_exchange_clock_skew_is_preserved_and_bounded(self):
        # A short real protocol observation exposed single-digit millisecond
        # last-update/publish skew. This is an artificial regression fixture.
        message = {"type": "ob_l2", "sy": "BTCUSD", "a": [["60001", "100"]],
                   "b": [["59999", "50"]], "lts": (STAMP + 7) * 1000, "ts": STAMP * 1000}
        event = delta_collector().parse_message(message, STAMP + 10)[0]
        self.assertEqual(event.event_ts_ms, STAMP)
        self.assertEqual(event.payload["last_book_update_ts_ms"], STAMP + 7)
        self.assertEqual(event.payload["book_clock_skew_ms"], 7)
        message["lts"] = (STAMP + 2_001) * 1000
        with self.assertRaisesRegex(ValueError, "clock skew exceeds"):
            delta_collector().parse_message(message, STAMP + 10)

    def test_funding_unit_is_explicitly_unverified(self):
        event = delta_collector().parse_message({"type": "funding_rate", "sy": "BTCUSD", "ts": STAMP * 1000,
                   "nfr": (STAMP + 10_000) * 1000, "fi": 28800, "fr": .01}, STAMP)[0]
        self.assertNotIn("funding_rate", event.payload)
        self.assertFalse(event.payload["funding_rate_unit_verified"])

    def test_exchange_maintenance_and_product_disruption_block_data(self):
        collector = delta_collector()
        events = collector.parse_message({"type": "system_status", "status": "maintenance"}, STAMP)
        self.assertEqual(events[0].payload["severity"], "error")
        self.assertEqual(collector.parse_message(delta_trade(), STAMP), [])
        collector.parse_message({"type": "system_status", "status": "live"}, STAMP)
        collector.parse_message({"type": "product_updates", "product": {
            "symbol": "BTCUSD", "trading_status": "disrupted_cancel_only"}}, STAMP)
        self.assertEqual(collector.parse_message(delta_trade(), STAMP), [])
        collector.parse_message({"type": "product_updates", "product": {
            "symbol": "BTCUSD", "trading_status": "operational"}}, STAMP)
        self.assertEqual(collector.parse_message(delta_trade(), STAMP)[0].kind, "trade")


class PublicTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_public_http_allowlist_rejects_private_and_arbitrary_endpoints(self):
        with self.assertRaises(ValueError):
            PublicHTTP("https://example.com")
        with self.assertRaises(ValueError):
            await PublicHTTP("https://data-api.binance.vision").get_json("/api/v3/order")

    async def test_metadata_discovery_with_offline_transport(self):
        response = {"symbols": [{"symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT",
                                "status": "TRADING", "isSpotTradingAllowed": True}]}
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=response)),
                                     trust_env=False) as client:
            rows = await discover_binance_symbols(client)
        self.assertEqual(rows[0]["symbol"], "BTC/USDT")

    async def test_delta_pagination_is_complete(self):
        requests = []
        def handle(request):
            requests.append(request)
            if "after" not in request.url.params:
                return httpx.Response(200, json={"success": True, "result": [PRODUCT], "meta": {"after": "page2"}})
            return httpx.Response(200, json={"success": True, "result": [], "meta": {"after": None}})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle), trust_env=False) as client:
            rows = await discover_delta_products(client)
        self.assertEqual(len(requests), 2)
        self.assertTrue(rows[0]["eligible"])

    async def test_delta_pagination_rejects_repeated_cursor(self):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(
                200, json={"success": True, "result": [PRODUCT], "meta": {"after": "same"}})),
                trust_env=False) as client:
            with self.assertRaisesRegex(ValueError, "pagination failed"):
                await discover_delta_products(client)

    async def test_429_respects_retry_after_and_get_is_only_method(self):
        requests = []
        def handle(request):
            requests.append(request)
            return (httpx.Response(429, headers={"Retry-After": "1"}) if len(requests) == 1
                    else httpx.Response(200, json={"ok": True}))
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle), trust_env=False) as client:
            with patch("apex_intel.feeds.common.pause", new_callable=AsyncMock) as paused:
                result = await PublicHTTP("https://data-api.binance.vision", client=client).get_json("/api/v3/time")
                self.assertIn(1.0, [call.args[0] for call in paused.await_args_list])
        self.assertTrue(result["ok"])
        self.assertTrue(all(request.method == "GET" for request in requests))

    async def test_stop_cancels_long_backoff_promptly(self):
        stop = asyncio.Event()
        task = asyncio.create_task(pause(600, stop))
        await asyncio.sleep(0)
        stop.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=.5)

    async def test_historical_download_keeps_actual_receipt_and_import_provenance(self):
        opened = 1_700_000_040_000
        row = [opened, "100", "102", "99", "101", "4", opened + 59_999, "404", 2, "2", "202", "0"]
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[row])),
                                     trust_env=False) as client:
            result = await fetch_binance_candles("BTCUSDT", "BTC/USDT", opened, opened + 60_000, client=client)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].source, "import")
        self.assertTrue(result[0].event_id.startswith("binance:archive:candle:"))
        self.assertGreater(result[0].received_ts_ms, result[0].event_ts_ms)
        self.assertIn("historical receipt unknown", result[0].payload["availability_note"])

    async def test_delta_subscribes_only_current_public_channels(self):
        websocket = AsyncMock()
        collector = delta_collector()
        await collector.subscribe(websocket)
        channels = json.loads(websocket.send.await_args.args[0])["payload"]["channels"]
        names = {row["name"] for row in channels}
        self.assertTrue({"trades", "ob_l2", "ticker"} <= names)
        self.assertFalse({"all_trades", "l2_orderbook", "v2/ticker"} & names)
        self.assertEqual(collector.websocket_url(), "wss://public-socket.india.delta.exchange")


class TimestampTests(unittest.TestCase):
    def test_microseconds_converted_without_float_rounding(self):
        self.assertEqual(microseconds_to_ms(1_800_000_000_000_999), 1_800_000_000_000)
        with self.assertRaises(ValueError):
            microseconds_to_ms(1.8e15)

    def test_retry_after_uses_default_for_invalid_values(self):
        self.assertEqual(retry_after("garbage", 600), 600)
        self.assertEqual(retry_after("120"), 120)


if __name__ == "__main__":
    unittest.main()
