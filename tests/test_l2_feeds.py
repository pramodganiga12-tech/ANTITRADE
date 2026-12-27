"""Offline snapshot/bootstrap and compact Delta protocol regressions."""
from __future__ import annotations

import asyncio
import json
import unittest
from unittest.mock import AsyncMock, patch

from apex_intel.feeds.binance import BinanceCollector
from apex_intel.feeds.delta import DeltaCollector, normalize_product
from apex_intel.models import Settings
from apex_intel.orderbook import OrderBookEngine, calculate_checksum

STAMP = 1_800_000_000_000
PRODUCT = {"id": 27, "symbol": "BTCUSD", "underlying_asset": {"symbol": "BTC"},
           "quoting_asset": {"symbol": "USD"}, "contract_type": "perpetual_futures", "state": "live",
           "trading_status": "operational", "notional_type": "vanilla", "is_quanto": False,
           "contract_unit_currency": "BTC", "contract_value": "0.001"}


def binance():
    collector = BinanceCollector(Settings(binance_symbols=["BTCUSDT"], delta_symbols=[]))
    collector.symbols = {"BTCUSDT": {"symbol": "BTC/USDT", "base_asset": "BTC", "quote_asset": "USDT",
                                     "market_type": "spot", "quantity_verified": True}}
    collector.status["symbols"] = ["BTC/USDT"]
    return collector


def diff(first=9, last=12):
    return {"stream": "btcusdt@depth@100ms", "data": {"e": "depthUpdate", "s": "BTCUSDT", "E": STAMP,
            "U": first, "u": last, "b": [["99.00", "8.000"]], "a": [["101.00", "0"]]}}


def rest_snapshot(seq=10):
    return {"lastUpdateId": seq, "bids": [["99.00", "2.000"], ["98.00", "3.000"]],
            "asks": [["101.00", "4.000"], ["102.00", "5.000"]]}


def delta():
    collector = DeltaCollector(Settings(delta_symbols=["BTCUSD"]))
    collector.symbols = {"BTCUSD": normalize_product(PRODUCT)}
    return collector


def delta_snapshot(seq=100):
    bids, asks = [["99.00", "2"], ["98.00", "3"]], [["101.00", "4"], ["102.00", "5"]]
    return {"type": "ob_updates", "action": "snapshot", "sy": "BTCUSD", "seq": seq,
            "ts": STAMP * 1000, "b": bids, "a": asks, "cs": calculate_checksum(bids, asks, "delta_crc32")}


class IncrementalFeedParserTests(unittest.TestCase):
    def test_new_default_subscribes_to_diffs_and_raw_events_never_project_directly(self):
        collector = binance()
        self.assertIn("btcusdt@depth@100ms", collector.websocket_url())
        event = collector.parse_message(diff(), STAMP + 1)[0]
        self.assertEqual(event.kind, "book_delta")
        self.assertEqual(event.payload["bids"], [["99.00", "8.000"]])
        self.assertEqual(event.payload["first_sequence"], 9)
        self.assertEqual(event.payload["sequence"], 12)
        self.assertEqual(event.payload["raw"], diff()["data"])
        self.assertTrue(event.payload["event_time_verified"])

    def test_rest_snapshot_has_actual_receipt_and_no_fabricated_exchange_time(self):
        event = binance().snapshot_event("BTCUSDT", rest_snapshot(), STAMP + 100)
        self.assertEqual(event.kind, "book_snapshot")
        self.assertEqual(event.event_ts_ms, event.received_ts_ms)
        self.assertFalse(event.payload["event_time_verified"])
        self.assertFalse(event.payload["snapshot_complete"])
        self.assertEqual(event.payload["snapshot_depth_limit"], 5000)
        self.assertTrue(event.payload["bootstrap_requires_bridge"])

    def test_old_partial_depth_is_not_treated_as_incremental_evidence(self):
        message = {"stream": "btcusdt@depth20", "data": rest_snapshot()}
        self.assertEqual(binance().parse_message(message, STAMP), [])

    def test_binance_diff_gap_preserves_offending_raw_event_and_requests_resync(self):
        collector = binance()
        collector.parse_message(diff(), STAMP)
        events = collector.parse_message(diff(14, 15), STAMP + 1)
        self.assertEqual([event.kind for event in events], ["quality", "book_delta"])
        self.assertTrue(events[0].payload["resync_required"])
        with self.assertRaises(ConnectionError):
            collector.parse_message(diff(16, 17), STAMP + 2)

    def test_binance_overlap_is_allowed_and_impossible_range_rejected(self):
        collector = binance()
        collector.parse_message(diff(), STAMP)
        self.assertEqual(collector.parse_message(diff(12, 14), STAMP + 1)[0].kind, "book_delta")
        with self.assertRaises(ValueError):
            collector.parse_message(diff(20, 19), STAMP + 2)

    def test_binance_trade_gap_resets_flow_without_requesting_book_resubscription(self):
        collector = binance()
        message = {"data": {"e": "aggTrade", "s": "BTCUSDT", "a": 10, "p": "100", "q": "2",
                            "m": False, "E": STAMP, "T": STAMP}}
        collector.parse_message(message, STAMP)
        message["data"]["a"] = 12
        events = collector.parse_message(message, STAMP+1)
        self.assertEqual([event.kind for event in events], ["quality", "trade"])
        self.assertEqual(events[0].payload["channel"], "trades")
        self.assertFalse(events[0].payload["resync_required"])
        self.assertFalse(collector._resync_requested)

    def test_delta_ob_updates_preserves_contract_strings_and_validates_with_engine(self):
        raw = delta().parse_message(delta_snapshot(), STAMP + 1)[0]
        self.assertEqual(raw.kind, "book_snapshot")
        self.assertEqual(raw.payload["quantity_multiplier"], "0.001")
        self.assertEqual(raw.payload["bids"][0], ["99.00", "2"])
        projected = OrderBookEngine(Settings()).on_event(raw)[0]
        self.assertEqual(projected.kind, "book")
        self.assertEqual(projected.payload["bids"][0], [99.0, .002])
        self.assertTrue(projected.payload["checksum_verified"])
        self.assertTrue(projected.payload["full_depth_known"])

    def test_delta_absolute_incremental_deletion_and_replacement(self):
        collector, engine = delta(), OrderBookEngine(Settings())
        engine.on_event(collector.parse_message(delta_snapshot(), STAMP)[0])
        message = {"type": "ob_updates", "action": "update", "sy": "BTCUSD", "seq": 101,
                   "ts": (STAMP + 1) * 1000, "b": [["99.00", "0"]], "a": [["101.00", "7"]],
                   "cs": calculate_checksum([["98.00", "3"]], [["101.00", "7"], ["102.00", "5"]], "delta_crc32")}
        raw = collector.parse_message(message, STAMP + 2)[0]
        self.assertEqual(raw.kind, "book_delta")
        projected = engine.on_event(raw)[0]
        self.assertEqual(projected.payload["bids"], [[98.0, .003]])
        self.assertEqual(projected.payload["asks"][0], [101.0, .007])

    def test_delta_sequence_gap_and_pre_snapshot_update_fail_closed(self):
        for initialized in [True, False]:
            collector = delta()
            if initialized:
                collector.parse_message(delta_snapshot(), STAMP)
            message = dict(delta_snapshot(102), action="update")
            events = collector.parse_message(message, STAMP + 1)
            self.assertEqual([item.kind for item in events], ["quality", "book_delta"])
            self.assertTrue(events[0].payload["resync_required"])
            with self.assertRaises(ConnectionError):
                collector.parse_message(message, STAMP + 2)

    def test_delta_failed_snapshot_is_observable_and_resubscribed(self):
        collector = delta()
        raw = {"type": "ob_updates", "action": "error", "symbol": "BTCUSD", "msg": "Snapshot load failed"}
        event = collector.parse_message(raw, STAMP)[0]
        self.assertEqual(event.payload["code"], "BOOK_SNAPSHOT_ERROR")
        self.assertEqual(event.payload["raw"], raw)
        self.assertTrue(collector._resync_requested)

    def test_delta_unsolicited_snapshot_begins_new_epoch(self):
        collector = delta()
        first = collector.parse_message(delta_snapshot(100), STAMP)[0]
        second = collector.parse_message(delta_snapshot(1), STAMP + 1)[0]
        self.assertNotEqual(first.payload["epoch_id"], second.payload["epoch_id"])

    def test_delta_exact_metadata_multiplier_survives_float_compatibility(self):
        product = dict(PRODUCT, contract_value="0.00100000000000000001")
        metadata = normalize_product(product)
        self.assertEqual(metadata["contract_value_decimal"], "0.00100000000000000001")
        collector = delta()
        collector.symbols["BTCUSD"] = metadata
        event = collector.parse_message(delta_snapshot(), STAMP)[0]
        self.assertEqual(event.payload["quantity_multiplier"], "0.00100000000000000001")

    def test_new_delta_mode_does_not_accept_old_ob_l2_as_verified_delta_state(self):
        old = {"type": "ob_l2", "sy": "BTCUSD", "b": [["99", "1"]], "a": [["101", "1"]],
               "ts": STAMP * 1000, "lts": STAMP * 1000}
        self.assertEqual(delta().parse_message(old, STAMP), [])


class IncrementalTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_binance_starts_buffering_before_snapshot_and_keeps_original_receipts(self):
        collector = binance()
        engine = OrderBookEngine(collector.settings)
        journal, projections = [], []

        async def emit(event):
            journal.append(event)
            projections.extend(engine.on_event(event))

        collector._emit, collector._stop = emit, asyncio.Event()
        collector.status["state"] = "connected"
        websocket = AsyncMock()

        async def get_json(path, params):
            self.assertEqual(len(journal), 1)
            self.assertEqual(journal[0].kind, "book_delta")
            self.assertEqual(path, "/api/v3/depth")
            self.assertEqual(params, {"symbol": "BTCUSDT", "limit": 5000})
            return rest_snapshot()

        with (patch("apex_intel.feeds.binance.PublicHTTP.get_json", side_effect=get_json) as request,
              patch("apex_intel.feeds.binance.now_ms", return_value=STAMP + 50)):
            await collector.subscribe(websocket)
            await asyncio.sleep(0)
            request.assert_not_called()
            for item in collector.parse_message(diff(), STAMP + 1):
                await emit(item)
            await asyncio.wait_for(collector._bootstrap_task, 1)
        self.assertEqual([item.kind for item in journal], ["book_delta", "book_snapshot"])
        self.assertEqual(journal[0].received_ts_ms, STAMP + 1)
        self.assertEqual(projections[0].received_ts_ms, STAMP + 50)
        self.assertEqual(projections[0].payload["sequence"], 12)
        await collector._cancel_bootstrap()

    async def test_binance_refetches_snapshot_behind_first_received_update(self):
        collector = binance()
        emitted = []

        async def emit(item):
            emitted.append(item)

        collector._emit, collector._stop = emit, asyncio.Event()
        collector.status["state"] = "connected"
        with patch("apex_intel.feeds.binance.PublicHTTP.get_json", new=AsyncMock(
                side_effect=[rest_snapshot(2), rest_snapshot(10)])) as request:
            await collector.subscribe(AsyncMock())
            collector.parse_message(diff(), STAMP)
            await asyncio.wait_for(collector._bootstrap_task, 1)
        self.assertEqual(request.await_count, 2)
        self.assertEqual(len(emitted), 1)
        self.assertEqual(emitted[0].payload["sequence"], 10)
        await collector._cancel_bootstrap()

    async def test_binance_reconnect_cancels_old_snapshot_task_before_new_epoch(self):
        collector = binance()
        started, released = asyncio.Event(), asyncio.Event()
        events = []

        async def emit(item):
            events.append(item)

        async def delayed_snapshot(path, params):
            started.set()
            await released.wait()
            return rest_snapshot()

        collector._emit, collector._stop = emit, asyncio.Event()
        collector.status["state"] = "connected"
        with patch("apex_intel.feeds.binance.PublicHTTP.get_json", side_effect=delayed_snapshot):
            await collector.subscribe(AsyncMock())
            old_epoch = collector._epoch_id
            collector.parse_message(diff(), STAMP)
            await asyncio.wait_for(started.wait(), 1)
            await collector.subscribe(AsyncMock())
            self.assertNotEqual(old_epoch, collector._epoch_id)
            released.set()
            await asyncio.sleep(0)
            self.assertEqual(events, [])
            self.assertEqual(collector._last_depth, {})
            await collector._cancel_bootstrap()

    async def test_resync_closes_only_current_socket_and_reconnect_resets_flag(self):
        for collector in [binance(), delta()]:
            old, new = AsyncMock(), AsyncMock()
            await collector.subscribe(old)
            collector.request_resync("BTC/USD")
            await asyncio.sleep(0)
            old.close.assert_awaited_once()
            await collector.subscribe(new)
            self.assertFalse(collector._resync_requested)
            new.close.assert_not_awaited()
            if isinstance(collector, BinanceCollector):
                await collector._cancel_bootstrap()
            await collector._cancel_close()

    async def test_delta_subscription_and_legacy_opt_out(self):
        for incremental in [True, False]:
            collector = DeltaCollector(Settings(delta_symbols=["BTCUSD"], enable_incremental_books=incremental))
            socket = AsyncMock()
            await collector.subscribe(socket)
            payload = json.loads(socket.send.call_args.args[0])
            channels = [item["name"] for item in payload["payload"]["channels"]]
            self.assertIn("ob_updates" if incremental else "ob_l2", channels)
            self.assertNotIn("ob_l2" if incremental else "ob_updates", channels)


if __name__ == "__main__":
    unittest.main()
