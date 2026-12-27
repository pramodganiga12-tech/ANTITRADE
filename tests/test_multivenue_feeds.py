"""Protocol correctness fixtures, not market performance evidence."""
from __future__ import annotations

import asyncio
import copy
from decimal import Decimal
import json
import unittest
from unittest.mock import AsyncMock

import httpx

from apex_intel.models import Settings
from apex_intel.orderbook import OrderBookEngine
from apex_intel.feeds.okx import OKXCollector, discover_okx_symbols, parse_okx_instruments
from apex_intel.feeds.bybit import BybitCollector, discover_bybit_symbols, parse_bybit_instruments
from apex_intel.feeds.coinbase import CoinbaseCollector, discover_coinbase_symbols, parse_coinbase_products
from apex_intel.feeds.deribit import DeribitCollector, discover_deribit_products, parse_deribit_instruments
from apex_intel.feeds.multivenue import decimal_text, iso_timestamp_ms

STAMP = 1_800_000_060_000
OKX = {"code": "0", "data": [{"instId": "BTC-USDT", "instType": "SPOT", "baseCcy": "BTC", "quoteCcy": "USDT", "state": "live"}]}
BYBIT = {"retCode": 0, "result": {"category": "spot", "list": [{"symbol": "BTCUSDT", "baseCoin": "BTC", "quoteCoin": "USDT", "status": "Trading"}]}}
COINBASE = [{"id": "BTC-USD", "base_currency": "BTC", "quote_currency": "USD", "status": "online", "trading_disabled": False}]
DERIBIT = {"jsonrpc": "2.0", "result": [{"instrument_name": "BTC-PERPETUAL", "base_currency": "BTC", "quote_currency": "USD",
    "settlement_currency": "BTC", "instrument_type": "reversed", "contract_size": 10, "kind": "future", "settlement_period": "perpetual",
    "is_active": True, "state": "open"}]}


def collector(cls):
    obj = cls(Settings(okx_symbols=["BTC-USDT"], bybit_symbols=["BTCUSDT"], coinbase_symbols=["BTC-USD"], deribit_symbols=["BTC-PERPETUAL"]))
    metadata = {OKXCollector: (parse_okx_instruments, OKX), BybitCollector: (parse_bybit_instruments, BYBIT),
                CoinbaseCollector: (parse_coinbase_products, COINBASE), DeribitCollector: (parse_deribit_instruments, DERIBIT)}
    parser, data = metadata[cls]
    obj.symbols = {row["native_symbol"]: row for row in parser(copy.deepcopy(data))}
    return obj


def okx_book(action="snapshot", sequence=10, previous=-1, bids=None):
    return {"arg": {"channel": "books", "instId": "BTC-USDT"}, "action": action,
            "data": [{"bids": [["59999", "2", "0", "2"]] if bids is None else bids,
                      "asks": [["60001", "3", "0", "1"]] if action == "snapshot" else [],
                      "seqId": sequence, "prevSeqId": previous, "ts": str(STAMP), "checksum": 0}]}


def bybit_book(kind="snapshot", sequence=10):
    return {"topic": "orderbook.1000.BTCUSDT", "type": kind, "ts": STAMP, "cts": STAMP - 1,
            "data": {"s": "BTCUSDT", "u": sequence, "seq": 1000 + sequence,
                     "b": [["59999", "2"]], "a": [["60001", "3"]]}}


def deribit_book(snapshot=True, sequence=10, previous=9):
    data = {"instrument_name": "BTC-PERPETUAL", "timestamp": STAMP, "change_id": sequence,
            "type": "snapshot" if snapshot else "change", "bids": [["new" if snapshot else "change", 50000, 100]],
            "asks": [["new", 50001, 200]] if snapshot else []}
    if not snapshot:
        data["prev_change_id"] = previous
    return {"jsonrpc": "2.0", "method": "subscription", "params": {"channel": "book.BTC-PERPETUAL.100ms", "data": data}}


def deribit_trade(sequence, *, timestamp=STAMP, **extra):
    item = {"instrument_name": "BTC-PERPETUAL", "trade_id": f"BTC-{sequence}", "trade_seq": sequence,
            "amount": 100, "price": 50000, "direction": "buy", "timestamp": timestamp, **extra}
    return {"method": "subscription", "params": {"channel": "trades.BTC-PERPETUAL.100ms", "data": [item]}}


class MetadataTests(unittest.TestCase):
    def test_spot_and_inverse_perpetual_quotes_remain_distinct(self):
        rows = [parse_okx_instruments(OKX)[0], parse_bybit_instruments(BYBIT)[0],
                parse_coinbase_products(COINBASE)[0], parse_deribit_instruments(DERIBIT)[0]]
        self.assertEqual([r["symbol"] for r in rows], ["BTC/USDT", "BTC/USDT", "BTC/USD", "BTC/USD:PERP"])
        self.assertTrue(all(r["eligible"] and not r["point_in_time_universe"] for r in rows))

    def test_wrong_market_type_and_disabled_products_cannot_pass_metadata_gate(self):
        okx = copy.deepcopy(OKX)
        okx["data"][0]["instType"] = "SWAP"
        self.assertFalse(parse_okx_instruments(okx)[0]["eligible"])
        bybit = copy.deepcopy(BYBIT)
        bybit["result"]["category"] = "linear"
        with self.assertRaises(ValueError):
            parse_bybit_instruments(bybit)
        coinbase = copy.deepcopy(COINBASE)
        coinbase[0]["auction_mode"] = True
        self.assertFalse(parse_coinbase_products(coinbase)[0]["eligible"])
        for field, value in (("state", "halted"), ("instrument_type", "linear"), ("quote_currency", "USDC"),
                             ("settlement_currency", "USD"), ("contract_size", True)):
            data = copy.deepcopy(DERIBIT)
            data["result"][0][field] = value
            with self.subTest(field=field):
                self.assertFalse(parse_deribit_instruments(data)[0]["eligible"])

    def test_metadata_native_identity_cannot_be_guessed(self):
        data = copy.deepcopy(OKX)
        data["data"][0]["baseCcy"] = "ETH"
        self.assertFalse(parse_okx_instruments(data)[0]["eligible"])
        data = copy.deepcopy(BYBIT)
        data["result"]["list"][0]["quoteCoin"] = "USD"
        self.assertFalse(parse_bybit_instruments(data)[0]["eligible"])

    def test_decimal_validator_rejects_nonfinite_booleans_underflow_and_negative_size(self):
        for value in (True, "NaN", "Infinity", "-0.1", "1e-9999", "1e9999"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                decimal_text(value)
        self.assertEqual(decimal_text("0.000000000000000001"), "0.000000000000000001")
        self.assertEqual(decimal_text("0"), "0")

    def test_timestamp_does_not_round_submillisecond_or_accept_naive_time(self):
        self.assertEqual(iso_timestamp_ms("2026-01-01T00:00:00.123999Z"), 1767225600123)
        with self.assertRaises(ValueError):
            iso_timestamp_ms("2026-01-01T00:00:00")


class TradeProtocolTests(unittest.TestCase):
    def test_okx_uses_taker_side_and_preserves_exact_decimal_quantities(self):
        obj = collector(OKXCollector)
        row = {"instId": "BTC-USDT", "tradeId": "9007199254740993", "px": "60000.01", "sz": "0.00000001", "side": "buy", "ts": str(STAMP), "count": "2"}
        packet = {"arg": {"instId": "BTC-USDT", "channel": "trades"}, "data": [row]}
        event = obj.parse_message(packet, STAMP + 1)[0]
        self.assertEqual(event.payload["side"], "buy")
        self.assertEqual(Decimal(event.payload["quote_quantity_decimal"]), Decimal("0.0006000001"))
        self.assertEqual(event.payload["aggregated_trade_count"], 2)
        self.assertEqual(obj.parse_message(packet, STAMP + 2), [])

    def test_bybit_taker_side_is_not_maker_side(self):
        obj = collector(BybitCollector)
        packet = {"topic": "publicTrade.BTCUSDT", "ts": STAMP, "data": [
            {"s": "BTCUSDT", "i": "abc", "S": "Sell", "v": "0.2", "p": "60000", "T": STAMP - 1}]}
        event = obj.parse_message(packet, STAMP)[0]
        self.assertEqual((event.payload["side"], event.payload["quantity"], event.payload["quote_quantity"]), ("sell", .2, 12000))
        packet["data"][0]["S"] = "unknown"
        with self.assertRaises(ValueError):
            obj.parse_message(packet, STAMP)

    def test_coinbase_initial_last_match_is_not_fabricated_as_live_trade(self):
        obj = collector(CoinbaseCollector)
        self.assertEqual(obj.parse_message({"type": "last_match", "product_id": "BTC-USD", "trade_id": 20}, STAMP), [])
        packet = {"type": "match", "product_id": "BTC-USD", "trade_id": 21, "sequence": 90,
                  "side": "sell", "price": "60000", "size": "0.2", "time": "2026-01-01T00:00:00.123Z"}
        event = obj.parse_message(packet, STAMP)[0]
        self.assertEqual(event.payload["side"], "buy")
        packet["trade_id"] = 23
        events = obj.parse_message(packet, STAMP)
        self.assertEqual([e.kind for e in events], ["quality", "trade"])
        self.assertEqual(events[0].payload["code"], "TRADE_SEQUENCE_GAP")

    def test_coinbase_heartbeat_reports_unobserved_trades(self):
        obj = collector(CoinbaseCollector)
        obj._last_trade["BTC-USD"] = 12
        packet = {"type": "heartbeat", "product_id": "BTC-USD", "last_trade_id": 15}
        fault = obj.parse_message(packet, STAMP)[0]
        self.assertEqual(fault.payload["code"], "TRADE_SEQUENCE_GAP")
        self.assertEqual(fault.payload["channel"], "trades")
        self.assertFalse(fault.payload["resync_required"])
        self.assertEqual(fault.payload["raw"], packet)
        self.assertEqual(obj.parse_message(packet, STAMP + 1), [])

    def test_deribit_usd_notional_is_not_multiplied_by_contract_size(self):
        obj = collector(DeribitCollector)
        packet = {"method": "subscription", "params": {"channel": "trades.BTC-PERPETUAL.100ms", "data": [
            {"instrument_name": "BTC-PERPETUAL", "trade_id": "BTC-1", "trade_seq": 1,
             "amount": 100, "price": 50000, "direction": "sell", "timestamp": STAMP}]}}
        event = obj.parse_message(packet, STAMP)[0]
        self.assertEqual(event.payload["quantity"], .002)
        self.assertEqual(event.payload["quote_quantity"], 100)
        self.assertEqual(event.payload["native_quantity_unit"], "quote_notional")
        self.assertEqual(event.symbol, "BTC/USD:PERP")

    def test_deribit_gap_is_audited_once_then_flow_resumes_on_same_socket(self):
        obj = collector(DeribitCollector)
        first = obj.parse_message(deribit_trade(10), STAMP)[0]
        fault, resumed = obj.parse_message(deribit_trade(15), STAMP + 1)
        self.assertEqual(fault.payload["code"], "TRADE_SEQUENCE_GAP")
        self.assertEqual(fault.payload["missing_count_at_receipt"], 4)
        self.assertEqual(fault.payload["source_event_ids"], [first.event_id, resumed.event_id])
        self.assertFalse(fault.payload["across_connections"])
        self.assertFalse(fault.payload["resync_required"])
        self.assertEqual(fault.payload["channel"], "trades")
        self.assertIn("unknown", fault.payload["cause"])
        next_events = obj.parse_message(deribit_trade(16), STAMP + 2)
        self.assertEqual([event.kind for event in next_events], ["trade"])
        self.assertTrue(next_events[0].payload["sequence_continuity_verified"])

    def test_deribit_delayed_publication_retains_old_sequence_time_and_receipt(self):
        obj = collector(DeribitCollector)
        obj.parse_message(deribit_trade(20), STAMP)
        delayed = deribit_trade(18, timestamp=STAMP - 28_800_000,
                               block_delayed=STAMP + 1, block_trade_id="delayed-block")
        context = obj.parse_message(delayed, STAMP + 2)[0]
        self.assertEqual(context.kind, "quality")
        self.assertEqual(context.payload["code"], "TRADE_DELAYED_PUBLICATION")
        self.assertEqual(context.payload["severity"], "info")
        self.assertEqual(context.received_ts_ms, STAMP + 2)
        self.assertEqual(context.payload["execution_ts_ms"], STAMP - 28_800_000)
        self.assertEqual(context.payload["publication_ts_ms"], STAMP + 1)
        observed = context.payload["observed_trade"]
        self.assertEqual(observed["trade_sequence"], 18)
        self.assertEqual(observed["quantity_decimal"], "0.002")
        self.assertEqual(observed["raw"], delayed["params"]["data"][0])
        self.assertFalse(context.payload["live_gate_eligible"])
        self.assertEqual(obj._last_trade["BTC-PERPETUAL"], 20)
        self.assertEqual(obj.parse_message(delayed, STAMP + 3), [])
        self.assertEqual([e.kind for e in obj.parse_message(deribit_trade(21), STAMP + 4)], ["trade"])

    def test_unknown_regressive_trade_is_audited_without_rolling_baseline_back(self):
        obj = collector(DeribitCollector)
        obj.parse_message(deribit_trade(20), STAMP)
        context = obj.parse_message(deribit_trade(19), STAMP + 1)[0]
        self.assertEqual(context.payload["code"], "TRADE_SEQUENCE_REGRESSION")
        self.assertEqual(context.payload["severity"], "error")
        self.assertFalse(context.payload["resync_required"])
        self.assertEqual(context.payload["observed_trade"]["trade_id"], "BTC-19")
        self.assertEqual(obj._last_trade["BTC-PERPETUAL"], 20)
        self.assertEqual(obj.parse_message(deribit_trade(19), STAMP + 2), [])

    def test_channel_instrument_mismatch_fails_closed(self):
        obj = collector(OKXCollector)
        packet = {"arg": {"instId": "BTC-USDT", "channel": "trades"}, "data": [{"instId": "ETH-USDT"}]}
        with self.assertRaises(ValueError):
            obj.parse_message(packet, STAMP)


class BookProtocolTests(unittest.TestCase):
    def test_okx_uses_current_port_and_retirement_notice_is_not_subscription_error(self):
        obj = collector(OKXCollector)
        self.assertEqual(obj.websocket_url(), "wss://ws.okx.com/ws/v5/public")
        event = obj.parse_message({"event": "notice", "code": "64010", "msg": "Port retirement notice"}, STAMP)[0]
        self.assertEqual(event.payload["severity"], "info")

    def test_okx_sequence_chain_deletion_keepalive_and_deprecated_checksum(self):
        obj, engine = collector(OKXCollector), OrderBookEngine(Settings())
        snapshot = obj.parse_message(okx_book(), STAMP)[0]
        self.assertNotIn("checksum", snapshot.payload)
        self.assertFalse(snapshot.payload["checksum_available"])
        self.assertEqual(engine.on_event(snapshot)[0].kind, "book")
        delta = obj.parse_message(okx_book("update", 13, 10, [["59998", "4", "0", "1"]]), STAMP + 1)[0]
        engine.on_event(delta)
        delete = obj.parse_message(okx_book("update", 14, 13, [["59999", "0", "0", "0"]]), STAMP + 2)[0]
        engine.on_event(delete)
        self.assertEqual(engine.levels("okx", "BTC/USDT")["bids"][0], ["59998", "4"])
        keepalive = obj.parse_message(okx_book("update", 14, 14, []), STAMP + 3)[0]
        self.assertTrue(all(e.kind == "book" for e in engine.on_event(keepalive)))
        bad = obj.parse_message(okx_book("update", 15, 12, []), STAMP + 4)[0]
        self.assertEqual(engine.on_event(bad)[0].payload["code"], "BOOK_SEQUENCE_GAP")

    def test_okx_sequence_reset_is_valid_only_with_matching_previous(self):
        obj, engine = collector(OKXCollector), OrderBookEngine(Settings())
        engine.on_event(obj.parse_message(okx_book(sequence=100), STAMP)[0])
        event = obj.parse_message(okx_book("update", 2, 100, []), STAMP + 1)[0]
        self.assertEqual(engine.on_event(event)[0].kind, "book")

    def test_bybit_skipped_update_id_is_monotonic_not_fake_next_sequence(self):
        obj, engine = collector(BybitCollector), OrderBookEngine(Settings())
        engine.on_event(obj.parse_message(bybit_book(), STAMP)[0])
        projection = engine.on_event(obj.parse_message(bybit_book("delta", 13), STAMP + 1)[0])[0]
        self.assertEqual(projection.kind, "book")
        self.assertFalse(projection.payload["continuity_verified"])
        self.assertFalse(projection.payload["full_depth_known"])

    def test_bybit_reset_snapshot_begins_new_book_epoch(self):
        obj, engine = collector(BybitCollector), OrderBookEngine(Settings())
        first = obj.parse_message(bybit_book(sequence=100), STAMP)[0]
        engine.on_event(first)
        reset = obj.parse_message(bybit_book(sequence=1), STAMP + 1)[0]
        self.assertNotEqual(first.payload["epoch_id"], reset.payload["epoch_id"])
        self.assertEqual(engine.on_event(reset)[0].kind, "book")

    def test_coinbase_snapshot_is_receive_only_and_updates_are_transport_only(self):
        obj, engine = collector(CoinbaseCollector), OrderBookEngine(Settings())
        first = obj.parse_message({"type": "snapshot", "product_id": "BTC-USD", "bids": [["59999", "2"]], "asks": [["60001", "3"]]}, STAMP)[0]
        self.assertFalse(first.payload["event_time_verified"])
        engine.on_event(first)
        packet = {"type": "l2update", "product_id": "BTC-USD", "time": "2026-01-01T00:00:00Z",
                  "changes": [["buy", "59999", "4"], ["buy", "59999.0", "5"]]}
        delta = obj.parse_message(packet, STAMP + 1)[0]
        self.assertEqual(len(delta.payload["bids"]), 1)
        self.assertEqual(engine.on_event(delta)[0].kind, "book")
        state = engine.levels("coinbase", "BTC/USD")
        self.assertEqual(state["bids"][0][1], "5")
        self.assertEqual(state["gap_detection"], "transport_only")
        self.assertFalse(state["continuity_verified"])

    def test_deribit_book_converts_each_price_level_and_preserves_native_amount(self):
        obj, engine = collector(DeribitCollector), OrderBookEngine(Settings())
        event = obj.parse_message(deribit_book(), STAMP)[0]
        self.assertEqual(event.payload["bids"], [["50000", "100"]])
        engine.on_event(event)
        state = engine.levels("deribit", "BTC/USD:PERP")
        self.assertEqual(Decimal(state["bids"][0][1]), Decimal("0.002"))
        self.assertEqual(state["native_bids"][0], ["50000", "100"])
        self.assertTrue(state["full_depth_known"])
        bad = obj.parse_message(deribit_book(False, 11, 8), STAMP + 1)[0]
        self.assertEqual(engine.on_event(bad)[0].payload["code"], "BOOK_SEQUENCE_GAP")

    def test_resync_request_is_synchronous_and_symbol_scoped(self):
        obj = collector(OKXCollector)
        obj.request_resync("ETH/USDT")
        self.assertFalse(obj._resync_requested)
        obj.request_resync("BTC/USDT")
        self.assertTrue(obj._resync_requested)


class PublicTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_deribit_reconnect_keeps_gap_evidence_without_reconnect_loop(self):
        obj, websocket = collector(DeribitCollector), AsyncMock()
        await obj.subscribe(websocket)
        old_session = obj.epoch_id
        first = obj.parse_message(deribit_trade(349844878), STAMP)[0]
        await obj.subscribe(websocket)
        fault, resumed = obj.parse_message(deribit_trade(349845184), STAMP + 1)
        self.assertEqual(fault.payload["missing_sequence_start"], 349844879)
        self.assertEqual(fault.payload["missing_sequence_end"], 349845183)
        self.assertEqual(fault.payload["previous_connection_epoch_id"], old_session)
        self.assertEqual(fault.payload["connection_epoch_id"], obj.epoch_id)
        self.assertTrue(fault.payload["across_connections"])
        self.assertEqual(fault.payload["source_event_ids"], [first.event_id, resumed.event_id])
        self.assertFalse(fault.payload["resync_required"])
        self.assertEqual([e.kind for e in obj.parse_message(deribit_trade(349845185), STAMP + 2)], ["trade"])
        self.assertFalse(obj._resync_requested)

    async def test_coinbase_resubscription_marker_records_offline_gap_without_fake_trade(self):
        obj, websocket = collector(CoinbaseCollector), AsyncMock()
        await obj.subscribe(websocket)
        obj.parse_message({"type": "last_match", "product_id": "BTC-USD", "trade_id": 10}, STAMP)
        obj._heartbeat_gap["BTC-USD"] = 12
        await obj.subscribe(websocket)
        self.assertEqual(obj._heartbeat_gap, {})
        marker = {"type": "last_match", "product_id": "BTC-USD", "trade_id": 20}
        events = obj.parse_message(marker, STAMP + 1)
        self.assertEqual([event.kind for event in events], ["quality"])
        self.assertEqual(events[0].payload["missing_sequence_end"], 20)
        self.assertFalse(events[0].payload["resync_required"])
        match = {"type": "match", "product_id": "BTC-USD", "trade_id": 21, "sequence": 100,
                 "side": "buy", "price": "50000", "size": "0.1", "time": "2026-01-01T00:00:00Z"}
        self.assertEqual([event.kind for event in obj.parse_message(match, STAMP + 2)], ["trade"])
        self.assertFalse(obj._resync_requested)

    async def test_subscriptions_use_only_free_public_topics_and_fresh_epochs(self):
        for cls in (OKXCollector, BybitCollector, CoinbaseCollector, DeribitCollector):
            obj, websocket = collector(cls), AsyncMock()
            previous = obj.epoch_id
            await obj.subscribe(websocket)
            self.assertNotEqual(previous, obj.epoch_id)
            requests = [json.loads(call.args[0]) for call in websocket.send.await_args_list]
            serialized = json.dumps(requests)
            self.assertNotIn("private/", serialized)
            self.assertNotIn(".raw", serialized)
            self.assertNotIn("books-l2-tbt", serialized)
            if cls is CoinbaseCollector:
                self.assertIn("level2_batch", requests[0]["channels"])
                self.assertNotIn("level2", requests[0]["channels"])

    async def test_metadata_calls_are_allowlisted_gets_without_credentials(self):
        mapping = {"www.okx.com": OKX, "api.bybit.com": BYBIT, "api.exchange.coinbase.com": COINBASE, "www.deribit.com": DERIBIT}
        requests = []
        def respond(request):
            requests.append(request)
            self.assertEqual(request.method, "GET")
            self.assertNotIn("authorization", request.headers)
            self.assertNotIn("api-key", request.headers)
            return httpx.Response(200, json=mapping[request.url.host])
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            for discover in (discover_okx_symbols, discover_bybit_symbols, discover_coinbase_symbols, discover_deribit_products):
                rows = await discover(client)
                self.assertTrue(rows[0]["eligible"])
        self.assertEqual(len(requests), 4)
        self.assertEqual(requests[1].url.params["category"], "spot")
        self.assertEqual(requests[3].url.params["currency"], "any")

    async def test_unverified_metadata_never_subscribes(self):
        obj = collector(OKXCollector)
        obj.symbols.clear()
        obj.discover = AsyncMock(return_value=[])
        with self.assertRaises(ValueError):
            await obj.prepare(AsyncMock(), asyncio.Event())
        self.assertEqual(obj.status["symbols"], [])


if __name__ == "__main__":
    unittest.main()
