"""Temporary synthetic protocol integration; no historical strategy execution."""
from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

from fastapi.testclient import TestClient

from apex_intel.api import create_app
from apex_intel.config import load_settings, validate_settings
from apex_intel.discovery_service import DiscoveryService
from apex_intel.feeds import collector_classes, discovery_functions
from apex_intel.feeds.delta_history import parse_delta_history_rows
from apex_intel.feeds.deribit import DeribitCollector
from apex_intel.models import MarketEvent, Settings, VENUES, now_ms
from apex_intel.orderbook import OrderBookEngine
from apex_intel.replay import MarketReplay
from apex_intel.runtime import Runtime
from apex_intel.storage import EventStore


def book(identity, stamp, *, sequence=10, previous=None, epoch="synthetic-epoch", snapshot=True,
         venue="okx", symbol="BTC/USDT", source="live", bids=None):
    payload = {"bids": [["100", "10"]] if bids is None else bids,
        "asks": [["100.1", "10"]] if snapshot else [], "sequence": sequence,
        "sequence_policy": "previous", "epoch_id": epoch, "action": "snapshot" if snapshot else "update",
        "snapshot_depth_limit": None, "snapshot_complete": True, "depth_scope": "full_snapshot",
        "quantity_multiplier": "1", "quantity_verified": True, "event_time_verified": True,
        "base_asset": "BTC", "quote_asset": "USDT", "market_type": "spot", "native_symbol": "BTC-USDT"}
    if previous is not None:
        payload["previous_sequence"] = previous
    return MarketEvent(identity, venue, symbol, "book_snapshot" if snapshot else "book_delta", stamp, stamp, payload, source)


class RuntimePipelineIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.runtime = Runtime(Settings(database_path=":memory:", enable_binance=False, enable_delta=False,
            enable_okx=True, okx_symbols=["BTC-USDT"], enable_history_seed=False, enable_discovery=False,
            enable_dex_discovery=False))
        await self.runtime.start(collectors=False)

    async def asyncTearDown(self):
        await self.runtime.close()

    async def test_raw_and_derived_are_both_journaled_before_signal_or_paper_use(self):
        stamp = now_ms()
        raw = book("synthetic-snapshot", stamp)
        observed = []
        def analyze(event):
            rows = list(self.runtime.store.replay())
            observed.append((event.kind, [row.kind for row in rows]))
            self.assertEqual(rows[0].event_id, raw.event_id)
            self.assertEqual(rows[-1].event_id, event.event_id)
            self.assertIn(raw.event_id, event.payload["source_event_ids"])
            return []
        with patch.object(self.runtime.intelligence, "on_event", side_effect=analyze):
            self.runtime.process(raw, processing_ts_ms=stamp)
        self.assertEqual(observed, [("book", ["book_snapshot", "book"])])
        before = self.runtime.store.stats()["event_count"]
        self.assertFalse(self.runtime.process(raw, processing_ts_ms=stamp))
        self.assertEqual(self.runtime.store.stats()["event_count"], before)

    async def test_gap_requests_resync_cancels_paper_intent_and_cannot_fill(self):
        stamp = now_ms()
        self.runtime.process(book("synthetic-first", stamp), processing_ts_ms=stamp)
        self.runtime.paper.on_signal({"id": "synthetic-intent", "state": "BREAKOUT_CONFIRMED", "quality": "healthy",
            "venue": "okx", "symbol": "BTC/USDT", "created_ts_ms": stamp + 1, "invalidation_price": 90})
        self.assertTrue(self.runtime.paper.pending)
        collector = Mock()
        self.runtime._collector_instances["okx"] = collector
        bad = book("synthetic-gap", stamp + 2, snapshot=False, sequence=14, previous=12)
        self.runtime.process(bad, processing_ts_ms=stamp + 2)
        collector.request_resync.assert_called_with("BTC/USDT")
        self.assertFalse(self.runtime.orderbooks.levels("okx", "BTC/USDT")["valid"])
        self.assertEqual(self.runtime.paper.pending, {})
        self.assertEqual(self.runtime.paper.fills_count, 0)
        quality = list(self.runtime.store.replay(kind="quality"))
        self.assertIn("BOOK_SEQUENCE_GAP", [event.payload.get("code") for event in quality])
        self.assertEqual(self.runtime.feed_status["okx"]["status"], "error")

    async def test_trade_only_gap_resets_flow_and_paper_without_restarting_valid_book(self):
        stamp = now_ms()
        self.runtime.process(book("trade-gap-book", stamp), processing_ts_ms=stamp)
        self.runtime.paper.on_signal({"id": "trade-gap-intent", "state": "BREAKOUT_CONFIRMED", "quality": "healthy",
            "venue": "okx", "symbol": "BTC/USDT", "created_ts_ms": stamp + 1, "invalidation_price": 90})
        collector = Mock()
        self.runtime._collector_instances["okx"] = collector
        fault = MarketEvent("observed-trade-gap", "okx", "BTC/USDT", "quality", stamp + 2, stamp + 2,
            {"code": "TRADE_SEQUENCE_GAP", "reason": "TRADE_SEQUENCE_GAP", "severity": "error",
             "channel": "trades", "resync_required": False,
             "message": "Missing observed trade receipts; cause unknown",
             "missing_sequence_start": 11, "missing_sequence_end": 15})
        self.runtime.process(fault, processing_ts_ms=stamp + 2)
        self.assertFalse(self.runtime.paper.pending)
        self.assertEqual(self.runtime.paper.fills_count, 0)
        self.assertEqual(self.runtime.intelligence._markets[("okx", "BTC/USDT")].last_reset_reason, "TRADE_SEQUENCE_GAP")
        self.assertEqual(self.runtime.liquidity._markets[("okx", "BTC/USDT")].last_reset_reason, "TRADE_SEQUENCE_GAP")
        self.assertTrue(self.runtime.orderbooks.levels("okx", "BTC/USDT")["valid"])
        self.runtime.process(book("trade-gap-next-book", stamp + 3, snapshot=False,
                                  sequence=11, previous=10), processing_ts_ms=stamp + 3)
        self.assertTrue(self.runtime.orderbooks.levels("okx", "BTC/USDT")["valid"])
        collector.request_resync.assert_not_called()
        self.assertIn(fault.event_id, [event.event_id for event in self.runtime.store.replay(kind="quality")])
        heatmap = MarketReplay(self.runtime.store, self.runtime.settings).heatmap(
            venue="okx", symbol="BTC/USDT", start_ms=stamp, end_ms=stamp + 3,
            as_of_ms=stamp + 3, columns=4, levels=2)
        self.assertEqual(heatmap["coverage"]["in_window_gap_count"], 0)
        self.assertTrue(heatmap["complete"])

    async def test_delayed_deribit_publication_is_journal_context_not_current_trade_flow(self):
        stamp = now_ms()
        obj = DeribitCollector(self.runtime.settings)
        obj.symbols = {"BTC-PERPETUAL": {"symbol": "BTC/USD:PERP", "base_asset": "BTC",
                                       "quote_asset": "USD", "market_type": "perpetual"}}
        self.runtime._collector_instances["deribit"] = obj
        raw_book = book("delayed-context-book", stamp, venue="deribit", symbol="BTC/USD:PERP")
        raw_book.payload.update(quote_asset="USD", market_type="perpetual", native_symbol="BTC-PERPETUAL")
        self.runtime.process(raw_book, processing_ts_ms=stamp)
        for event in obj.trade("BTC-PERPETUAL", "BTC-20", 100, 100, "buy", stamp + 1, stamp + 1,
                               {"trade_seq": 20}, sequence=20, native_quantity_unit="quote_notional"):
            self.runtime.process(event, processing_ts_ms=stamp + 1)
        delayed = {"trade_seq": 18, "block_trade_id": "old-block", "block_delayed": stamp + 2}
        context = obj.trade("BTC-PERPETUAL", "BTC-18", 99, 100, "buy", stamp - 28_800_000,
                            stamp + 3, delayed, sequence=18, native_quantity_unit="quote_notional",
                            publication_ts_ms=stamp + 2)[0]
        self.runtime.process(context, processing_ts_ms=stamp + 3)
        trades = list(self.runtime.store.replay(kind="trade"))
        self.assertEqual([event.payload["trade_id"] for event in trades], ["BTC-20"])
        stored = next(event for event in self.runtime.store.replay(kind="quality") if event.event_id == context.event_id)
        self.assertEqual(stored.received_ts_ms, stamp + 3)
        self.assertEqual(stored.payload["execution_ts_ms"], stamp - 28_800_000)
        self.assertEqual(stored.payload["observed_trade"]["raw"], delayed)
        self.assertEqual(stored.payload["observed_trade"]["trade_sequence"], 18)
        self.assertFalse(stored.payload["live_gate_eligible"])
        self.assertEqual(self.runtime.intelligence._markets[("deribit", "BTC/USD:PERP")].rejected_events, 0)
        self.assertTrue(self.runtime.orderbooks.levels("deribit", "BTC/USD:PERP")["valid"])
        self.assertFalse(obj._resync_requested)

    async def test_new_snapshot_epoch_resets_legacy_sequence_without_socket_resync(self):
        stamp = now_ms()
        self.runtime.process(book("old-book", stamp, sequence=100, epoch="old"), processing_ts_ms=stamp)
        collector = Mock()
        self.runtime._collector_instances["okx"] = collector
        self.runtime.process(book("new-book", stamp + 1, sequence=1, epoch="new"), processing_ts_ms=stamp + 1)
        self.assertEqual(self.runtime.paper.last_book_sequence.get("okx|BTC/USDT"), 0)
        self.assertEqual(self.runtime.orderbooks.levels("okx", "BTC/USDT")["sequence"], 1)
        self.assertFalse(any(row["reason"] == "book_sequence_regression" for row in self.runtime.paper.rejections))
        rows = list(self.runtime.store.replay())
        reset = next(event for event in rows if event.payload.get("code") == "BOOK_EPOCH_RESET")
        self.assertLess(rows.index(reset), next(index for index, event in enumerate(rows) if event.event_id == "new-book"))
        collector.request_resync.assert_not_called()
        replay_engine = OrderBookEngine(self.runtime.settings)
        for event in rows:
            if event.kind != "book":
                replay_engine.on_event(event)
        self.assertTrue(replay_engine.levels("okx", "BTC/USDT")["valid"])

    async def test_valid_previous_linked_native_sequence_reset_preserves_legacy_evidence(self):
        stamp = now_ms()
        self.runtime.process(book("native-before-reset", stamp, sequence=100), processing_ts_ms=stamp)
        reset = book("native-after-reset", stamp + 1, snapshot=False, sequence=2, previous=100,
                     bids=[["100", "12"]])
        collector = Mock()
        self.runtime._collector_instances["okx"] = collector
        self.runtime.process(reset, processing_ts_ms=stamp + 1)
        projections = list(self.runtime.store.replay(kind="book"))
        self.assertEqual([event.payload["sequence"] for event in projections], [100, 2])
        self.assertEqual([event.payload["analysis_sequence"] for event in projections], [0, 1])
        self.assertEqual(self.runtime.paper.last_book_sequence.get("okx|BTC/USDT"), 1)
        self.assertFalse(any(row["reason"] == "book_sequence_regression" for row in self.runtime.paper.rejections))
        self.assertEqual(self.runtime.intelligence._markets[("okx", "BTC/USDT")].rejected_events, 0)
        self.assertEqual(self.runtime.liquidity._markets[("okx", "BTC/USDT")].rejected_events, 0)
        self.assertTrue(self.runtime.orderbooks.levels("okx", "BTC/USDT")["valid"])
        collector.request_resync.assert_not_called()

    async def test_empty_native_keepalive_does_not_reuse_displayed_liquidity_for_paper(self):
        stamp = now_ms()
        self.runtime.process(book("before-keepalive", stamp, sequence=100), processing_ts_ms=stamp)
        self.runtime.paper.on_signal({"id": "keepalive-intent", "state": "BREAKOUT_CONFIRMED", "quality": "healthy",
            "venue": "okx", "symbol": "BTC/USDT", "created_ts_ms": stamp + 1, "invalidation_price": 90})
        keepalive = book("empty-keepalive", stamp + 2, snapshot=False, sequence=100, previous=100, bids=[])
        self.runtime.process(keepalive, processing_ts_ms=stamp + 2)
        self.assertEqual(self.runtime.paper.fills_count, 0)
        self.assertTrue(self.runtime.paper.pending)

    async def test_imported_delta_volume_is_not_used_by_volume_indicators_or_live_gate(self):
        stamp = now_ms()
        end = stamp // 60_000 * 60_000
        rows = [{"time": (end - (80-index)*60_000)//1000, "open": 100+index,
                 "high": 102+index, "low": 99+index, "close": 101+index, "volume": 1000+index} for index in range(80)]
        events = parse_delta_history_rows(rows, "BTCUSD", "BTC/USD:PERP", "1m", stamp)
        with (patch.object(self.runtime.paper, "on_event", wraps=self.runtime.paper.on_event) as paper,
              patch.object(self.runtime.strategy_lab, "on_event") as strategy):
            for event in events:
                self.runtime.process(event, processing_ts_ms=stamp)
            paper.assert_not_called()
            strategy.assert_not_called()
        frame = self.runtime.technical.snapshot(stamp)[0]["timeframes"]["1m"]
        self.assertFalse(frame["bar"]["quantity_verified"])
        self.assertEqual(frame["bar"]["volume_unit"], "provider_native_unverified")
        self.assertEqual(frame["indicators"]["ema_20"]["status"], "ready")
        volume_specs = [spec["name"] for spec in self.runtime.technical.registry.list_specs() if spec["category"] == "volume"]
        for name in volume_specs:
            self.assertEqual(frame["indicators"][name]["status"], "unavailable")
            self.assertEqual(frame["indicators"][name]["values"], {})
        self.assertEqual(self.runtime.feed_status["delta"]["events"], 0)


class SixVenueConfigurationTests(unittest.IsolatedAsyncioTestCase):
    async def test_six_venue_registry_and_offline_controls_are_complete(self):
        self.assertEqual(set(VENUES), {"binance", "delta", "okx", "bybit", "coinbase", "deribit"})
        self.assertEqual(set(collector_classes()), set(VENUES))
        self.assertEqual(set(discovery_functions()), set(VENUES))
        settings = load_settings(offline=True)
        for venue in VENUES:
            self.assertFalse(getattr(settings, "enable_" + venue))
        self.assertFalse(settings.enable_history_seed)
        self.assertFalse(settings.enable_discovery)
        self.assertFalse(settings.enable_autonomous_research)
        enabled = replace(settings, max_symbols=12, **{"enable_" + name: True for name in VENUES})
        self.assertEqual(validate_settings(enabled).max_symbols, 12)
        with self.assertRaises(ValueError):
            validate_settings(replace(enabled, max_symbols=11))

    async def test_optional_discovery_routes_only_enabled_venues_and_no_network_offline(self):
        store = Mock()
        store.state.return_value = {}
        store.summary.return_value = {"markets": 0}
        settings = load_settings(offline=True)
        emit = AsyncMock()
        service = DiscoveryService(settings, store, emit, asyncio.Event())
        with patch("apex_intel.discovery_service.discovery_functions") as registered:
            await service.cycle()
            registered.assert_not_called()
        settings.enable_okx = True
        rows = [{"native_symbol": "BTC-USDT", "symbol": "BTC/USDT", "eligible": True}]
        discover = AsyncMock(return_value=rows)
        with patch("apex_intel.discovery_service.discovery_functions", return_value={"okx": discover}):
            await service.cycle()
        discover.assert_awaited_once()
        event = emit.await_args.args[0]
        self.assertEqual((event.venue, event.kind), ("okx", "universe"))
        self.assertFalse(event.payload["historical_universe"])


class ReadOnlyV03APITests(unittest.TestCase):
    def test_depth_replay_memory_impact_and_queries_are_read_only_and_bounded(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = load_settings(offline=True)
            settings.database_path = str(Path(directory) / "temporary.sqlite3")
            app = create_app(settings, collectors=False)
            with TestClient(app) as client:
                stamp = now_ms()
                client.portal.call(app.state.runtime.process, book("api-temporary-snapshot", stamp))
                before = client.get("/api/snapshot").json()["database"]
                queries = {
                    "/api/orderbooks": {}, "/api/depth": {"venue": "okx", "symbol": "BTC/USDT"},
                    "/api/microstructure": {}, "/api/price-discovery": {},
                    "/api/impact": {"venue": "okx", "symbol": "BTC/USDT", "quantity_base": "1"},
                    "/api/replay": {"venue": "okx", "symbol": "BTC/USDT", "start_ms": 1, "end_ms": 100},
                    "/api/heatmap": {"venue": "okx", "symbol": "BTC/USDT", "start_ms": 1, "end_ms": 100},
                    "/api/opportunities": {}, "/api/opportunity-queue": {}}
                with patch("apex_intel.strategy_lab.backtest", side_effect=AssertionError("GET must not run strategy search")):
                    for path, params in queries.items():
                        with self.subTest(path=path):
                            self.assertEqual(client.get(path, params=params).status_code, 200)
                            self.assertEqual(client.post(path, json={}).status_code, 405)
                    self.assertEqual(client.get("/api/depth", params={"venue": "okx", "symbol": "BTC/USDT", "limit": 1001}).status_code, 422)
                    self.assertEqual(client.get("/api/impact", params={"venue": "okx", "symbol": "BTC/USDT", "quantity_base": "NaN"}).status_code, 422)
                    self.assertEqual(client.get("/api/impact", params={"venue": "okx", "symbol": "MISSING/USDT"}).status_code, 422)
                    self.assertEqual(client.get("/api/replay", params={"venue": "okx", "symbol": "BTC/USDT", "start_ms": 200, "end_ms": 100}).status_code, 422)
                    self.assertEqual(client.get("/api/opportunities/missing-fixture").status_code, 404)
                after = client.get("/api/snapshot").json()["database"]
                for field in ("event_count", "signal_count", "paper_trade_count", "research_event_count"):
                    self.assertEqual(before[field], after[field])
                self.assertEqual(client.get("/api/experiments").json()["items"], [])


class L2RetentionIntegrationTests(unittest.TestCase):
    def test_surviving_delta_preserves_whole_epoch_and_bootstrap_before_snapshot(self):
        with EventStore(":memory:") as store:
            events = [book("old-unrelated", 500, epoch="obsolete", source="fixture"),
                      book("pre-snapshot-delta", 900, epoch="retained", snapshot=False, sequence=10, previous=9, source="fixture"),
                      book("bootstrap", 1000, epoch="retained", sequence=10, source="fixture"),
                      book("middle", 1200, epoch="retained", snapshot=False, sequence=11, previous=10, source="fixture"),
                      book("surviving", 1600, epoch="retained", snapshot=False, sequence=12, previous=11, source="fixture")]
            store.append_many(events)
            self.assertEqual(store.prune(1500), 1)
            self.assertEqual({event.event_id for event in store.replay()}, {event.event_id for event in events[1:]})

    def test_protected_derived_projection_preserves_unlisted_intermediate_raw_deltas(self):
        with EventStore(":memory:") as store:
            first = book("anchor", 1000, source="fixture")
            mid = book("unlisted-middle", 1100, snapshot=False, sequence=11, previous=10, source="fixture")
            last = book("last", 1200, snapshot=False, sequence=12, previous=11, source="fixture")
            projection = MarketEvent("protected-projection", "okx", "BTC/USDT", "book", 1200, 1200,
                {"epoch_id": "synthetic-epoch", "source_event_ids": ["anchor", "last"]}, "fixture")
            unrelated = book("unrelated-epoch", 900, epoch="other", source="fixture")
            store.append_many([first, mid, last, projection, unrelated])
            self.assertEqual(store.prune(2000, extra_protected_ids=[projection.event_id]), 1)
            self.assertIn(mid.event_id, {event.event_id for event in store.replay()})

    def test_retained_epoch_keeps_intervening_and_later_quality_boundaries(self):
        with EventStore(":memory:") as store:
            first = book("retained-snapshot", 1000, source="fixture")
            quality = MarketEvent("disconnect", "okx", "*", "quality", 1100, 1100,
                                 {"code": "DISCONNECTED", "severity": "error"}, "fixture")
            last = book("later-invalid-delta", 1600, snapshot=False, sequence=11, previous=10, source="fixture")
            later = MarketEvent("later-clock-fault", "okx", "BTC/USDT", "quality", 1700, 1700,
                                {"code": "delayed_event", "severity": "error"}, "fixture")
            unrelated = MarketEvent("other-venue-quality", "delta", "*", "quality", 1100, 1100,
                                    {"severity": "error"}, "fixture")
            store.append_many([first, quality, last, later, unrelated])
            store.prune(2000, extra_protected_ids=[first.event_id])
            remaining = list(store.replay())
            self.assertIn(quality.event_id, {event.event_id for event in remaining})
            self.assertIn(later.event_id, {event.event_id for event in remaining})
            self.assertNotIn(unrelated.event_id, {event.event_id for event in remaining})
            engine = OrderBookEngine(Settings())
            for event in remaining:
                engine.on_event(event)
            self.assertFalse(engine.levels("okx", "BTC/USDT")["valid"])

    def test_retention_preserves_calendar_component_ids_transitively(self):
        with EventStore(":memory:") as store:
            daily = MarketEvent("daily-import", "delta", "BTC/USD:PERP", "history_candle", 1000, 1200, {}, "import")
            monthly = MarketEvent("month-import", "delta", "BTC/USD:PERP", "history_candle", 1000, 1200,
                                  {"component_event_ids": [daily.event_id]}, "import")
            store.append_many([daily, monthly])
            self.assertEqual(store.prune(2000, extra_protected_ids=[monthly.event_id]), 0)
            self.assertEqual(store.stats()["event_count"], 2)


if __name__ == "__main__":
    unittest.main()
