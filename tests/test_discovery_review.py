"""Independent discovery/rotation regressions; all input is synthetic and offline."""
import asyncio
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, patch

from apex_intel.discovery import DiscoveryStore
from apex_intel.feeds.gecko import normalize_pool
from apex_intel.models import MarketEvent, Settings, now_ms
from apex_intel.runtime import Runtime


def listing(native, *, venue="binance"):
    symbol = native[:-4] + "/USDT" if venue == "binance" else native[:-3] + "/USD:PERP"
    return {"venue": venue, "native_symbol": native, "symbol": symbol,
            "eligible": True, "quantity_verified": True,
            "market_type": "spot" if venue == "binance" else "perpetual"}


def live_trade(identity, timestamp, symbol="BTC/USDT"):
    return MarketEvent(identity, "binance", symbol, "trade", timestamp, timestamp,
        {"price": 100, "quantity": 1, "quote_quantity": 100,
         "side": "sell", "quantity_verified": True, "side_verified": True,
         "event_time_verified": True})


class ScopeAndPoolReviewTests(TestCase):
    def test_partial_scope_cannot_reparent_authoritative_listing_membership(self):
        timestamp = now_ms()
        with DiscoveryStore(":memory:") as store:
            store.ingest("binance", [listing("ETHUSDT")], timestamp,
                         scope="binance:current_listings", complete_scope=True)
            store.ingest("binance", [listing("ETHUSDT")], timestamp + 1,
                         scope="binance:trending_subset", complete_scope=False)
            store.ingest("binance", [], timestamp + 2,
                         scope="binance:current_listings", complete_scope=True)
            self.assertEqual(store.page(eligible_only=True)["total"], 0)
            self.assertEqual(store.page()["total"], 1)

    def test_contradictory_pool_identity_and_network_cannot_be_reported_as_facts(self):
        item = {"id": "eth_0xone", "attributes": {"address": "0xtwo", "name": "FIXTURE"},
                "relationships": {"network": {"data": {"id": "solana"}}}}
        with self.assertRaises(ValueError):
            normalize_pool(item, {}, now_ms(), "new")

    def test_fractional_transaction_counts_remain_unavailable(self):
        item = {"id": "fixture_0xpool", "attributes": {"address": "0xpool", "name": "FIXTURE",
                "transactions": {"h24": {"buys": "1.5", "sells": 2}}}}
        result = normalize_pool(item, {}, now_ms(), "new")
        self.assertIsNone(result["buy_transactions_24h"])
        self.assertEqual(result["sell_transactions_24h"], 2)
        self.assertIsNone(result["unknown_risk_fields"]["unique_buyers"])
        self.assertEqual(result["safety_status"], "unverified")


class RuntimeRotationReviewTests(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.runtime = Runtime(Settings(database_path=":memory:", enable_history_seed=False,
            enable_dex_discovery=False, auto_rotate_symbols=True, max_symbols=3,
            binance_symbols=["BTCUSDT"], delta_symbols=["BTCUSD"]))
        await self.runtime.start(collectors=False)
        self.runtime._network_started = True
        self.timestamp = now_ms()
        self.runtime.discovery.ingest("binance", [listing(native) for native in
            ("BTCUSDT", "ETHUSDT", "AAAUSDT")], self.timestamp,
            scope="binance:current_listings", complete_scope=True)
        self.runtime.discovery.ingest("delta", [listing(native, venue="delta") for native in
            ("BTCUSD", "ETHUSD", "AAAUSD")], self.timestamp,
            scope="delta:current_listings", complete_scope=True)
        self.runtime.active_symbols = {"binance": ["BTCUSDT", "ETHUSDT"], "delta": ["BTCUSD"]}
        self.runtime.discovery.mark_served({"binance": ["BTCUSDT", "ETHUSDT"], "delta": ["BTCUSD"]}, self.timestamp)
        self.collector = asyncio.create_task(asyncio.Event().wait(), name="binance-collector")
        self.runtime.tasks.append(self.collector)
        self.runtime._collectors["binance"] = self.collector

    async def asyncTearDown(self):
        await self.runtime.close()

    async def test_venue_restart_resets_retained_market_rolling_evidence(self):
        self.runtime.process(live_trade("retained-before-restart", self.timestamp), processing_ts_ms=self.timestamp)
        before = self.runtime.intelligence.snapshot(self.timestamp)
        self.assertEqual(before[0]["metrics"]["trade_count"], 1)
        with patch.object(self.runtime, "_run_collector", new_callable=AsyncMock):
            await self.runtime._maybe_rotate()
        self.assertIn("BTCUSDT", self.runtime.active_symbols["binance"])
        after = {row["symbol"]: row for row in self.runtime.intelligence.snapshot(now_ms())}
        self.assertEqual(after.get("BTC/USDT", {}).get("metrics", {}).get("trade_count", 0), 0)
        liquidity = {row["symbol"]: row for row in self.runtime.liquidity.snapshot(now_ms())}
        self.assertEqual(liquidity.get("BTC/USDT", {}).get("metrics", {}).get("trade_count", 0), 0)
        faults = list(self.runtime.store.replay(kind="quality"))
        self.assertTrue(any(event.venue == "binance" and event.symbol == "*" for event in faults))

    async def test_position_created_while_draining_is_reconsidered_before_rotation(self):
        original_process = self.runtime.process
        def process_with_simulated_paper_fill(event, **kwargs):
            if event.event_id == "queued-book-fills-position":
                # Model the result of a queued, later-book paper fill. This is an
                # isolated scheduling test, not a claimed market execution.
                self.runtime.paper.positions["binance|ETH/USDT"] = {
                    "venue": "binance", "symbol": "ETH/USDT", "quantity": 1,
                    "entry_price": 100, "entry_cost": 100, "entry_fee": 0,
                    "entry_ts_ms": event.received_ts_ms, "entry_event_ts_ms": event.event_ts_ms,
                    "invalidation_price": 95, "signal_id": "fixture-breakout",
                }
            return original_process(event, **kwargs)
        event = MarketEvent("queued-book-fills-position", "binance", "ETH/USDT", "quality",
            self.timestamp, self.timestamp, {"severity": "info", "code": "FIXTURE_DRAIN_BARRIER"})
        # emit() does not yield for an empty queue; the frozen proposal is built
        # before the consumer processes this queued observation during cancellation.
        with patch.object(self.runtime, "process", side_effect=process_with_simulated_paper_fill), \
             patch.object(self.runtime, "_run_collector", new_callable=AsyncMock) as restarted:
            await self.runtime.emit(event)
            await self.runtime._maybe_rotate()
            await asyncio.sleep(0)
            self.assertIn("binance|ETH/USDT", self.runtime.paper.positions)
            self.assertIn("ETHUSDT", self.runtime.active_symbols["binance"])
            self.assertLessEqual(sum(map(len, self.runtime.active_symbols.values())), self.runtime.settings.max_symbols)
            self.assertTrue(any(call.args[0] == "binance" for call in restarted.call_args_list))
            self.assertIsNot(self.runtime._collectors["binance"], self.collector)

    async def test_delta_only_rotation_preserves_running_binance_history_seed(self):
        self.runtime.active_symbols = {"binance": ["BTCUSDT"], "delta": ["BTCUSD", "ETHUSD"]}
        self.runtime.discovery.mark_served({"delta": ["ETHUSD"]}, self.timestamp)
        history = asyncio.create_task(asyncio.Event().wait(), name="historical-display-seed")
        self.runtime._history_task = history
        self.runtime.tasks.append(history)
        self.runtime.history_status.update(status="loading")
        proposal = {"status": "ready", "symbols": {"binance": ["BTCUSDT"], "delta": ["BTCUSD", "AAAUSD"]}}
        with patch.object(self.runtime, "rotation_proposal", return_value=proposal), \
             patch.object(self.runtime, "_run_collector", new_callable=AsyncMock):
            await self.runtime._maybe_rotate()
        self.assertFalse(history.done(), "Delta rotation must not cancel an unrelated Binance display-history seed")
        self.assertIs(self.runtime._history_task, history)

    async def test_old_accepted_events_are_journaled_before_removed_state_is_forgotten(self):
        event = live_trade("queued-before-removal", self.timestamp, "ETH/USDT")
        with patch.object(self.runtime, "_run_collector", new_callable=AsyncMock):
            await self.runtime.emit(event)
            await self.runtime._maybe_rotate()
        self.assertIn(event.event_id, [value.event_id for value in self.runtime.store.replay(kind="trade")])
        self.assertNotIn("ETHUSDT", self.runtime.active_symbols["binance"])
        self.assertNotIn("ETH/USDT", [row["symbol"] for row in self.runtime.intelligence.snapshot(now_ms())])
        self.assertNotIn("binance|ETH/USDT", self.runtime.prices)
