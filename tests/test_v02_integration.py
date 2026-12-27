"""Isolation and read-only integration tests. Artificial input is temporary only."""
from dataclasses import replace
from contextlib import redirect_stdout, redirect_stderr
import io
import json
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from apex_intel.api import create_app
from apex_intel.config import load_settings, validate_settings
from apex_intel.models import MarketEvent, Settings, now_ms
from apex_intel.research import ResearchLab
from apex_intel.runtime import Runtime
from apex_intel.__main__ import main
from apex_intel.discovery import sidecar_path
from apex_intel.experiment_store import ExperimentStore
from apex_intel.storage import EventStore


class AdvancedRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.runtime = Runtime(Settings(database_path=":memory:", enable_delta=False))
        await self.runtime.start(collectors=False)

    async def asyncTearDown(self):
        await self.runtime.close()

    async def test_history_display_isolated_from_live_health_gate_and_paper(self):
        stamp = now_ms()
        opened = (stamp // 60_000 - 1) * 60_000
        history = MarketEvent("artificial-display-only", "binance", "BTC/USDT", "history_candle", opened+59_999, stamp,
            {"closed": True, "open_ts_ms": opened, "close_ts_ms": opened+59_999, "interval_ms": 60_000,
             "open": 100, "high": 101, "low": 99, "close": 100, "volume": 5}, source="import")
        with patch.object(self.runtime.strategy_lab, "on_event") as observe:
            self.runtime.process(history)
            observe.assert_not_called()
        snap = self.runtime.snapshot()
        self.assertEqual(len(snap["technical"]), 1)
        self.assertTrue(snap["technical"][0]["timeframes"]["1m"]["historical_context"])
        self.assertEqual(snap["candidates"], [])
        self.assertEqual(snap["liquidity"], [])
        self.assertEqual(snap["alerts"], [])
        self.assertEqual(snap["paper"]["fills_count"], 0)
        self.assertEqual(self.runtime.feed_status["binance"]["events"], 0)
        self.assertFalse(ResearchLab(self.runtime.store).quality_report()["event_reconstruction_allowed"])

    async def test_history_failure_is_visible_without_invalidating_live_feed(self):
        stamp = now_ms()
        trade = MarketEvent("trade", "binance", "BTC/USDT", "trade", stamp, stamp,
                            {"price": 100, "quantity": 1, "side": "buy", "quantity_verified": True})
        self.runtime.process(trade)
        error = MarketEvent("history-error", "binance", "BTC/USDT", "quality", stamp, stamp,
            {"channel": "history", "display_only": True, "severity": "warning", "message": "Fixture interval unavailable"})
        self.runtime.process(error)
        self.assertEqual(self.runtime.feed_status["binance"]["status"], "live")
        self.assertEqual(len(self.runtime.history_status["errors"]), 1)

    async def test_overlay_alert_is_journaled_but_cannot_trigger_legacy_paper_entry(self):
        stamp = now_ms()
        trade = MarketEvent("live-fixture", "binance", "BTC/USDT", "trade", stamp, stamp,
                            {"price": 100, "quantity": 1, "side": "buy", "quantity_verified": True})
        overlay = {"id": "fixture-overlay", "venue": "binance", "symbol": "BTC/USDT", "created_ts_ms": stamp,
                   "state": "BREAKOUT_CONFIRMED", "quality": "healthy", "channel": "liquidity", "invalidation_price": 95}
        with patch.object(self.runtime.liquidity, "on_event", return_value=[overlay]), patch.object(self.runtime.paper, "on_signal", wraps=self.runtime.paper.on_signal) as paper_signal:
            self.runtime.process(trade)
            paper_signal.assert_not_called()
        self.assertEqual(self.runtime.store.list_signals(10)[0]["id"], "fixture-overlay")
        self.assertEqual(self.runtime.paper.pending, {})

    async def test_position_metadata_is_pinned_in_rotation_and_missing_metadata_blocks(self):
        stamp = now_ms()
        self.runtime.discovery.ingest("binance", [{"venue": "binance", "native_symbol": name,
            "symbol": name.replace("USDT", "/USDT"), "eligible": True} for name in ("BTCUSDT","ETHUSDT","AAAUSDT","BBBUSDT")], stamp, scope="binance:current_listings")
        with patch.dict(self.runtime.paper.positions, {"binance|AAA/USDT": {"venue": "binance", "symbol": "AAA/USDT"}}):
            proposal = self.runtime.rotation_proposal()
            self.assertIn("AAAUSDT", proposal["symbols"]["binance"])
        with patch.dict(self.runtime.paper.positions, {"binance|UNKNOWN/USDT": {"venue": "binance", "symbol": "UNKNOWN/USDT"}}):
            self.assertEqual(self.runtime.rotation_proposal()["status"], "blocked")

    async def test_reading_status_never_searches_or_runs_a_quality_rescan(self):
        with patch("apex_intel.strategy_lab.ResearchLab.require_ready", side_effect=AssertionError("Read must not open gate")), patch("apex_intel.strategy_lab.backtest", side_effect=AssertionError("Read must not run history")):
            result = self.runtime.snapshot()
            self.assertEqual(result["strategy_lab"]["trial_count"], 0)
            self.assertFalse(result["autonomy"]["enabled"])
            json.dumps(result, allow_nan=False)


class ReadOnlyAdvancedAPITests(unittest.TestCase):
    def test_new_endpoints_work_offline_and_do_not_mutate_research(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = load_settings(offline=True)
            settings.database_path = str(Path(directory)/"test.sqlite3")
            with TestClient(create_app(settings, collectors=False)) as client:
                for path in ("/api/technical", "/api/indicators", "/api/liquidity", "/api/scanner", "/api/discovery", "/api/strategies", "/api/experiments"):
                    with self.subTest(path=path):
                        self.assertEqual(client.get(path).status_code, 200)
                        self.assertEqual(client.post(path, json={}).status_code, 405)
                self.assertGreaterEqual(len(client.get("/api/indicators").json()["items"]), 24)
                self.assertEqual(client.get("/api/scanner").json()["total"], 0)
                self.assertEqual(client.get("/api/experiments").json()["items"], [])
                self.assertEqual(client.get("/api/scanner?limit=1001").status_code, 422)
                self.assertEqual(client.get("/api/strategies?offset=-1").status_code, 422)
                self.assertEqual(client.get("/api/events?kind=history_candle").status_code, 200)

    def test_offline_disables_every_network_or_autonomy_task(self):
        settings = load_settings(offline=True)
        for name in ("enable_binance", "enable_delta", "enable_history_seed", "enable_discovery", "enable_dex_discovery", "enable_autonomous_research", "auto_rotate_symbols"):
            self.assertFalse(getattr(settings, name))
        for name in ("enable_dex_discovery", "enable_history_seed", "enable_autonomous_research"):
            with self.assertRaises(ValueError): validate_settings(replace(Settings(), **{name: "yes"}))
        self.assertEqual(validate_settings(Settings(max_symbols=100)).max_symbols, 100)
        with self.assertRaises(ValueError): validate_settings(Settings(auto_rotate_symbols=True, rotation_interval_seconds=120))


class ResearchRetentionIntegrationTests(unittest.TestCase):
    def test_cli_prune_keeps_sidecar_dataset_evidence_and_blocks_active_runs(self):
        with tempfile.TemporaryDirectory() as directory, redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            path = str(Path(directory)/"events.sqlite3")
            with EventStore(path) as journal:
                for identity in ("registered-fixture", "unreferenced-fixture"):
                    journal.append(MarketEvent(identity,"fixture","X/USDT","trade",1000,1000,{"price":100},source="fixture"))
            research_path = sidecar_path(path,"research")
            with ExperimentStore(research_path) as lab:
                lab.register_dataset({"dataset_id":"artificial-retention-manifest","event_ids":["registered-fixture"]})
            self.assertEqual(main(["prune","--database",path,"--before-received-ms","2000"]),0)
            with EventStore(path) as journal:
                self.assertEqual([event.event_id for event in journal.replay()],["registered-fixture"])
                journal.append(MarketEvent("later-fixture","fixture","X/USDT","trade",1000,1000,{},source="fixture"))
            with ExperimentStore(research_path) as lab:
                lab.start_run({"source":"artificial-test-only"})
            self.assertEqual(main(["prune","--database",path,"--before-received-ms","2000"]),2)
            with EventStore(path) as journal:
                self.assertEqual(journal.stats()["event_count"],2)

    def test_validation_scan_budget_is_configurable_without_allowing_partial_results(self):
        with EventStore(":memory:") as journal:
            self.assertEqual(ResearchLab(journal,max_candles=200000).quality_report()["scan_limit"],200000)
            for bad in (0,True,-1):
                with self.assertRaises(ValueError): ResearchLab(journal,max_candles=bad)


if __name__ == "__main__":
    unittest.main()
