"""Catalogue and scheduling tests use temporary, clearly artificial metadata."""
import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from apex_intel.discovery import DiscoveryStore, sidecar_path
from apex_intel.discovery_service import DiscoveryService
from apex_intel.models import MarketEvent, Settings

STAMP = 1_800_000_000_000


def market(native, *, eligible=True):
    return {"venue": "binance", "native_symbol": native, "symbol": native.replace("USDT", "/USDT"),
            "market_type": "spot", "eligible": eligible, "quantity_verified": True}


class CatalogueTests(unittest.TestCase):
    def setUp(self):
        self.store = DiscoveryStore(":memory:")

    def tearDown(self):
        self.store.close()

    def test_catalogue_outgrows_active_budget_and_pages_are_searchable(self):
        rows = [market(f"ASSET{i}USDT") for i in range(123)]
        self.store.ingest("binance", rows, STAMP, scope="binance:current_listings", complete_scope=True)
        page = self.store.page(limit=50)
        self.assertEqual(page["total"], 123)
        self.assertTrue(page["has_more"])
        self.assertEqual(len(self.store.page(limit=50, offset=100)["items"]), 23)
        self.assertEqual(self.store.page(query="ASSET122")["items"][0]["native_symbol"], "ASSET122USDT")
        self.assertIsNone(self.store.summary()["lifetime_catalogue_cap"])
        plan = self.store.schedule(4, {"binance": []}, ["binance"], timestamp=STAMP)
        self.assertEqual(plan["active"], 4)

    def test_complete_scope_retires_absent_listing_but_partial_does_not(self):
        self.store.ingest("binance", [market("BTCUSDT"), market("ETHUSDT")], STAMP, scope="current", complete_scope=True)
        self.store.ingest("binance", [market("BTCUSDT")], STAMP+1, scope="current", complete_scope=False)
        self.assertEqual(self.store.page(eligible_only=True)["total"], 2)
        self.store.ingest("binance", [market("BTCUSDT")], STAMP+2, scope="current", complete_scope=True)
        self.assertEqual(self.store.page(eligible_only=True)["total"], 1)
        self.assertEqual(self.store.page()["total"], 2)
        retired = self.store.page(query="ETH")["items"][0]
        self.assertFalse(retired["present_in_last_complete_scope"])
        self.assertEqual(retired["first_seen_ts_ms"], STAMP)

    def test_late_response_cannot_overwrite_or_retire_newer_observation(self):
        self.store.ingest("binance", [market("BTCUSDT")], STAMP+2, scope="current", complete_scope=True)
        self.store.ingest("binance", [], STAMP, scope="current", complete_scope=True)
        self.assertEqual(self.store.page(eligible_only=True)["total"], 1)
        self.assertEqual(self.store.page()["items"][0]["last_seen_ts_ms"], STAMP+2)

    def test_fair_rotation_preserves_pins_and_eventually_services_more_than_capacity(self):
        self.store.ingest("binance", [market(name) for name in ("BTCUSDT", "AAAUSDT", "BBBUSDT", "CCCUSDT", "BADUSDT")], STAMP, scope="current")
        first = self.store.schedule(3, {"binance": ["BTCUSDT"]}, ["binance"], timestamp=STAMP)
        self.store.mark_served(first["symbols"], STAMP)
        second = self.store.schedule(3, {"binance": ["BTCUSDT"]}, ["binance"], timestamp=STAMP+1)
        self.assertIn("BTCUSDT", second["symbols"]["binance"])
        self.assertGreater(len(set(first["symbols"]["binance"]+second["symbols"]["binance"])), 3)
        blocked = self.store.schedule(1, {"binance": ["BTCUSDT", "ETHUSDT"]}, ["binance"], timestamp=STAMP)
        self.assertEqual(blocked["status"], "blocked")

    def test_stale_and_ineligible_metadata_never_occupies_unpinned_slots(self):
        self.store.ingest("binance", [market("BADUSDT", eligible=False), market("OLDUSDT")], STAMP, scope="current")
        self.assertEqual(self.store.schedule(5, {"binance": []}, ["binance"], timestamp=STAMP+4_000_000)["active"], 0)
        self.assertEqual(self.store.schedule(5, {"binance": []}, ["binance"], timestamp=STAMP)["active"], 1)

    def test_fixture_universe_never_enters_live_catalogue(self):
        event = MarketEvent("fixture-universe", "binance", "*", "universe", STAMP, STAMP,
                            {"markets": [market("BTCUSDT")]}, source="fixture")
        self.assertEqual(self.store.on_event(event), 0)
        self.assertEqual(self.store.summary()["total"], 0)

    def test_invalid_rows_are_atomic_and_queries_are_parameterized(self):
        with self.assertRaises(ValueError):
            self.store.ingest("binance", [market("BTCUSDT"), {}], STAMP, scope="current")
        self.assertEqual(self.store.page(query="%' OR 1=1 --")["total"], 0)
        for kwargs in ({"limit": 0}, {"offset": -1}, {"limit": True}):
            with self.assertRaises(ValueError): self.store.page(**kwargs)

    def test_catalogue_and_provider_cursor_survive_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            path = sidecar_path(str(Path(directory)/"events.sqlite3"), "discovery")
            with DiscoveryStore(path) as store:
                store.ingest("binance", [market("BTCUSDT")], STAMP, scope="current")
                store.mark_served({"binance": ["BTCUSDT"]}, STAMP+1)
                store.save_state("cursor", {"page": 7})
            with DiscoveryStore(path) as store:
                self.assertEqual(store.state("cursor"), {"page": 7})
                self.assertEqual(store.page()["items"][0]["last_served_ts_ms"], STAMP+1)
                self.assertEqual(store.native_for("binance", "BTC/USDT"), "BTCUSDT")
                self.assertEqual(store.canonical_for("binance", "BTCUSDT"), "BTC/USDT")


class DiscoveryCycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_bounded_request_cycle_resumes_cursor_without_lifetime_cap(self):
        settings = Settings(enable_binance=False, enable_delta=False, discovery_request_budget=3)
        with DiscoveryStore(":memory:") as store:
            service = DiscoveryService(settings, store, AsyncMock(), asyncio.Event())
            calls = []
            async def page(scope, number):
                calls.append((scope, number))
                return {"items": [], "observed_ts_ms": STAMP, "scope": scope, "page": number,
                        "next_page": number+1, "provider_page_limit": 10, "rejected_rows": 0}
            service.gecko.page = page
            await service.cycle()
            await service.cycle()
            self.assertEqual(calls, [("new",1),("trending",1),("new",2),("trending",2),("new",3),("trending",3)])
            self.assertFalse(store.summary()["providers"]["geckoterminal"]["exhaustive_global_coverage"])

    async def test_provider_failure_keeps_cursor_and_reports_missing_coverage(self):
        with DiscoveryStore(":memory:") as store:
            service = DiscoveryService(Settings(enable_binance=False,enable_delta=False), store, AsyncMock(), asyncio.Event())
            service.gecko.page = AsyncMock(side_effect=ValueError("Fixture malformed response"))
            await service.cycle()
            self.assertEqual(store.summary()["providers"]["geckoterminal"]["status"], "error")
            self.assertEqual(store.page()["total"], 0)
            self.assertIsNone(store.state("gecko_cursor"))

    async def test_disabled_dex_starts_no_dex_request(self):
        with DiscoveryStore(":memory:") as store:
            service = DiscoveryService(Settings(enable_binance=False,enable_delta=False,enable_dex_discovery=False), store, AsyncMock(), asyncio.Event())
            service.gecko.page = AsyncMock()
            await service.cycle()
            service.gecko.page.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
