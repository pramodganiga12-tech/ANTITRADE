"""Synthetic receipt-clock analytics; these tests are not predictive validation."""
from __future__ import annotations

from dataclasses import replace
import math
import unittest

from apex_intel.models import MarketEvent, Settings
from apex_intel.price_discovery import PriceDiscoveryEngine

STAMP = 1_800_000_000_000


def metadata(symbol="BTC/USD", quote="USD", market="spot", **extra):
    return {"symbol": symbol, "base_asset": "BTC", "quote_asset": quote, "market_type": market,
            "eligible": True, "quantity_verified": True, **extra}


def book(venue="a", symbol="BTC/USD", mid=100., received=STAMP, *, event_stamp=None, **extra):
    return MarketEvent(f"{venue}:{symbol}:book:{received}", venue, symbol, "book", event_stamp or received, received,
                       {"bids": [[mid-.01, 1]], "asks": [[mid+.01, 1]], "synchronized": True,
                        "quantity_verified": True, "event_time_verified": True, **extra})


def trade(venue="a", symbol="BTC/USD", received=STAMP, quantity=1., side="buy", **extra):
    return MarketEvent(f"{venue}:{symbol}:trade:{received}", venue, symbol, "trade", received, received,
                       {"price": 100., "quantity": quantity, "side": side, "side_verified": True,
                        "quantity_verified": True, "event_time_verified": True, **extra})


class PriceDiscoveryTests(unittest.TestCase):
    def setUp(self):
        self.settings = Settings(cross_venue_window_seconds=30, cross_venue_max_skew_ms=100, min_trades=2)
        self.engine = PriceDiscoveryEngine(self.settings)
        self.engine.set_markets("a", [metadata()])
        self.engine.set_markets("b", [metadata()])

    def test_same_quote_spot_prices_are_compared(self):
        self.engine.on_event(book("a", mid=100))
        self.engine.on_event(book("b", mid=101, received=STAMP+50))
        group = self.engine.snapshot(STAMP+100)["groups"][0]
        self.assertEqual(group["status"], "comparable")
        self.assertAlmostEqual(group["pairs"][0]["right_premium_bps"], 100)
        self.assertEqual(group["quote_asset"], "USD")

    def test_usd_usdt_and_usdc_are_never_converted_implicitly(self):
        for venue, quote in [("a", "USD"), ("b", "USDT"), ("c", "USDC")]:
            self.engine.forget(venue, "BTC/USD")
            symbol = f"BTC/{quote}"
            self.engine.set_markets(venue, [metadata(symbol, quote)])
            self.engine.on_event(book(venue, symbol))
        result = self.engine.snapshot(STAMP+1)
        self.assertEqual(len(result["groups"]), 3)
        self.assertTrue(all(group["status"] == "needs_another_fresh_venue" for group in result["groups"]))
        self.assertTrue(all(group["pairs"] == [] for group in result["groups"]))

    def test_spot_perpetual_basis_requires_same_base_and_exact_quote(self):
        self.engine.on_event(book("a"))
        self.engine.set_markets("perp", [metadata("BTC/USD:PERP", market="perpetual")])
        self.engine.on_event(book("perp", "BTC/USD:PERP", mid=102))
        self.engine.set_markets("other", [metadata("BTC/USDT:PERP", "USDT", "perpetual")])
        self.engine.on_event(book("other", "BTC/USDT:PERP", mid=103))
        basis = self.engine.snapshot(STAMP+1)["spot_perpetual_basis"]
        self.assertEqual(len(basis), 1)
        self.assertEqual(basis[0]["perpetual"], "perp|BTC/USD:PERP")
        self.assertAlmostEqual(basis[0]["perpetual_premium_bps"], 200)

    def test_missing_and_stale_books_are_explicitly_excluded(self):
        self.engine.on_event(book("a"))
        result = self.engine.snapshot(STAMP+20_000)
        self.assertEqual(result["groups"], [])
        reasons = {(row["venue"], row["reason"]) for row in result["excluded"]}
        self.assertIn(("a", "missing_or_stale_book"), reasons)
        self.assertIn(("b", "no_verified_observations"), reasons)

    def test_cross_venue_receipt_skew_excludes_older_book(self):
        self.engine.on_event(book("a"))
        self.engine.on_event(book("b", received=STAMP+1000))
        result = self.engine.snapshot(STAMP+1001)
        self.assertEqual(result["groups"][0]["status"], "needs_another_fresh_venue")
        self.assertEqual(result["groups"][0]["pairs"], [])
        self.assertIn("cross_venue_receipt_skew", [row["reason"] for row in result["excluded"]])

    def test_future_receipt_or_exchange_event_is_not_as_of_evidence(self):
        self.engine.on_event(book("a", received=STAMP+100))
        self.engine.on_event(book("b", event_stamp=STAMP+100))
        result = self.engine.snapshot(STAMP)
        self.assertEqual(result["groups"], [])
        self.assertEqual({row["reason"] for row in result["excluded"]},
                         {"missing_or_stale_book", "exchange_event_after_as_of"})

    def test_future_trade_cannot_leak_into_earlier_flow_snapshot(self):
        self.engine.on_event(book("a"))
        self.engine.on_event(trade("a", received=STAMP+1, quantity=2))
        self.engine.on_event(trade("a", received=STAMP+1000, quantity=100))
        flow = self.engine.snapshot(STAMP+100)["groups"][0]["venues"][0]["flow"]
        self.assertEqual(flow["trade_count"], 1)
        self.assertEqual(flow["buy_quote"], 200)
        self.assertEqual(flow["last_event_id"], f"a:BTC/USD:trade:{STAMP+1}")

    def test_trade_with_future_exchange_time_is_also_excluded(self):
        self.engine.on_event(book("a"))
        candidate = replace(trade("a", received=STAMP+1), event_ts_ms=STAMP+1000)
        self.engine.on_event(candidate)
        flow = self.engine.snapshot(STAMP+10)["groups"][0]["venues"][0]["flow"]
        self.assertEqual(flow["trade_count"], 0)

    def test_fixture_import_and_unverified_inputs_do_not_create_live_comparisons(self):
        self.engine.on_event(replace(book("a"), source="fixture"))
        self.engine.on_event(replace(book("b"), source="import"))
        self.assertEqual(self.engine.snapshot(STAMP)["groups"], [])
        self.engine.on_event(book("a", quantity_verified=False))
        self.assertEqual(self.engine.snapshot(STAMP)["groups"], [])

    def test_malformed_crossed_or_nonfinite_quote_input_resets(self):
        for bad in [book("a", bids=[[101, 1]], asks=[[100, 1]]),
                    trade("a", quantity=1e308, price=1e308), trade("a", side_verified=False)]:
            engine = PriceDiscoveryEngine(self.settings)
            engine.set_markets("a", [metadata()])
            engine.on_event(book("a"))
            engine.on_event(bad)
            self.assertEqual(engine.snapshot(STAMP)["groups"], [])

    def test_receipt_regression_and_long_observation_gap_reset_history(self):
        self.engine.on_event(book("a", received=STAMP+100))
        self.engine.on_event(trade("a", received=STAMP))
        self.assertEqual(self.engine.snapshot(STAMP+100)["groups"], [])
        self.engine.on_event(book("a", received=STAMP+20_000))
        self.engine.on_event(book("a", received=STAMP+40_000))
        item = self.engine._markets[("a", "BTC/USD")]
        self.assertEqual(item.since_ms, STAMP+40_000)
        self.assertEqual(len(item.prices), 1)

    def test_symbol_and_trade_memory_caps_and_aging(self):
        settings = Settings(max_symbols=1, cross_venue_window_seconds=30)
        engine = PriceDiscoveryEngine(settings)
        engine.set_markets("a", [metadata(), metadata("ETH/USD", base_asset="ETH")])
        self.assertEqual(len(engine._metadata), 1)
        engine.on_event(book("a"))
        candidate = trade("a", received=STAMP+1)
        for index in range(20_002):
            engine.on_event(replace(candidate, event_id=f"trade-{index}"))
        item = engine._markets[("a", "BTC/USD")]
        self.assertEqual(len(item.trades), 20_000)
        self.assertGreater(item.overflow_until_ms, STAMP)
        engine.snapshot(STAMP+31_000)
        self.assertEqual(len(item.trades), 0)
        engine.forget("a", "BTC/USD")
        self.assertEqual(engine._metadata, {})

    def test_flow_agreement_and_migration_use_normalized_quote_volume(self):
        for second in range(31):
            stamp = STAMP+second*1000
            for venue in ["a", "b"]:
                self.engine.on_event(book(venue, received=stamp))
                quantity = (1 if venue == "a" else 3) if second < 15 else (3 if venue == "a" else 1)
                self.engine.on_event(trade(venue, received=stamp, quantity=quantity))
        group = self.engine.snapshot(STAMP+30_000)["groups"][0]
        self.assertEqual(group["flow_agreement_fraction"], 1.0)
        migration = {row["market"]: row for row in group["volume_migration"]}
        self.assertAlmostEqual(migration["a|BTC/USD"]["early_share"], .25)
        self.assertAlmostEqual(migration["a|BTC/USD"]["late_share"], .75)
        self.assertEqual(group["flow_eligible_venues"], 2)

    def test_quality_resets_comparison_and_metadata_change_resets_history(self):
        self.engine.on_event(book("a"))
        self.engine.set_markets("a", [metadata(quote="USDT")])
        self.assertEqual(self.engine.snapshot(STAMP)["groups"], [])
        self.engine.on_event(book("a"))
        self.engine.on_event(MarketEvent("fault", "a", "*", "quality", STAMP, STAMP,
                                        {"code": "DISCONNECTED", "severity": "error"}))
        self.assertEqual(self.engine.snapshot(STAMP)["groups"], [])


class ReceiptLeadLagTests(unittest.TestCase):
    def setUp(self):
        self.engine = PriceDiscoveryEngine(Settings(cross_venue_window_seconds=120, cross_venue_max_skew_ms=100))
        self.engine.set_markets("a", [metadata()])
        self.engine.set_markets("b", [metadata()])

    def test_known_synthetic_one_second_shift_is_descriptive_and_all_points_available(self):
        prices = [100.]
        for second in range(1, 65):
            prices.append(prices[-1] * math.exp(.001*math.sin(second*1.13)+.0003*math.cos(second*second*.17)))
        for second, price in enumerate(prices):
            self.engine.on_event(book("a", mid=price, received=STAMP+second*1000+10))
            self.engine.on_event(book("b", mid=prices[max(0, second-1)], received=STAMP+second*1000+20))
        pair = self.engine.snapshot(STAMP+64_000+30)["groups"][0]["pairs"][0]
        lead = pair["lead_lag"]
        self.assertEqual(lead["status"], "descriptive_only")
        self.assertEqual(lead["best_observed"]["lag_seconds"], 1)
        self.assertAlmostEqual(lead["best_observed"]["correlation"], 1)
        self.assertFalse(lead["causality_established"])
        self.assertFalse(self.engine.snapshot(STAMP+64_000+30)["probabilities_calibrated"])

    def test_missing_seconds_are_not_interpolated_into_returns(self):
        for second in range(0, 120, 2):
            for venue in ["a", "b"]:
                self.engine.on_event(book(venue, mid=100+.2*math.sin(second), received=STAMP+second*1000))
        pair = self.engine.snapshot(STAMP+118_000)["groups"][0]["pairs"][0]
        self.assertEqual(pair["lead_lag"]["candidates"], [])
        self.assertEqual(pair["lead_lag"]["status"], "insufficient_variation_or_pairs")

    def test_both_return_endpoints_must_meet_receipt_skew_limit(self):
        for second in range(64):
            price = 100+.2*math.sin(second)
            self.engine.on_event(book("a", mid=price, received=STAMP+second*1000+100))
            self.engine.on_event(book("b", mid=price, received=STAMP+second*1000+(900 if second % 2 == 0 else 100)))
        pair = self.engine.snapshot(STAMP+63_000+100)["groups"][0]["pairs"][0]
        self.assertEqual(pair["lead_lag"]["candidates"], [])

    def test_price_sample_storage_is_bounded_by_time_and_second_coalescing(self):
        for second in range(250):
            for offset in [1, 2, 3]:
                self.engine.on_event(book("a", received=STAMP+second*1000+offset))
        item = self.engine._markets[("a", "BTC/USD")]
        self.assertLessEqual(len(item.prices), 122)
        self.assertEqual(item.prices[-1][1], STAMP+249_000+3)


if __name__ == "__main__":
    unittest.main()
