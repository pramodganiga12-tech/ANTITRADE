"""Synthetic visible-depth and execution-cost checks; no real strategy trials."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from decimal import Decimal, localcontext
import unittest

from apex_intel.microstructure import MicrostructureEngine, displayed_impact, known_levels
from apex_intel.models import MarketEvent, Settings
from apex_intel.orderbook import OrderBookEngine

STAMP = 1_800_000_000_000


def depth(stamp=STAMP, **extra):
    return {"venue": "test", "symbol": "BTC/USD", "valid": True, "synchronized": True,
            "quantity_verified": True, "quantity_unit": "base", "epoch_id": "a", "source": "live",
            "bids": [["99.90", "2"], ["99.80", "3"]], "asks": [["100.10", "1"], ["100.20", "3"]],
            "last_received_ts_ms": stamp, "bid_levels": 2, "ask_levels": 2,
            "known_bid_price_floor": None, "known_ask_price_ceiling": None,
            "full_depth_known": True, "depth_coverage": "exchange_full_snapshot_plus_updates",
            "continuity_verified": True, "gap_detection": "exchange_sequence",
            "base_asset": "BTC", "quote_asset": "USD", "market_type": "spot",
            "snapshot_event_id": "snapshot-a", "current_event_id": f"delta:{stamp}", "sequence": stamp,
            **extra}


def projection(stamp=STAMP, *, venue="test", symbol="BTC/USD", **extra):
    return MarketEvent(f"projection:{venue}:{symbol}:{stamp}", venue, symbol, "book", stamp, stamp,
                       {"reconstruction": True, "epoch_id": "a", "quantity_verified": True,
                        "synchronized": True, "source_event_ids": ["snapshot-a", f"delta:{stamp}"], **extra})


def trade(stamp=STAMP, quantity=1., side="buy", **extra):
    return MarketEvent(f"trade:{stamp}", "test", "BTC/USD", "trade", stamp, stamp,
                       {"price": 100., "quantity": quantity, "side": side, "side_verified": True,
                        "quantity_verified": True, **extra})


def changes(**extra):
    return {"bid_added_base": "1", "bid_reduced_base": "2", "ask_added_base": "3", "ask_reduced_base": "4", **extra}


def observe(engine, stamp=STAMP, *, event=None, book=None):
    engine.on_event(event or projection(stamp), lambda venue, symbol: book or depth(stamp))


class DisplayedImpactTests(unittest.TestCase):
    def impact(self, book=None, **extra):
        return displayed_impact(book or depth(), side=extra.pop("side", "buy"),
                                quantity_base=extra.pop("quantity_base", "2"), timestamp=extra.pop("timestamp", STAMP),
                                stale_after_ms=15_000, **extra)

    def test_buy_sweep_vwap_and_fee_use_available_levels(self):
        result = self.impact(fee_bps="10")
        self.assertEqual(result["status"], "covered_by_displayed_depth")
        self.assertEqual(Decimal(result["filled_base"]), 2)
        self.assertEqual(Decimal(result["quote_notional"]), Decimal("200.30"))
        self.assertEqual(Decimal(result["displayed_vwap"]), Decimal("100.15"))
        self.assertEqual(Decimal(result["fee_quote"]), Decimal(".20030"))
        self.assertEqual(Decimal(result["cost_including_fee_bps"]), 25)
        self.assertEqual(result["levels_used"], 2)
        self.assertFalse(result["orders_submitted"])
        self.assertEqual(result["evidence_event_ids"], ["snapshot-a", f"delta:{STAMP}"])

    def test_sell_sweep_uses_bids_and_positive_cost_sign(self):
        result = self.impact(side="sell", quantity_base="3")
        self.assertEqual(Decimal(result["quote_notional"]), Decimal("299.60"))
        self.assertGreater(Decimal(result["cost_from_mid_bps"]), 0)
        self.assertEqual(Decimal(result["worst_displayed_price"]), Decimal("99.80"))

    def test_unknown_depth_is_never_filled_or_extrapolated(self):
        book = depth(full_depth_known=False, known_bid_price_floor="99.90", known_ask_price_ceiling="100.10")
        result = self.impact(book, quantity_base="10")
        self.assertEqual(result["status"], "partial_known_depth")
        self.assertEqual(Decimal(result["filled_base"]), 1)
        self.assertEqual(Decimal(result["unfilled_base"]), 9)
        self.assertEqual(Decimal(result["quote_notional"]), Decimal("100.10"))
        self.assertEqual(result["levels_used"], 1)

    def test_participation_limits_each_displayed_level(self):
        result = self.impact(quantity_base="3", participation=".5")
        self.assertEqual(Decimal(result["filled_base"]), 2)
        self.assertEqual(Decimal(result["unfilled_base"]), 1)
        self.assertEqual(Decimal(result["quote_notional"]), Decimal("200.35"))

    def test_stale_future_invalid_units_or_crossed_books_fail_closed(self):
        cases = [depth(stamp=STAMP-20_000), depth(stamp=STAMP+1), depth(valid=False),
                 depth(quantity_verified=False), depth(bids=[["101", "1"]]), depth(asks=[])]
        for book in cases:
            with self.subTest(book=book), self.assertRaises(ValueError):
                self.impact(book)

    def test_invalid_participation_fee_quantities_and_sides_are_rejected(self):
        for kwargs in [{"participation": 2}, {"participation": 0}, {"participation": True}, {"fee_bps": -1},
                       {"fee_bps": 1001}, {"quantity_base": "NaN"}, {"quantity_base": 0}, {"side": "hold"}]:
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.impact(**kwargs)

    def test_duplicate_decimal_prices_do_not_double_count_depth(self):
        book = depth(asks=[["100.10", "1"], ["100.1", "2"]])
        with self.assertRaises(ValueError):
            self.impact(book)
        with self.assertRaises(ValueError):
            known_levels(depth(), "other")

    def test_contract_and_quote_notional_conversion_are_applied_once(self):
        for multiplier, conversion, bids, asks, expected in [
            (".001", "base", [["100", "2000"]], [["125", "1000"]], "1"),
            ("1", "quote_to_base_at_level_price", [["100", "200"]], [["125", "250"]], "2")]:
            engine = OrderBookEngine(Settings())
            raw = MarketEvent("native-snapshot", "test", "BTC/USD", "book_snapshot", STAMP, STAMP,
                              {"action": "snapshot", "sequence_policy": "next", "sequence": 1,
                               "epoch_id": "native", "bids": bids, "asks": asks,
                               "quantity_verified": True, "quantity_multiplier": multiplier,
                               "quantity_conversion": conversion, "snapshot_complete": True,
                               "snapshot_depth_limit": None, "event_time_verified": True})
            self.assertEqual(engine.on_event(raw)[0].kind, "book")
            result = self.impact(engine.levels("test", "BTC/USD"), quantity_base="10")
            self.assertEqual(Decimal(result["filled_base"]), Decimal(expected))


class MicrostructureMeasurementTests(unittest.TestCase):
    def setUp(self):
        self.settings = Settings(liquidity_window_seconds=30, microstructure_sample_ms=1000,
                                 microstructure_history_samples=3)
        self.engine = MicrostructureEngine(self.settings)

    def test_depth_bands_use_verified_base_quantity_and_quote_notional(self):
        observe(self.engine)
        result = self.engine.snapshot(STAMP)[0]
        band = result["bands"][1]
        self.assertEqual(band["distance_bps"], 25)
        self.assertEqual(band["bid_base"], 5)
        self.assertEqual(band["ask_base"], 4)
        self.assertAlmostEqual(band["bid_quote"], 499.2)
        self.assertAlmostEqual(band["ask_quote"], 400.7)
        self.assertTrue(band["bid_band_complete"])
        self.assertEqual(result["quote_asset"], "USD")
        self.assertFalse(result["displayed_capacity_50bps"]["sustainable_strategy_capacity_estimated"])

    def test_internal_decimal_measurement_matches_full_string_depth_band_by_band(self):
        for multiplier, conversion in [("1", "base"), (".001", "base"), ("1", "quote_to_base_at_level_price")]:
            with self.subTest(multiplier=multiplier, conversion=conversion):
                books = OrderBookEngine(Settings())
                native = MarketEvent("snapshot", "test", "BTC/USD", "book_snapshot", STAMP, STAMP,
                    {"epoch_id": "a", "action": "snapshot", "sequence_policy": "next", "sequence": 1,
                     "bids": [["99.90", "2"], ["99.80", "3"], ["99.50", "7"], ["98", "9"]],
                     "asks": [["100.10", "1"], ["100.20", "3"], ["100.50", "5"], ["102", "8"]],
                     "snapshot_complete": True, "snapshot_depth_limit": None, "quantity_verified": True,
                     "quantity_multiplier": multiplier, "quantity_conversion": conversion, "event_time_verified": True})
                projected = books.on_event(native)[0]
                full, fast = MicrostructureEngine(self.settings), MicrostructureEngine(self.settings)
                full.on_event(projected, books.levels)
                fast.on_event(projected, books.measurement_depth)
                a, b = full.snapshot(STAMP)[0], fast.snapshot(STAMP)[0]
                for key in ("bands", "mid", "spread_bps", "displayed_capacity_50bps", "depth_change"):
                    self.assertEqual(a[key], b[key])

    def test_measurement_band_boundaries_and_wide_spread_remain_honest(self):
        book = depth(validated_decimal_depth=True, measurement_distance_bps=25,
                     bids=[(Decimal("99.9"), Decimal(2))], asks=[(Decimal("100.1"), Decimal(3))])
        observe(self.engine, book=book)
        bands = self.engine.snapshot(STAMP)[0]["bands"]
        self.assertTrue(bands[1]["bid_band_complete"])
        self.assertFalse(bands[2]["bid_band_complete"])
        self.assertFalse(bands[3]["ask_band_complete"])
        wide = MicrostructureEngine(self.settings)
        observe(wide, book=depth(validated_decimal_depth=True, measurement_distance_bps=100,
            bids=[(Decimal(90), Decimal(2))], asks=[(Decimal(110), Decimal(3))]))
        result = wide.snapshot(STAMP)[0]
        self.assertEqual(result["mid"], 100)
        self.assertTrue(all(row["bid_base"] == row["ask_base"] == 0 for row in result["bands"]))

    def test_decimal_measurement_marker_does_not_accept_malformed_values(self):
        for rows in [[(Decimal("NaN"), Decimal(1))], [(Decimal(99), Decimal(-1))],
                     [(Decimal(99), Decimal(1)), (Decimal(99), Decimal(2))], [(99.0, Decimal(1))]]:
            engine = MicrostructureEngine(self.settings)
            observe(engine, book=depth(validated_decimal_depth=True, bids=rows,
                                      asks=[(Decimal(101), Decimal(1))]))
            self.assertEqual(engine.snapshot(STAMP), [])

    def test_boundary_adjacent_native_prices_use_exact_membership_in_both_views(self):
        # Dividing these prices by mid can round their distance to exactly100bps
        # under 28 or even80 significant digits. They remain outside the band.
        for digits, precision in ((29, 28), (90, 28), (90, 8)):
            with self.subTest(digits=digits, precision=precision), localcontext() as context:
                context.prec = precision
                below, above = "98."+"9"*digits, "101."+"0"*(digits-1)+"1"
                books = OrderBookEngine(Settings())
                raw = MarketEvent("precise-band", "test", "BTC/USD", "book_snapshot", STAMP, STAMP,
                    {"epoch_id": "a", "action": "snapshot", "sequence_policy": "next", "sequence": 1,
                     "bids": [["99.9", "1"], ["99", "3"], [below, "2"]],
                     "asks": [["100.1", "1"], ["101", "4"], [above, "2"]],
                     "snapshot_complete": True, "snapshot_depth_limit": None, "quantity_verified": True,
                     "quantity_multiplier": "1", "quantity_conversion": "base", "event_time_verified": True})
                # Float compatibility views cannot contain the adjacent99/101
                # boundaries simultaneously. Keep the legacy view to bestquote;
                # full Decimal measurement/replay state still retains alllevels.
                books.projection_depth = 1
                projected = books.on_event(raw)[0]
                self.assertEqual(projected.kind, "book")
                full, fast = MicrostructureEngine(self.settings), MicrostructureEngine(self.settings)
                full.on_event(projected, books.levels)
                fast.on_event(projected, books.measurement_depth)
                a, b = full.snapshot(STAMP)[0], fast.snapshot(STAMP)[0]
                self.assertEqual(a["bands"], b["bands"])
                outer = a["bands"][-1]
                self.assertEqual(outer["bid_base"], 4)
                self.assertEqual(outer["ask_base"], 5)
                self.assertEqual((outer["bid_levels"], outer["ask_levels"]), (2, 2))

    def test_incomplete_band_does_not_support_depth_fragility_comparison(self):
        bounded = depth(full_depth_known=False, known_bid_price_floor="99.90", known_ask_price_ceiling="100.10")
        observe(self.engine, book=bounded)
        second = deepcopy(bounded)
        second["last_received_ts_ms"] = STAMP+1000
        second["bids"][0][1] = "1"
        observe(self.engine, STAMP+1000, book=second)
        result = self.engine.snapshot(STAMP+1000)[0]
        self.assertFalse(result["bands"][1]["bid_band_complete"])
        self.assertIsNone(result["depth_change"]["bid_depth_drop_fraction"])

    def test_depth_drop_and_centroid_migration_require_comparable_complete_samples(self):
        observe(self.engine)
        second = depth(STAMP+1000, bids=[["99.90", "1"], ["99.80", "1.5"]])
        observe(self.engine, STAMP+1000, book=second)
        result = self.engine.snapshot(STAMP+1000)[0]
        self.assertAlmostEqual(result["depth_change"]["bid_depth_drop_fraction"], .5)
        self.assertAlmostEqual(result["depth_change"]["bid_distance_migration_bps"], 0)
        self.assertEqual(result["comparison_interval_ms"], 1000)

    def test_executed_trades_and_visible_reductions_are_not_called_cancellations(self):
        observe(self.engine, event=projection(book_change_summary=changes()))
        self.engine.on_event(trade(STAMP+1, quantity=2), lambda *_: depth())
        self.engine.on_event(trade(STAMP+2, quantity=3, side="sell"), lambda *_: depth())
        flow = self.engine.snapshot(STAMP+2)[0]["flow_accounting"]
        self.assertEqual(flow["executed_buy_base"], 2)
        self.assertEqual(flow["executed_sell_base"], 3)
        self.assertEqual(flow["ask_reduced_base"], 4)
        self.assertIsNone(flow["cancelled_base"])
        self.assertIsNone(flow["executed_to_cancelled_ratio"])
        self.assertIn("do not subtract", flow["attribution"])

    def test_sampling_keeps_all_verified_delta_summaries_but_caps_history(self):
        for offset in [0, 100, 200, 1000, 2000, 3000, 4000]:
            observe(self.engine, STAMP+offset, event=projection(STAMP+offset, book_change_summary=changes()))
        result = self.engine.snapshot(STAMP+4000)[0]
        self.assertEqual(len(result["history"]), 3)
        self.assertEqual(result["flow_accounting"]["observed_updates"], 7)
        self.assertEqual(result["flow_accounting"]["bid_added_base"], 7)

    def test_future_trade_and_throttled_future_change_do_not_leak_as_of(self):
        observe(self.engine)
        self.engine.on_event(trade(STAMP+100, quantity=99), lambda *_: depth())
        future_change = replace(projection(STAMP+101, book_change_summary=changes()), event_ts_ms=STAMP+1000)
        observe(self.engine, STAMP+101, event=future_change)
        flow = self.engine.snapshot(STAMP+50)[0]["flow_accounting"]
        self.assertEqual(flow["observed_trades"], 0)
        self.assertEqual(flow["observed_updates"], 0)
        self.assertEqual(flow["executed_buy_base"], 0)
        flow = self.engine.snapshot(STAMP+150)[0]["flow_accounting"]
        self.assertEqual(flow["observed_trades"], 1)
        self.assertEqual(flow["observed_updates"], 0)

    def test_future_book_cannot_be_returned_at_earlier_as_of_time(self):
        observe(self.engine, STAMP+100)
        self.assertEqual(self.engine.snapshot(STAMP), [])
        other = MicrostructureEngine(self.settings)
        observe(other, event=replace(projection(), event_ts_ms=STAMP+100))
        self.assertEqual(other.snapshot(STAMP), [])

    def test_future_or_wrong_epoch_depth_callback_cannot_backfill_old_projection(self):
        for invalid in [depth(STAMP+1), depth(STAMP-20_000), depth(epoch_id="other")]:
            engine = MicrostructureEngine(self.settings)
            observe(engine, book=invalid)
            self.assertEqual(engine.snapshot(STAMP), [])

    def test_receipt_regression_and_observation_gap_clear_old_flow(self):
        observe(self.engine, STAMP+1000)
        self.engine.on_event(trade(STAMP, quantity=3), lambda *_: depth())
        self.assertEqual(self.engine.snapshot(STAMP+1000), [])
        observe(self.engine, STAMP+2000)
        self.engine.on_event(trade(STAMP+2001), lambda *_: depth())
        observe(self.engine, STAMP+30_000)
        result = self.engine.snapshot(STAMP+30_000)[0]
        self.assertEqual(result["flow_accounting"]["observed_trades"], 0)
        self.assertFalse(result["flow_accounting"]["full_window_observed"])
        self.assertEqual(len(result["history"]), 1)

    def test_epoch_change_clears_prior_flow_and_history(self):
        observe(self.engine)
        self.engine.on_event(trade(STAMP+1), lambda *_: depth())
        observe(self.engine, STAMP+1000, event=projection(STAMP+1000, epoch_id="new"),
                book=depth(STAMP+1000, epoch_id="new"))
        result = self.engine.snapshot(STAMP+1000)[0]
        self.assertEqual(result["epoch_id"], "new")
        self.assertEqual(result["flow_accounting"]["observed_trades"], 0)
        self.assertEqual(len(result["history"]), 1)

    def test_stale_depth_cannot_claim_a_full_current_window(self):
        for second in range(0, 31, 5):
            observe(self.engine, STAMP+second*1000)
        self.assertTrue(self.engine.snapshot(STAMP+30_000)[0]["flow_accounting"]["full_window_observed"])
        stale = self.engine.snapshot(STAMP+50_000)[0]
        self.assertEqual(stale["status"], "stale")
        self.assertFalse(stale["flow_accounting"]["full_window_observed"])
        aged = self.engine.snapshot(STAMP+100_000)[0]
        self.assertEqual(aged["history"], [])

    def test_unverified_or_nonlive_events_do_not_consume_market_cap(self):
        engine = MicrostructureEngine(Settings(max_symbols=1))
        for invalid in [replace(projection(), source="fixture"), replace(projection(), source="import"),
                        projection(reconstruction=False), trade(side_verified=False)]:
            engine.on_event(invalid, lambda *_: depth())
        self.assertEqual(engine._markets, {})
        observe(engine)
        engine.on_event(projection(venue="another"), lambda *_: depth())
        self.assertEqual(len(engine._markets), 1)

    def test_malformed_size_change_summary_cannot_poison_statistics(self):
        for invalid in [changes(bid_added_base="NaN"), changes(ask_reduced_base="-1"), {"other": "1"}, [1, 2]]:
            engine = MicrostructureEngine(self.settings)
            observe(engine, event=projection(book_change_summary=invalid))
            self.assertEqual(engine.snapshot(STAMP), [])

    def test_quality_resets_and_forget_release_resources(self):
        observe(self.engine)
        fault = MarketEvent("fault", "test", "*", "quality", STAMP, STAMP,
                            {"code": "DISCONNECTED", "severity": "error"})
        self.engine.on_event(fault, lambda *_: depth())
        self.assertEqual(self.engine.snapshot(STAMP), [])
        observe(self.engine)
        self.engine.forget("test", "BTC/USD")
        self.assertEqual(self.engine._markets, {})

    def test_trade_buffer_overflow_is_explicit_and_ages_out(self):
        observe(self.engine)
        candidate = trade(STAMP+1)
        for index in range(20_002):
            self.engine.on_event(replace(candidate, event_id=f"trade-{index}"), lambda *_: depth())
        result = self.engine.snapshot(STAMP+1)[0]
        self.assertEqual(result["flow_accounting"]["observed_trades"], 20_000)
        self.assertTrue(result["flow_accounting"]["buffer_exhausted"])
        self.assertFalse(result["flow_accounting"]["full_window_observed"])
        result = self.engine.snapshot(STAMP+31_000)[0]
        self.assertEqual(result["flow_accounting"]["observed_trades"], 0)
        self.assertFalse(result["flow_accounting"]["buffer_exhausted"])


if __name__ == "__main__":
    unittest.main()
