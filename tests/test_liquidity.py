"""Synthetic in-memory protocol fixtures, never performance or live-market claims.

Helpers deliberately instantiate the live *contract* in unit tests so its strict
source gate can be exercised. No fixture is installed in a production collector.
"""
from dataclasses import replace
import json
import unittest
from unittest.mock import patch

from apex_intel.intelligence import IntelligenceEngine, STATES
from apex_intel.liquidity import LiquidityEngine, LiquidityParameters
from apex_intel.models import MarketEvent, Settings
from apex_intel.paper import PaperEngine

BASE = 1_700_000_000_000


def stamp(second):
    return BASE + round(second * 1000)


def trade(identity, second, price=100.0, quantity=1.0, side="sell", **payload):
    return MarketEvent(f"t:{identity}", "binance", "BTC/USDT", "trade", stamp(second), stamp(second),
        {"price": price, "quantity": quantity, "quote_quantity": price * quantity, "side": side,
         "quantity_verified": True, "side_verified": True, "event_time_verified": True, **payload})


def book(identity, second, quantity=10.0, bid=99.99, ask=100.01, **payload):
    return MarketEvent(f"b:{identity}", "binance", "BTC/USDT", "book", stamp(second), stamp(second),
        {"bids": [[bid, quantity]], "asks": [[ask, 10.0]], "sequence": round(second * 1000),
         "quantity_verified": True, "synchronized": True, "scope": "top_20_snapshot",
         "event_time_verified": False, "timestamp_source": "receive_only",
         "exchange_timestamp_available": False, "sequence_contiguous": False, **payload})


def oi(identity, second, value=100, price=100, **payload):
    return MarketEvent(f"oi:{identity}", "delta", "BTC/USD:PERP", "ticker", stamp(second), stamp(second),
        {"channel": "ticker", "open_interest": value, "open_interest_base": value,
         "open_interest_unit": "base", "quantity_verified": True,
         "event_time_verified": True, "mark_price": price, **payload})


class LiquidityTests(unittest.TestCase):
    def setUp(self):
        self.settings = Settings(liquidity_window_seconds=6, liquidity_alert_cooldown_seconds=12,
            min_trades=3, stale_after_ms=5000, min_window_seconds=2, feature_window_seconds=5,
            baseline_window_seconds=20)
        self.engine = LiquidityEngine(self.settings)
        self.events = []

    def push(self, event, engine=None):
        self.events.append(event)
        return (engine or self.engine).on_event(event)

    def feed(self, second, quantity=1, price=100, side="sell", engine=None, **book_values):
        result = self.push(book(str(second), second, bid=price - .01, ask=price + .01, **book_values), engine)
        return result + self.push(trade(str(second), second, price, quantity, side), engine)

    def warm(self, engine=None, growth=True, **book_values):
        emitted = []
        for second in range(13):
            emitted.extend(self.feed(second, quantity=3 if growth and second >= 6 else 1,
                                     engine=engine, **book_values))
        return emitted

    def row(self, second, engine=None):
        return (engine or self.engine).snapshot(stamp(second))[0]

    def test_live_source_gate_excludes_fixtures_imports_and_quality_faults(self):
        for source in ("fixture", "import"):
            self.assertEqual(self.push(replace(trade(source, 0), source=source)), [])
        self.assertEqual(self.engine.snapshot(BASE), [])
        self.warm()
        fault = MarketEvent("fake-fault", "binance", "*", "quality", stamp(13), stamp(13),
                            {"severity": "error", "code": "DISCONNECTED"}, source="fixture")
        self.assertEqual(self.push(fault), [])
        self.assertEqual(self.row(13)["quality"], "healthy")

    def test_two_full_windows_and_executed_activity_required(self):
        self.assertEqual(self.engine.snapshot(BASE), [])
        for second in range(12):
            self.feed(second)
        row = self.row(11)
        self.assertEqual(row["quality"], "warming_up")
        self.assertIn("two_window_warmup", row["blockers"])
        self.assertEqual(row["hypotheses"], [])
        self.assertIsNone(row["probability"])
        self.assertIsNone(row["metrics"]["book_transport_lag_ms"])
        self.assertIn("local receive time", " ".join(row["unavailable"]))

    def test_pre_accumulation_precedes_legacy_executed_buying_stage(self):
        legacy = IntelligenceEngine(self.settings)
        signals = self.warm()
        legacy_signals = []
        for event in self.events:
            legacy_signals.extend(legacy.on_event(event))
        kinds = {signal["state"] for signal in signals}
        self.assertIn("PRE_ACCUMULATION_WATCH", kinds)
        self.assertIn("ABSORPTION_PERSISTENCE", kinds)
        self.assertNotIn("ACCUMULATION_WATCH", {signal["state"] for signal in legacy_signals})
        self.assertEqual(legacy.snapshot(stamp(12))[0]["state"], "RADAR")
        self.assertEqual(STATES, ("RADAR", "ACCUMULATION_WATCH", "PRE_BREAKOUT", "BREAKOUT_CONFIRMED",
            "MOMENTUM_EXPANSION", "DISTRIBUTION_WARNING", "INVALIDATED"))
        row = self.row(12)
        self.assertEqual(row["quality"], "healthy")
        self.assertEqual(row["metrics"]["absorption_buckets"], 3)
        self.assertGreater(row["metrics"]["relative_quote_volume"], 1.5)
        self.assertTrue(row["facts"] and row["inferences"] and row["unavailable"])
        self.assertIn("unproven", " ".join(row["inferences"]))

    def test_depth_alone_and_buying_do_not_mean_pre_accumulation(self):
        for second in range(15):
            self.push(book(second, second))
        self.assertFalse(self.row(14)["hypotheses"])
        engine = LiquidityEngine(self.settings)
        signals = []
        for second in range(13):
            signals.extend(self.feed(second, 3 if second >= 6 else 1, side="buy", engine=engine))
        self.assertNotIn("PRE_ACCUMULATION_WATCH", {signal["state"] for signal in signals})

    def test_frequency_anomaly_uses_preceding_equal_duration_window(self):
        for second in range(13):
            self.feed(second, quantity=1 if second < 6 else .1)
            if second >= 6 and second < 12:
                self.push(trade(f"extra:{second}", second + .2, quantity=.1))
        metrics = self.row(12)["metrics"]
        self.assertEqual(metrics["baseline_trade_count"], 6)
        self.assertEqual(metrics["trade_count"], 13)
        self.assertAlmostEqual(metrics["relative_trade_frequency"], 13 / 6)
        self.assertLess(metrics["relative_quote_volume"], 1)
        self.assertIn("PRE_ACCUMULATION_WATCH", {value["kind"] for value in self.row(12)["hypotheses"]})

    def test_large_print_is_relative_to_previous_median_and_no_whale_identity(self):
        self.warm(growth=False)
        signals = self.push(trade("large", 13, quantity=10, side="buy"))
        alert = next(signal for signal in signals if signal["state"] == "LARGE_EXECUTED_PRINT")
        self.assertEqual(alert["metrics"]["large_print_median_multiple"], 10)
        self.assertEqual(alert["metrics"]["large_print_side"], "buy")
        self.assertIn("t:large", alert["evidence_event_ids"])
        self.assertIn("identity", " ".join(alert["unavailable"]))
        self.assertIsNone(alert["probability"])

    def test_signal_contract_full_evidence_and_no_paper_entry(self):
        alerts = self.warm()
        paper = PaperEngine(self.settings)
        for alert in alerts:
            paper.on_signal(alert)
            self.assertEqual(alert["channel"], "liquidity")
            self.assertTrue(alert["hypothesis"])
            self.assertIsNone(alert["probability"])
            self.assertGreater(alert["expires_ts_ms"], alert["created_ts_ms"])
            self.assertNotIn(alert["state"], {"BREAKOUT_CONFIRMED", "INVALIDATED", "DISTRIBUTION_WARNING"})
            self.assertEqual(len(alert["evidence_event_ids"]), len(set(alert["evidence_event_ids"])))
            self.assertLessEqual(set(alert["evidence_event_ids"]), {event.event_id for event in self.events})
            self.assertIn("t:0", alert["evidence_event_ids"])
            json.dumps(alert, allow_nan=False)
        self.assertEqual(paper.pending, {})
        self.assertEqual(paper.positions, {})

    def test_expiry_is_visible_without_further_market_events(self):
        alerts = self.warm()
        initial = next(value for value in alerts if value["state"] == "PRE_ACCUMULATION_WATCH")
        expiry = initial["expires_ts_ms"]
        row = self.engine.snapshot(expiry)[0]
        self.assertEqual(row["state"], "OBSERVING")
        self.assertEqual(row["active_hypothesis_count"], 0)
        self.assertTrue(all(not value["active"] and value["status"] == "expired" for value in row["hypotheses"]))
        next_alerts = self.push(book("after-expiry", 18))
        ended = [value for value in next_alerts if value["state"] == "HYPOTHESIS_EXPIRED"]
        self.assertTrue(ended)
        self.assertEqual(ended[0]["expires_ts_ms"], expiry)
        self.assertIn(initial["id"], [value["original_signal_id"] for value in ended])

    def test_evidence_ages_without_extending_fixed_lifetime(self):
        self.warm()
        first = self.row(12)["hypotheses"]
        aged = self.row(15.5)["hypotheses"]
        for before, after in zip(first, aged):
            self.assertEqual(before["expires_ts_ms"], after["expires_ts_ms"])
            self.assertLess(after["remaining_ms"], before["remaining_ms"])
            if after["active"]:
                self.assertEqual(after["evidence_freshness"], "aging")
                self.assertEqual(after["confidence"], "limited")

    def test_falling_price_invalidates_absorption_and_observes_supply(self):
        self.warm()
        alerts = self.feed(13, quantity=20, price=99)
        self.assertIn("SUPPLY_PRESSURE_WATCH", {value["state"] for value in alerts})
        invalidated = [value for value in alerts if value["state"] == "HYPOTHESIS_INVALIDATED"]
        self.assertIn("PRE_ACCUMULATION_WATCH", {value["hypothesis_kind"] for value in invalidated})
        self.assertNotIn("PRE_ACCUMULATION_WATCH", {value["kind"] for value in self.row(13)["hypotheses"] if value["active"]})

    def cycle(self, second, *, side="sell", price=99.99):
        self.push(book(f"before:{second}", second, quantity=10))
        self.push(trade(f"execution:{second}", second + .1, price=price, quantity=2, side=side))
        self.push(book(f"depleted:{second}", second + .2, quantity=7))
        return self.push(book(f"recovered:{second}", second + .3, quantity=10))

    def test_repeated_same_price_replenishment_requires_actual_sell_pairs(self):
        self.warm()
        self.cycle(13)
        self.cycle(14)
        signals = self.push(book("evaluation", 15))
        alert = next(value for value in signals if value["state"] == "BID_REPLENISHMENT_WATCH")
        self.assertEqual(alert["metrics"]["replenishment_count"], 2)
        for identity in ("b:before:13", "t:execution:13", "b:depleted:13", "b:recovered:13",
                         "b:before:14", "t:execution:14", "b:depleted:14", "b:recovered:14"):
            self.assertIn(identity, alert["evidence_event_ids"])
        self.assertIn("inferred", " ".join(alert["inferences"]))
        self.assertIn("iceberg", " ".join(alert["unavailable"]))

    def test_repeated_unchanged_snapshots_do_not_repeat_replenishment(self):
        self.warm()
        self.cycle(13)
        for offset in (.4, .5, .6, .7):
            self.push(book(f"same:{offset}", 13 + offset, sequence=13_300))
        self.push(book("new-sequence-same-depth", 14))
        metrics = self.row(14)["metrics"]
        self.assertEqual(metrics["replenishment_count"], 1)
        self.assertEqual(metrics["replenishment_total_count"], 1)

    def test_wrong_side_or_different_price_cannot_support_replenishment(self):
        for side, price in (("buy", 99.99), ("sell", 100)):
            self.engine = LiquidityEngine(self.settings)
            self.warm()
            self.cycle(13, side=side, price=price)
            self.cycle(14, side=side, price=price)
            self.assertEqual(self.row(14.3)["metrics"]["replenishment_count"], 0)

    def test_exchange_timestamps_cannot_pair_a_prior_execution_with_later_book(self):
        self.warm()
        self.push(book("before", 13, event_time_verified=True, exchange_timestamp_available=True, timestamp_source="exchange_publish"))
        earlier = replace(trade("earlier-execution", 13.1, price=99.99, quantity=2), event_ts_ms=stamp(12.5))
        self.push(earlier)
        self.push(book("depleted", 13.2, quantity=7, event_time_verified=True, exchange_timestamp_available=True, timestamp_source="exchange_publish"))
        self.push(book("recovered", 13.3, event_time_verified=True, exchange_timestamp_available=True, timestamp_source="exchange_publish"))
        self.assertEqual(self.row(13.3)["metrics"]["replenishment_count"], 0)

    def test_boundary_movement_is_not_cancellation_or_migration(self):
        self.warm(growth=False)
        signals = self.push(book("boundary", 13, bid=99.8, ask=99.82))
        row = self.row(13)
        self.assertEqual(row["metrics"]["bid_levels_no_longer_visible"], 1)
        self.assertIsNone(row["metrics"]["common_bid_depth_change"])
        self.assertIsNone(row["metrics"]["bid_centroid_move_bps"])
        self.assertNotIn("LIQUIDITY_MIGRATION_WATCH", {value["state"] for value in signals})
        self.assertIn("boundary", " ".join(row["unavailable"]))
        self.assertIn("cannot establish cancellation", " ".join(row["limitations"]))

    def test_comparable_depth_drop_and_spread_widening_are_observed(self):
        self.warm(growth=False)
        signals = self.push(book("thin", 13, quantity=5, ask=100.5))
        alert = next(value for value in signals if value["state"] == "LIQUIDITY_DETERIORATION")
        self.assertAlmostEqual(alert["metrics"]["common_bid_depth_change"], -.5)
        self.assertGreater(alert["metrics"]["spread_ratio"], 2)
        self.assertIn("cancellations are unknown", " ".join(alert["inferences"]))
        self.assertNotIn("PRE_ACCUMULATION_WATCH", {value["kind"] for value in self.row(13)["hypotheses"] if value["active"]})

    def test_migration_uses_common_prices_and_bounded_depth_only(self):
        self.warm(growth=False, bids=[[99.99, 100], [99, 100]])
        signals = self.push(book("redistributed", 13, bids=[[99.99, 10], [99, 190]]))
        alert = next(value for value in signals if value["state"] == "LIQUIDITY_MIGRATION_WATCH")
        self.assertEqual(alert["metrics"]["common_bid_depth_fraction"], 1)
        self.assertLess(alert["metrics"]["bid_centroid_move_bps"], -5)
        self.assertIn("bounded", " ".join(alert["inferences"]))

    def test_duplicate_ids_and_alternate_envelopes_with_same_trade_id_do_not_count(self):
        self.feed(0)
        event = trade("duplicate", 1, quantity=2, trade_id="exchange-2")
        self.push(event)
        self.push(event)
        self.push(replace(event, event_id="another-envelope", received_ts_ms=stamp(1.1)))
        self.assertEqual(self.row(1.1)["metrics"]["trade_count"], 2)
        self.assertEqual(self.row(1.1)["metrics"]["quote_volume"], 300)

    def test_lag_clock_and_order_errors_fail_closed(self):
        cases = [
            (replace(trade("lag", 2), event_ts_ms=stamp(-4)), "delayed_event"),
            (replace(trade("future", 2), event_ts_ms=stamp(10)), "exchange_clock_ahead"),
            (trade("receipt-order", .5), "receive_order_regression"),
            (replace(trade("event-order", 2), event_ts_ms=stamp(.5)), "exchange_timestamp_regression"),
        ]
        for event, reason in cases:
            engine = LiquidityEngine(self.settings)
            self.feed(1, engine=engine)
            self.push(event, engine)
            row = self.row(2, engine)
            self.assertIn(reason, row["blockers"])
            self.assertEqual(row["metrics"]["trade_count"], 0)

    def test_unverified_and_nonfinite_quantities_fail_closed(self):
        malformed = [
            trade("units", 1, quantity_verified=False), trade("side", 1, side_verified=False),
            trade("side-name", 1, side="unknown"), trade("time", 1, event_time_verified=False),
            trade("nan", 1, price=float("nan")), trade("zero", 1, quantity=0),
            trade("quote-mismatch", 1, quote_quantity=1), trade("overflow", 1, price=1e308, quantity=10),
            book("crossed", 1, bid=101, ask=100), book("book-units", 1, quantity_verified=False),
            book("book-zero", 1, quantity=0), book("book-product", 1, bids=[[1e-300, 1e-300]], asks=[[1, 1]]),
            book("book-time", 1, timestamp_source="unknown"),
            book("book-conflicting-clock", 1, event_time_verified=True, exchange_timestamp_available=False),
        ]
        for event in malformed:
            engine = LiquidityEngine(self.settings)
            self.push(event, engine)
            row = self.row(1, engine)
            self.assertEqual(row["quality"], "blocked", event.event_id)
            self.assertEqual(row["metrics"]["trade_count"], 0)
            json.dumps(row, allow_nan=False)

    def test_sequences_allow_atomic_gaps_but_not_regression_or_conflict(self):
        self.push(book("first", 0, sequence=10))
        self.push(book("skip", 1, sequence=100))
        self.assertEqual(self.row(1)["rejected_events"], 0)
        self.push(book("conflict", 2, sequence=100, quantity=8))
        self.assertIn("same_sequence_conflicting_snapshot", self.row(2)["last_reset_reason"])
        self.engine = LiquidityEngine(self.settings)
        self.push(book("first", 0, sequence=10))
        self.push(book("backward", 1, sequence=9))
        self.assertIn("book_sequence_regression", self.row(1)["last_reset_reason"])
        self.engine = LiquidityEngine(self.settings)
        self.push(book("first", 0, sequence=10, sequence_contiguous=True))
        self.push(book("gap", 1, sequence=12, sequence_contiguous=True))
        self.assertIn("book_sequence_gap", self.row(1)["last_reset_reason"])

    def test_stale_data_hides_active_hypotheses_and_disconnect_resets_warmup(self):
        self.warm()
        stale = self.row(17.1)
        self.assertEqual(stale["quality"], "blocked")
        self.assertEqual(stale["active_hypothesis_count"], 0)
        fault = MarketEvent("disconnect", "binance", "*", "quality", stamp(13), stamp(13),
                            {"severity": "error", "code": "DISCONNECTED"})
        signals = self.push(fault)
        self.assertTrue(signals)
        self.assertTrue(all(value["state"] == "HYPOTHESIS_INVALIDATED" for value in signals))
        self.feed(14)
        row = self.row(14)
        self.assertIn("two_window_warmup", row["blockers"])
        self.assertEqual(row["metrics"]["trade_count"], 1)
        self.assertEqual(row["metrics"]["replenishment_count"], 0)

    def test_venue_wide_fault_does_not_reset_other_venue_or_spot_and_perp_mix(self):
        self.warm()
        for second in range(13):
            for event in (book(f"delta:{second}", second), trade(f"delta:{second}", second)):
                self.push(replace(event, venue="delta", symbol="BTC/USD:PERP"))
        before = {row["venue"]: row for row in self.engine.snapshot(stamp(12))}
        self.assertEqual(len(before), 2)
        self.assertGreater(before["binance"]["metrics"]["quote_volume"], before["delta"]["metrics"]["quote_volume"])
        self.push(MarketEvent("delta-fault", "delta", "*", "quality", stamp(13), stamp(13), {"severity": "error"}))
        after = {row["venue"]: row for row in self.engine.snapshot(stamp(13))}
        self.assertEqual(after["delta"]["metrics"]["trade_count"], 0)
        self.assertGreater(after["binance"]["metrics"]["trade_count"], 0)

    def derivatives(self):
        signals = []
        for second in range(13):
            for event in (book(f"delta:{second}", second), trade(f"delta:{second}", second)):
                signals.extend(self.push(replace(event, venue="delta", symbol="BTC/USD:PERP")))
            signals.extend(self.push(oi(second, second, value=100 if second <= 6 else 120, price=100 if second <= 6 else 99.8)))
        return signals

    def test_verified_oi_divergence_uses_same_contract_and_base_units(self):
        signals = self.derivatives()
        alert = next(value for value in signals if value["state"] == "OI_PRICE_DIVERGENCE")
        self.assertAlmostEqual(alert["metrics"]["open_interest_change_fraction"], .2)
        self.assertAlmostEqual(alert["metrics"]["oi_price_change_bps"], -20)
        # The book at t=12 finishes warmup before the t=12 OI tick arrives.
        # The alert must cite only the OI pair actually available at that instant.
        self.assertIn("oi:5", alert["evidence_event_ids"])
        self.assertIn("oi:11", alert["evidence_event_ids"])
        self.assertNotIn("oi:12", alert["evidence_event_ids"])
        self.assertEqual(alert["metrics"]["oi_comparison_seconds"], 6)
        self.assertIn("causes remain unknown", " ".join(alert["inferences"]))

    def test_unverified_oi_cannot_sustain_divergence(self):
        self.derivatives()
        self.push(oi("unknown-units", 12.1, value=1000, price=1, open_interest_unit="contracts"))
        row = self.row(12.1)
        self.assertIsNone(row["metrics"]["open_interest_change_fraction"])
        self.assertNotIn("OI_PRICE_DIVERGENCE", {value["kind"] for value in row["hypotheses"] if value["active"]})
        self.assertIn("not verified", " ".join(row["unavailable"]))

    def test_funding_native_value_preserved_without_guessing_units(self):
        self.derivatives()
        funding = MarketEvent("funding-native", "delta", "BTC/USD:PERP", "ticker", stamp(12.1), stamp(12.1),
            {"channel": "funding_rate", "event_time_verified": True, "funding_rate_native": .0123,
             "funding_rate_unit": "exchange_native_unverified", "funding_rate_unit_verified": False})
        self.push(funding)
        row = self.row(12.1)
        self.assertEqual(row["metrics"]["funding_rate_native"], .0123)
        self.assertFalse(row["metrics"]["funding_rate_unit_verified"])
        self.assertNotIn("funding_rate_fraction", row["metrics"])
        self.assertIn("not normalized", " ".join(row["unavailable"]))
        self.assertIsNone(self.row(18)["metrics"]["open_interest_change_fraction"])

    def test_resource_budget_released_by_rotation(self):
        engine = LiquidityEngine(replace(self.settings, max_symbols=1))
        engine.on_event(trade("a", 0))
        another = replace(trade("b", 1), symbol="ETH/USDT")
        with self.assertRaisesRegex(ValueError, "Active liquidity"):
            engine.on_event(another)
        engine.forget("binance", "BTC/USDT")
        engine.on_event(another)
        self.assertEqual([row["symbol"] for row in engine.snapshot(stamp(1))], ["ETH/USDT"])
        engine.forget("binance", "ETH/USDT")
        self.assertEqual(engine.snapshot(stamp(1)), [])

    def test_truncated_trade_buffer_fails_closed_instead_of_understating_baseline(self):
        with patch("apex_intel.liquidity.MAX_TRADES_PER_INSTRUMENT", 5):
            engine = LiquidityEngine(self.settings)
            for second in range(13):
                self.feed(second, engine=engine)
            row = self.row(12, engine)
            self.assertIn("observation_buffer_capacity_exceeded", row["blockers"])
            self.assertEqual(row["active_hypothesis_count"], 0)

    def test_replay_is_deterministic_and_parameters_are_reviewable(self):
        first = self.warm()
        engine = LiquidityEngine(self.settings)
        second = []
        for event in self.events:
            second.extend(engine.on_event(event))
        self.assertEqual(first, second)
        self.assertEqual(self.row(12)["parameters"]["relative_activity_min"], 1.5)
        with self.assertRaises(ValueError):
            LiquidityParameters(sell_fraction_min=2)
        with self.assertRaises(ValueError):
            LiquidityParameters(absorption_buckets=1)


if __name__ == "__main__":
    unittest.main()
