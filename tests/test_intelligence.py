"""Synthetic protocol/logic fixtures only; these are not market-performance tests."""
import unittest

from apex_intel.intelligence import IntelligenceEngine
from apex_intel.models import MarketEvent, Settings

BASE = 1_700_000_000_000


def trade(i, second, price=100, quantity=1, side="buy", **payload):
    return MarketEvent(f"trade:{i}", "binance_spot", "BTC/USDT", "trade",
        BASE + second * 1000, BASE + second * 1000,
        {"price": price, "quantity": quantity, "side": side, "quote_quantity": price * quantity, **payload}, source="fixture")


def book(i, second, bid=99.99, ask=100.01, **payload):
    return MarketEvent(f"book:{i}", "binance_spot", "BTC/USDT", "book",
        BASE + second * 1000, BASE + second * 1000,
        {"bids": [[bid, 100]], "asks": [[ask, 10]], "sequence": i,
         "synchronized": True, "scope": "top_20_snapshot", "event_time_verified": False,
         "sequence_contiguous": False, **payload}, source="fixture")


class IntelligenceTests(unittest.TestCase):
    def setUp(self):
        self.settings = Settings(feature_window_seconds=5, baseline_window_seconds=20,
            min_window_seconds=2, min_trades=3, stale_after_ms=5000)
        self.engine = IntelligenceEngine(self.settings)

    def feed(self, second, quantity=1, price=100, side="buy"):
        signals = self.engine.on_event(book(second + 1, second, price - .01, price + .01))
        signals += self.engine.on_event(trade(second + 1, second, price, quantity, side))
        return signals

    def warm(self):
        signals = []
        for i in range(17):
            signals.extend(self.feed(i, quantity=1 if i < 8 else 10))
        return signals

    def test_empty_and_warmup_never_invent_market_data(self):
        self.assertEqual(self.engine.snapshot(BASE), [])
        self.assertEqual(self.feed(0), [])
        row = self.engine.snapshot(BASE)[0]
        self.assertIsNone(row["probability"])
        self.assertIn("insufficient_trades", row["blockers"])
        self.assertIn("Book timestamp is local receive time", " ".join(row["limitations"]))
        self.assertIsNone(row["metrics"]["book_transport_lag_ms"])

    def test_lifecycle_requires_executed_buying_then_real_displacement(self):
        signals = self.warm()
        states = [s["state"] for s in signals]
        self.assertIn("ACCUMULATION_WATCH", states)
        self.assertIn("PRE_BREAKOUT", states)
        self.assertNotIn("BREAKOUT_CONFIRMED", states)
        # Trade arrives a millisecond after next book but in a later evaluation second.
        self.engine.on_event(book(18, 18, 100.19, 100.21))
        signals = self.engine.on_event(trade(99, 19, 100.20, 30))
        self.assertTrue(any(s["state"] == "BREAKOUT_CONFIRMED" for s in signals), signals)
        signal = signals[-1]
        self.assertIn("trade:99", signal["evidence_event_ids"])
        self.assertIsNone(signal["probability"])
        self.assertEqual(signal["previous_state"], "PRE_BREAKOUT")
        self.assertLess(signal["invalidation_price"], 100)

    def test_confirmed_expansion_distribution_and_invalidation(self):
        self.warm()
        self.engine.on_event(book(18, 18, 100.19, 100.21))
        signals = self.engine.on_event(trade(99, 19, 100.20, 30))
        signals.extend(self.feed(20, price=100.80, quantity=30))
        for second in range(21, 29):
            signals.extend(self.feed(second, price=100.80, quantity=30, side="sell"))
        states = [s["state"] for s in signals]
        self.assertIn("BREAKOUT_CONFIRMED", states)
        self.assertIn("MOMENTUM_EXPANSION", states)
        self.assertIn("DISTRIBUTION_WARNING", states)
        self.assertIn("INVALIDATED", states)

    def test_trade_below_frozen_invalidation_ends_setup(self):
        self.warm()
        stop = self.engine.snapshot(BASE + 16_000)[0]["invalidation_price"]
        signals = self.feed(17, quantity=30, price=stop - .1)
        self.assertEqual(signals[-1]["state"], "INVALIDATED")
        self.assertEqual(signals[-1]["invalidation_price"], stop)

    def test_displayed_depth_alone_cannot_trigger_accumulation(self):
        for i in range(20):
            self.engine.on_event(book(i + 1, i))
        self.assertEqual(self.engine.snapshot(BASE + 19_000)[0]["state"], "RADAR")

    def test_duplicate_trade_does_not_double_cvd(self):
        self.feed(1)
        event = trade(2, 2, quantity=7)
        self.engine.on_event(event)
        before = self.engine.snapshot(BASE + 2000)[0]["metrics"]["base_cvd"]
        self.engine.on_event(event)
        self.assertEqual(before, self.engine.snapshot(BASE + 2000)[0]["metrics"]["base_cvd"])

    def test_future_timestamp_clears_window(self):
        self.feed(1)
        event = MarketEvent("future", "binance_spot", "BTC/USDT", "trade", BASE + 10_000,
            BASE + 2000, {"price": 100, "quantity": 1, "side": "buy"}, source="fixture")
        self.engine.on_event(event)
        row = self.engine.snapshot(BASE + 2000)[0]
        self.assertIn("exchange_clock_ahead", row["blockers"])
        self.assertEqual(row["metrics"]["trade_count"], 0)

    def test_lagged_event_does_not_enter_window(self):
        event = MarketEvent("late", "binance_spot", "BTC/USDT", "trade", BASE, BASE + 10_000,
            {"price": 100, "quantity": 1, "side": "buy"}, source="fixture")
        self.engine.on_event(event)
        self.assertIn("delayed_event", self.engine.snapshot(BASE + 10_000)[0]["blockers"])

    def test_out_of_order_events_fail_closed(self):
        self.feed(2)
        self.engine.on_event(trade(10, 1))
        self.assertIn("receive_order_regression", self.engine.snapshot(BASE + 2000)[0]["blockers"])

    def test_stale_book_and_trade_block_healthy_candidate(self):
        self.warm()
        row = self.engine.snapshot(BASE + 30_000)[0]
        self.assertEqual(row["quality"], "blocked")
        self.assertIn("stale_or_missing_book", row["blockers"])
        self.assertIn("stale_or_missing_trades", row["blockers"])

    def test_unknown_trade_side_and_units_block(self):
        for payload in ({"side": "unknown"}, {"quantity_verified": False}):
            engine = IntelligenceEngine(self.settings)
            engine.on_event(trade(1, 1, **payload))
            self.assertEqual(engine.snapshot(BASE + 1000)[0]["metrics"]["trade_count"], 0)

    def test_nan_zero_and_crossed_books_block(self):
        for malformed in (book(1, 1, bid=101, ask=100), book(1, 1, bids=[[100, 0]]),
                          book(1, 1, bids=[[float("nan"), 1]]), book(1, 1, synchronized=False)):
            engine = IntelligenceEngine(self.settings)
            engine.on_event(malformed)
            self.assertEqual(engine.snapshot(BASE + 1000)[0]["quality"], "blocked")

    def test_sequence_regression_and_contiguous_gap_block(self):
        self.engine.on_event(book(10, 1))
        self.engine.on_event(book(9, 2))
        self.assertIn("book_sequence_regression", " ".join(self.engine.snapshot(BASE + 2000)[0]["blockers"]))
        engine = IntelligenceEngine(self.settings)
        engine.on_event(book(10, 1, sequence_contiguous=True))
        engine.on_event(book(12, 2, sequence_contiguous=True))
        self.assertIn("book_sequence_gap", " ".join(engine.snapshot(BASE + 2000)[0]["blockers"]))

    def test_atomic_snapshot_sequence_may_skip(self):
        self.engine.on_event(book(10, 1))
        self.engine.on_event(book(100, 2))
        self.assertEqual(self.engine.snapshot(BASE + 2000)[0]["rejected_events"], 0)

    def test_repeated_atomic_snapshot_sequence_refreshes_freshness(self):
        self.engine.on_event(book(1, 0))
        self.engine.on_event(book(2, 6, sequence=1))
        row = self.engine.snapshot(BASE + 6000)[0]
        self.assertNotIn("stale_or_missing_book", row["blockers"])
        self.assertEqual(row["metrics"]["book_age_ms"], 0)
        self.assertEqual(row["rejected_events"], 0)

    def test_same_sequence_changed_snapshot_fails_closed(self):
        self.engine.on_event(book(1, 0))
        self.engine.on_event(book(2, 1, sequence=1, bid=99.98))
        self.assertIn("same_sequence_conflicting_snapshot", " ".join(self.engine.snapshot(BASE + 1000)[0]["blockers"]))

    def test_quality_fault_invalidates_and_requires_new_warmup(self):
        self.warm()
        fault = MarketEvent("disconnect", "binance_spot", "*", "quality", BASE + 17_000,
            BASE + 17_000, {"reason": "disconnected", "severity": "error"}, source="fixture")
        signals = self.engine.on_event(fault)
        self.assertEqual(signals[-1]["state"], "INVALIDATED")
        self.assertEqual(signals[-1]["quality"], "blocked")
        self.feed(18)
        row = self.engine.snapshot(BASE + 18_000)[0]
        self.assertIn("baseline_warmup", row["blockers"])

    def test_replay_produces_same_transition_ids(self):
        first = self.warm()
        self.engine = IntelligenceEngine(self.settings)
        second = self.warm()
        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
