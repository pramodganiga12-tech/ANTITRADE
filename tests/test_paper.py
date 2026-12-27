"""Execution invariants using artificial fixtures, never performance claims."""
import unittest

from apex_intel.models import MarketEvent, Settings
from apex_intel.paper import PaperEngine

BASE = 1_700_000_000_000


def signal(timestamp=BASE, **changes):
    return {"id": "signal1", "created_ts_ms": timestamp, "venue": "binance_spot", "symbol": "BTC/USDT",
            "state": "BREAKOUT_CONFIRMED", "quality": "healthy", "invalidation_price": 95,
            "source_event_id": "book0", **changes}


def book(i, delay=1000, bid=99.99, ask=100.01, quantity=100, **changes):
    return MarketEvent(f"book{i}", "binance_spot", "BTC/USDT", "book", BASE + delay,
        BASE + delay, {"bids": [[bid, quantity]], "asks": [[ask, quantity]],
        "sequence": i, "synchronized": True, "sequence_contiguous": False, **changes}, source="fixture")


class PaperTests(unittest.TestCase):
    def setUp(self):
        self.settings = Settings(paper_initial_cash=1000, paper_order_quote=100,
                                 paper_participation=.01)
        self.paper = PaperEngine(self.settings)

    def enter(self):
        self.paper.on_signal(signal())
        fills = self.paper.on_event(book(1))
        self.assertEqual(len(fills), 1)
        return fills[0]

    def test_same_event_cannot_fill(self):
        self.paper.on_signal(signal())
        self.assertEqual(self.paper.on_event(book(0, 0)), [])
        self.assertEqual(len(self.paper.on_event(book(1))), 1)

    def test_delayed_book_event_time_before_signal_cannot_fill(self):
        self.paper.on_signal(signal())
        delayed = MarketEvent("older", "binance_spot", "BTC/USDT", "book", BASE - 500, BASE + 500,
            {"bids": [[99.99, 100]], "asks": [[100.01, 100]], "synchronized": True}, source="fixture")
        self.assertEqual(self.paper.on_event(delayed), [])

    def test_costs_cash_and_visible_depth_are_applied(self):
        fill = self.enter()
        self.assertGreater(fill["price"], 100.01)
        self.assertGreater(fill["fee"], 0)
        self.assertLessEqual(fill["quantity"], 1)
        self.assertAlmostEqual(self.paper.cash, 1000 - fill["quote_notional"] - fill["fee"])
        self.assertAlmostEqual(self.paper.fees_paid, fill["fee"])

    def test_thin_book_partial_fill_respects_participation(self):
        self.paper.on_signal(signal())
        fill = self.paper.on_event(book(1, quantity=.1))[0]
        self.assertAlmostEqual(fill["quantity"], .001)

    def test_stop_gap_executes_at_current_bid_not_old_stop(self):
        entry = self.enter()
        exit_fill = self.paper.on_event(book(2, 2000, bid=89.99, ask=90.01, quantity=1000))[0]
        self.assertEqual(exit_fill["side"], "sell")
        self.assertLess(exit_fill["price"], 89.99)
        self.assertNotEqual(exit_fill["price"], 95)
        expected = exit_fill["quote_notional"] - exit_fill["fee"] - entry["quote_notional"] - entry["fee"]
        self.assertAlmostEqual(exit_fill["realized_pnl"], expected)
        self.assertAlmostEqual(self.paper.realized_pnl, expected)
        self.assertEqual(self.paper.positions, {})

    def test_partial_exit_retains_intention_until_later_liquidity(self):
        entry = self.enter()
        first_exit = self.paper.on_event(book(2, 2000, bid=89.99, ask=90.01, quantity=.1))[0]
        self.assertAlmostEqual(first_exit["quantity"], .001)
        self.assertTrue(self.paper.positions)
        later_exit = self.paper.on_event(book(3, 3000, bid=99.99, ask=100.01, quantity=1000))[0]
        self.assertEqual(later_exit["side"], "sell")
        self.assertAlmostEqual(first_exit["quantity"] + later_exit["quantity"], entry["quantity"])
        self.assertFalse(self.paper.positions)

    def test_nonfinite_cost_configuration_rejected(self):
        with self.assertRaises(ValueError):
            PaperEngine(Settings(paper_fee_bps=float("nan")))

    def test_stale_and_crossed_book_cannot_fill(self):
        self.paper.on_signal(signal())
        self.assertEqual(self.paper.on_event(book(1, bid=101, ask=100)), [])
        self.assertFalse(self.paper.positions)
        self.assertFalse(self.paper.pending)
        self.assertEqual(self.paper.rejections[-1]["reason"], "crossed_book")

    def test_entries_expire(self):
        self.paper.on_signal(signal())
        self.assertEqual(self.paper.on_event(book(1, delay=16_000)), [])
        self.assertEqual(self.paper.rejections[-1]["reason"], "entry_intent_expired")

    def test_perpetuals_not_routed_to_spot_simulation(self):
        self.paper.on_signal(signal(symbol="BTC/USD:PERP", venue="delta"))
        self.assertFalse(self.paper.pending)
        self.assertEqual(self.paper.rejections[-1]["reason"], "paper_supports_spot_USDT_only")

    def test_restart_cancels_pending_and_requires_new_marks(self):
        self.enter()
        self.paper.on_signal(signal(id="s2", symbol="ETH/USDT"))
        restored = PaperEngine(self.settings)
        restored.load_state(self.paper.dump_state())
        self.assertEqual(restored.cash, self.paper.cash)
        self.assertEqual(restored.positions, self.paper.positions)
        self.assertEqual(restored.pending, {})
        self.assertIsNone(restored.snapshot(BASE + 2000)["equity"])
        restored.on_event(book(2, 3000))
        self.assertIsNotNone(restored.snapshot(BASE + 3000)["equity"])

    def test_distribution_requests_later_exit(self):
        self.enter()
        self.paper.on_signal(signal(timestamp=BASE + 2000, id="s2", state="DISTRIBUTION_WARNING"))
        self.assertEqual(self.paper.on_event(book(2, 2000)), [])
        self.assertEqual(self.paper.on_event(book(3, 3000))[0]["side"], "sell")

    def test_fault_cancels_intent(self):
        self.paper.on_signal(signal())
        fault = MarketEvent("fault", "binance_spot", "*", "quality", BASE + 100, BASE + 100,
                            {"severity": "error", "reason": "disconnected"}, source="fixture")
        self.paper.on_event(fault)
        self.assertEqual(self.paper.pending, {})
        self.assertEqual(self.paper.on_event(book(1)), [])

    def test_equity_discloses_stale_marks(self):
        self.enter()
        snapshot = self.paper.snapshot(BASE + 50_000)
        self.assertTrue(snapshot["equity_is_stale"])
        self.assertTrue(snapshot["positions"][0]["mark_stale"])
        self.assertIn("realized_pnl", snapshot)
        self.assertIn("unrealized_pnl", snapshot)

    def test_duplicate_book_cannot_fill_twice(self):
        self.enter()
        self.assertEqual(self.paper.on_event(book(1)), [])
        self.assertEqual(self.paper.fills_count, 1)

    def test_repeated_snapshot_preserves_intent_without_consuming_depth(self):
        self.paper.on_event(book(1, 0))
        self.paper.on_signal(signal(timestamp=BASE + 100))
        self.assertEqual(self.paper.on_event(book(2, 1000, sequence=1)), [])
        self.assertTrue(self.paper.pending)
        self.assertFalse(self.paper.rejections)
        self.assertEqual(len(self.paper.on_event(book(3, 2000, sequence=2))), 1)

    def test_repeated_snapshot_refreshes_mark_but_does_not_refill(self):
        self.enter()
        self.paper.on_event(book(2, 10_000, sequence=1))
        row = self.paper.snapshot(BASE + 10_000)
        self.assertFalse(row["equity_is_stale"])
        self.assertEqual(row["fills_count"], 1)
        self.assertFalse(row["rejections"])

    def test_invalid_persisted_cash_is_rejected(self):
        state = self.paper.dump_state()
        state["cash"] = float("nan")
        with self.assertRaises(ValueError):
            self.paper.load_state(state)


if __name__ == "__main__":
    unittest.main()
