"""Independent regressions for audit retention and delayed-label causality."""
import unittest

from apex_intel.models import MarketEvent
from apex_intel.research import Candle, label_event, purged_walk_forward
from apex_intel.storage import EventStore

BASE = 1_700_000_000_000


class IndependentResearchReviewTests(unittest.TestCase):
    def test_retention_preserves_paper_and_research_evidence(self):
        with EventStore(":memory:") as store:
            for name in ("fill-book", "anchor", "future-candle", "unreferenced"):
                store.append(MarketEvent(name, "binance", "BTC/USDT", "book", BASE, BASE,
                    {"test_only": True}, source="fixture"))
            store.save_paper_trade({"id": "fill", "created_ts_ms": BASE + 10,
                "venue": "binance", "symbol": "BTC/USDT", "evidence_event_ids": ["fill-book"]})
            store.save_research_events([{"id": "research-label", "created_ts_ms": BASE + 10,
                "venue": "binance", "symbol": "BTC/USDT", "anchor_ts_ms": BASE,
                "horizon_ms": 60_000, "complete": True, "anchor_event_id": "anchor",
                "evidence_event_ids": ["future-candle"]}])
            store.prune(BASE + 1)
            remaining = {event.event_id for event in store.replay()}
            self.assertEqual(remaining, {"fill-book", "anchor", "future-candle"})

    def test_label_availability_includes_delayed_anchor_receipt(self):
        anchor = Candle("anchor", "binance", "BTC/USDT", BASE, BASE + 60_000, 60_000,
                        100, 100, 100, 100, 1, BASE + 500_000, "fixture")
        future = Candle("future", "binance", "BTC/USDT", BASE + 60_000, BASE + 120_000, 60_000,
                        100, 130, 90, 110, 1, BASE + 120_001, "fixture")
        label = label_event(anchor, [future], 60_000)
        self.assertGreaterEqual(label["outcome_available_ts_ms"], anchor.received_ts_ms)

    def test_walk_forward_purges_label_not_yet_received_at_test_time(self):
        rows = [
            {"id": "available", "feature_ts_ms": BASE + 1000, "label_end_ts_ms": BASE + 2000,
             "outcome_available_ts_ms": BASE + 3000},
            {"id": "late-outcome", "feature_ts_ms": BASE + 4000, "label_end_ts_ms": BASE + 5000,
             "outcome_available_ts_ms": BASE + 20_000},
            {"id": "test", "feature_ts_ms": BASE + 10_000, "label_end_ts_ms": BASE + 15_000,
             "outcome_available_ts_ms": BASE + 15_001},
        ]
        folds = purged_walk_forward(rows, train_size=2, test_size=1)
        self.assertEqual(folds[0]["train_ids"], ["available"])
        self.assertEqual(folds[0]["purged_ids"], ["late-outcome"])


if __name__ == "__main__":
    unittest.main()
