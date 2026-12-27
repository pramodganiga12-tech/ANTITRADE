"""Research tests use synthetic fixtures; these are not market backtests."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from apex_intel.models import MarketEvent
from apex_intel.storage import EventStore
from apex_intel.research import (
    DAY_MS, HOUR_MS, MINUTE_MS, DataQualityError, ResearchGateError, ResearchLab,
    alert_forensics, classify_expansion, import_candles_csv, label_event,
    purged_walk_forward, validate_candle,
)


BASE = 1_700_000_000_000


def candle(index, *, high=101, low=99, close=100, source="fixture", interval=MINUTE_MS,
           receive_delay=0, event_id=None, symbol="X/USDT"):
    start = BASE + index * interval
    return MarketEvent(event_id or f"fixture-candle-{index}", "fixture", symbol, "candle",
                       start + interval - 1, start + interval + receive_delay,
                       {"open_ts_ms": start, "close_ts_ms": start + interval - 1,
                        "interval_ms": interval, "open": 100, "high": high, "low": low,
                        "close": close, "volume": 10, "closed": True}, source)


class ResearchTests(unittest.TestCase):
    def setUp(self):
        self.store = EventStore(":memory:")
        self.lab = ResearchLab(self.store)

    def tearDown(self):
        self.store.close()

    def test_category_boundaries(self):
        for value, expected in ((0.199, None), (0.2, "E1"), (0.499, "E1"),
                                (0.5, "E2"), (1, "E3"), (2, "E4"), (5, "E5")):
            with self.subTest(value=value):
                self.assertEqual(classify_expansion(value), expected)

    def test_ohlc_validation_rejects_invalid_bounds(self):
        with self.assertRaises(DataQualityError):
            validate_candle(candle(0, high=90))

    def test_candle_cannot_be_known_before_close(self):
        with self.assertRaises(DataQualityError):
            validate_candle(candle(0, receive_delay=-5000))

    def test_event_label_uses_future_only_as_outcome(self):
        anchor = validate_candle(candle(0))
        future = [validate_candle(candle(1, high=120, low=90, close=110))]
        label = label_event(anchor, future, MINUTE_MS)
        self.assertEqual(label["expansion_class"], "E1")
        self.assertEqual(label["mfe_return"], 0.2)
        self.assertEqual(label["mae_return"], -0.1)
        self.assertEqual(label["entry_reference_price"], 100)
        self.assertIsNone(label["probability"])

    def test_failed_breakout_and_pump_reversal(self):
        anchor = validate_candle(candle(0))
        failed = label_event(anchor, [validate_candle(candle(1, high=105, low=90, close=95))], MINUTE_MS)
        self.assertEqual(failed["outcome_type"], "failed_breakout")
        self.assertTrue(failed["failed_breakout"])
        reversal = label_event(anchor, [validate_candle(candle(1, high=150, low=90, close=105))], MINUTE_MS)
        self.assertTrue(reversal["pump_reversal"])
        self.assertEqual(reversal["expansion_class"], "E2")

    def test_missing_future_is_censored_not_a_negative_control(self):
        result = label_event(validate_candle(candle(0)), [], MINUTE_MS)
        self.assertFalse(result["complete"])
        self.assertEqual(result["outcome_type"], "censored")
        self.assertIsNone(result["failed_breakout"])

    def test_future_path_gap_is_censored(self):
        result = label_event(validate_candle(candle(0)), [validate_candle(candle(2))], MINUTE_MS)
        self.assertEqual(result["censored_reason"], "missing_or_duplicate_interval")

    def test_mixed_instruments_are_not_spliced(self):
        future = [validate_candle(candle(1, symbol="Y/USDT"))]
        result = label_event(validate_candle(candle(0)), future, MINUTE_MS)
        self.assertEqual(result["censored_reason"], "mixed_instrument_or_interval")

    def test_sideways_window_is_a_control(self):
        result = label_event(validate_candle(candle(0)), [validate_candle(candle(1))], MINUTE_MS)
        self.assertTrue(result["complete"])
        self.assertEqual(result["outcome_type"], "control")

    def test_censored_catalog_entry_matures_without_duplicate(self):
        anchor = validate_candle(candle(0))
        censored = label_event(anchor, [], MINUTE_MS)
        complete = label_event(anchor, [validate_candle(candle(1, high=130))], MINUTE_MS)
        self.store.save_research_events([censored])
        self.store.save_research_events([complete])
        self.assertEqual(self.store.research_counts()["total"], 1)
        self.assertTrue(self.store.list_research_events()[0]["complete"])
        # A later limited query must not downgrade known complete evidence.
        self.store.save_research_events([censored])
        self.assertTrue(self.store.list_research_events()[0]["complete"])

    def test_complete_catalog_label_conflict_is_rejected(self):
        anchor = validate_candle(candle(0))
        complete = label_event(anchor, [validate_candle(candle(1, high=130))], MINUTE_MS)
        self.store.save_research_events([complete])
        with self.assertRaises(ValueError):
            self.store.save_research_events([{**complete, "mfe_return": 0.9}])

    def test_empty_database_blocks_reconstruction(self):
        report = self.lab.quality_report()
        self.assertFalse(report["research_allowed"])
        self.assertFalse(report["historical_strategy_search_allowed"])
        with self.assertRaises(ResearchGateError):
            self.lab.reconstruct(HOUR_MS)

    def test_fixture_history_cannot_open_real_data_gate(self):
        self.store.append_many(candle(i, interval=DAY_MS) for i in range(8))
        self.assertFalse(self.lab.quality_report()["research_allowed"])

    def test_live_provenance_requires_contiguous_coverage(self):
        self.store.append_many(candle(i, interval=DAY_MS, source="live") for i in [0, 1, 3, 4, 5, 6, 7])
        report = self.lab.quality_report()
        self.assertFalse(report["research_allowed"])
        self.assertEqual(report["streams"][0]["gap_count"], 1)

    def test_complete_live_structural_scope_does_not_claim_microstructure_or_search(self):
        # Fabricated source fields exercise structural gate behavior only.
        self.store.append_many(candle(i, interval=DAY_MS, source="live") for i in range(8))
        report = self.lab.quality_report()
        self.assertTrue(report["event_reconstruction_allowed"])
        self.assertFalse(report["historical_strategy_search_allowed"])
        self.assertEqual(report["point_in_time_microstructure"]["book"]["status"], "UNAVAILABLE")

    def test_equal_archive_overlap_prefers_live_without_duplicate_interval(self):
        self.store.append_many(candle(i, interval=DAY_MS, source="live") for i in range(8))
        self.store.append(candle(0, interval=DAY_MS, source="import", event_id="archive-copy", receive_delay=DAY_MS))
        report = self.lab.quality_report()
        self.assertTrue(report["event_reconstruction_allowed"])
        self.assertEqual(report["raw_candle_records"], 9)
        self.assertEqual(report["canonical_candle_records"], 8)
        groups, invalid, capped = self.lab._candles()
        self.assertEqual(next(iter(groups.values()))[0].source, "live")
        self.assertEqual(next(iter(groups.values()))[0].received_ts_ms, BASE + DAY_MS)

    def test_conflicting_archive_overlap_blocks_reconstruction(self):
        self.store.append_many(candle(i, interval=DAY_MS, source="live") for i in range(8))
        self.store.append(candle(0, interval=DAY_MS, high=102, source="import", event_id="archive-conflict"))
        report = self.lab.quality_report()
        self.assertFalse(report["event_reconstruction_allowed"])
        self.assertIn("Conflicting OHLCV", report["invalid_candles"][0]["reason"])

    def test_equal_fixture_overlap_cannot_be_hidden_by_live_preference(self):
        self.store.append_many(candle(i, interval=DAY_MS, source="live") for i in range(8))
        self.store.append(candle(0, interval=DAY_MS, source="fixture", event_id="fixture-copy"))
        self.assertFalse(self.lab.quality_report()["event_reconstruction_allowed"])

    def test_bounded_scan_cannot_silently_pass(self):
        groups, invalid, _ = self.lab._candles()
        with patch.object(self.lab, "_candles", return_value=(groups, invalid, True)):
            self.assertTrue(self.lab.quality_report()["scan_truncated"])
            self.assertFalse(self.lab.quality_report()["research_allowed"])

    def test_point_in_time_excludes_late_arriving_candle(self):
        self.store.append(candle(0, receive_delay=120000))
        cutoff = BASE + 2 * MINUTE_MS
        self.assertEqual(self.lab.point_in_time(cutoff), [])

    def test_point_in_time_limit_reports_truncation(self):
        self.store.append_many([candle(0), candle(1)])
        with self.assertRaises(DataQualityError):
            self.lab.point_in_time(BASE + 3 * MINUTE_MS, limit=1)

    def test_csv_import_preserves_actual_receive_time_and_remains_unverified(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "candles.csv"
            path.write_text(f"open_ts_ms,open,high,low,close,volume\n{BASE},100,110,90,105,10\n")
            with patch("apex_intel.research.now_ms", return_value=BASE + DAY_MS):
                result = import_candles_csv(self.store, path, venue="fixture", symbol="X/USDT",
                                           interval_ms=MINUTE_MS, source_url="https://example.invalid/fixture.csv")
            self.assertEqual(result["inserted"], 1)
            event = list(self.store.replay())[0]
            self.assertEqual(event.received_ts_ms, BASE + DAY_MS)
            self.assertEqual(event.source, "import")
            self.assertEqual(self.lab.point_in_time(BASE + 2 * MINUTE_MS), [])
            self.assertFalse(self.lab.quality_report()["research_allowed"])

    def test_csv_invalid_later_row_rolls_back_earlier_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bad.csv"
            path.write_text(f"open_ts_ms,open,high,low,close,volume\n{BASE},100,110,90,105,10\n{BASE + MINUTE_MS},100,80,90,105,10\n")
            with self.assertRaises(DataQualityError):
                import_candles_csv(self.store, path, venue="fixture", symbol="X/USDT",
                                   interval_ms=MINUTE_MS, source_url="https://example.invalid/fixture.csv")
            self.assertEqual(self.store.stats()["event_count"], 0)

    def test_csv_refuses_backdated_receive_time_column(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bad.csv"
            path.write_text(f"open_ts_ms,open,high,low,close,volume,received_ts_ms\n{BASE},100,110,90,105,10,{BASE}\n")
            with self.assertRaises(DataQualityError):
                import_candles_csv(self.store, path, venue="fixture", symbol="X/USDT",
                                   interval_ms=MINUTE_MS, source_url="https://example.invalid/fixture.csv")

    def test_purged_folds_remove_overlap_and_embargo(self):
        samples = [{"id": str(i), "feature_ts_ms": BASE + i * 1000,
                    "label_end_ts_ms": BASE + i * 1000 + 2000} for i in range(10)]
        folds = purged_walk_forward(samples, train_size=6, test_size=2, embargo_ms=1000)
        self.assertEqual(folds[0]["train_ids"], ["0", "1", "2"])
        self.assertEqual(folds[0]["purged_ids"], ["3", "4", "5"])
        self.assertEqual(folds[0]["test_ids"], ["6", "7"])
        self.assertEqual(folds[1]["test_ids"], ["8", "9"])

    def test_split_refuses_future_available_features(self):
        samples = [{"id": "a", "feature_ts_ms": 10, "label_end_ts_ms": 20, "available_ts_ms": 11}]
        with self.assertRaises(DataQualityError):
            purged_walk_forward(samples, train_size=1, test_size=1)

    def test_split_uses_latest_explicit_label_availability_plus_embargo(self):
        samples = [
            {"id": "ready", "feature_ts_ms": BASE, "label_end_ts_ms": BASE + 1000,
             "label_available_ts_ms": BASE + 2000},
            {"id": "embargoed", "feature_ts_ms": BASE + 3000, "label_end_ts_ms": BASE + 4000,
             "label_available_ts_ms": BASE + 6000, "outcome_available_ts_ms": BASE + 9000},
            {"id": "test", "feature_ts_ms": BASE + 10000, "label_end_ts_ms": BASE + 11000},
        ]
        fold = purged_walk_forward(samples, train_size=2, test_size=1, embargo_ms=1000)[0]
        self.assertEqual(fold["train_ids"], ["ready"])
        self.assertEqual(fold["purged_ids"], ["embargoed"])
        self.assertTrue(fold["outcome_availability_verified"])

    def test_forensics_does_not_match_other_venue_or_late_alert(self):
        anchor = validate_candle(candle(0))
        label = label_event(anchor, [validate_candle(candle(1, high=130))], MINUTE_MS)
        alert = {"id": "other", "state": "PRE_BREAKOUT", "venue": "different", "symbol": "X/USDT", "created_ts_ms": anchor.end_ts_ms}
        late = {**alert, "id": "late", "venue": "fixture", "created_ts_ms": anchor.end_ts_ms + 1}
        result = alert_forensics([alert, late], [label], horizon_ms=MINUTE_MS)
        self.assertEqual(result["evaluated_alerts"], 0)
        self.assertEqual(result["unalerted_expansion_window_count"], 1)
        self.assertFalse(result["monitoring_eligibility_verified"])
        self.assertIsNone(result["validated_missed_opportunity_count"])
        self.assertIsNone(result["false_alert_fraction"])

    def test_forensics_excludes_censored_and_measures_false_alerts(self):
        anchor = validate_candle(candle(0))
        label = label_event(anchor, [validate_candle(candle(1))], MINUTE_MS)
        alert = {"id": "signal", "state": "PRE_BREAKOUT", "venue": "fixture", "symbol": "X/USDT", "created_ts_ms": anchor.end_ts_ms}
        complete = alert_forensics([alert], [label], horizon_ms=MINUTE_MS)
        self.assertEqual(complete["false_alert_fraction"], 1)
        censored = alert_forensics([alert], [label_event(anchor, [], MINUTE_MS)], horizon_ms=MINUTE_MS)
        self.assertEqual(censored["evaluated_alerts"], 0)
        self.assertEqual(censored["alert_results"][0]["outcome"], "censored")


if __name__ == "__main__":
    unittest.main()
