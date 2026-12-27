"""Synthetic correctness fixtures only; this module never reads market history."""
from dataclasses import replace
import math
import unittest
from unittest.mock import patch

from apex_intel.experiment_store import ExperimentStore, ValidationPolicy, trade_economics
from apex_intel.models import MarketEvent, Settings
from apex_intel.research import Candle, DAY_MS, DataQualityError, ResearchLab
from apex_intel.storage import EventStore
from apex_intel.strategies import FeatureValue, Hypothesis
from apex_intel.strategy_lab import StrategyLab, backtest, causal_features, evaluate_discovery


BASE = 1_700_000_000_000
MINUTE = 60_000


def synthetic_bars(count, *, growth=0.001, delay=0, interval=MINUTE):
    return [Candle(f"synthetic-{index}", "fixture", "SYNTH/USDT", BASE + index * interval,
        BASE + (index + 1) * interval, interval, 100 * (1 + growth) ** index,
        101 * (1 + growth) ** index, 99 * (1 + growth) ** index,
        100.1 * (1 + growth) ** index, 1_000_000.0,
        BASE + (index + 1) * interval + delay, "fixture") for index in range(count)]


def always(holding=1):
    return Hypothesis(("synthetic_rule",), {"op": "gt", "left": 1, "right": 0}, holding_bars=holding)


def event_from(bar, source="fixture"):
    return MarketEvent(bar.event_id, bar.venue, bar.symbol, "candle", bar.end_ts_ms - 1, bar.received_ts_ms,
        {"open_ts_ms": bar.open_ts_ms, "close_ts_ms": bar.end_ts_ms - 1, "interval_ms": bar.interval_ms,
         "open": bar.open, "high": bar.high, "low": bar.low, "close": bar.close,
         "volume": bar.volume, "closed": True}, source)


class PureBacktestTests(unittest.TestCase):
    def test_entry_is_next_open_not_signal_close(self):
        bars = synthetic_bars(8)
        bars[0] = replace(bars[0], high=200, close=190)
        report = backtest(always(), bars, fee_bps=0, slippage_bps=0)
        trade = report["trades"][0]
        self.assertEqual(trade["entry_event_id"], bars[1].event_id)
        self.assertEqual(trade["entry_open"], bars[1].open)
        self.assertNotEqual(trade["entry_open"], bars[0].close)
        self.assertEqual(trade["exit_event_id"], bars[2].event_id)
        self.assertEqual(report["provenance"], "synthetic_fixture")
        self.assertFalse(report["actual_exchange_fills"])

    def test_delayed_receipt_cannot_execute_at_a_past_open(self):
        bars = synthetic_bars(8, delay=250)
        trade = backtest(always(), bars)["trades"][0]
        self.assertEqual(trade["entry_event_id"], bars[2].event_id)
        self.assertGreaterEqual(trade["entry_ts_ms"], trade["feature_available_ts_ms"])
        self.assertEqual(trade["entry_delay_bars"], 2)

    def test_two_sided_fees_and_adverse_slippage_are_fully_charged(self):
        bars = synthetic_bars(3, growth=0)
        result = backtest(always(), bars, fee_bps=100, slippage_bps=100)
        expected = (99 * 0.99) / (101 * 1.01) - 1
        trade = result["trades"][0]
        self.assertAlmostEqual(trade["net_return"], expected)
        self.assertAlmostEqual(result["metrics"]["net_return"], expected)
        self.assertAlmostEqual(trade["fee_drag"] + trade["slippage_drag"], -expected)
        self.assertGreater(result["metrics"]["turnover"], 1.9)

    def test_no_overlapping_positions_or_truncated_end_fills(self):
        report = backtest(always(3), synthetic_bars(19))
        for left, right in zip(report["trades"], report["trades"][1:]):
            self.assertLess(left["exit_ts_ms"], right["entry_ts_ms"])
        self.assertTrue(report["censored_decisions"]["incomplete_exit_horizon"])

    def test_future_bar_volume_never_changes_entry_eligibility(self):
        bars = synthetic_bars(8)
        original = backtest(always(), bars)["trades"][0]
        bars[1] = replace(bars[1], volume=0)
        self.assertEqual(backtest(always(), bars)["trades"][0], original)
        bars[0] = replace(bars[0], volume=0)
        result = backtest(always(), bars)
        self.assertIn("insufficient_prior_observed_volume_capacity", result["censored_decisions"])

    def test_unknown_feature_does_not_emit_a_trade(self):
        hypothesis = Hypothesis(("missing",), {"op": "gt", "left": {"feature": "wallet_flow"}, "right": 0})
        result = backtest(hypothesis, synthetic_bars(60))
        self.assertEqual(result["trades"], [])
        self.assertIn("wallet_flow", result["unavailable_features"])

    def test_external_features_require_causal_evidence(self):
        hypothesis = Hypothesis(("external",), {"op": "gt", "left": {"feature": "custom"}, "right": 0})
        with self.assertRaises(DataQualityError):
            backtest(hypothesis, synthetic_bars(20), feature_provider=lambda prefix, timestamp: {"custom": 1})
        with self.assertRaises(DataQualityError):
            backtest(hypothesis, synthetic_bars(20), feature_provider=lambda prefix, timestamp: {"custom": FeatureValue(1, timestamp, ("future-id",))})
        late = backtest(hypothesis, synthetic_bars(20), feature_provider=lambda prefix, timestamp: {"custom": FeatureValue(1, timestamp + 1, (prefix[-1].event_id,))})
        self.assertEqual(late["trades"], [])

    def test_closed_prefix_calculation_is_deterministic(self):
        bars = synthetic_bars(80)
        result = causal_features(bars[:40])
        again = causal_features(bars[:40])
        self.assertEqual(result, again)
        self.assertNotIn(bars[40].event_id, result["ema_gap_12_26"].evidence_event_ids)
        self.assertAlmostEqual(result["roc_12"].value, 1.001 ** 12 - 1)

    def test_discovery_never_reads_holdout_prices_as_features_or_scores(self):
        bars = synthetic_bars(300)
        report = evaluate_discovery(always(1), bars, fee_bps=0, slippage_bps=0)
        boundary = report["holdout"]["start_index"]
        changed = list(bars)
        for index in range(boundary, len(changed)):
            bar = changed[index]
            changed[index] = replace(bar, open=bar.open * 20, high=bar.high * 20, low=bar.low * 20, close=bar.close * 20)
        repeated = evaluate_discovery(always(1), changed, fee_bps=0, slippage_bps=0)
        self.assertEqual(report["train"], repeated["train"])
        self.assertEqual(report["validation"], repeated["validation"])
        self.assertEqual(report["holdout"]["status"], "unopened")
        self.assertNotIn("metrics", report["holdout"])

    def test_purge_uses_actual_label_receipt_and_embargo(self):
        bars = synthetic_bars(300, delay=250)
        report = evaluate_discovery(always(3), bars)
        embargo = report["plan"]["embargo_ms"]
        for segment, boundary in (("train", bars[report["plan"]["train"][1]].open_ts_ms),
                                  ("validation", bars[report["plan"]["validation"][1]].open_ts_ms)):
            for trade in report[segment]["trades"]:
                self.assertLess(trade["outcome_available_ts_ms"] + embargo, boundary)

    def test_gaps_and_mixed_instruments_are_rejected(self):
        bars = synthetic_bars(10)
        with self.assertRaises(DataQualityError):
            backtest(always(), bars[:3] + bars[4:])
        bars[3] = replace(bars[3], symbol="OTHER")
        with self.assertRaises(DataQualityError):
            backtest(always(), bars)

    def test_candle_close_drawdown_detects_adverse_position_path(self):
        bars = synthetic_bars(6, growth=0)
        bars[2] = replace(bars[2], low=49, close=50)
        result = backtest(always(3), bars, fee_bps=0, slippage_bps=0)
        self.assertEqual(result["metrics"]["net_return"], 0)
        self.assertGreater(result["metrics"]["max_drawdown"], 0.49)

    def test_repeat_results_are_identical(self):
        bars = synthetic_bars(160)
        self.assertEqual(evaluate_discovery(always(2), bars), evaluate_discovery(always(2), bars))


class ProductionGateTests(unittest.TestCase):
    def setUp(self):
        self.journal = EventStore(":memory:")
        self.memory = ExperimentStore(":memory:")
        self.settings = Settings(enable_autonomous_research=True)
        self.lab = StrategyLab(self.journal, self.memory, self.settings)

    def tearDown(self):
        self.journal.close()
        self.memory.close()

    def test_empty_database_gates_before_generation_or_evaluation(self):
        with patch.object(self.lab, "propose", side_effect=AssertionError("must not generate")), patch("apex_intel.strategy_lab.evaluate_discovery", side_effect=AssertionError("must not backtest")):
            result = self.lab.cycle()
        self.assertEqual(result["status"], "BLOCKED_WAITING_FOR_DATA")
        self.assertEqual(self.memory.stats()["trial_count"], 0)
        self.assertEqual(self.memory.stats()["hypothesis_count"], 0)

    def test_seven_days_of_imported_candles_cannot_open_gate(self):
        for bar in synthetic_bars(7, interval=DAY_MS):
            self.journal.append(event_from(bar, source="import"))
        with patch("apex_intel.strategy_lab.evaluate_discovery", side_effect=AssertionError("must not backtest")):
            result = self.lab.cycle()
        self.assertEqual(result["status"], "BLOCKED_WAITING_FOR_DATA")
        self.assertEqual(self.memory.stats()["trial_count"], 0)

    def test_disabled_flag_gates_before_research_scan(self):
        self.settings.enable_autonomous_research = False
        with patch.object(ResearchLab, "require_ready", side_effect=AssertionError("must not scan")):
            self.assertEqual(self.lab.cycle()["status"], "DISABLED")

    def test_status_and_catalog_do_not_execute_quality_scan(self):
        with patch.object(ResearchLab, "quality_report", side_effect=AssertionError("must be cheap")), patch("apex_intel.strategy_lab.backtest", side_effect=AssertionError("must not evaluate")):
            self.assertEqual(self.lab.status()["status"], "BLOCKED_WAITING_FOR_DATA")
            self.assertEqual(len(self.lab.catalog(limit=2)["families"]), 2)

    def test_proposal_progress_and_lineage_persist_without_a_dataset(self):
        first = self.lab.propose(4)
        second = self.lab.propose(4)
        self.assertFalse({item["id"] for item in first} & {item["id"] for item in second})
        self.memory.set_metadata("generation_cursor", self.lab.registry.hypothesis_count() + 1)
        mutated = self.lab.propose(1)[0]
        self.assertTrue(mutated["parent_ids"])
        self.assertTrue(mutated["origin"].startswith("mutation:"))
        self.assertEqual(self.memory.stats()["trial_count"], 0)

    def test_historical_or_fixture_callbacks_cannot_create_paper_evidence(self):
        for bar in synthetic_bars(3):
            event = event_from(bar)
            self.journal.append(event)
            self.assertEqual(self.lab.on_event(event), [])
        self.assertEqual(self.memory.stats()["prospective_observation_count"], 0)

    def test_synthetic_protocol_cycle_and_future_paper_receipts(self):
        """Mock the gate and journal transport solely to exercise integration.

        These generated values use the live wire label inside an isolated memory
        fixture. They are never production evidence or a real market backtest.
        """
        bars = [replace(bar, source="live") for bar in synthetic_bars(1200)]
        self.settings.research_trials_per_cycle = 1
        self.settings.paper_fee_bps = self.settings.paper_slippage_bps = 0
        clock = [bars[-1].end_ts_ms + 100]
        gate = {"evaluated_at_ms": clock[0], "streams": [{"venue": bars[0].venue, "symbol": bars[0].symbol,
            "interval_ms": MINUTE, "start_ts_ms": bars[0].open_ts_ms, "end_ts_ms": bars[-1].end_ts_ms,
            "closed_candles": len(bars)}]}
        with patch("apex_intel.strategy_lab.now_ms", side_effect=lambda: clock[0]), patch("apex_intel.experiment_store.now_ms", side_effect=lambda: clock[0]):
            with patch.object(ResearchLab, "require_ready", return_value=gate), patch.object(self.lab, "_load_dataset", return_value=bars):
                cycle = self.lab.cycle()
            self.assertEqual(cycle["status"], "COMPLETED", cycle)
            self.assertEqual(cycle["holdout_status"], "PASSED_WAITING_FOR_PROSPECTIVE_PAPER", cycle)
            version = self.memory.version(cycle["paper_version_id"])
            self.assertEqual(version["state"], "paper")
            self.assertFalse(self.lab.promote(version["id"])["allowed"])
            for bar in bars[-64:]:
                self.journal.append(event_from(bar, source="live"))
            observations = []
            future = synthetic_bars(1210)[1200:]
            future[0] = replace(future[0], volume=20)
            # Model sizing must remain frozen even after a configuration change.
            self.settings.paper_participation = 0.1
            self.settings.paper_order_quote = 10_000
            self.settings.paper_fee_bps = self.settings.paper_slippage_bps = 99
            for index, bar in enumerate(future):
                event = event_from(replace(bar, received_ts_ms=bar.end_ts_ms + 25), source="live")
                clock[0] = event.received_ts_ms
                self.journal.append(event)
                before_state = self.memory.paper_state(version["id"])
                new_observations = self.lab.on_event(event)
                observations.extend(new_observations)
                if new_observations:
                    # Simulate a process interruption after the immutable outcome
                    # committed but before the scheduling checkpoint advanced.
                    account = self.memory.paper_account(version["id"])
                    self.memory.save_paper_state(version["id"], before_state)
                    self.assertEqual(self.lab.on_event(event), [])
                    self.assertEqual(self.memory.paper_account(version["id"]), account)
                self.assertEqual(self.lab.on_event(event), [])
                if index == 0:
                    self.assertIsNone(self.memory.paper_state(version["id"])["pending"])
            self.assertGreaterEqual(len(observations), 1)
            for observation in observations:
                intent = self.memory.intent(observation["intent_id"])
                self.assertLessEqual(intent["registered_ts_ms"], observation["entry_ts_ms"])
                self.assertLessEqual(intent["decision"]["feature_available_ts_ms"], observation["entry_ts_ms"])
                self.assertLess(observation["entry_ts_ms"], observation["exit_ts_ms"])
                self.assertFalse(observation["actual_exchange_fills"])
                self.assertAlmostEqual(observation["net_return"], observation["exit_open"] / observation["entry_open"] - 1)
                self.assertEqual(observation["quote_notional"], 100)
                self.assertEqual(intent["decision"]["participation"], 0.01)
            state = self.memory.paper_state(version["id"])
            pending = state.get("pending") or state.get("position")
            next_intent = self.memory.intent(pending["intent_id"])
            self.assertAlmostEqual(next_intent["decision"]["quote_notional"], 100 * (1 + observations[-1]["net_return"]))
            self.assertEqual(self.memory.stats()["queued_hypothesis_count"], 0)
            self.assertEqual(self.memory.version(version["id"])["state"], "paper")


if __name__ == "__main__":
    unittest.main()
