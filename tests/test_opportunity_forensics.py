"""Synthetic forensic correctness only; no real database study or strategy search."""
from dataclasses import replace
import json
import sqlite3
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from apex_intel.models import MarketEvent, Settings
from apex_intel.opportunity_forensics import OpportunityForensics
from apex_intel.opportunity_memory import OpportunityMemory
from apex_intel.research import DAY_MS, HOUR_MS, MINUTE_MS, DataQualityError, ResearchGateError, label_event, validate_candle
from apex_intel.storage import EventStore
from tests.test_research import BASE, candle


GATE = {"status": "GO", "event_reconstruction_allowed": True, "minimum_coverage_ms": 7 * DAY_MS,
        "evaluated_at_ms": BASE + 3 * MINUTE_MS, "scope": "Synthetic correctness fixture, not real historical validation"}


def trade(identity, event_stamp, receipt, *, source="live"):
    return MarketEvent(identity, "fixture", "X/USDT", "trade", event_stamp, receipt,
        {"price": 100, "quantity": 2, "side": "buy", "quantity_verified": True, "side_verified": True}, source)


class OpportunityForensicsTests(unittest.TestCase):
    def setUp(self):
        self.store = EventStore(":memory:")
        self.memory = OpportunityMemory(":memory:")
        self.settings = Settings()
        self.forensics = OpportunityForensics(self.store, self.memory, self.settings)
        # Fabricated source fields exercise receipt logic only. The normal gate
        # is mocked only within individual tests that explicitly need pure logic.
        self.anchor = candle(0, source="live", event_id="anchor")
        self.future = candle(1, source="live", event_id="future", high=150, close=100)
        self.store.append_many([self.anchor, self.future])
        self.label = label_event(validate_candle(self.anchor), [validate_candle(self.future)], MINUTE_MS)
        self.store.save_research_events([self.label])
        self.onset = self.anchor.received_ts_ms
        self.cutoff = self.future.received_ts_ms + MINUTE_MS

    def tearDown(self):
        self.memory.close()
        self.store.close()

    def reconstruct_fixture(self, **values):
        with patch.object(self.forensics.lab, "require_ready", return_value=GATE):
            return self.forensics.reconstruct(self.label["id"], as_of_ms=values.get("as_of_ms", self.cutoff))

    def test_production_reconstruction_and_queue_fail_closed_on_insufficient_data(self):
        with self.assertRaises(ResearchGateError):
            self.forensics.reconstruct(self.label["id"])
        self.assertEqual(self.memory.summary()["opportunity_count"], 0)
        self.assertEqual(self.memory.job(self.label["id"])["status"], "blocked")
        self.forensics.enqueue(self.label["id"])
        result = self.forensics.process_queue()
        self.assertEqual(result["items"][0]["status"], "blocked")
        self.assertFalse(result["strategy_search_performed"])

    def test_precursor_windows_exclude_late_imported_and_future_evidence(self):
        early = trade("early", self.onset - 10_000, self.onset - 9_000)
        late = trade("late", self.onset - 9_000, self.onset + 10)
        imported = trade("imported", self.onset - 8_000, self.onset + 20, source="import")
        future = trade("future-market", self.onset + 100, self.onset - 100)
        self.store.append_many([early, late, imported, future])
        result = self.reconstruct_fixture()
        self.assertEqual([row["name"] for row in result["precursor_windows"]], ["24h", "12h", "4h", "1h", "immediate"])
        for window in result["precursor_windows"]:
            self.assertIn("early", window["evidence_event_ids"])
            self.assertNotIn("late", window["evidence_event_ids"])
            self.assertNotIn("imported", window["evidence_event_ids"])
            self.assertNotIn("future-market", window["evidence_event_ids"])
            self.assertEqual(window["late_unavailable_at_cutoff_ids"], ["anchor", "late"])
            self.assertEqual(window["imported_context_ids"], ["imported"])
        self.assertEqual(result["event_reference"]["lower_ts_ms"], self.onset)
        self.assertFalse(result["event_reference"]["exact_intrabar_onset_known"])
        self.assertIn("late", self.memory.protected_event_ids())
        self.assertIn("imported", self.memory.protected_event_ids())
        self.assertFalse(result["availability"]["historical_imports_count_as_live"])

    def test_received_after_analysis_as_of_context_is_not_visible(self):
        self.store.append(trade("not-yet-received", self.onset - 100, self.cutoff + 100))
        result = self.reconstruct_fixture()
        self.assertNotIn("not-yet-received", set().union(*map(set, result["evidence"].values())))

    def test_actual_alerts_join_only_before_onset_with_available_evidence(self):
        self.store.append_many([trade("support", self.onset - 1000, self.onset - 900),
                                trade("too-late-for-alert", self.onset - 800, self.onset - 400)])
        self.store.save_signal({"id": "valid-alert", "created_ts_ms": self.onset - 500,
            "venue": "fixture", "symbol": "X/USDT", "state": "PRE_BREAKOUT", "evidence_event_ids": ["support"]})
        self.store.save_signal({"id": "invalid-evidence-alert", "created_ts_ms": self.onset - 500,
            "venue": "fixture", "symbol": "X/USDT", "state": "PRE_BREAKOUT", "evidence_event_ids": ["too-late-for-alert"]})
        self.store.save_signal({"id": "after-onset", "created_ts_ms": self.onset + 1,
            "venue": "fixture", "symbol": "X/USDT", "state": "BREAKOUT_CONFIRMED", "evidence_event_ids": ["support"]})
        result = self.reconstruct_fixture()
        alerts = {row["id"]: row for row in result["links"]["alerts"]}
        self.assertEqual(set(alerts), {"valid-alert", "invalid-evidence-alert"})
        self.assertEqual(alerts["valid-alert"]["point_in_time_evidence_status"], "VERIFIED_ORIGINAL_RECEIPTS")
        self.assertEqual(alerts["invalid-evidence-alert"]["point_in_time_evidence_status"], "UNVERIFIED")
        self.assertFalse(alerts["valid-alert"]["successful_prediction_claimed"])
        self.assertEqual(result["legacy_boundary_evaluation"]["evaluated_alerts"], 1)
        self.assertIsNone(result["detections"]["validated_missed_strategy_count"])
        self.assertFalse(result["detections"]["retrospective_model_scoring_performed"])

    def test_linked_paper_outcomes_are_separate_from_precursor_evidence(self):
        self.store.append(trade("support", self.onset - 1000, self.onset - 900))
        self.store.append(trade("actual-fill-source", self.onset + 1000, self.onset + 1000))
        self.store.save_signal({"id": "alert", "created_ts_ms": self.onset - 500,
            "venue": "fixture", "symbol": "X/USDT", "state": "PRE_BREAKOUT", "evidence_event_ids": ["support"]})
        self.store.save_paper_trade({"id": "paper-fill", "created_ts_ms": self.onset + 1000,
            "venue": "fixture", "symbol": "X/USDT", "signal_id": "alert", "evidence_event_ids": ["actual-fill-source"], "paper": True})
        result = self.reconstruct_fixture()
        self.assertEqual(result["links"]["paper_outcomes"][0]["id"], "paper-fill")
        self.assertEqual(result["evidence"]["paper_outcome"], ["actual-fill-source"])
        self.assertNotIn("actual-fill-source", result["evidence"]["precursor"])
        self.assertEqual(result["links"]["paper_outcomes"][0]["point_in_time_evidence_status"], "VERIFIED_ORIGINAL_RECEIPTS")

    def test_paper_outcome_sources_must_exist_and_be_live_and_available_at_original_creation(self):
        self.store.append_many([trade("support", self.onset - 1000, self.onset - 900),
            trade("unavailable-source", self.onset + 500, self.cutoff + 1),
            trade("imported-source", self.onset + 500, self.onset + 500, source="import")])
        self.store.save_signal({"id": "alert", "created_ts_ms": self.onset - 500,
            "venue": "fixture", "symbol": "X/USDT", "state": "PRE_BREAKOUT", "evidence_event_ids": ["support"]})
        for identity, source in (("missing", "absent-source"), ("future-source", "unavailable-source"),
                                 ("imported", "imported-source"), ("early-creation", "future")):
            self.store.save_paper_trade({"id": identity, "created_ts_ms": self.onset + 1000,
                "venue": "fixture", "symbol": "X/USDT", "signal_id": "alert", "evidence_event_ids": [source], "paper": True})
        result = self.reconstruct_fixture()
        self.assertEqual(len(result["links"]["paper_outcomes"]), 4)
        for value in result["links"]["paper_outcomes"]:
            self.assertEqual(value["point_in_time_evidence_status"], "UNVERIFIED")
            self.assertEqual(value["outcome_status"], "UNVERIFIED_RECORDED_OUTCOME")
            self.assertTrue(value["unavailable_evidence_ids"])
        self.assertEqual(result["availability"]["outcome_evidence_status"], "UNVERIFIED")
        self.assertTrue(result["availability"]["precursor_market_and_receipt_time_bounded"])

    def test_missing_or_conflicting_outcome_sources_cannot_create_memory(self):
        corrupted = {**self.label, "mfe_return": .9}
        self.store._conn.execute("UPDATE research_events SET payload=? WHERE id=?", (json.dumps(corrupted), self.label["id"]))
        self.store._conn.commit()
        with self.assertRaises(DataQualityError):
            self.reconstruct_fixture()
        self.assertEqual(self.memory.summary()["opportunity_count"], 0)

    def test_as_of_cannot_observe_completed_future_or_change_censorship(self):
        with self.assertRaises(DataQualityError):
            self.reconstruct_fixture(as_of_ms=self.onset)
        self.assertEqual(self.memory.summary()["opportunity_count"], 0)

    def test_censored_outcome_stays_censored_even_when_later_path_now_exists(self):
        censored = label_event(validate_candle(self.anchor), [], MINUTE_MS)
        self.store._conn.execute("UPDATE research_events SET payload=? WHERE id=?", (json.dumps(censored), censored["id"]))
        self.store._conn.commit()
        result = self.reconstruct_fixture()
        self.assertFalse(result["label"]["complete"])
        self.assertEqual(result["label"]["outcome_type"], "censored")
        self.assertIsNone(result["label"]["failed_breakout"])
        self.assertIsNone(result["detections"]["missed_strategy_ids"])

    def test_failed_breakout_uses_first_observed_breakout_candle(self):
        self.store = self._replace_store()
        self.forensics = OpportunityForensics(self.store, self.memory, self.settings)
        failure = candle(1, source="live", event_id="failed-future", high=105, low=90, close=95)
        self.store.append_many([self.anchor, failure])
        self.label = label_event(validate_candle(self.anchor), [validate_candle(failure)], MINUTE_MS)
        self.store.save_research_events([self.label])
        result = self.reconstruct_fixture()
        self.assertEqual(result["label"]["outcome_type"], "failed_breakout")
        self.assertEqual(result["event_reference"]["threshold_return"], .02)
        self.assertEqual(result["event_reference"]["event_id"], "failed-future")

    def _replace_store(self):
        self.store.close()
        return EventStore(":memory:")

    def test_budget_exhaustion_never_saves_a_partial_evidence_claim(self):
        self.store.append_many(trade(f"candidate-{i}", self.onset - 1000 + i, self.onset - 500 + i) for i in range(5))
        self.forensics = OpportunityForensics(self.store, self.memory, replace(self.settings, forensics_event_budget=3))
        with self.assertRaisesRegex(DataQualityError, "budget exhausted"):
            self.reconstruct_fixture()
        self.assertEqual(self.memory.summary()["opportunity_count"], 0)
        self.assertEqual(self.memory.job(self.label["id"])["status"], "blocked")

    def test_fixture_contamination_is_never_silently_eligible(self):
        self.store.append(trade("fixture-contamination", self.onset - 1000, self.onset - 900, source="fixture"))
        with self.assertRaises(DataQualityError):
            self.reconstruct_fixture()

    def test_unavailable_covariates_and_unobserved_strategy_misses_stay_unknown(self):
        result = self.reconstruct_fixture()
        self.assertEqual(result["regime"], {"value": None, "status": "UNAVAILABLE", "reason": "No original point-in-time regime assignments were persisted."})
        self.assertEqual(result["detections"]["could_have_detected_earlier"], "UNTESTED")
        self.assertIsNone(result["detections"]["validated_missed_strategy_count"])
        self.assertIsNone(result["probability"])
        self.assertIn("wallet_cohorts", result["unavailable_covariates"])
        self.assertFalse(result["strategy_search_performed"])

    def test_queue_processing_is_explicit_and_does_not_run_on_reads(self):
        self.forensics.enqueue(self.label["id"])
        self.memory.summary()
        self.memory.page()
        self.assertEqual(self.memory.job(self.label["id"])["status"], "queued")
        with patch.object(self.forensics.lab, "require_ready", return_value=GATE):
            result = self.forensics.process_queue(limit=1)
        self.assertEqual(result["items"][0]["status"], "completed")

    def test_actual_model_intents_and_outcomes_join_without_retrospective_scoring(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        connection.executescript("""
            CREATE TABLE models(id TEXT,hypothesis_id TEXT,created_ts_ms INTEGER,state TEXT,scope TEXT);
            CREATE TABLE intents(id TEXT,version_id TEXT,registered_ts_ms INTEGER,decision_json TEXT);
            CREATE TABLE observations(id TEXT,intent_id TEXT,created_ts_ms INTEGER,observation_json TEXT);
        """)
        self.store.append(trade("model-source", self.onset - 1000, self.onset - 900))
        for version in ("actual", "unknown", "unverified"):
            connection.execute("INSERT INTO models VALUES(?,?,?,?,?)", (version, "hypothesis", self.onset - 2000, "retired", "fixture|X/USDT|60000"))
        decision = {"decision_ts_ms": self.onset - 500, "feature_available_ts_ms": self.onset - 900,
                    "evidence_event_ids": ["model-source"]}
        connection.execute("INSERT INTO intents VALUES(?,?,?,?)", ("intent", "actual", self.onset - 400, json.dumps(decision)))
        connection.execute("INSERT INTO intents VALUES(?,?,?,?)", ("intent-unverified", "unverified", self.onset - 400, json.dumps(decision)))
        outcome = {"id": "observation", "intent_id": "intent", "version_id": "actual",
                   "outcome_available_ts_ms": self.onset + MINUTE_MS, "evidence_event_ids": ["model-source", "future"]}
        connection.execute("INSERT INTO observations VALUES(?,?,?,?)", ("observation", "intent", self.onset + MINUTE_MS, json.dumps(outcome)))
        self.store.append(trade("unavailable-model-source", self.onset + MINUTE_MS, self.cutoff + 10))
        unknown_outcome = {**outcome, "id": "unverified-observation", "intent_id": "intent-unverified", "version_id": "unverified",
                           "evidence_event_ids": ["unavailable-model-source"]}
        connection.execute("INSERT INTO observations VALUES(?,?,?,?)", ("unverified-observation", "intent-unverified", self.onset + MINUTE_MS, json.dumps(unknown_outcome)))
        connection.commit()
        try:
            self.forensics = OpportunityForensics(self.store, self.memory, self.settings, experiments=SimpleNamespace(_conn=connection))
            result = self.reconstruct_fixture()
        finally:
            connection.close()
        assessments = {row["version_id"]: row for row in result["detections"]["model_assessments"]}
        self.assertEqual(assessments["actual"]["assessment"], "RECORDED_DETECTION")
        self.assertEqual(assessments["unknown"]["assessment"], "UNKNOWN_MONITORING_ELIGIBILITY")
        self.assertIsNone(assessments["unknown"]["missed"])
        self.assertEqual(result["links"]["model_outcomes"][0]["id"], "observation")
        self.assertEqual(result["links"]["model_outcomes"][0]["point_in_time_evidence_status"], "VERIFIED_ORIGINAL_RECEIPTS")
        self.assertEqual(result["links"]["model_outcomes"][1]["outcome_status"], "UNVERIFIED_RECORDED_OUTCOME")
        intents = {value["id"]: value for value in result["links"]["model_intents"]}
        self.assertEqual(intents["intent-unverified"]["outcome_status"], "UNVERIFIED_RECORDED_OUTCOME")
        self.assertEqual(result["availability"]["outcome_evidence_status"], "UNVERIFIED")
        self.assertNotIn("future", result["evidence"]["precursor"])

    def test_gated_synthetic_catalogue_keeps_all_labels_and_reports_unqueued_work(self):
        self.store = self._replace_store()
        self.forensics = OpportunityForensics(self.store, self.memory, self.settings)
        self.store.append_many(candle(index, interval=HOUR_MS, source="live", event_id=f"synthetic-hour-{index}", high=105)
                               for index in range(169))
        result = self.forensics.catalogue(HOUR_MS, limit=2)
        self.assertEqual(result["persisted_label_count"], 169)
        self.assertEqual(result["queued_count"], 2)
        self.assertEqual(result["remaining_to_queue"], 167)
        self.assertTrue(result["exhausted"])
        repeated = self.forensics.catalogue(HOUR_MS, limit=2)
        self.assertEqual(repeated["queued_count"], 2)
        self.assertEqual(self.memory.queue()["total"], 4)
        self.assertEqual(self.memory.summary()["opportunity_count"], 0)


if __name__ == "__main__":
    unittest.main()
