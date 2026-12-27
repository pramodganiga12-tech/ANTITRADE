"""Temporary synthetic governance fixtures, never claims about market performance."""
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from apex_intel.experiment_store import (
    ExperimentStore, GovernanceError, ValidationPolicy, _computed_artifact,
    performance_blockers, research_database_path, return_metrics, sign_test_p_value,
)
from apex_intel.strategies import canonical_json, fingerprint
from apex_intel.strategy_lab import backtest, evaluate_discovery
from tests.test_strategy_lab import BASE, always, synthetic_bars


def seed_synthetic_version(store, *, ordinal=1, state="paper", scope="fixture|SYNTH/USDT|60000"):
    """Direct isolated fixture setup for state-transition tests, not a public API.

    Its synthetic provenance intentionally makes normal promotion fail. Tests of
    the transaction machinery mock the evidence decision explicitly, separately
    from tests that check the real evidence rules.
    """
    hypothesis = always(ordinal)
    store.add_hypothesis(hypothesis)
    policy = ValidationPolicy()
    config = {"policy": policy.as_dict(), "fee_bps": 10, "slippage_bps": 5}
    trial, _ = store.begin_trial(hypothesis, f"synthetic-data-{ordinal}", config)
    result = {"synthetic_fixture": True}
    store.finish_trial(trial["id"], result=result)
    metrics = return_metrics([0.01] * 80)
    artifact = {"trial_id": trial["id"], "hypothesis_id": hypothesis.id,
        "dataset_id": f"synthetic-data-{ordinal}", "scope": scope,
        "provenance": "synthetic_fixture_governance_test", "gate_fingerprint": None,
        "data_manifest": {"sources": ["fixture"]},
        "discovery_result_fingerprint": fingerprint(result), "holdout_id": "fixture-only",
        "validation": {"metrics": metrics}, "holdout": {"metrics": metrics},
        "validation_passed": True, "holdout_passed": True,
        "policy": policy.as_dict(), "costs": {"fee_bps": 10, "slippage_bps": 5}, "probability": None}
    version_id = f"synthetic-model-{ordinal}"
    with store._conn:
        store._conn.execute("INSERT INTO models VALUES(?,?,?,?,?,?,?,?,?,?)",
            (version_id, hypothesis.id, trial["id"], scope, canonical_json(artifact), fingerprint(artifact), state, BASE, None, None))
    return store.version(version_id)


class ExperimentMemoryTests(unittest.TestCase):
    def test_failures_and_dedupe_survive_reopening(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "research.sqlite3"
            with ExperimentStore(path) as store:
                trial, created = store.begin_trial(always(), "synthetic-A", {"cost": 1})
                self.assertTrue(created)
                store.finish_trial(trial["id"], error="Missing synthetic feature")
            with ExperimentStore(path) as store:
                repeated, created = store.begin_trial(always(), "synthetic-A", {"cost": 1})
                self.assertFalse(created)
                self.assertEqual(repeated["status"], "failed")
                self.assertEqual(store.stats()["trial_count"], 1)
                self.assertIn("Missing synthetic feature", repeated["error"])

    def test_all_attempted_trials_include_failures_and_unfinished_attempts(self):
        with ExperimentStore(":memory:") as store:
            first, _ = store.begin_trial(always(), "A", {})
            store.finish_trial(first["id"], error="failed")
            second, _ = store.begin_trial(always(), "B", {})
            store.finish_trial(second["id"], result={"synthetic": True})
            store.begin_trial(always(), "C", {})
            stats = store.stats()
            self.assertEqual(stats["trial_count"], 3)
            self.assertEqual(stats["trials_by_status"], {"evaluated": 1, "failed": 1, "started": 1})

    def test_finished_results_cannot_be_overwritten(self):
        with ExperimentStore(":memory:") as store:
            trial, _ = store.begin_trial(always(), "A", {})
            store.finish_trial(trial["id"], error="failed")
            with self.assertRaises(GovernanceError):
                store.finish_trial(trial["id"], result={"win_fraction": 1})

    def test_catalogue_pagination_is_not_a_lifetime_cap(self):
        with ExperimentStore(":memory:") as store:
            for index in range(17):
                store.begin_trial(always(), str(index), {})
            first, second = store.list_experiments(10, 0), store.list_experiments(10, 10)
            self.assertEqual((len(first), len(second)), (10, 7))
            self.assertFalse({row["id"] for row in first} & {row["id"] for row in second})
            self.assertEqual(store.stats()["trial_count"], 17)

    def test_holdout_is_burned_once_across_overlapping_datasets(self):
        with ExperimentStore(":memory:") as store:
            h1, h2 = always(), always(2)
            t1, _ = store.begin_trial(h1, "A", {})
            t2, _ = store.begin_trial(h2, "B", {})
            first = store.claim_holdout(dataset_id="A", hypothesis_id=h1.id, trial_id=t1["id"], scope="fixture", start_ts_ms=100, end_ts_ms=200)
            self.assertIsNotNone(first)
            repeated = store.claim_holdout(dataset_id="B", hypothesis_id=h2.id, trial_id=t2["id"], scope="fixture", start_ts_ms=190, end_ts_ms=290)
            self.assertIsNone(repeated)
            fresh = store.claim_holdout(dataset_id="B", hypothesis_id=h2.id, trial_id=t2["id"], scope="fixture", start_ts_ms=200, end_ts_ms=300)
            self.assertIsNotNone(fresh)
            self.assertEqual(store.stats()["holdouts_consumed"], 2)

    def test_audit_is_immutable_and_records_failure(self):
        with ExperimentStore(":memory:") as store:
            trial, _ = store.begin_trial(always(), "A", {})
            store.finish_trial(trial["id"], error="synthetic failure")
            self.assertEqual(store.list_audit()[0]["action"], "trial_failed")
            with self.assertRaises(sqlite3.IntegrityError):
                store._conn.execute("DELETE FROM audit")
            store._conn.rollback()

    def test_separate_database_path_is_predictable(self):
        self.assertEqual(research_database_path("data/apex.sqlite3"), "data/apex.research.sqlite3")
        self.assertEqual(research_database_path(":memory:"), ":memory:")

    def test_retention_guard_preserves_trial_and_inflight_paper_evidence(self):
        with ExperimentStore(":memory:") as store:
            model = seed_synthetic_version(store)
            store.register_dataset({"dataset_id": "fixture-manifest", "event_ids": ["source-a", "source-b"]})
            store.save_paper_state(model["id"], {"position": {"feature_event_ids": ["decision-source"], "path_event_ids": ["entry-source", "held-source"]}})
            with store.retention_guard() as identifiers:
                self.assertEqual(identifiers, {"source-a", "source-b", "decision-source", "entry-source", "held-source"})
            run_id = store.start_run({"synthetic": True})
            self.assertEqual(store.stats()["running_run_count"], 1)
            with self.assertRaises(GovernanceError):
                with store.retention_guard():
                    self.fail("An active research run must block pruning")
            store.finish_run(run_id, "completed", {})
            self.assertEqual(store.stats()["running_run_count"], 0)
            with store.retention_guard() as identifiers:
                self.assertIn("source-a", identifiers)


class StatisticalPolicyTests(unittest.TestCase):
    def test_exact_sign_test_handles_ties_small_samples_and_many_trials(self):
        self.assertIsNone(sign_test_p_value([]))
        self.assertEqual(sign_test_p_value([0, 0, 0]), 1)
        self.assertAlmostEqual(sign_test_p_value([1, 1, 1]), 0.125)
        self.assertAlmostEqual(sign_test_p_value([1, 1, -1]), 0.5)
        self.assertGreaterEqual(sign_test_p_value([1] * 2000), 0)

    def test_multiple_testing_includes_the_entire_trial_count(self):
        policy = ValidationPolicy(min_trades=10, min_paper_observations=20)
        metrics = return_metrics([0.01] * 20)
        self.assertEqual(performance_blockers(metrics, policy, trial_count=1, trial_ordinal=1), [])
        self.assertTrue(performance_blockers(metrics, policy, trial_count=1_000_000, trial_ordinal=1))
        self.assertTrue(performance_blockers(metrics, policy, trial_count=1, trial_ordinal=1000))

    def test_high_win_fraction_cannot_override_negative_net_expectancy(self):
        metrics = return_metrics([0.01] * 40 + [-0.8])
        blockers = performance_blockers(metrics, ValidationPolicy(), trial_count=1, trial_ordinal=1)
        self.assertTrue(any("Net returns" in reason for reason in blockers))
        self.assertTrue(any("Drawdown" in reason for reason in blockers))

    def test_sequential_paper_looks_spend_additional_alpha(self):
        policy = ValidationPolicy(min_trades=10, min_paper_observations=20)
        metrics = {"trade_count": 20, "net_return": 0.2, "mean_trade_return": 0.01,
                   "max_drawdown": 0.1, "sign_test_p_value": 0.001}
        first = performance_blockers(metrics, policy, trial_count=1, trial_ordinal=1, paper=True)
        self.assertEqual(first, [])
        self.assertEqual(first, performance_blockers(metrics, policy, trial_count=1, trial_ordinal=1, paper=True))
        metrics["trade_count"] = 21
        self.assertTrue(performance_blockers(metrics, policy, trial_count=1, trial_ordinal=1, paper=True))


class GovernanceTests(unittest.TestCase):
    def test_retried_intent_returns_original_durable_identity(self):
        with ExperimentStore(":memory:") as store:
            model = seed_synthetic_version(store)
            decision = {"decision_event_id": "fixture-event", "decision_ts_ms": BASE + 1000,
                        "feature_available_ts_ms": BASE + 1000, "evidence_event_ids": ["fixture-event"]}
            original = store.register_intent(model["id"], decision)
            repeated = store.register_intent(model["id"], {**decision, "decision_ts_ms": BASE + 2000})
            self.assertEqual(original, repeated)
            self.assertEqual(store.intent(original)["decision"]["decision_ts_ms"], BASE + 1000)
            self.assertEqual(sum(row["action"] == "prospective_intent" for row in store.list_audit()), 1)

    def test_external_numeric_scores_are_not_validation_artifacts(self):
        with ExperimentStore(":memory:") as store:
            with self.assertRaises(GovernanceError):
                store.seal_validation({"validation_passed": True, "holdout_passed": True, "net_return": 999, "confidence": 0.999})
            with self.assertRaises(GovernanceError):
                store.record_observation({"net_return": 999, "source": "live"})

    def test_fixture_validation_cannot_be_sealed_as_verified_live(self):
        with ExperimentStore(":memory:") as store:
            hypothesis = always()
            bars = synthetic_bars(200)
            report = evaluate_discovery(hypothesis, bars)
            trial, _ = store.begin_trial(hypothesis, report["manifest"]["dataset_id"], {})
            store.finish_trial(trial["id"], result=report)
            artifact = _computed_artifact({"trial_id": trial["id"], "hypothesis_id": hypothesis.id,
                "dataset_id": trial["dataset_id"], "discovery_result_fingerprint": fingerprint(report),
                "provenance": "live_gate_verified", "gate_fingerprint": "not-a-real-gate",
                "data_manifest": report["manifest"]})
            with self.assertRaises(GovernanceError):
                store.seal_validation(artifact)

    def test_no_paper_observations_means_no_promotion_even_with_high_scores(self):
        with ExperimentStore(":memory:") as store:
            model = seed_synthetic_version(store)
            review = store.promote(model["id"])
            self.assertFalse(review["allowed"])
            self.assertTrue(any("100 prospective" in reason for reason in review["blockers"]))
            self.assertTrue(any("verified live" in reason for reason in review["blockers"]))
            self.assertEqual(store.version(model["id"])["state"], "paper")
            self.assertEqual(store.stats()["champions"], {})
            self.assertEqual(store.list_audit()[0]["action"], "promotion_blocked")

    def test_retirement_and_rollback_never_allow_an_unapproved_version(self):
        with ExperimentStore(":memory:") as store:
            model = seed_synthetic_version(store)
            with self.assertRaises(GovernanceError):
                store.rollback(model["id"], "test rollback")
            retired = store.retire(model["id"], "synthetic degradation")
            self.assertEqual(retired["state"], "retired")
            with self.assertRaises(GovernanceError):
                store.rollback(model["id"], "test rollback")
            self.assertIn("model_retired", [row["action"] for row in store.list_audit()])

    def test_champion_switch_and_rollback_are_atomic_and_audited(self):
        with ExperimentStore(":memory:") as store:
            first = seed_synthetic_version(store, ordinal=1)
            second = seed_synthetic_version(store, ordinal=2)
            # Evidence validation is tested separately. Here the isolated fixture
            # exercises the transaction state machine, never a market experiment.
            with patch.object(store, "promotion_review", side_effect=lambda version_id: {"allowed": True, "blockers": [], "version_id": version_id}):
                store.promote(first["id"])
                store.promote(second["id"])
                self.assertEqual(store.version(first["id"])["state"], "superseded")
                store.rollback(first["id"], "synthetic rollback transaction test")
            self.assertEqual(store.stats()["champions"][first["scope"]], first["id"])
            self.assertEqual(store.version(second["id"])["state"], "superseded")
            self.assertEqual(store.list_audit()[0]["action"], "shadow_rollback")

    def test_failed_rollback_restores_previous_champion_transaction(self):
        with ExperimentStore(":memory:") as store:
            first = seed_synthetic_version(store, ordinal=1)
            second = seed_synthetic_version(store, ordinal=2)
            with patch.object(store, "promotion_review", return_value={"allowed": True, "blockers": []}):
                store.promote(first["id"])
                store.promote(second["id"])
            with self.assertRaises(GovernanceError):
                store.rollback(first["id"], "synthetic rejection test")
            self.assertEqual(store.stats()["champions"][first["scope"]], second["id"])

    def test_artifacts_cannot_be_silently_overwritten(self):
        with ExperimentStore(":memory:") as store:
            model = seed_synthetic_version(store)
            with self.assertRaises(sqlite3.IntegrityError):
                store._conn.execute("UPDATE models SET artifact_json='{}' WHERE id=?", (model["id"],))
            store._conn.rollback()


if __name__ == "__main__":
    unittest.main()
