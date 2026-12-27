"""Pure synthetic definition tests; no historical market search is performed."""
import itertools
import unittest

from apex_intel.strategies import (
    DEFAULT_REGISTRY, FamilySpec, FeatureValue, Hypothesis, StrategyRegistry,
    combine_hypotheses, evaluate_condition, lazy_combinations, mutate_hypothesis,
    validate_condition,
)


CONDITION = {"op": "gt", "left": {"feature": "roc_12"}, "right": {"parameter": "minimum"}}


class StrategyDefinitionsTests(unittest.TestCase):
    def test_unknown_feature_is_unavailable_not_a_signal(self):
        value = evaluate_condition(CONDITION, {}, {"minimum": 0.1})
        self.assertIsNone(value.value)
        self.assertEqual(value.missing, ("roc_12",))

    def test_future_received_feature_cannot_vote(self):
        value = evaluate_condition(CONDITION, {"roc_12": FeatureValue(0.2, 101, ("a",))}, {"minimum": 0.1}, decision_ts_ms=100)
        self.assertIsNone(value.value)
        self.assertIn("not_yet_available", value.missing[0])

    def test_boolean_unknown_is_never_inverted_into_true(self):
        condition = {"op": "not", "condition": CONDITION}
        self.assertIsNone(evaluate_condition(condition, {}, {"minimum": 0.1}).value)
        other = {"op": "all", "conditions": [CONDITION, {"op": "lt", "left": 1, "right": 0}]}
        self.assertFalse(evaluate_condition(other, {}, {"minimum": 0.1}).value)

    def test_dsl_rejects_code_unknown_fields_and_nonfinite_values(self):
        for condition in ({"op": "eval", "code": "__import__('os')"},
                          {"op": "gt", "left": "__import__('os')", "right": 0},
                          {"op": "gt", "left": 1, "right": float("nan")},
                          {"op": "gt", "left": 1, "right": 0, "execute": "x"}):
            with self.subTest(condition=condition), self.assertRaises(ValueError):
                validate_condition(condition)

    def test_fingerprints_and_mutation_lineage_are_deterministic(self):
        parent = Hypothesis(("momentum",), CONDITION, {"minimum": 0.1})
        one = mutate_hypothesis(parent, seed=7, ordinal=3)
        two = mutate_hypothesis(parent, seed=7, ordinal=3)
        self.assertEqual(one.as_dict(), two.as_dict())
        self.assertNotEqual(one.fingerprint, parent.fingerprint)
        self.assertEqual(one.parent_ids, (parent.id,))
        self.assertEqual(one.generation, 1)
        self.assertEqual(one.as_dict()["state"], "experimental")
        self.assertIsNone(one.as_dict()["probability"])

    def test_combination_is_order_independent_and_keeps_parameter_namespaces(self):
        left = Hypothesis(("momentum",), CONDITION, {"minimum": 0.1})
        right = Hypothesis(("trend",), {"op": "gt", "left": {"feature": "ema_gap_12_26"}, "right": {"parameter": "minimum"}}, {"minimum": 0.01})
        combined = combine_hypotheses([left, right])
        self.assertEqual(combined.id, combine_hypotheses([right, left]).id)
        self.assertEqual(len(combined.parameters), 2)
        self.assertTrue(evaluate_condition(combined.condition, {"roc_12": 0.2, "ema_gap_12_26": 0.02}, combined.parameters).value)
        self.assertFalse(evaluate_condition(combined.condition, {"roc_12": 0.02, "ema_gap_12_26": 0.02}, combined.parameters).value)

    def test_serialized_tampering_is_rejected(self):
        parent = Hypothesis(("momentum",), CONDITION, {"minimum": 0.1})
        serialized = parent.as_dict()
        self.assertEqual(Hypothesis.from_dict(serialized).id, parent.id)
        serialized["parameters"]["minimum"] = 0.3
        with self.assertRaises(ValueError):
            Hypothesis.from_dict(serialized)

    def test_registry_is_dynamic_and_grid_is_lazy(self):
        registry = StrategyRegistry()
        registry.register(FamilySpec("custom", "Custom indicator", ("closed_ohlcv",), CONDITION,
                                     {"minimum": range(10_000)}, (1, 2)))
        self.assertEqual(registry.hypothesis_count(), 20_000)
        iterator = registry.hypotheses()
        self.assertIs(iter(iterator), iterator)
        first = list(itertools.islice(iterator, 3))
        self.assertEqual(first[0].id, registry.hypothesis_at(0).id)
        self.assertEqual(first[2].id, registry.hypothesis_at(2).id)
        self.assertEqual(registry.hypothesis_at(19_999).parameters["minimum"], 9999)
        with self.assertRaises(ValueError):
            registry.register(registry.get("custom"))

    def test_missing_capabilities_do_not_generate_fake_strategies(self):
        catalogue = {row["name"]: row for row in DEFAULT_REGISTRY.list_specs()}
        self.assertEqual(catalogue["order_flow"]["status"], "blocked_missing_data")
        self.assertEqual(catalogue["machine_learning"]["status"], "catalogue_only")
        generated = {name for hypothesis in DEFAULT_REGISTRY.hypotheses() for name in hypothesis.family_ids}
        self.assertIn("trend", generated)
        self.assertNotIn("order_flow", generated)
        with_flow = list(DEFAULT_REGISTRY.hypotheses(capabilities=("closed_ohlcv", "point_in_time_aggressor_trades"), family_names=("order_flow",)))
        self.assertTrue(with_flow)

    def test_lazy_combinations_keep_lineage(self):
        hypotheses = [Hypothesis(("momentum",), CONDITION, {"minimum": value}) for value in (0.1, 0.2, 0.3)]
        combined = list(lazy_combinations(hypotheses))
        self.assertEqual(len(combined), 3)
        self.assertTrue(all(len(item.parent_ids) == 2 for item in combined))


if __name__ == "__main__":
    unittest.main()
