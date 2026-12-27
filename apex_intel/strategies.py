"""Serializable strategy hypotheses, a safe condition language and a registry.

Definitions are data, never Python expressions. Registering a family does not
claim that its required point-in-time observations exist or that it is profitable.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import itertools
import json
import math
import random
from typing import Any, Iterable, Iterator, Mapping, Sequence


DSL_VERSION = "conditions-v1"
OPERATORS = {"gt", "ge", "lt", "le", "eq", "ne"}
OHLCV_FEATURES = frozenset({
    "ema_gap_12_26", "roc_3", "roc_12", "rsi_14", "zscore_20",
    "volume_ratio_20", "volatility_20", "atr_ratio_14", "compression_20",
    "breakout_20", "range_position_20", "signed_volume_20",
})


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def fingerprint(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError("Strategy quantities must be finite numbers")
    return float(value)


def _name(value: Any) -> str:
    if not isinstance(value, str) or not value or len(value) > 160 or not all(c.isalnum() or c in "_-." for c in value):
        raise ValueError("Invalid feature or parameter name")
    return value


def validate_condition(condition: Mapping[str, Any], *, depth: int = 0) -> set[str]:
    """Validate the closed grammar; return its referenced feature names.

    Depth is an expression resource budget, not a strategy catalogue limit.
    Unknown fields, code, attribute traversal and non-finite numbers are refused.
    """
    if not isinstance(condition, dict) or depth > 32:
        raise ValueError("Condition must be an object with at most 32 nesting levels")
    op = condition.get("op")
    if op in {"all", "any"}:
        if set(condition) != {"op", "conditions"}:
            raise ValueError("Boolean conditions accept only op and conditions")
        children = condition["conditions"]
        if not isinstance(children, list) or not children:
            raise ValueError("Boolean conditions need a nonempty list")
        return set().union(*(validate_condition(child, depth=depth + 1) for child in children))
    if op == "not":
        if set(condition) != {"op", "condition"}:
            raise ValueError("not accepts one condition")
        return validate_condition(condition["condition"], depth=depth + 1)
    if op not in OPERATORS or set(condition) != {"op", "left", "right"}:
        raise ValueError("Unsupported condition operator or fields")
    features: set[str] = set()
    for operand in (condition["left"], condition["right"]):
        if isinstance(operand, dict):
            if set(operand) == {"feature"}:
                features.add(_name(operand["feature"]))
            elif set(operand) == {"parameter"}:
                _name(operand["parameter"])
            else:
                raise ValueError("Operands are numbers or one feature/parameter reference")
        else:
            _number(operand)
    return features


@dataclass(frozen=True, slots=True)
class FeatureValue:
    value: float | None
    available_ts_ms: int
    evidence_event_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.value is not None:
            _number(self.value)
        if type(self.available_ts_ms) is not int or self.available_ts_ms < 0:
            raise ValueError("Feature availability must be a nonnegative integer timestamp")


@dataclass(frozen=True, slots=True)
class ConditionResult:
    value: bool | None
    missing: tuple[str, ...] = ()

    @property
    def ready(self) -> bool:
        return self.value is not None


def evaluate_condition(condition: dict[str, Any], features: Mapping[str, float | FeatureValue | None],
                       parameters: Mapping[str, float] | None = None,
                       *, decision_ts_ms: int | None = None) -> ConditionResult:
    """Three-valued evaluation: unavailable evidence is never a positive vote."""
    validate_condition(condition)
    parameters = parameters or {}
    missing: set[str] = set()

    def operand(node: Any) -> float | None:
        if not isinstance(node, dict):
            return _number(node)
        if "parameter" in node:
            key = node["parameter"]
            if key not in parameters:
                raise ValueError(f"Missing strategy parameter: {key}")
            return _number(parameters[key])
        key = node["feature"]
        value = features.get(key)
        if isinstance(value, FeatureValue):
            if decision_ts_ms is not None and value.available_ts_ms > decision_ts_ms:
                missing.add(f"{key}:not_yet_available")
                return None
            value = value.value
        if value is None:
            missing.add(key)
            return None
        return _number(value)

    def walk(node: dict[str, Any]) -> bool | None:
        op = node["op"]
        if op in {"all", "any"}:
            values = [walk(child) for child in node["conditions"]]
            if op == "all":
                return False if False in values else None if None in values else True
            return True if True in values else None if None in values else False
        if op == "not":
            value = walk(node["condition"])
            return None if value is None else not value
        left, right = operand(node["left"]), operand(node["right"])
        if left is None or right is None:
            return None
        return {"gt": lambda: left > right, "ge": lambda: left >= right,
                "lt": lambda: left < right, "le": lambda: left <= right,
                "eq": lambda: left == right, "ne": lambda: left != right}[op]()

    value = walk(condition)
    return ConditionResult(value, tuple(sorted(missing)))


@dataclass(frozen=True, slots=True)
class Hypothesis:
    family_ids: tuple[str, ...]
    condition: dict[str, Any]
    parameters: dict[str, float] = field(default_factory=dict)
    holding_bars: int = 5
    generation: int = 0
    parent_ids: tuple[str, ...] = ()
    origin: str = "registry_grid"

    def __post_init__(self) -> None:
        if not self.family_ids or any(not _name(name) for name in self.family_ids):
            raise ValueError("A hypothesis needs named strategy families")
        validate_condition(self.condition)
        for name, value in self.parameters.items():
            _name(name)
            _number(value)
        if type(self.holding_bars) is not int or not 1 <= self.holding_bars <= 100_000:
            raise ValueError("Holding period must fit the evaluation resource budget")
        if type(self.generation) is not int or self.generation < 0:
            raise ValueError("Generation must be a nonnegative integer")
        # Check parameter references even if all features are currently missing.
        evaluate_condition(self.condition, {}, self.parameters)

    @property
    def definition(self) -> dict[str, Any]:
        return json.loads(canonical_json({"dsl_version": DSL_VERSION,
            "family_ids": sorted(set(self.family_ids)), "condition": self.condition,
            "parameters": self.parameters, "holding_bars": self.holding_bars,
            "direction": "long", "execution": "next_available_bar_open"}))

    @property
    def fingerprint(self) -> str:
        return fingerprint(self.definition)

    @property
    def id(self) -> str:
        return "hyp-" + self.fingerprint

    def as_dict(self) -> dict[str, Any]:
        return {**self.definition, "id": self.id, "fingerprint": self.fingerprint,
                "state": "experimental", "generation": self.generation,
                "parent_ids": list(self.parent_ids), "origin": self.origin,
                "probability": None}

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "Hypothesis":
        if value.get("dsl_version", DSL_VERSION) != DSL_VERSION or value.get("direction", "long") != "long":
            raise ValueError("Unsupported strategy definition version or direction")
        result = cls(tuple(value["family_ids"]), dict(value["condition"]),
                     dict(value.get("parameters", {})), value.get("holding_bars", 5),
                     value.get("generation", 0), tuple(value.get("parent_ids", [])),
                     value.get("origin", "registry_grid"))
        if value.get("fingerprint", result.fingerprint) != result.fingerprint or value.get("id", result.id) != result.id:
            raise ValueError("Hypothesis identity does not match its definition")
        return result


@dataclass(frozen=True, slots=True)
class FamilySpec:
    name: str
    title: str
    capabilities: tuple[str, ...]
    condition: dict[str, Any] | None
    parameter_grid: Mapping[str, Sequence[float]] = field(default_factory=dict)
    holding_periods: tuple[int, ...] = (5, 12)
    limitations: str = "A research hypothesis; profitability is unverified."

    def as_dict(self, capabilities: Iterable[str] = ("closed_ohlcv",)) -> dict[str, Any]:
        missing = sorted(set(self.capabilities) - set(capabilities))
        return {"name": self.name, "title": self.title, "requirements": list(self.capabilities),
                "features": sorted(validate_condition(self.condition)) if self.condition else [],
                "implemented": self.condition is not None,
                "status": "catalogue_only" if self.condition is None else "blocked_missing_data" if missing else "available",
                "missing_requirements": missing, "limitations": self.limitations,
                "parameter_grid": {name: list(values) for name, values in self.parameter_grid.items()},
                "holding_periods": list(self.holding_periods), "probability": None}


class StrategyRegistry:
    def __init__(self) -> None:
        self._families: dict[str, FamilySpec] = {}

    def register(self, spec: FamilySpec) -> None:
        _name(spec.name)
        if spec.name in self._families:
            raise ValueError(f"Family already registered: {spec.name}")
        if spec.condition is not None:
            validate_condition(spec.condition)
            for name, values in spec.parameter_grid.items():
                _name(name)
                if not values:
                    raise ValueError("Parameter grids must be nonempty")
                for value in values:
                    _number(value)
            Hypothesis((spec.name,), spec.condition,
                       {key: values[0] for key, values in spec.parameter_grid.items()}, spec.holding_periods[0])
        self._families[spec.name] = spec

    def get(self, name: str) -> FamilySpec:
        return self._families[name]

    def list_specs(self, capabilities: Iterable[str] = ("closed_ohlcv",)) -> list[dict[str, Any]]:
        return [spec.as_dict(capabilities) for spec in self._families.values()]

    def hypotheses(self, *, capabilities: Iterable[str] = ("closed_ohlcv",),
                   family_names: Iterable[str] | None = None) -> Iterator[Hypothesis]:
        """Lazy Cartesian parameter grids. No permanent hypothesis count ceiling."""
        available = set(capabilities)
        for name in family_names if family_names is not None else self._families:
            family = self.get(name)
            if family.condition is None or not set(family.capabilities) <= available:
                continue
            keys = sorted(family.parameter_grid)
            for values in itertools.product(*(family.parameter_grid[key] for key in keys)):
                for holding in family.holding_periods:
                    yield Hypothesis((family.name,), family.condition, dict(zip(keys, values)), holding)

    def hypothesis_count(self, capabilities: Iterable[str] = ("closed_ohlcv",)) -> int:
        available = set(capabilities)
        return sum(math.prod(len(values) for values in family.parameter_grid.values()) * len(family.holding_periods)
                   for family in self._families.values()
                   if family.condition is not None and set(family.capabilities) <= available)

    def hypothesis_at(self, ordinal: int, capabilities: Iterable[str] = ("closed_ohlcv",)) -> Hypothesis:
        """Random access into a lazy grid without materializing earlier hypotheses."""
        if type(ordinal) is not int or ordinal < 0:
            raise IndexError(ordinal)
        available = set(capabilities)
        for family in self._families.values():
            if family.condition is None or not set(family.capabilities) <= available:
                continue
            size = math.prod(len(values) for values in family.parameter_grid.values()) * len(family.holding_periods)
            if ordinal >= size:
                ordinal -= size
                continue
            quotient, holding_index = divmod(ordinal, len(family.holding_periods))
            parameters = {}
            for key in reversed(sorted(family.parameter_grid)):
                quotient, parameter_index = divmod(quotient, len(family.parameter_grid[key]))
                parameters[key] = family.parameter_grid[key][parameter_index]
            return Hypothesis((family.name,), family.condition, parameters, family.holding_periods[holding_index])
        raise IndexError(ordinal)


def combine_hypotheses(components: Sequence[Hypothesis], *, operator: str = "all",
                       holding_bars: int | None = None) -> Hypothesis:
    if len(components) < 2 or operator not in {"all", "any"}:
        raise ValueError("A combination needs two or more components and all/any")
    ordered = sorted(components, key=lambda item: item.id)
    parameters: dict[str, float] = {}

    def rename(value: Any, prefix: str) -> Any:
        if isinstance(value, dict):
            return {key: prefix + item if key == "parameter" else rename(item, prefix) for key, item in value.items()}
        if isinstance(value, list):
            return [rename(item, prefix) for item in value]
        return value

    conditions = []
    for index, component in enumerate(ordered):
        prefix = f"c{index}_"
        conditions.append(rename(component.condition, prefix))
        parameters.update({prefix + key: value for key, value in component.parameters.items()})
    return Hypothesis(tuple(sorted({name for item in ordered for name in item.family_ids})),
                      {"op": operator, "conditions": conditions}, parameters,
                      holding_bars if holding_bars is not None else max(item.holding_bars for item in ordered),
                      max(item.generation for item in ordered) + 1, tuple(item.id for item in ordered), "combination")


def lazy_combinations(hypotheses: Sequence[Hypothesis], *, sizes: Iterable[int] = (2,)) -> Iterator[Hypothesis]:
    for size in sizes:
        if type(size) is not int or size < 2:
            raise ValueError("Combination sizes must be integers of at least two")
        for components in itertools.combinations(hypotheses, size):
            yield combine_hypotheses(components)


def mutate_hypothesis(parent: Hypothesis, *, seed: int, ordinal: int = 0) -> Hypothesis:
    """A deterministic threshold/holding-period mutation with explicit ancestry."""
    if type(seed) is not int or type(ordinal) is not int or ordinal < 0:
        raise ValueError("Mutation seed and ordinal must be integers")
    rng = random.Random(f"{parent.fingerprint}:{seed}:{ordinal}")
    parameters = dict(parent.parameters)
    if parameters:
        key = rng.choice(sorted(parameters))
        value = parameters[key]
        parameters[key] = round(value * rng.uniform(0.75, 1.25) if value else rng.uniform(-0.005, 0.005), 10)
    holding = max(1, min(100_000, parent.holding_bars + rng.choice((-2, -1, 1, 2))))
    return Hypothesis(parent.family_ids, parent.condition, parameters, holding,
                      parent.generation + 1, (parent.id,), f"mutation:{seed}:{ordinal}")


def _compare(feature: str, op: str, value: float | str) -> dict[str, Any]:
    return {"op": op, "left": {"feature": feature},
            "right": {"parameter": value} if isinstance(value, str) else value}


def default_registry() -> StrategyRegistry:
    registry = StrategyRegistry()
    family_rows = [
        ("trend", "EMA trend alignment", _compare("ema_gap_12_26", "gt", "threshold"), {"threshold": (0.0, 0.002)}),
        ("momentum", "Positive rate of change", _compare("roc_12", "gt", "threshold"), {"threshold": (0.005, 0.015)}),
        ("mean_reversion", "Oversold statistical reversion", {"op": "all", "conditions": [
            _compare("rsi_14", "lt", "rsi_max"), _compare("zscore_20", "lt", "z_max")]}, {"rsi_max": (25, 35), "z_max": (-1.5, -2.0)}),
        ("volume", "Relative volume with positive price change", {"op": "all", "conditions": [
            _compare("volume_ratio_20", "gt", "volume_min"), _compare("roc_3", "gt", 0)]}, {"volume_min": (1.5, 2.0)}),
        ("volatility", "Directional volatility expansion", {"op": "all", "conditions": [
            _compare("volatility_20", "gt", "vol_min"), _compare("roc_3", "gt", 0)]}, {"vol_min": (0.005, 0.01)}),
        ("compression", "Compression with relative-volume activity", {"op": "all", "conditions": [
            _compare("compression_20", "lt", "range_max"), _compare("volume_ratio_20", "gt", 1.2)]}, {"range_max": (0.5, 0.7)}),
        ("structure", "Close above prior twenty-bar high", _compare("breakout_20", "gt", "threshold"), {"threshold": (0.0, 0.002)}),
        ("accumulation", "Signed candle-volume accumulation proxy", {"op": "all", "conditions": [
            _compare("signed_volume_20", "gt", "volume_bias"), _compare("roc_12", "gt", -0.01)]}, {"volume_bias": (0.2, 0.4)}),
        ("distribution", "Selling-pressure avoidance filter", {"op": "all", "conditions": [
            _compare("signed_volume_20", "gt", "volume_floor"), _compare("ema_gap_12_26", "gt", 0)]}, {"volume_floor": (0.0, 0.1)}),
    ]
    for name, title, condition, parameters in family_rows:
        limitations = "Long-only closed-candle reference simulation; candle volume is not buyer/seller aggressor flow. No profitability claim."
        registry.register(FamilySpec(name, title, ("closed_ohlcv",), condition, parameters, limitations=limitations))
    required_rows = [
        ("order_flow", "Positive observed aggressor imbalance", "point_in_time_aggressor_trades", "flow_imbalance", "gt", 0.2),
        ("liquidity", "Observed liquidity sweep and recovery", "point_in_time_l2_and_trades", "liquidity_sweep_recovery", "gt", 0.5),
        ("derivatives", "Open-interest expansion with bounded funding", "point_in_time_derivatives", "open_interest_change", "gt", 0.02),
        ("cross_market", "Relative strength against a causal benchmark", "aligned_cross_market_history", "relative_strength_btc", "gt", 0.01),
        ("whale_intelligence", "Observed exchange-wallet net outflow", "attributed_point_in_time_wallet_flows", "exchange_net_outflow_ratio", "gt", 0.01),
        ("meme_coin", "New-pool buyer expansion", "point_in_time_pool_and_unique_buyers", "unique_buyer_growth", "gt", 0.2),
        ("event_driven", "Timestamped public-catalyst observation", "point_in_time_verified_catalysts", "verified_catalyst_score", "gt", 0.5),
        ("social", "Timestamped social-activity acceleration", "point_in_time_social_observations", "social_activity_ratio", "gt", 2.0),
    ]
    for name, title, capability, feature, op, threshold in required_rows:
        condition = _compare(feature, op, "threshold")
        if name == "derivatives":
            condition = {"op": "all", "conditions": [condition,
                _compare("funding_rate", "lt", 0.0005), _compare("funding_rate", "gt", -0.0005)]}
        registry.register(FamilySpec(name, title, ("closed_ohlcv", capability), condition,
            {"threshold": (threshold,)}, limitations="Condition adapter implemented; verified causal input history is required. Snapshot values or inferred identities cannot substitute for that history."))
    registry.register(FamilySpec("machine_learning", "Calibrated model research", ("validated_oos_training_pipeline",), None,
        limitations="Catalogue requirement only. No fitted model, retraining claim or calibrated probability is provided by this release."))
    return registry


DEFAULT_REGISTRY = default_registry()
