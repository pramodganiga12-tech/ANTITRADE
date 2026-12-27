"""Causal, budgeted research and prospective shadow-model governance.

Only cycle() opens a production historical search, after the strict real-data
gate. Pure functions below accept explicit inputs for synthetic correctness tests.
No search or network work happens on import, construction, status, or catalogue
reads. There are no broker orders, fitted models, or invented probabilities.
"""
from __future__ import annotations

from bisect import bisect_left
from collections import Counter
from dataclasses import asdict
import math
import statistics
from typing import Any, Callable, Mapping, Sequence

from .experiment_store import (
    ExperimentStore, GovernanceError, ValidationPolicy, _computed_artifact,
    _computed_observation, observation_metrics, performance_blockers, return_metrics, trade_economics,
)
from .models import MarketEvent, now_ms
from .research import Candle, DataQualityError, ResearchGateError, ResearchLab, validate_candle
from .strategies import (
    DEFAULT_REGISTRY, FeatureValue, Hypothesis, StrategyRegistry,
    combine_hypotheses, evaluate_condition, fingerprint, mutate_hypothesis,
)


EVALUATOR_VERSION = "closed-candle-next-available-open-v1"
FEATURE_WINDOW = 64
FeatureProvider = Callable[[Sequence[Candle], int], Mapping[str, FeatureValue]]


def _ema(values: Sequence[float], period: int) -> float | None:
    if len(values) < period:
        return None
    value = statistics.fmean(values[:period])
    alpha = 2 / (period + 1)
    for observation in values[period:]:
        value += alpha * (observation - value)
    return value


def causal_features(prefix: Sequence[Candle]) -> dict[str, FeatureValue]:
    """A bounded, explicit OHLCV feature set using only supplied closed bars.

    Signed candle volume is a price-direction proxy, never aggressor CVD. EMA
    and Wilder RSI are deterministically reseeded within a 64-bar causal window.
    """
    if not prefix:
        return {}
    bars = prefix[-FEATURE_WINDOW:]
    closes = [bar.close for bar in bars]
    latest = bars[-1]
    availability = max(latest.end_ts_ms, *(bar.received_ts_ms for bar in bars))
    evidence = tuple(bar.event_id for bar in bars)
    values: dict[str, float | None] = {}
    fast, slow = _ema(closes, 12), _ema(closes, 26)
    values["ema_gap_12_26"] = fast / slow - 1 if fast is not None and slow else None
    for period in (3, 12):
        values[f"roc_{period}"] = closes[-1] / closes[-period - 1] - 1 if len(closes) > period else None
    values["rsi_14"] = None
    if len(closes) >= 15:
        changes = [right - left for left, right in zip(closes, closes[1:])]
        gain = statistics.fmean(max(0, value) for value in changes[:14])
        loss = statistics.fmean(max(0, -value) for value in changes[:14])
        for change in changes[14:]:
            gain, loss = (13 * gain + max(0, change)) / 14, (13 * loss + max(0, -change)) / 14
        values["rsi_14"] = 50.0 if gain == loss == 0 else 100.0 if loss == 0 else 100 - 100 / (1 + gain / loss)
    values.update({"zscore_20": None, "volume_ratio_20": None, "volatility_20": None,
                   "compression_20": None, "breakout_20": None, "range_position_20": None,
                   "signed_volume_20": None, "atr_ratio_14": None})
    if len(bars) >= 21:
        historical = bars[-21:-1]
        deviation = statistics.pstdev(closes[-20:])
        values["zscore_20"] = (closes[-1] - statistics.fmean(closes[-20:])) / deviation if deviation else 0.0
        previous_volume = statistics.fmean(bar.volume for bar in historical)
        values["volume_ratio_20"] = latest.volume / previous_volume if previous_volume > 0 else None
        log_returns = [math.log(right / left) for left, right in zip(closes[-21:-1], closes[-20:])]
        values["volatility_20"] = statistics.stdev(log_returns)
        full_range = max(bar.high for bar in bars[-20:]) - min(bar.low for bar in bars[-20:])
        short_range = max(bar.high for bar in bars[-5:]) - min(bar.low for bar in bars[-5:])
        values["compression_20"] = short_range / full_range if full_range > 0 else None
        values["breakout_20"] = latest.close / max(bar.high for bar in historical) - 1
        values["range_position_20"] = (latest.close - min(bar.low for bar in bars[-20:])) / full_range if full_range > 0 else 0.5
        total_volume = sum(bar.volume for bar in bars[-20:])
        signed = sum(current.volume * (1 if current.close > previous.close else -1 if current.close < previous.close else 0)
                     for previous, current in zip(bars[-21:-1], bars[-20:]))
        values["signed_volume_20"] = signed / total_volume if total_volume > 0 else None
    if len(bars) >= 15:
        ranges = [max(current.high - current.low, abs(current.high - previous.close), abs(current.low - previous.close))
                  for previous, current in zip(bars, bars[1:])]
        atr = statistics.fmean(ranges[:14])
        for value in ranges[14:]:
            atr = (atr * 13 + value) / 14
        values["atr_ratio_14"] = atr / latest.close
    return {name: FeatureValue(value, availability, evidence) for name, value in values.items()}


def validate_dataset(bars: Sequence[Candle]) -> None:
    if not bars:
        raise DataQualityError("No closed candles supplied")
    identity = (bars[0].venue, bars[0].symbol, bars[0].interval_ms)
    seen = set()
    for index, bar in enumerate(bars):
        if (bar.venue, bar.symbol, bar.interval_ms) != identity or bar.interval_ms <= 0:
            raise DataQualityError("Research datasets must contain one instrument and one interval")
        if bar.event_id in seen or (index and bar.open_ts_ms != bars[index - 1].end_ts_ms):
            raise DataQualityError("Candle identities and chronological intervals must be unique and continuous")
        seen.add(bar.event_id)
        if bar.end_ts_ms != bar.open_ts_ms + bar.interval_ms or bar.received_ts_ms < bar.end_ts_ms - 2000:
            raise DataQualityError("Invalid candle duration or observation chronology")
        if any(isinstance(value, bool) or not math.isfinite(value) or value <= 0 for value in (bar.open, bar.high, bar.low, bar.close)) or not math.isfinite(bar.volume) or bar.volume < 0:
            raise DataQualityError("OHLCV values must be finite and valid")
        if not bar.low <= min(bar.open, bar.close) <= max(bar.open, bar.close) <= bar.high:
            raise DataQualityError("Inconsistent OHLC bounds")
        if bar.source not in {"live", "fixture", "import"}:
            raise DataQualityError("Unknown data provenance")


def dataset_manifest(bars: Sequence[Candle]) -> dict[str, Any]:
    validate_dataset(bars)
    return {"dataset_id": fingerprint([asdict(bar) for bar in bars]),
            "venue": bars[0].venue, "symbol": bars[0].symbol, "interval_ms": bars[0].interval_ms,
            "start_ts_ms": bars[0].open_ts_ms, "end_ts_ms": bars[-1].end_ts_ms,
            "sources": sorted({bar.source for bar in bars}), "bar_count": len(bars),
            "event_ids": [bar.event_id for bar in bars],
            "observed_as_of_ms": max(bar.received_ts_ms for bar in bars),
            "content_hash_includes": "Exact OHLCV, instrument, event IDs, timestamps, receipt times and provenance"}


def _feature_snapshot(bars: Sequence[Candle], index: int, provider: FeatureProvider | None) -> tuple[dict[str, FeatureValue], int]:
    prefix = bars[max(0, index - FEATURE_WINDOW + 1):index + 1]
    features = causal_features(prefix)
    decision = max(prefix[-1].end_ts_ms, *(bar.received_ts_ms for bar in prefix))
    if provider is not None:
        extra = provider(tuple(prefix), decision)
        evidence = {bar.event_id for bar in prefix}
        for name, feature in extra.items():
            if not isinstance(feature, FeatureValue):
                raise DataQualityError("External features need explicit availability and evidence IDs")
            if not feature.evidence_event_ids or not set(feature.evidence_event_ids) <= evidence:
                raise DataQualityError("External features must reference supplied point-in-time evidence")
            features[name] = feature
    return features, decision


def backtest(hypothesis: Hypothesis, bars: Sequence[Candle], *, fee_bps: float = 10.0,
             slippage_bps: float = 5.0, start_index: int = 0, stop_index: int | None = None,
             outcome_cutoff_ms: int | None = None, embargo_ms: int = 0,
             starting_quote: float = 100.0, participation: float = 0.01,
             feature_provider: FeatureProvider | None = None) -> dict[str, Any]:
    """Long-only, nonoverlapping next-available-open reference simulation.

    Features use closed prefixes. An anchor received after the immediately next
    bar's open must wait for a later open. Exit is a predeclared holding period;
    highs/lows never decide fills. Candle volume from after entry is never used
    to decide eligibility. This is a costed reference model, not an exchange fill.
    """
    validate_dataset(bars)
    trade_economics(1, 1, fee_bps, slippage_bps)
    stop = len(bars) if stop_index is None else stop_index
    if type(start_index) is not int or type(stop) is not int or not 0 <= start_index < stop <= len(bars):
        raise ValueError("Invalid chronological segment")
    if not math.isfinite(starting_quote) or starting_quote <= 0 or not 0 < participation <= 0.1 or embargo_ms < 0:
        raise ValueError("Invalid capital, participation or embargo assumptions")
    opens = [bar.open_ts_ms for bar in bars]
    trades: list[dict[str, Any]] = []
    missing: Counter[str] = Counter()
    censored: Counter[str] = Counter()
    equity = peak = 1.0
    drawdown = turnover = fee_drag = slippage_drag = 0.0
    index = start_index
    while index < stop:
        features, decision_ms = _feature_snapshot(bars, index, feature_provider)
        anchor = bars[index]
        if decision_ms > anchor.end_ts_ms + anchor.interval_ms:
            censored["stale_feature_receipt"] += 1
            index += 1
            continue
        condition = evaluate_condition(hypothesis.condition, features, hypothesis.parameters, decision_ts_ms=decision_ms)
        if not condition.ready:
            missing.update(condition.missing)
        if condition.value is not True:
            index += 1
            continue
        entry_index = max(index + 1, bisect_left(opens, decision_ms))
        exit_index = entry_index + hypothesis.holding_bars
        if exit_index >= stop:
            censored["incomplete_exit_horizon"] += 1
            index += 1
            continue
        entry, exit_bar = bars[entry_index], bars[exit_index]
        outcome_available = max(bar.received_ts_ms for bar in bars[entry_index:exit_index + 1])
        if outcome_cutoff_ms is not None and outcome_available + embargo_ms >= outcome_cutoff_ms:
            censored["purged_label_or_receipt_overlap"] += 1
            index += 1
            continue
        requested_quote = starting_quote * equity
        observed_capacity = anchor.volume * anchor.close * participation
        if requested_quote > observed_capacity or observed_capacity <= 0:
            censored["insufficient_prior_observed_volume_capacity"] += 1
            index += 1
            continue
        economics = trade_economics(entry.open, exit_bar.open, fee_bps, slippage_bps)
        evidence = sorted({event_id for feature in features.values() for event_id in feature.evidence_event_ids}
                          | {bar.event_id for bar in bars[entry_index:exit_index + 1]})
        trade = {"signal_event_id": anchor.event_id, "feature_ts_ms": decision_ms,
                 "feature_available_ts_ms": decision_ms, "entry_event_id": entry.event_id,
                 "exit_event_id": exit_bar.event_id, "entry_ts_ms": entry.open_ts_ms,
                 "exit_ts_ms": exit_bar.open_ts_ms, "label_end_ts_ms": exit_bar.open_ts_ms,
                 "outcome_available_ts_ms": outcome_available, "entry_open": entry.open,
                 "exit_open": exit_bar.open, "entry_delay_bars": entry_index - index,
                 "evidence_event_ids": evidence, "quote_notional": requested_quote,
                 "prior_observed_capacity": observed_capacity, **economics}
        trade["id"] = fingerprint({"hypothesis": hypothesis.id, "signal": anchor.event_id, "entry": entry.event_id, "exit": exit_bar.event_id})
        trades.append(trade)
        before = equity
        for path_bar in bars[entry_index:exit_index]:
            mark = before * (1 + trade_economics(entry.open, path_bar.close, fee_bps, slippage_bps)["net_return"])
            peak = max(peak, mark)
            drawdown = max(drawdown, 1 - mark / peak)
        equity *= 1 + economics["net_return"]
        peak = max(peak, equity)
        drawdown = max(drawdown, 1 - equity / peak)
        turnover += before * economics["turnover"]
        fee_drag += before * economics["fee_drag"]
        slippage_drag += before * economics["slippage_drag"]
        index = exit_index
    metrics = return_metrics([trade["net_return"] for trade in trades])
    metrics.update({"max_drawdown": drawdown, "turnover": turnover,
                    "fee_drag_on_initial_equity": fee_drag, "slippage_drag_on_initial_equity": slippage_drag})
    return {"evaluator_version": EVALUATOR_VERSION, "hypothesis_id": hypothesis.id,
            "metrics": metrics, "trades": trades, "unavailable_features": dict(sorted(missing.items())),
            "censored_decisions": dict(sorted(censored.items())), "start_index": start_index,
            "stop_index": stop, "outcome_cutoff_ms": outcome_cutoff_ms, "embargo_ms": embargo_ms,
            "costs": {"fee_bps": fee_bps, "slippage_bps": slippage_bps},
            "execution_reference": "next_available_bar_open", "actual_exchange_fills": False,
            "assumptions": "Long-only, one unlevered position, fixed holding period, adverse two-sided costs; capacity uses prior closed volume. Candle-close liquidation marks do not measure intrabar drawdown. Signs may remain serially dependent.",
            "provenance": "synthetic_fixture" if any(bar.source == "fixture" for bar in bars) else "explicit_input_unverified",
            "probability": None}


def chronological_plan(bars: Sequence[Candle], policy: ValidationPolicy) -> dict[str, Any]:
    validate_dataset(bars)
    if len(bars) < 150:
        raise DataQualityError("At least 150 closed bars are required before chronological research splitting")
    training_end, validation_end = int(len(bars) * 0.6), int(len(bars) * 0.8)
    return {"train": [0, training_end], "validation": [training_end, validation_end],
            "holdout": [validation_end, len(bars)], "embargo_ms": policy.embargo_bars * bars[0].interval_ms,
            "purge_policy": "Only labels whose actual final receipt plus embargo is strictly before the next partition are eligible.",
            "holdout_policy": "Reserved final 20%; unopened during candidate generation, training and validation ranking."}


def evaluate_discovery(hypothesis: Hypothesis, bars: Sequence[Candle], *, policy: ValidationPolicy | None = None,
                       fee_bps: float = 10.0, slippage_bps: float = 5.0,
                       starting_quote: float = 100.0, participation: float = 0.01,
                       feature_provider: FeatureProvider | None = None) -> dict[str, Any]:
    policy = policy or ValidationPolicy()
    plan = chronological_plan(bars, policy)
    shared = {"fee_bps": fee_bps, "slippage_bps": slippage_bps, "embargo_ms": plan["embargo_ms"],
              "starting_quote": starting_quote, "participation": participation, "feature_provider": feature_provider}
    train_end, validation_end = plan["train"][1], plan["validation"][1]
    training = backtest(hypothesis, bars[:train_end], outcome_cutoff_ms=bars[train_end].open_ts_ms, **shared)
    validation = backtest(hypothesis, bars[:validation_end], start_index=train_end,
                          outcome_cutoff_ms=bars[validation_end].open_ts_ms, **shared)
    return {"evaluator_version": EVALUATOR_VERSION, "hypothesis_id": hypothesis.id,
            "manifest": dataset_manifest(bars), "plan": plan, "train": training,
            "validation": validation, "holdout": {"status": "unopened", "start_index": validation_end,
                "start_ts_ms": bars[validation_end].open_ts_ms, "end_ts_ms": bars[-1].end_ts_ms,
                "event_ids": [bar.event_id for bar in bars[validation_end:]]},
            "policy": policy.as_dict(), "probability": None}


class StrategyLab:
    def __init__(self, event_store: Any, experiment_store: ExperimentStore, settings: Any,
                 registry: StrategyRegistry | None = None) -> None:
        self.event_store, self.experiments, self.settings = event_store, experiment_store, settings
        self.registry = registry or DEFAULT_REGISTRY

    def _policy(self) -> ValidationPolicy:
        return ValidationPolicy(min_trades=max(10, getattr(self.settings, "research_min_trades", 30)),
            min_paper_observations=max(20, getattr(self.settings, "research_min_paper_observations", 100)))

    def status(self) -> dict[str, Any]:
        enabled = bool(getattr(self.settings, "enable_autonomous_research", False))
        gate = self.experiments.get_metadata("last_gate")
        stats = self.experiments.stats()
        return {"status": "DISABLED" if not enabled else "BLOCKED_WAITING_FOR_DATA" if not gate or gate["status"] != "GO" else "GATED_RESEARCH_ENABLED",
            "enabled": enabled, **stats, "last_gate": gate,
            "last_cycle": self.experiments.get_metadata("last_cycle"),
            "minimum_live_coverage_days": 7, "trials_per_cycle": getattr(self.settings, "research_trials_per_cycle", 4),
            "bar_budget_per_cycle": getattr(self.settings, "research_bar_budget", 20_000),
            "family_count": len(self.registry.list_specs()), "lifetime_catalogue_limit": None,
            "model_probability": None, "predictive_model_trained": False,
            "production_execution": False,
            "blockers": ["Autonomous historical research is disabled by configuration"] if not enabled else gate.get("blockers", []) if gate else ["Seven-day live-data gate has not passed"],
            "gate_note": "Cached structural gate result; every research cycle revalidates actual journal data before generating or testing candidates.",
            "governance_scope": "Approval applies only to shadow research; unseen holdout and prospective paper evidence are mandatory."}

    def catalog(self, limit: int = 100, offset: int = 0) -> dict[str, Any]:
        self.experiments._page(limit, offset)
        families = self.registry.list_specs()
        return {"families": families[offset:offset + limit], "total": len(families), "limit": limit,
                "offset": offset, "next_offset": offset + limit if offset + limit < len(families) else None,
                "default_capabilities": ["closed_ohlcv"], "lifetime_limit": None}

    def list_experiments(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        return self.experiments.list_experiments(limit, offset)

    def propose(self, limit: int = 4) -> list[dict[str, Any]]:
        self.experiments._page(limit, 0)
        total = self.registry.hypothesis_count()
        if not total:
            return []
        cursor = self.experiments.get_metadata("generation_cursor", 0)
        result = []
        attempts = 0
        while len(result) < limit and attempts < limit * 20:
            ordinal = cursor
            cursor += 1
            attempts += 1
            if ordinal < total:
                hypothesis = self.registry.hypothesis_at(ordinal)
            else:
                iteration, mode = divmod(ordinal - total, 2)
                if mode == 0 and total > 1:
                    pair_index = iteration % (total * (total - 1) // 2)
                    left = 0
                    while pair_index >= total - left - 1:
                        pair_index -= total - left - 1
                        left += 1
                    right = left + 1 + pair_index
                    parents = [self.registry.hypothesis_at(left), self.registry.hypothesis_at(right)]
                    for parent in parents:
                        self.experiments.add_hypothesis(parent)
                    hypothesis = combine_hypotheses(parents)
                else:
                    parent = self.registry.hypothesis_at(iteration % total)
                    self.experiments.add_hypothesis(parent)
                    hypothesis = mutate_hypothesis(parent, seed=0, ordinal=iteration)
            if self.experiments.add_hypothesis(hypothesis):
                self.experiments.enqueue_hypothesis(hypothesis.id, "Budgeted registry generation or deterministic mutation")
                result.append(hypothesis.as_dict())
        self.experiments.set_metadata("generation_cursor", cursor)
        return result

    @staticmethod
    def _scope(bar: Candle) -> str:
        return f"{bar.venue}|{bar.symbol}|{bar.interval_ms}"

    def _load_dataset(self, gate: dict[str, Any]) -> list[Candle]:
        streams = sorted(gate["streams"], key=lambda row: (row["venue"], row["symbol"], row["interval_ms"]))
        cursor = self.experiments.get_metadata("stream_cursor", 0)
        stream = streams[cursor % len(streams)]
        self.experiments.set_metadata("stream_cursor", cursor + 1)
        budget = getattr(self.settings, "research_bar_budget", 20_000)
        start = max(stream["start_ts_ms"], stream["end_ts_ms"] - budget * stream["interval_ms"])
        raw = list(self.event_store.replay(venue=stream["venue"], symbol=stream["symbol"], kind="candle", source="live",
            start_ms=start, end_ms=stream["end_ts_ms"], as_of_ms=now_ms(), limit=budget + 1))
        if len(raw) > budget:
            raise DataQualityError("The dataset exceeds this cycle's candle budget; scope must be narrowed before evaluation")
        canonical: dict[int, Candle] = {}
        for event in raw:
            bar = validate_candle(event)
            if bar.interval_ms != stream["interval_ms"] or bar.open_ts_ms < start:
                continue
            old = canonical.get(bar.open_ts_ms)
            if old is None or (bar.received_ts_ms, bar.event_id) < (old.received_ts_ms, old.event_id):
                canonical[bar.open_ts_ms] = bar
        bars = sorted(canonical.values(), key=lambda bar: bar.open_ts_ms)
        validate_dataset(bars)
        return bars

    def cycle(self) -> dict[str, Any]:
        if not getattr(self.settings, "enable_autonomous_research", False):
            return {"status": "DISABLED", "trials_started": 0, "reason": "Enable autonomous research explicitly after collecting real data"}
        run_id = self.experiments.start_run({"evaluator_version": EVALUATOR_VERSION})
        try:
            gate = ResearchLab(self.event_store, max_candles=getattr(self.settings, "research_validation_bar_budget", 100_000)).require_ready()
        except ResearchGateError as exc:
            gate_summary = {"status": "NO_GO", "evaluated_at_ms": now_ms(), "blockers": [str(exc)]}
            self.experiments.set_metadata("last_gate", gate_summary)
            result = {"status": "BLOCKED_WAITING_FOR_DATA", "run_id": run_id, "trials_started": 0, "blockers": [str(exc)]}
            self.experiments.finish_run(run_id, result["status"], result)
            self.experiments.set_metadata("last_cycle", result)
            return result
        gate_summary = {"status": "GO", "evaluated_at_ms": gate["evaluated_at_ms"], "blockers": [],
                        "streams": [{key: stream[key] for key in ("venue", "symbol", "interval_ms", "start_ts_ms", "end_ts_ms", "closed_candles")} for stream in gate["streams"]]}
        self.experiments.set_metadata("last_gate", gate_summary)
        try:
            bars = self._load_dataset(gate)
            manifest = dataset_manifest(bars)
            self.experiments.register_dataset(manifest)
            policy = self._policy()
            costs = {"fee_bps": self.settings.paper_fee_bps, "slippage_bps": self.settings.paper_slippage_bps}
            configuration = {"evaluator_version": EVALUATOR_VERSION, "policy": policy.as_dict(), **costs,
                             "starting_quote": self.settings.paper_order_quote, "participation": self.settings.paper_participation}
            trial_budget = getattr(self.settings, "research_trials_per_cycle", 4)
            candidates = self.experiments.pending_hypotheses(trial_budget)
            if len(candidates) < trial_budget:
                candidates.extend(self.propose(trial_budget - len(candidates)))
            evaluated: list[tuple[Hypothesis, dict[str, Any], dict[str, Any]]] = []
            trial_ids = []
            for candidate in candidates:
                hypothesis = Hypothesis.from_dict(candidate)
                trial, created = self.experiments.begin_trial(hypothesis, manifest["dataset_id"], configuration)
                self.experiments.consume_hypothesis(hypothesis.id, trial["id"])
                if not created:
                    continue
                trial_ids.append(trial["id"])
                try:
                    report = evaluate_discovery(hypothesis, bars, policy=policy, **costs,
                        starting_quote=self.settings.paper_order_quote, participation=self.settings.paper_participation)
                    self.experiments.finish_trial(trial["id"], result=report)
                    evaluated.append((hypothesis, trial, report))
                except (ValueError, ArithmeticError) as exc:
                    self.experiments.finish_trial(trial["id"], error=f"{type(exc).__name__}: {exc}")
            trial_count = self.experiments.stats()["trial_count"]
            eligible = [item for item in evaluated if not performance_blockers(item[2]["validation"]["metrics"], policy,
                        trial_count=trial_count, trial_ordinal=item[1]["id"])]
            model = None
            holdout_status = "NO_VALIDATED_CANDIDATE"
            if eligible:
                # Selection is frozen using validation only; the final holdout
                # never ranks candidates or supplies mutations.
                hypothesis, trial, report = max(eligible, key=lambda item: (item[2]["validation"]["metrics"]["net_return"], item[0].id))
                holdout = report["holdout"]
                holdout_id = self.experiments.claim_holdout(dataset_id=manifest["dataset_id"], hypothesis_id=hypothesis.id,
                    trial_id=trial["id"], scope=self._scope(bars[0]), start_ts_ms=holdout["start_ts_ms"], end_ts_ms=holdout["end_ts_ms"])
                if holdout_id is None:
                    holdout_status = "BLOCKED_PREVIOUSLY_EXPOSED_HOLDOUT"
                else:
                    final = backtest(hypothesis, bars, start_index=holdout["start_index"], **costs,
                        starting_quote=self.settings.paper_order_quote, participation=self.settings.paper_participation)
                    blockers = performance_blockers(final["metrics"], policy, trial_count=trial_count, trial_ordinal=trial["id"])
                    holdout_status = "FAILED" if blockers else "PASSED_WAITING_FOR_PROSPECTIVE_PAPER"
                    self.experiments.audit("holdout_evaluated", holdout_id, {"trial_id": trial["id"], "status": holdout_status, "blockers": blockers, "result": final})
                    if not blockers:
                        artifact = _computed_artifact({"trial_id": trial["id"], "hypothesis_id": hypothesis.id,
                            "dataset_id": manifest["dataset_id"], "data_manifest": manifest, "scope": self._scope(bars[0]),
                            "provenance": "live_gate_verified", "gate_fingerprint": fingerprint(gate_summary),
                            "discovery_result_fingerprint": fingerprint(report), "holdout_id": holdout_id,
                            "validation": report["validation"], "holdout": final, "validation_passed": True,
                            "holdout_passed": True, "policy": policy.as_dict(), "costs": costs,
                            "execution_assumptions": {key: configuration[key] for key in ("starting_quote", "participation")},
                            "lifetime_trial_count_at_validation": trial_count, "probability": None,
                            "limitations": "Single observed instrument and period. Cross-asset and regime generalization are unverified; approval is shadow-only."})
                        model = self.experiments.seal_validation(artifact)
            result = {"status": "COMPLETED", "run_id": run_id, "dataset_id": manifest["dataset_id"],
                      "trials_started": len(trial_ids), "trial_ids": trial_ids,
                      "holdout_status": holdout_status, "paper_version_id": model["id"] if model else None,
                      "bar_count": len(bars), "lifetime_trial_count": trial_count, "probability": None}
        except (ValueError, KeyError, ArithmeticError) as exc:
            result = {"status": "FAILED", "run_id": run_id, "error": f"{type(exc).__name__}: {exc}", "probability": None}
        self.experiments.finish_run(run_id, result["status"], result)
        self.experiments.set_metadata("last_cycle", result)
        return result

    def _live_prefix(self, bar: Candle) -> list[Candle]:
        rows = self.event_store.replay(venue=bar.venue, symbol=bar.symbol, kind="candle", source="live",
            start_ms=bar.open_ts_ms - FEATURE_WINDOW * bar.interval_ms, end_ms=bar.end_ts_ms,
            as_of_ms=bar.received_ts_ms, limit=FEATURE_WINDOW * 2 + 2)
        by_open: dict[int, Candle] = {}
        for event in rows:
            candidate = validate_candle(event)
            if candidate.interval_ms == bar.interval_ms and candidate.open_ts_ms <= bar.open_ts_ms:
                previous = by_open.get(candidate.open_ts_ms)
                if previous is None or candidate.received_ts_ms < previous.received_ts_ms:
                    by_open[candidate.open_ts_ms] = candidate
        result = sorted(by_open.values(), key=lambda row: row.open_ts_ms)[-FEATURE_WINDOW:]
        validate_dataset(result)
        if result[-1].event_id != bar.event_id:
            raise DataQualityError("Prospective callback is not the journal's current canonical candle")
        return result

    def on_event(self, event: MarketEvent) -> list[dict[str, Any]]:
        """Observe real new candles for already sealed models; never place orders.

        A pending decision is durably registered before its entry bar opens.
        Missing intervals censor the observation instead of manufacturing fills.
        Historical replay, imported bars and stale callbacks cannot earn credit.
        """
        if not getattr(self.settings, "enable_autonomous_research", False) or event.kind != "candle" or event.source != "live":
            return []
        clock = now_ms()
        if clock - event.received_ts_ms > getattr(self.settings, "max_event_lag_ms", 5000) or event.received_ts_ms > clock + 2000:
            return []
        if event.received_ts_ms - event.event_ts_ms > getattr(self.settings, "max_event_lag_ms", 5000):
            return []
        try:
            bar = validate_candle(event)
        except DataQualityError:
            return []
        versions = self.experiments.active_versions(self._scope(bar))
        if not versions:
            return []
        try:
            prefix = self._live_prefix(bar)
        except DataQualityError:
            return []
        features = causal_features(prefix)
        available = max(feature.available_ts_ms for feature in features.values())
        completed = []
        for version in versions:
            if bar.received_ts_ms < version["created_ts_ms"]:
                continue
            state = self.experiments.paper_state(version["id"])
            assumptions = version["artifact"].get("execution_assumptions")
            if not assumptions:
                # An incomplete/legacy artifact cannot borrow new configuration
                # and thereby change the strategy that was originally validated.
                continue
            equity = self.experiments.paper_account(version["id"])["equity"]
            if state.get("last_open_ts_ms", 0) >= bar.open_ts_ms:
                continue
            pending, position = state.get("pending"), state.get("position")
            if position and self.experiments.intent_completed(position["intent_id"]):
                # An observation and account update commit atomically. Recover
                # if a process stopped before advancing its scheduling state.
                position = None
            if state.get("last_open_ts_ms") is not None and bar.open_ts_ms != state["last_open_ts_ms"] + bar.interval_ms:
                if pending or position:
                    self.experiments.audit("paper_path_censored", version["id"], {"reason": "Missing prospective candle interval", "event_id": bar.event_id})
                pending = position = None
            if position:
                position["path_event_ids"].append(bar.event_id)
                if bar.open_ts_ms < position["exit_ts_ms"]:
                    position["path_closes"].append({"event_id": bar.event_id, "open_ts_ms": bar.open_ts_ms,
                                                   "received_ts_ms": bar.received_ts_ms, "close": bar.close})
                if bar.open_ts_ms == position["exit_ts_ms"]:
                    observation = self.experiments.record_observation(_computed_observation({
                        "version_id": version["id"], "intent_id": position["intent_id"],
                        "entry_ts_ms": position["entry_ts_ms"], "exit_ts_ms": bar.open_ts_ms,
                        "entry_open": position["entry_open"], "exit_open": bar.open,
                        "outcome_available_ts_ms": max(position["entry_received_ts_ms"], bar.received_ts_ms),
                        "evidence_event_ids": position["feature_event_ids"] + position["path_event_ids"],
                        "path_closes": position["path_closes"],
                        "source": "live", "execution_reference": "prospectively_registered_closed_candle_open",
                        "actual_exchange_fills": False}))
                    completed.append(observation)
                    equity = self.experiments.paper_account(version["id"])["equity"]
                    position = None
                elif bar.open_ts_ms > position["exit_ts_ms"]:
                    self.experiments.audit("paper_path_censored", version["id"], {"reason": "Scheduled exit candle is absent"})
                    position = None
            if pending and not position:
                if bar.open_ts_ms == pending["entry_ts_ms"]:
                    intent = self.experiments.intent(pending["intent_id"])
                    if intent["registered_ts_ms"] <= bar.open_ts_ms:
                        hypothesis = self.experiments.hypothesis(version["hypothesis_id"])
                        position = {**pending, "entry_open": bar.open, "entry_received_ts_ms": bar.received_ts_ms,
                                    "exit_ts_ms": bar.open_ts_ms + hypothesis.holding_bars * bar.interval_ms,
                                    "path_event_ids": [bar.event_id], "path_closes": [{"event_id": bar.event_id,
                                        "open_ts_ms": bar.open_ts_ms, "received_ts_ms": bar.received_ts_ms, "close": bar.close}]}
                    pending = None
                elif bar.open_ts_ms > pending["entry_ts_ms"]:
                    self.experiments.audit("paper_path_censored", version["id"], {"reason": "Scheduled entry candle is absent"})
                    pending = None
            if not pending and not position:
                hypothesis = self.experiments.hypothesis(version["hypothesis_id"])
                decision = evaluate_condition(hypothesis.condition, features, hypothesis.parameters, decision_ts_ms=clock)
                if decision.value is True and available <= clock:
                    costed_capacity = bar.volume * bar.close * assumptions["participation"]
                    requested_quote = assumptions["starting_quote"] * equity
                    if costed_capacity >= requested_quote:
                        intent_id = self.experiments.register_intent(version["id"], {
                            "decision_event_id": bar.event_id, "decision_ts_ms": clock,
                            "feature_available_ts_ms": available,
                            "quote_notional": requested_quote, "prior_observed_capacity": costed_capacity,
                            "participation": assumptions["participation"],
                            "evidence_event_ids": [candidate.event_id for candidate in prefix]})
                        registered = self.experiments.intent(intent_id)["registered_ts_ms"]
                        earliest = max(registered, available, bar.end_ts_ms)
                        entry_time = bar.end_ts_ms + max(0, math.ceil((earliest - bar.end_ts_ms) / bar.interval_ms)) * bar.interval_ms
                        pending = {"intent_id": intent_id, "entry_ts_ms": entry_time,
                                   "feature_event_ids": [candidate.event_id for candidate in prefix]}
            self.experiments.save_paper_state(version["id"], {"last_open_ts_ms": bar.open_ts_ms,
                "last_event_id": bar.event_id, "pending": pending, "position": position, "equity": equity})
            if completed and completed[-1]["version_id"] == version["id"]:
                self.monitor(version["id"])
        return completed

    def monitor(self, version_id: str) -> dict[str, Any]:
        version = self.experiments.version(version_id)
        if version["state"] == "retired":
            return {"status": "RETIRED", "version_id": version_id, "probability": None}
        policy = ValidationPolicy(**version["artifact"]["policy"])
        observations = self.experiments.observations(version_id, limit=policy.min_paper_observations)
        metrics = observation_metrics(observations)
        if len(observations) < policy.min_paper_observations:
            return {"status": "COLLECTING_PROSPECTIVE_EVIDENCE", "metrics": metrics, "probability": None}
        if metrics["net_return"] <= 0 or metrics["max_drawdown"] > policy.max_drawdown:
            self.experiments.retire(version_id, "Prospective rolling-window net performance or drawdown deteriorated")
            parent = self.experiments.hypothesis(version["hypothesis_id"])
            child = mutate_hypothesis(parent, seed=version["trial_id"], ordinal=len(self.experiments.observations(version_id)))
            self.experiments.add_hypothesis(child)
            self.experiments.enqueue_hypothesis(child.id, "Prospective decay requested new validation of a mutated version")
            self.experiments.audit("adaptation_hypothesis_created", child.id, {"retired_version_id": version_id,
                "status": "experimental", "requires_new_unseen_validation": True})
            return {"status": "RETIRED_RESEARCH_REQUESTED", "hypothesis_id": child.id, "metrics": metrics, "probability": None}
        if version["state"] == "paper":
            review = self.experiments.promote(version_id)
            return {"status": "APPROVED_SHADOW" if review["allowed"] else "CHALLENGER_WAITING_FOR_EVIDENCE", **review}
        return {"status": "MONITORING_SHADOW", "metrics": metrics, "probability": None}

    def promote(self, version_id: str) -> dict[str, Any]:
        return self.experiments.promote(version_id)

    def retire(self, version_id: str, reason: str) -> dict[str, Any]:
        return self.experiments.retire(version_id, reason)

    def rollback(self, version_id: str, reason: str) -> dict[str, Any]:
        return self.experiments.rollback(version_id, reason)
