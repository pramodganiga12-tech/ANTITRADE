"""Gated, descriptive reconstruction of actual realized market events.

No strategy is evaluated retrospectively here. The only strategy detections are
original persisted alerts and prospective model intents. Absent eligibility
receipts, absence of an alert remains unknown rather than a validated miss.
"""
from __future__ import annotations

from collections import Counter
from decimal import Decimal
import json
from typing import Any

from .models import MarketEvent, finite_number, now_ms
from .opportunity_memory import MemoryConflict, OpportunityMemory, label_fingerprint, opportunity_id
from .research import (DAY_MS, HOUR_MS, MINUTE_MS, DataQualityError, ResearchGateError,
                       ResearchLab, alert_forensics, label_event, validate_candle)
from .storage import EventStore


FORENSICS_VERSION = "opportunity-forensics-v1"
PRECURSOR_WINDOWS = (("24h", DAY_MS), ("12h", 12 * HOUR_MS),
                     ("4h", 4 * HOUR_MS), ("1h", HOUR_MS), ("immediate", 5 * MINUTE_MS))
UNAVAILABLE_COVARIATES = ["point_in_time_regime", "wallet_cohorts", "holder_concentration",
                          "contract_or_deployer_history", "beneficial_owner_identity",
                          "historical_strategy_monitoring_eligibility", "calibrated_probability"]


class _Budget:
    def __init__(self, limit: int) -> None:
        self.limit, self.used, self.rows_read = limit, 0, 0

    def rows(self, connection: Any, query: str, parameters: tuple[Any, ...], description: str) -> list[Any]:
        remaining = self.limit - self.used
        if remaining < 1:
            raise DataQualityError(f"Forensics event budget exhausted before {description}; narrow the scope or raise forensics_event_budget")
        rows = connection.execute(query + " LIMIT ?", (*parameters, remaining + 1)).fetchall()
        if len(rows) > remaining:
            raise DataQualityError(f"Forensics event budget exhausted during {description}; no partial report was saved")
        self.used += max(1, len(rows))
        self.rows_read += len(rows)
        return rows


def _event_ids(record: dict[str, Any]) -> list[str]:
    values = record.get("evidence_event_ids", [])
    if not isinstance(values, list) or any(not isinstance(value, str) or not value for value in values):
        raise DataQualityError("Persisted evidence identities are malformed")
    result = list(values)
    if record.get("source_event_id"):
        result.append(str(record["source_event_id"]))
    return list(dict.fromkeys(result))


class OpportunityForensics:
    def __init__(self, store: EventStore, memory: OpportunityMemory, settings: Any,
                 experiments: Any | None = None) -> None:
        self.store, self.memory, self.settings, self.experiments = store, memory, settings, experiments
        self.event_budget = getattr(settings, "forensics_event_budget", 100_000)
        if type(self.event_budget) is not int or self.event_budget < 1:
            raise ValueError("Forensics event budget must be positive")
        self.lab = ResearchLab(store, max_candles=getattr(settings, "research_validation_bar_budget", 100_000))

    def _label(self, label_id: str) -> dict[str, Any]:
        row = self.store._conn.execute("SELECT payload FROM research_events WHERE id=?", (label_id,)).fetchone()
        if not row:
            raise KeyError(f"No persisted realized-event label {label_id!r}; run explicit gated reconstruction first")
        return json.loads(row[0])

    def enqueue(self, label_id: str) -> dict[str, Any]:
        """Queue an existing label; this performs no historical analysis."""
        return self.memory.enqueue(self._label(label_id))

    def catalogue(self, horizon_ms: int, *, venue: str | None = None,
                  symbol: str | None = None, limit: int = 100) -> dict[str, Any]:
        """Explicit structural-gate labeling and bounded work scheduling.

        Labels use the v0.2 fixed, nonoverlapping grid. Every label is persisted;
        only the queue work per invocation is limited. Remaining work is stated.
        """
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("Catalogue queue budget must be 1..1000")
        labels = self.lab.reconstruct(horizon_ms, venue=venue, symbol=symbol, persist=True)
        queued, remaining, unchanged = [], 0, 0
        for label in labels:
            # Read the stored label: a short current dataset must never downgrade
            # a previously completed outcome to a newly censored reconstruction.
            persisted = self._label(label["id"])
            try:
                job = self.memory.job(label["id"])
            except KeyError:
                job = None
            if job and job["label_fingerprint"] == label_fingerprint(persisted) and job["status"] in {"queued", "running", "completed"}:
                unchanged += 1
                continue
            if len(queued) >= limit:
                remaining += 1
                continue
            queued.append(self.memory.enqueue(persisted)["label_id"])
        return {"horizon_ms": horizon_ms, "persisted_label_count": len(labels), "queued_label_ids": queued,
                "queued_count": len(queued), "unchanged_or_pending_count": unchanged,
                "remaining_to_queue": remaining, "queue_budget": limit, "exhausted": remaining > 0,
                "strategy_search_performed": False, "probability": None,
                "note": "Only descriptive event labeling was requested. process_queue performs bounded forensic reconstruction separately."}

    def reconstruct(self, label_id: str, *, as_of_ms: int | None = None) -> dict[str, Any]:
        label = self._label(label_id)
        self.memory.enqueue(label, force=True)
        job = self.memory.claim(label_id)
        if job is None:
            raise MemoryConflict("This label is already being reconstructed; inspect its queue status")
        return self._execute(job, as_of_ms=as_of_ms)

    def process_queue(self, *, limit: int = 1) -> dict[str, Any]:
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Queue processing budget must be 1..100 jobs")
        results = []
        for _ in range(limit):
            job = self.memory.claim()
            if job is None:
                break
            try:
                report = self._execute(job)
                results.append({"label_id": job["label_id"], "status": "completed",
                                "opportunity_id": report["opportunity_id"], "report_id": report["report_id"]})
            except (ResearchGateError, DataQualityError, MemoryConflict, ValueError, KeyError) as exc:
                results.append({"label_id": job["label_id"], "status": self.memory.job(job["label_id"])["status"], "error": str(exc)})
                if isinstance(exc, ResearchGateError):
                    break  # The shared gate cannot improve within this batch.
        return {"items": results, "processed": len(results), "job_budget": limit,
                "pending_count": self.memory.summary()["pending_count"], "strategy_search_performed": False}

    def _execute(self, job: dict[str, Any], *, as_of_ms: int | None = None) -> dict[str, Any]:
        try:
            # A committed running lease closes pruning before any source read.
            cutoff = now_ms() if as_of_ms is None else as_of_ms
            if type(cutoff) is not int or cutoff <= 0 or cutoff > now_ms() + 2000:
                raise ValueError("A reconstruction needs an observed, nonfuture as-of boundary")
            with self.store._read_snapshot():
                gate = self.lab.require_ready()
                label = self._label(job["label_id"])
                report = self._build(label, cutoff, gate)
            return self.memory.save_report(report, lease_id=job["lease_id"])
        except Exception as exc:
            self.memory.fail_job(job["label_id"], job["lease_id"], str(exc),
                                 blocked=isinstance(exc, (ResearchGateError, DataQualityError)))
            raise

    def _events_by_id(self, identities: list[str], budget: _Budget,
                      cache: dict[str, MarketEvent | None]) -> dict[str, MarketEvent]:
        needed = sorted(set(identities) - cache.keys())
        if len(needed) > budget.limit - budget.used:
            raise DataQualityError("Forensics event budget exhausted during source-identity verification; no partial report was saved")
        for offset in range(0, len(needed), 500):
            group = needed[offset:offset + 500]
            rows = budget.rows(self.store._conn, "SELECT * FROM events WHERE event_id IN (" + ",".join("?" for _ in group) + ")",
                               tuple(group), "source-identity verification")
            # Missing identities also consume verification work, and negative
            # lookups are cached so repeated alerts cannot evade the work bound.
            budget.used += len(group) - max(1, len(rows))
            cache.update({identity: None for identity in group})
            cache.update({row["event_id"]: self.store._event(row) for row in rows})
        return {identity: cache[identity] for identity in identities if cache.get(identity) is not None}

    def _validate_outcome(self, label: dict[str, Any], cutoff: int,
                          budget: _Budget, cache: dict[str, MarketEvent | None]) -> list[Any]:
        OpportunityMemory._validate_label(label)
        if label["source"] != "live":
            raise DataQualityError("Archive and fixture outcomes cannot become observed opportunity memory")
        identities = list(dict.fromkeys([label["anchor_event_id"], *label.get("evidence_event_ids", [])]))
        events = self._events_by_id(identities, budget, cache)
        missing = set(identities) - events.keys()
        if missing:
            raise DataQualityError(f"Outcome source evidence is missing ({len(missing)} identities); no reconstructed outcome was saved")
        if any(event.source != "live" or max(event.event_ts_ms, event.received_ts_ms) > cutoff
               for event in events.values()):
            raise DataQualityError("Outcome evidence was not available as live observations at the requested as-of time")
        anchor = validate_candle(events[label["anchor_event_id"]])
        if (anchor.venue, anchor.symbol, anchor.end_ts_ms, anchor.received_ts_ms) != (
                label["venue"], label["symbol"], label["anchor_ts_ms"], label["anchor_available_ts_ms"]):
            raise DataQualityError("Persisted label anchor disagrees with its original candle receipt")
        if not label["complete"]:
            return []  # Never infer a completed result from a censored label.
        if cutoff < max(label["label_end_ts_ms"], label.get("outcome_available_ts_ms", 0)):
            raise DataQualityError("The complete outcome was unavailable at the requested as-of boundary")
        path = [validate_candle(events[identity]) for identity in label["evidence_event_ids"] if identity != label["anchor_event_id"]]
        expected = label_event(anchor, path, label["horizon_ms"],
                               breakout_return=label.get("breakout_return_threshold", .02),
                               reversal_fraction=label.get("reversal_fraction_threshold", .5))
        if label_fingerprint(expected) != label_fingerprint(label):
            raise DataQualityError("The persisted outcome does not reproduce from its declared original candle evidence")
        return path

    @staticmethod
    def _reference(label: dict[str, Any], path: list[Any]) -> dict[str, Any]:
        threshold = Decimal("0.2") if label.get("expansion_class") else Decimal(str(label.get("breakout_return_threshold", .02)))
        if label["complete"] and label["outcome_type"] in {"expansion", "failed_breakout"}:
            candle = next((bar for bar in path if Decimal(str(bar.high)) / Decimal(str(label["entry_reference_price"])) - 1 >= threshold), None)
            if candle is None:
                raise DataQualityError("Realized threshold cannot be located in the declared outcome path")
            return {"lower_ts_ms": candle.open_ts_ms, "upper_ts_ms": candle.end_ts_ms,
                    "event_id": candle.event_id, "type": "first_realized_threshold_candle",
                    "threshold_return": float(threshold), "exact_intrabar_onset_known": False,
                    "selected_after_outcome": True,
                    "note": "Descriptive anchoring uses the start of the first threshold candle as a conservative bound. It is not a prospective signal or an exact intrabar crossing time."}
        return {"lower_ts_ms": label["anchor_ts_ms"], "upper_ts_ms": None,
                "event_id": label["anchor_event_id"], "type": "censored_or_control_anchor",
                "threshold_return": None, "exact_intrabar_onset_known": False,
                "selected_after_outcome": True,
                "note": "No completed threshold event is asserted for this censored/control window."}

    @staticmethod
    def _window(name: str, duration: int, onset: int, observed: list[MarketEvent],
                late: list[MarketEvent], imported: list[MarketEvent]) -> dict[str, Any]:
        start = max(1, onset - duration)
        events = [event for event in observed if start <= event.event_ts_ms < onset]
        counts = Counter(event.kind for event in events)
        trades = [event for event in events if event.kind == "trade"]
        valid_trades, invalid_trades = [], 0
        buy = sell = unclassified = Decimal(0)
        for event in trades:
            try:
                price = finite_number(event.payload["price"], positive=True)
                quantity = finite_number(event.payload["quantity"], positive=True)
                if event.payload.get("quantity_verified") is not True:
                    raise ValueError("Unknown quantity units")
                valid_trades.append((event, price, quantity))
                quote = Decimal(str(price)) * Decimal(str(quantity))
                if event.payload.get("side_verified") is not True:
                    unclassified += quote
                elif event.payload.get("side") == "buy":
                    buy += quote
                elif event.payload.get("side") == "sell":
                    sell += quote
                else:
                    unclassified += quote
            except (ValueError, TypeError, KeyError):
                invalid_trades += 1
        missing = []
        for kind in ("trade", "candle", "ticker"):
            if not counts[kind]:
                missing.append(kind)
        if not (counts["book_snapshot"] or counts["book_delta"]):
            missing.append("incremental_l2")
        quality = [{"event_id": event.event_id, "code": event.payload.get("code", event.payload.get("reason")),
                    "received_ts_ms": event.received_ts_ms} for event in events if event.kind == "quality"]
        late_ids = [event.event_id for event in late if start <= event.event_ts_ms < onset]
        imported_ids = [event.event_id for event in imported if start <= event.event_ts_ms < onset]
        return {"name": name, "lookback_ms": duration, "start_ms": start, "end_exclusive_ms": onset,
                "available_cutoff_ms": onset - 1, "window_semantics": "cumulative_lookback_before_conservative_onset",
                "event_count": len(events), "by_kind": dict(sorted(counts.items())),
                "evidence_event_ids": [event.event_id for event in events],
                "late_unavailable_at_cutoff_ids": late_ids, "imported_context_ids": imported_ids,
                "first_observed_receipt_ms": min((event.received_ts_ms for event in events), default=None),
                "last_observed_receipt_ms": max((event.received_ts_ms for event in events), default=None),
                "missing_evidence_kinds": missing, "quality_events": quality,
                "coverage_status": "PARTIAL" if events else "UNAVAILABLE",
                "continuous_trade_coverage_verified": False, "continuous_l2_coverage_verified": False,
                "coverage_note": "Counts describe retained original receipts, not continuous monitoring. Use the separate receipt-ordered L2 replay to verify available book epochs; unchanged provider levels outside snapshot bounds remain unknown.",
                "trades": {"valid_quantity_records": len(valid_trades), "excluded_quantity_records": invalid_trades,
                    "first_observed_price": valid_trades[0][1] if valid_trades else None,
                    "last_observed_price": valid_trades[-1][1] if valid_trades else None,
                    "minimum_observed_price": min((value[1] for value in valid_trades), default=None),
                    "maximum_observed_price": max((value[1] for value in valid_trades), default=None),
                    "buyer_initiated_quote_volume": str(buy), "seller_initiated_quote_volume": str(sell),
                    "unclassified_quote_volume": str(unclassified),
                    "quote_currency_scope": "Native instrument quote; no currency or spot/perpetual pooling."}}

    def _evidence_status(self, record: dict[str, Any], at: int, budget: _Budget,
                         cache: dict[str, MarketEvent | None]) -> tuple[str, list[str], list[str]]:
        identities = _event_ids(record)
        events = self._events_by_id(identities, budget, cache)
        unavailable = [identity for identity in identities if identity not in events or events[identity].source != "live"
                       or max(events[identity].received_ts_ms, events[identity].event_ts_ms) > at]
        return ("VERIFIED_ORIGINAL_RECEIPTS" if identities and not unavailable else "UNVERIFIED"), identities, unavailable

    def _build(self, label: dict[str, Any], cutoff: int, gate: dict[str, Any]) -> dict[str, Any]:
        budget, cache = _Budget(self.event_budget), {}
        path = self._validate_outcome(label, cutoff, budget, cache)
        reference = self._reference(label, path)
        onset = reference["lower_ts_ms"]
        start = max(1, onset - DAY_MS)
        # Market-time candidates include late arrivals, so their absence at the
        # historical decision cutoff can be reported rather than backfilled.
        rows = budget.rows(self.store._conn,
            "SELECT * FROM events WHERE venue=? AND (symbol=? OR (symbol='*' AND kind='quality')) "
            "AND event_ts_ms>=? AND event_ts_ms<? AND received_ts_ms<=? ORDER BY received_ts_ms,id",
            (label["venue"], label["symbol"], start, onset, cutoff), "24-hour precursor evidence")
        candidates = [self.store._event(row) for row in rows]
        cache.update({event.event_id: event for event in candidates})
        observed = [event for event in candidates if event.source == "live" and event.received_ts_ms < onset]
        late = [event for event in candidates if event.source == "live" and event.received_ts_ms >= onset]
        imported = [event for event in candidates if event.source == "import"]
        fixtures = [event for event in candidates if event.source == "fixture"]
        if fixtures:
            raise DataQualityError("Fixture contamination appeared after the structural gate")
        windows = [self._window(name, duration, onset, observed, late, imported) for name, duration in PRECURSOR_WINDOWS]
        evidence: dict[str, list[str]] = {
            "outcome": list(dict.fromkeys([label["anchor_event_id"], *label.get("evidence_event_ids", [])])),
            "precursor": [event.event_id for event in observed],
            "late_context": [event.event_id for event in late],
            "imported_context": [event.event_id for event in imported],
            "alert": [], "paper_outcome": [], "model_intent": [], "model_outcome": []}
        signal_rows = budget.rows(self.store._conn,
            "SELECT payload FROM signals WHERE venue=? AND symbol=? AND created_ts_ms>=? AND created_ts_ms<? ORDER BY created_ts_ms,id",
            (label["venue"], label["symbol"], start, onset), "original alert decisions")
        alerts, verified_strategy_ids = [], set()
        raw_alerts = []
        for row in signal_rows:
            alert = json.loads(row[0])
            status, identities, unavailable = self._evidence_status(alert, alert["created_ts_ms"], budget, cache)
            if status == "VERIFIED_ORIGINAL_RECEIPTS":
                raw_alerts.append(alert)
            evidence["alert"].extend(identities)
            strategy_id = str(alert.get("strategy_id") or f"{alert.get('channel', 'legacy')}:{alert.get('hypothesis_kind', alert.get('state', 'unknown'))}:{alert.get('threshold_version', 'unspecified')}")
            predictive_state = alert.get("state") in {"PRE_BREAKOUT", "BREAKOUT_CONFIRMED", "ACCUMULATION_WATCH", "PRE_ACCUMULATION_WATCH"}
            if status == "VERIFIED_ORIGINAL_RECEIPTS" and predictive_state:
                verified_strategy_ids.add(strategy_id)
            alerts.append({"id": alert["id"], "strategy_id": strategy_id, "created_ts_ms": alert["created_ts_ms"],
                "state": alert.get("state"), "channel": alert.get("channel", "legacy"),
                "actual_recorded_alert": True, "point_in_time_evidence_status": status,
                "unavailable_evidence_ids": unavailable, "evidence_event_ids": identities,
                "predictive_state": predictive_state, "lead_time_lower_ms": onset - alert["created_ts_ms"],
                "lead_time_upper_ms": reference["upper_ts_ms"] - alert["created_ts_ms"] if reference["upper_ts_ms"] else None,
                "successful_prediction_claimed": False, "probability": None})
        paper = []
        for offset in range(0, len(alerts), 400):
            ids = [row["id"] for row in alerts[offset:offset + 400]]
            fill_rows = budget.rows(self.store._conn,
                "SELECT payload FROM paper_trades WHERE venue=? AND symbol=? AND created_ts_ms<=? "
                "AND json_extract(payload,'$.signal_id') IN (" + ",".join("?" for _ in ids) + ") ORDER BY created_ts_ms,id",
                (label["venue"], label["symbol"], cutoff, *ids), "linked recorded paper outcomes")
            for row in fill_rows:
                value = json.loads(row[0])
                clock = value.get("created_ts_ms")
                at = min(cutoff, clock) if type(clock) is int and clock > 0 else 0
                status, identities, unavailable = self._evidence_status(value, at, budget, cache)
                evidence["paper_outcome"].extend(identities)
                paper.append({**value, "context": "recorded_paper_outcome_after_original_alert", "actual_exchange_fill": False,
                    "point_in_time_evidence_status": status, "unavailable_evidence_ids": unavailable,
                    "evidence_verified_at_ms": at if at else None,
                    "outcome_status": "RECORDED_PAPER_OUTCOME" if status == "VERIFIED_ORIGINAL_RECEIPTS" else "UNVERIFIED_RECORDED_OUTCOME"})
        models = self._models(label, start, onset, cutoff, budget, cache, evidence)
        for item in models["intents"]:
            if item["point_in_time_evidence_status"] == "VERIFIED_ORIGINAL_RECEIPTS":
                verified_strategy_ids.add(item["version_id"])
        recorded_outcomes = [*paper, *models["outcomes"]]
        outcomes_verified = bool(recorded_outcomes) and all(
            item["point_in_time_evidence_status"] == "VERIFIED_ORIGINAL_RECEIPTS" for item in recorded_outcomes)
        return {"forensics_version": FORENSICS_VERSION, "opportunity_id": opportunity_id(label["id"]),
                "created_ts_ms": now_ms(), "as_of_ms": cutoff, "label": label,
                "event_reference": reference, "precursor_windows": windows,
                "evidence": {role: sorted(set(values)) for role, values in evidence.items()},
                "availability": {"precursor_cutoff_ms": onset - 1, "precursor_market_and_receipt_time_bounded": True,
                    "live_precursor_records": len(observed), "late_unavailable_then_records": len(late),
                    "imported_context_records": len(imported), "historical_imports_count_as_live": False,
                    "recorded_outcome_count": len(recorded_outcomes),
                    "outcome_evidence_status": "VERIFIED_ORIGINAL_RECEIPTS" if outcomes_verified else "UNVERIFIED" if recorded_outcomes else "UNAVAILABLE",
                    "context_note": "Late receipts and imported prices remain separate context. Neither is available to a strategy before its actual receipt."},
                "detections": {"actual_alert_count": len(alerts), "actual_model_intent_count": len(models["intents"]),
                    "verified_recorded_strategy_ids": sorted(verified_strategy_ids),
                    "model_assessments": models["assessments"], "monitoring_eligibility_verified": False,
                    "validated_missed_strategy_count": None, "missed_strategy_ids": None,
                    "absence_classification": "UNKNOWN_MONITORING_ELIGIBILITY",
                    "could_have_detected_earlier": "UNTESTED", "retrospective_model_scoring_performed": False,
                    "note": "Recorded alerts show what the system actually emitted. Missing alerts do not prove a strategy was eligible, running, or able to observe the required evidence."},
                "links": {"alerts": alerts, "paper_outcomes": paper, "model_intents": models["intents"], "model_outcomes": models["outcomes"]},
                "legacy_boundary_evaluation": alert_forensics(raw_alerts, [label], horizon_ms=label["horizon_ms"]),
                "regime": {"value": None, "status": "UNAVAILABLE", "reason": "No original point-in-time regime assignments were persisted."},
                "unavailable_covariates": UNAVAILABLE_COVARIATES,
                "data_gate": {"status": gate.get("status"), "minimum_coverage_ms": gate.get("minimum_coverage_ms"),
                    "evaluated_at_ms": gate.get("evaluated_at_ms"), "scope": gate.get("scope"),
                    "event_reconstruction_allowed": gate.get("event_reconstruction_allowed")},
                "work": {"event_budget": budget.limit, "rows_read": budget.rows_read,
                         "budget_units_used": budget.used, "exhausted": False,
                         "budget_unit": "Fetched rows or requested source identities; empty related-record queries consume one unit."},
                "strategy_search_performed": False, "predictive_training_performed": False, "probability": None,
                "scope": "Descriptive fixed-window realized outcomes with cumulative causal lookbacks. This is an evidence record, not a backtest, recommendation, calibrated forecast, or executable fill."}

    def _models(self, label: dict[str, Any], start: int, onset: int, cutoff: int, budget: _Budget,
                cache: dict[str, MarketEvent | None], evidence: dict[str, list[str]]) -> dict[str, Any]:
        if self.experiments is None:
            return {"intents": [], "outcomes": [], "assessments": [], "status": "UNAVAILABLE"}
        connection = self.experiments._conn
        prefix = f"{label['venue']}|{label['symbol']}|"
        versions = budget.rows(connection,
            "SELECT id,hypothesis_id,created_ts_ms,state FROM models WHERE scope>=? AND scope<? AND created_ts_ms<? ORDER BY created_ts_ms,id",
            (prefix, prefix + "\uffff", onset), "recorded model versions")
        intents, outcomes, assessments = [], [], []
        for version in versions:
            rows = budget.rows(connection,
                "SELECT * FROM intents WHERE version_id=? AND registered_ts_ms>=? AND registered_ts_ms<? ORDER BY registered_ts_ms,id",
                (version["id"], start, onset), "prospectively registered model decisions")
            verified_count = 0
            for row in rows:
                decision = json.loads(row["decision_json"])
                at = decision.get("decision_ts_ms")
                chronology = (type(at) is int and version["created_ts_ms"] <= at <= row["registered_ts_ms"] < onset
                              and type(decision.get("feature_available_ts_ms")) is int
                              and decision["feature_available_ts_ms"] <= at)
                status, identities, unavailable = self._evidence_status(decision, at if chronology else 0, budget, cache)
                if not chronology:
                    status = "UNVERIFIED"
                evidence["model_intent"].extend(identities)
                verified_count += status == "VERIFIED_ORIGINAL_RECEIPTS"
                intents.append({"id": row["id"], "version_id": version["id"], "hypothesis_id": version["hypothesis_id"],
                    "decision_ts_ms": at, "registered_ts_ms": row["registered_ts_ms"],
                    "point_in_time_evidence_status": status, "unavailable_evidence_ids": unavailable,
                    "evidence_event_ids": identities, "actual_recorded_intent": True,
                    "successful_prediction_claimed": False, "probability": None,
                    "outcome_status": "UNAVAILABLE_OR_PENDING", "outcome_ids": []})
                results = budget.rows(connection,
                    "SELECT observation_json,created_ts_ms FROM observations WHERE intent_id=? AND created_ts_ms<=? ORDER BY created_ts_ms,id",
                    (row["id"], cutoff), "linked prospective model outcomes")
                for result in results:
                    value = json.loads(result[0])
                    available = value.get("outcome_available_ts_ms")
                    if type(available) is int and available > cutoff:
                        continue
                    at = min(available, result["created_ts_ms"], cutoff) if type(available) is int and available > 0 else 0
                    status, identities, unavailable = self._evidence_status(value, at, budget, cache)
                    evidence["model_outcome"].extend(identities)
                    verified = status == "VERIFIED_ORIGINAL_RECEIPTS"
                    outcomes.append({**value, "context": "persisted_prospective_model_paper_outcome", "actual_exchange_fills": False,
                        "point_in_time_evidence_status": status, "unavailable_evidence_ids": unavailable,
                        "evidence_verified_at_ms": at if at else None,
                        "outcome_status": "RECORDED_PROSPECTIVE_OUTCOME" if verified else "UNVERIFIED_RECORDED_OUTCOME"})
                    if intents[-1]["outcome_status"] != "RECORDED_PROSPECTIVE_OUTCOME":
                        intents[-1]["outcome_status"] = "RECORDED_PROSPECTIVE_OUTCOME" if verified else "UNVERIFIED_RECORDED_OUTCOME"
                    intents[-1]["outcome_ids"].append(value["id"])
            assessments.append({"version_id": version["id"], "hypothesis_id": version["hypothesis_id"],
                "state_at_reconstruction": version["state"], "verified_recorded_intent_count": verified_count,
                "assessment": "RECORDED_DETECTION" if verified_count else "UNKNOWN_MONITORING_ELIGIBILITY",
                "missed": None, "historical_activation_coverage_verified": False})
        return {"intents": intents, "outcomes": outcomes, "assessments": assessments, "status": "RECORDED_ONLY"}
