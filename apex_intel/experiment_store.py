"""Durable experiment memory and the shadow-model governance ledger.

The separate SQLite file never changes the market journal schema. Trusted
evaluator capsules, not caller-supplied scores, enter the model registry. This is
an application trust boundary; a person who edits local Python or SQLite has the
same authority as the application's owner.
"""
from __future__ import annotations

from dataclasses import dataclass
from contextlib import contextmanager
import json
import math
from pathlib import Path
import sqlite3
from typing import Any, Mapping, Sequence
import uuid

from .models import now_ms
from .strategies import Hypothesis, canonical_json, fingerprint


SCHEMA_VERSION = 1
_COMPUTED = object()


class GovernanceError(ValueError):
    pass


class _ComputedArtifact:
    __slots__ = ("_payload", "_proof")

    def __init__(self, payload: dict[str, Any], proof: object) -> None:
        if proof is not _COMPUTED:
            raise GovernanceError("Validation artifacts must come from the causal evaluator")
        self._payload = canonical_json(payload)
        self._proof = proof


class _ComputedObservation(_ComputedArtifact):
    pass


def _computed_artifact(payload: dict[str, Any]) -> _ComputedArtifact:
    """Internal evaluator bridge; deliberately absent from JSON/API surfaces."""
    return _ComputedArtifact(payload, _COMPUTED)


def _computed_observation(payload: dict[str, Any]) -> _ComputedObservation:
    return _ComputedObservation(payload, _COMPUTED)


def sign_test_p_value(returns: Sequence[float]) -> float | None:
    """Exact one-sided fair-sign test; ties count against the strategy.

    This tests sign frequency, not expected profit. Its independent-sign null is
    an assumption, so passing it is one requirement, not a confidence forecast.
    Log probabilities keep long histories finite without SciPy.
    """
    if not returns:
        return None
    if any(isinstance(value, bool) or not math.isfinite(value) for value in returns):
        raise ValueError("Trade returns must be finite")
    n, wins = len(returns), sum(value > 0 for value in returns)
    if wins <= n / 2:
        return 1.0
    log_common = math.lgamma(n + 1) - n * math.log(2)
    return min(1.0, math.fsum(math.exp(log_common - math.lgamma(k + 1) - math.lgamma(n - k + 1))
                              for k in range(wins, n + 1)))


def return_metrics(returns: Sequence[float]) -> dict[str, Any]:
    equity = peak = 1.0
    max_drawdown = 0.0
    for value in returns:
        if isinstance(value, bool) or not math.isfinite(value) or value <= -1:
            raise ValueError("Simple trade returns must be finite and above -100%")
        equity *= 1 + value
        if not math.isfinite(equity):
            raise ValueError("Simulated wealth exceeds finite numeric range")
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, 1 - equity / peak)
    gains, losses = sum(max(0.0, value) for value in returns), -sum(min(0.0, value) for value in returns)
    return {"trade_count": len(returns), "net_return": equity - 1,
            "mean_trade_return": sum(returns) / len(returns) if returns else None,
            "win_fraction": sum(value > 0 for value in returns) / len(returns) if returns else None,
            "trade_close_max_drawdown": max_drawdown,
            "profit_factor": gains / losses if losses else None,
            "sign_test_p_value": sign_test_p_value(returns), "probability": None}


def observation_metrics(observations: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Costed paper wealth including observed candle-close liquidation marks."""
    result = return_metrics([row["net_return"] for row in observations])
    equity = peak = 1.0
    drawdown = 0.0
    for row in observations:
        before = equity
        for value in row.get("liquidation_mark_returns", []):
            mark = before * (1 + value)
            peak = max(peak, mark)
            drawdown = max(drawdown, 1 - mark / peak)
        equity *= 1 + row["net_return"]
        peak = max(peak, equity)
        drawdown = max(drawdown, 1 - equity / peak)
    result["max_drawdown"] = drawdown
    return result


def trade_economics(entry_open: float, exit_open: float, fee_bps: float, slippage_bps: float) -> dict[str, float]:
    for price in (entry_open, exit_open):
        if isinstance(price, bool) or not math.isfinite(price) or price <= 0:
            raise ValueError("Execution reference prices must be finite and positive")
    for cost in (fee_bps, slippage_bps):
        if isinstance(cost, bool) or not math.isfinite(cost) or not 0 <= cost < 10_000:
            raise ValueError("Costs must be finite and between zero and 10000 basis points")
    fee, slip = fee_bps / 10_000, slippage_bps / 10_000
    buy, sell = entry_open * (1 + slip), exit_open * (1 - slip)
    gross = exit_open / entry_open - 1
    after_slippage = sell / buy - 1
    net = sell * (1 - fee) / (buy * (1 + fee)) - 1
    return {"entry_price": buy, "exit_price": sell, "gross_return": gross,
            "net_return": net, "slippage_drag": gross - after_slippage,
            "fee_drag": after_slippage - net, "turnover": (buy + sell) / (buy * (1 + fee))}


@dataclass(frozen=True, slots=True)
class ValidationPolicy:
    min_trades: int = 30
    min_paper_observations: int = 100
    alpha: float = 0.01
    max_drawdown: float = 0.20
    embargo_bars: int = 1

    def __post_init__(self) -> None:
        if type(self.min_trades) is not int or self.min_trades < 10:
            raise ValueError("Validation needs at least ten nonoverlapping trades per unseen segment")
        if type(self.min_paper_observations) is not int or self.min_paper_observations < 20:
            raise ValueError("Prospective validation needs at least twenty observations")
        if not 0 < self.alpha <= 0.05 or not 0 < self.max_drawdown <= 0.5:
            raise ValueError("Invalid statistical or drawdown policy")
        if type(self.embargo_bars) is not int or self.embargo_bars < 1:
            raise ValueError("At least one embargo bar is required")

    def as_dict(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in self.__dataclass_fields__}


def performance_blockers(metrics: Mapping[str, Any], policy: ValidationPolicy, *, trial_count: int,
                         trial_ordinal: int, paper: bool = False) -> list[str]:
    blockers = []
    minimum = policy.min_paper_observations if paper else policy.min_trades
    if metrics.get("trade_count", 0) < minimum:
        blockers.append(f"Need at least {minimum} {'prospective' if paper else 'unseen'} completed trades")
    if metrics.get("net_return", 0) <= 0 or (metrics.get("mean_trade_return") or 0) <= 0:
        blockers.append("Net returns after fees and slippage are not positive")
    drawdown = metrics.get("max_drawdown", metrics.get("trade_close_max_drawdown", 1.0))
    if drawdown > policy.max_drawdown:
        blockers.append("Drawdown exceeds the frozen validation policy")
    # Bonferroni includes every attempted trial, even failed/abandoned attempts.
    # Alpha spending also protects against unbounded future candidate generation.
    alpha = min(policy.alpha / max(1, trial_count),
                policy.alpha / (max(1, trial_ordinal) * (max(1, trial_ordinal) + 1)))
    if paper:
        look = max(1, metrics.get("trade_count", 0) - policy.min_paper_observations + 1)
        alpha /= look * (look + 1)
    if metrics.get("sign_test_p_value") is None or metrics["sign_test_p_value"] > alpha:
        blockers.append("The sign-frequency test fails lifetime trial correction")
    return blockers


def research_database_path(event_path: str | Path) -> str:
    return ":memory:" if str(event_path) == ":memory:" else str(Path(event_path).with_suffix(".research.sqlite3"))


class ExperimentStore:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.path, timeout=30)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        version = self._conn.execute("PRAGMA user_version").fetchone()[0]
        if version not in {0, SCHEMA_VERSION}:
            raise ValueError("Unsupported research database schema")
        self._conn.executescript("""
            CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value_json TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS hypotheses(
                id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL UNIQUE, definition_json TEXT NOT NULL,
                generation INTEGER NOT NULL, state TEXT NOT NULL, created_ts_ms INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS trials(
                id INTEGER PRIMARY KEY AUTOINCREMENT, trial_key TEXT NOT NULL UNIQUE,
                hypothesis_id TEXT NOT NULL REFERENCES hypotheses(id), dataset_id TEXT NOT NULL,
                config_json TEXT NOT NULL, status TEXT NOT NULL, result_json TEXT,
                error TEXT, started_ts_ms INTEGER NOT NULL, completed_ts_ms INTEGER);
            CREATE INDEX IF NOT EXISTS trial_hypothesis ON trials(hypothesis_id,id);
            CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, started_ts_ms INTEGER NOT NULL,
                completed_ts_ms INTEGER, status TEXT NOT NULL, details_json TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS research_queue(hypothesis_id TEXT PRIMARY KEY REFERENCES hypotheses(id),
                queued_ts_ms INTEGER NOT NULL, reason TEXT NOT NULL, state TEXT NOT NULL, trial_id INTEGER);
            CREATE TABLE IF NOT EXISTS datasets(id TEXT PRIMARY KEY, manifest_json TEXT NOT NULL,
                registered_ts_ms INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS holdouts(id TEXT PRIMARY KEY, dataset_id TEXT NOT NULL,
                hypothesis_id TEXT NOT NULL REFERENCES hypotheses(id), trial_id INTEGER NOT NULL REFERENCES trials(id),
                scope TEXT NOT NULL, start_ts_ms INTEGER NOT NULL, end_ts_ms INTEGER NOT NULL,
                claimed_ts_ms INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS holdout_period ON holdouts(scope,start_ts_ms,end_ts_ms);
            CREATE TABLE IF NOT EXISTS models(id TEXT PRIMARY KEY, hypothesis_id TEXT NOT NULL REFERENCES hypotheses(id),
                trial_id INTEGER NOT NULL UNIQUE REFERENCES trials(id), scope TEXT NOT NULL,
                artifact_json TEXT NOT NULL, artifact_digest TEXT NOT NULL, state TEXT NOT NULL,
                created_ts_ms INTEGER NOT NULL, promoted_ts_ms INTEGER, retired_reason TEXT);
            CREATE INDEX IF NOT EXISTS model_scope ON models(scope,state);
            CREATE TABLE IF NOT EXISTS champions(scope TEXT PRIMARY KEY, version_id TEXT NOT NULL REFERENCES models(id));
            CREATE TABLE IF NOT EXISTS intents(id TEXT PRIMARY KEY, version_id TEXT NOT NULL REFERENCES models(id),
                decision_event_id TEXT NOT NULL, registered_ts_ms INTEGER NOT NULL,
                decision_json TEXT NOT NULL, UNIQUE(version_id,decision_event_id));
            CREATE TABLE IF NOT EXISTS observations(id TEXT PRIMARY KEY, version_id TEXT NOT NULL REFERENCES models(id),
                intent_id TEXT NOT NULL UNIQUE REFERENCES intents(id), entry_ts_ms INTEGER NOT NULL,
                exit_ts_ms INTEGER NOT NULL, created_ts_ms INTEGER NOT NULL, observation_json TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS observation_version ON observations(version_id,exit_ts_ms);
            CREATE TABLE IF NOT EXISTS paper_states(version_id TEXT PRIMARY KEY REFERENCES models(id), state_json TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS paper_accounts(version_id TEXT PRIMARY KEY REFERENCES models(id),
                equity REAL NOT NULL, observation_count INTEGER NOT NULL, last_observation_id TEXT);
            CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, created_ts_ms INTEGER NOT NULL,
                action TEXT NOT NULL, subject TEXT NOT NULL, details_json TEXT NOT NULL);
            CREATE TRIGGER IF NOT EXISTS immutable_audit_update BEFORE UPDATE ON audit
                BEGIN SELECT RAISE(ABORT, 'Audit entries are immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_audit_delete BEFORE DELETE ON audit
                BEGIN SELECT RAISE(ABORT, 'Audit entries are immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_hypothesis_update BEFORE UPDATE OF definition_json,fingerprint ON hypotheses
                BEGIN SELECT RAISE(ABORT, 'Hypothesis definitions are immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_model_artifact BEFORE UPDATE OF artifact_json,artifact_digest ON models
                BEGIN SELECT RAISE(ABORT, 'Validation artifacts are immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_observation_update BEFORE UPDATE ON observations
                BEGIN SELECT RAISE(ABORT, 'Prospective observations are immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_observation_delete BEFORE DELETE ON observations
                BEGIN SELECT RAISE(ABORT, 'Prospective observations are immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_dataset_update BEFORE UPDATE ON datasets
                BEGIN SELECT RAISE(ABORT, 'Dataset manifests are immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_dataset_delete BEFORE DELETE ON datasets
                BEGIN SELECT RAISE(ABORT, 'Dataset manifests are immutable'); END;
        """)
        self._conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "ExperimentStore":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def _audit(self, action: str, subject: str, details: Any) -> None:
        self._conn.execute("INSERT INTO audit(created_ts_ms,action,subject,details_json) VALUES(?,?,?,?)",
                           (now_ms(), action, subject, canonical_json(details)))

    def audit(self, action: str, subject: str, details: Any) -> None:
        with self._conn:
            self._audit(action, subject, details)

    @staticmethod
    def _page(limit: int, offset: int) -> None:
        if type(limit) is not int or type(offset) is not int or not 1 <= limit <= 1000 or offset < 0:
            raise ValueError("Page size must be 1..1000 and offset nonnegative; lifetime records are unbounded")

    def get_metadata(self, key: str, default: Any = None) -> Any:
        row = self._conn.execute("SELECT value_json FROM metadata WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def set_metadata(self, key: str, value: Any) -> None:
        with self._conn:
            self._conn.execute("INSERT INTO metadata VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",
                               (key, canonical_json(value)))

    def add_hypothesis(self, hypothesis: Hypothesis) -> bool:
        definition = hypothesis.as_dict()
        with self._conn:
            cursor = self._conn.execute("INSERT OR IGNORE INTO hypotheses VALUES(?,?,?,?,?,?)",
                (hypothesis.id, hypothesis.fingerprint, canonical_json(definition), hypothesis.generation, "experimental", now_ms()))
            if cursor.rowcount:
                self._audit("hypothesis_created", hypothesis.id, {"parent_ids": list(hypothesis.parent_ids), "origin": hypothesis.origin})
        return bool(cursor.rowcount)

    def hypothesis(self, hypothesis_id: str) -> Hypothesis:
        row = self._conn.execute("SELECT definition_json FROM hypotheses WHERE id=?", (hypothesis_id,)).fetchone()
        if not row:
            raise KeyError(hypothesis_id)
        return Hypothesis.from_dict(json.loads(row[0]))

    def list_hypotheses(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        self._page(limit, offset)
        rows = self._conn.execute("SELECT definition_json,state,created_ts_ms FROM hypotheses ORDER BY rowid LIMIT ? OFFSET ?", (limit, offset))
        return [{**json.loads(row[0]), "state": row[1], "created_ts_ms": row[2]} for row in rows]

    def enqueue_hypothesis(self, hypothesis_id: str, reason: str) -> bool:
        self.hypothesis(hypothesis_id)
        with self._conn:
            cursor = self._conn.execute("INSERT OR IGNORE INTO research_queue VALUES(?,?,?,?,NULL)",
                (hypothesis_id, now_ms(), reason, "queued"))
            if cursor.rowcount:
                self._audit("hypothesis_queued", hypothesis_id, {"reason": reason})
        return bool(cursor.rowcount)

    def pending_hypotheses(self, limit: int = 4) -> list[dict[str, Any]]:
        self._page(limit, 0)
        return [self.hypothesis(row[0]).as_dict() for row in self._conn.execute(
            "SELECT hypothesis_id FROM research_queue WHERE state='queued' ORDER BY queued_ts_ms,rowid LIMIT ?", (limit,))]

    def consume_hypothesis(self, hypothesis_id: str, trial_id: int) -> None:
        with self._conn:
            self._conn.execute("UPDATE research_queue SET state='attempted',trial_id=? WHERE hypothesis_id=? AND state='queued'", (trial_id, hypothesis_id))

    def register_dataset(self, manifest: dict[str, Any]) -> None:
        identifiers = manifest.get("event_ids")
        if not isinstance(identifiers, list) or not identifiers or len(set(identifiers)) != len(identifiers):
            raise ValueError("A dataset manifest needs unique exact event IDs")
        with self._conn:
            cursor = self._conn.execute("INSERT OR IGNORE INTO datasets VALUES(?,?,?)",
                (manifest["dataset_id"], canonical_json(manifest), now_ms()))
            if cursor.rowcount:
                self._audit("dataset_registered", manifest["dataset_id"], {"bar_count": len(identifiers)})

    def protected_event_ids(self) -> set[str]:
        """All journal IDs needed by completed/in-flight research and paper work.

        Use retention_guard() around deletion to prevent a racing research run or
        prospective intent from appearing after this snapshot is collected.
        """
        protected: set[str] = set()
        for row in self._conn.execute("SELECT manifest_json FROM datasets"):
            protected.update(json.loads(row[0]).get("event_ids", []))
        for row in self._conn.execute("SELECT result_json,config_json FROM trials"):
            if row[0]:
                protected.update(json.loads(row[0]).get("manifest", {}).get("event_ids", []))
            protected.update(json.loads(row[1]).get("data_event_ids", []))
        for row in self._conn.execute("SELECT artifact_json FROM models"):
            protected.update(json.loads(row[0]).get("data_manifest", {}).get("event_ids", []))
        for row in self._conn.execute("SELECT decision_json FROM intents"):
            protected.update(json.loads(row[0]).get("evidence_event_ids", []))
        for row in self._conn.execute("SELECT observation_json FROM observations"):
            protected.update(json.loads(row[0]).get("evidence_event_ids", []))
        for row in self._conn.execute("SELECT state_json FROM paper_states"):
            state = json.loads(row[0])
            for path in (state.get("pending") or {}, state.get("position") or {}):
                protected.update(path.get("feature_event_ids", []))
                protected.update(path.get("path_event_ids", []))
        return protected

    @contextmanager
    def retention_guard(self):
        """Freeze the evidence set while the event journal performs explicit prune."""
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            if self._conn.execute("SELECT count(*) FROM runs WHERE status='running'").fetchone()[0]:
                raise GovernanceError("Pruning is blocked while a research run is active or requires recovery")
            yield self.protected_event_ids()

    def begin_trial(self, hypothesis: Hypothesis, dataset_id: str, configuration: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        self.add_hypothesis(hypothesis)
        key = fingerprint({"hypothesis": hypothesis.fingerprint, "dataset": dataset_id, "configuration": configuration})
        with self._conn:
            cursor = self._conn.execute("INSERT OR IGNORE INTO trials(trial_key,hypothesis_id,dataset_id,config_json,status,started_ts_ms) VALUES(?,?,?,?,?,?)",
                (key, hypothesis.id, dataset_id, canonical_json(configuration), "started", now_ms()))
            if cursor.rowcount:
                self._audit("trial_started", str(cursor.lastrowid), {"hypothesis_id": hypothesis.id, "dataset_id": dataset_id})
            row = self._conn.execute("SELECT * FROM trials WHERE trial_key=?", (key,)).fetchone()
        return self._trial_dict(row), bool(cursor.rowcount)

    @staticmethod
    def _trial_dict(row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        result["configuration"] = json.loads(result.pop("config_json"))
        raw = result.pop("result_json")
        result["result"] = json.loads(raw) if raw else None
        return result

    def trial(self, trial_id: int) -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM trials WHERE id=?", (trial_id,)).fetchone()
        if not row:
            raise KeyError(trial_id)
        return self._trial_dict(row)

    def finish_trial(self, trial_id: int, *, result: dict[str, Any] | None = None, error: str | None = None) -> None:
        if (result is None) == (error is None):
            raise ValueError("Supply exactly one computed result or failure reason")
        with self._conn:
            cursor = self._conn.execute("UPDATE trials SET status=?,result_json=?,error=?,completed_ts_ms=? WHERE id=? AND status='started'",
                ("failed" if error else "evaluated", canonical_json(result) if result is not None else None, error, now_ms(), trial_id))
            if not cursor.rowcount:
                raise GovernanceError("A trial result is already frozen or does not exist")
            self._audit("trial_failed" if error else "trial_evaluated", str(trial_id), {"error": error, "result_fingerprint": fingerprint(result) if result else None})

    def list_experiments(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        self._page(limit, offset)
        return [self._trial_dict(row) for row in self._conn.execute("SELECT * FROM trials ORDER BY id DESC LIMIT ? OFFSET ?", (limit, offset))]

    def start_run(self, details: dict[str, Any]) -> str:
        run_id = "run-" + uuid.uuid4().hex
        with self._conn:
            self._conn.execute("INSERT INTO runs VALUES(?,?,?,?,?)", (run_id, now_ms(), None, "running", canonical_json(details)))
            self._audit("run_started", run_id, details)
        return run_id

    def finish_run(self, run_id: str, status: str, details: dict[str, Any]) -> None:
        with self._conn:
            self._conn.execute("UPDATE runs SET completed_ts_ms=?,status=?,details_json=? WHERE id=? AND status='running'", (now_ms(), status, canonical_json(details), run_id))
            self._audit("run_completed", run_id, {"status": status, **details})

    def claim_holdout(self, *, dataset_id: str, hypothesis_id: str, trial_id: int,
                      scope: str, start_ts_ms: int, end_ts_ms: int) -> str | None:
        if start_ts_ms >= end_ts_ms:
            raise ValueError("Holdout must have a positive time span")
        holdout_id = fingerprint({"scope": scope, "start": start_ts_ms, "end": end_ts_ms})
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            overlap = self._conn.execute("SELECT id FROM holdouts WHERE scope=? AND start_ts_ms < ? AND end_ts_ms > ? LIMIT 1", (scope, end_ts_ms, start_ts_ms)).fetchone()
            if overlap:
                return None
            self._conn.execute("INSERT INTO holdouts VALUES(?,?,?,?,?,?,?,?)",
                (holdout_id, dataset_id, hypothesis_id, trial_id, scope, start_ts_ms, end_ts_ms, now_ms()))
            self._audit("holdout_opened_once", holdout_id, {"trial_id": trial_id, "dataset_id": dataset_id, "scope": scope})
        return holdout_id

    def seal_validation(self, artifact: _ComputedArtifact) -> dict[str, Any]:
        if type(artifact) is not _ComputedArtifact or artifact._proof is not _COMPUTED:
            raise GovernanceError("External scores cannot approve a model; a computed artifact is required")
        payload = json.loads(artifact._payload)
        trial = self.trial(payload["trial_id"])
        if trial["status"] != "evaluated" or trial["hypothesis_id"] != payload["hypothesis_id"] or trial["dataset_id"] != payload["dataset_id"]:
            raise GovernanceError("Validation is not bound to the recorded experiment")
        if payload.get("discovery_result_fingerprint") != fingerprint(trial["result"]):
            raise GovernanceError("The discovery evidence differs from the frozen trial")
        if payload.get("provenance") != "live_gate_verified" or not payload.get("gate_fingerprint"):
            raise GovernanceError("Synthetic/archive validation cannot enter prospective model governance")
        if payload.get("data_manifest") != trial["result"].get("manifest") or payload["data_manifest"].get("sources") != ["live"]:
            raise GovernanceError("The sealed manifest must contain the exact verified live dataset")
        if not payload.get("validation_passed") or not payload.get("holdout_passed"):
            raise GovernanceError("Unseen validation and the sealed final holdout must both pass")
        reservation = self._conn.execute("SELECT * FROM holdouts WHERE id=? AND trial_id=? AND hypothesis_id=?",
            (payload["holdout_id"], trial["id"], trial["hypothesis_id"])).fetchone()
        if not reservation or reservation["dataset_id"] != payload["dataset_id"]:
            raise GovernanceError("Final holdout was not reserved for this trial")
        if payload["validation"] != trial["result"]["validation"]:
            raise GovernanceError("Validation cannot be replaced after candidate selection")
        if payload["policy"] != trial["configuration"]["policy"] or any(
                payload["costs"][key] != trial["configuration"][key] for key in ("fee_bps", "slippage_bps")):
            raise GovernanceError("Validation policy and costs must match the frozen experiment")
        if payload.get("execution_assumptions") != {key: trial["configuration"][key] for key in ("starting_quote", "participation")}:
            raise GovernanceError("Paper sizing and capacity assumptions must match the frozen experiment")
        policy = ValidationPolicy(**payload["policy"])
        interval = payload["data_manifest"]["interval_ms"]
        hypothesis = self.hypothesis(trial["hypothesis_id"])
        evidence = set(payload["data_manifest"]["event_ids"])
        for name in ("validation", "holdout"):
            segment = payload[name]
            returns = []
            for trade in segment["trades"]:
                if not (trade["feature_available_ts_ms"] <= trade["entry_ts_ms"] < trade["exit_ts_ms"] <= trade["outcome_available_ts_ms"]):
                    raise GovernanceError("Validation trade chronology is invalid")
                if trade["exit_ts_ms"] - trade["entry_ts_ms"] != hypothesis.holding_bars * interval:
                    raise GovernanceError("Trade labels differ from the declared strategy horizon")
                if not set(trade["evidence_event_ids"]) <= evidence:
                    raise GovernanceError("Trade evidence differs from the sealed data manifest")
                if name == "holdout" and not (reservation["start_ts_ms"] <= trade["feature_ts_ms"] < trade["exit_ts_ms"] < reservation["end_ts_ms"]):
                    raise GovernanceError("Final trades are outside the reserved unseen window")
                calculated = trade_economics(trade["entry_open"], trade["exit_open"], **payload["costs"])
                if not math.isclose(calculated["net_return"], trade["net_return"], abs_tol=1e-12):
                    raise GovernanceError("Reported trade returns differ from costed execution references")
                returns.append(calculated["net_return"])
            recomputed = return_metrics(returns)
            for key in ("trade_count", "net_return", "mean_trade_return", "sign_test_p_value"):
                observed = segment["metrics"].get(key)
                if observed != recomputed[key] and (observed is None or recomputed[key] is None or not math.isclose(observed, recomputed[key], abs_tol=1e-12)):
                    raise GovernanceError("Reported validation statistics differ from recorded trades")
            blockers = performance_blockers(segment["metrics"], policy, trial_count=self.stats()["trial_count"], trial_ordinal=trial["id"])
            if blockers:
                raise GovernanceError("Computed evidence does not satisfy validation policy: " + "; ".join(blockers))
        version_id = "model-" + fingerprint({"trial": trial["trial_key"], "artifact": payload})
        with self._conn:
            self._conn.execute("INSERT INTO models VALUES(?,?,?,?,?,?,?,?,?,?)",
                (version_id, trial["hypothesis_id"], trial["id"], payload["scope"], artifact._payload,
                 fingerprint(payload), "paper", now_ms(), None, None))
            self._conn.execute("UPDATE hypotheses SET state='paper' WHERE id=?", (trial["hypothesis_id"],))
            self._audit("validation_sealed_paper_started", version_id,
                        {"trial_id": trial["id"], "artifact_fingerprint": fingerprint(payload), "probability": None})
        return self.version(version_id)

    def version(self, version_id: str) -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM models WHERE id=?", (version_id,)).fetchone()
        if not row:
            raise KeyError(version_id)
        result = dict(row)
        artifact = json.loads(result.pop("artifact_json"))
        if fingerprint(artifact) != result["artifact_digest"]:
            raise GovernanceError("The persisted validation artifact failed its integrity check")
        result["artifact"] = artifact
        return result

    def list_versions(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        self._page(limit, offset)
        return [self.version(row[0]) for row in self._conn.execute("SELECT id FROM models ORDER BY created_ts_ms DESC,id LIMIT ? OFFSET ?", (limit, offset))]

    def active_versions(self, scope: str) -> list[dict[str, Any]]:
        return [self.version(row[0]) for row in self._conn.execute("SELECT id FROM models WHERE scope=? AND state IN ('paper','approved_shadow','superseded') ORDER BY created_ts_ms,id", (scope,))]

    def paper_state(self, version_id: str) -> dict[str, Any]:
        row = self._conn.execute("SELECT state_json FROM paper_states WHERE version_id=?", (version_id,)).fetchone()
        return json.loads(row[0]) if row else {}

    def save_paper_state(self, version_id: str, state: dict[str, Any]) -> None:
        with self._conn:
            self._conn.execute("INSERT INTO paper_states VALUES(?,?) ON CONFLICT(version_id) DO UPDATE SET state_json=excluded.state_json", (version_id, canonical_json(state)))

    def paper_account(self, version_id: str) -> dict[str, Any]:
        row = self._conn.execute("SELECT equity,observation_count,last_observation_id FROM paper_accounts WHERE version_id=?", (version_id,)).fetchone()
        if row:
            return dict(row)
        observations = self.observations(version_id)
        return {"equity": 1 + observation_metrics(observations)["net_return"], "observation_count": len(observations),
                "last_observation_id": observations[-1]["id"] if observations else None}

    def intent_completed(self, intent_id: str) -> bool:
        return self._conn.execute("SELECT 1 FROM observations WHERE intent_id=?", (intent_id,)).fetchone() is not None

    def register_intent(self, version_id: str, decision: dict[str, Any]) -> str:
        version = self.version(version_id)
        if version["state"] not in {"paper", "approved_shadow", "superseded"}:
            raise GovernanceError("Inactive models cannot register prospective intents")
        if decision["decision_ts_ms"] < version["created_ts_ms"]:
            raise GovernanceError("A paper decision cannot predate the sealed model")
        intent_id = "intent-" + fingerprint({"version_id": version_id, "decision": decision})
        with self._conn:
            cursor = self._conn.execute("INSERT OR IGNORE INTO intents VALUES(?,?,?,?,?)",
                (intent_id, version_id, decision["decision_event_id"], now_ms(), canonical_json(decision)))
            if cursor.rowcount:
                self._audit("prospective_intent", intent_id, {"version_id": version_id, "decision_event_id": decision["decision_event_id"]})
            saved_id = self._conn.execute("SELECT id FROM intents WHERE version_id=? AND decision_event_id=?", (version_id, decision["decision_event_id"])).fetchone()[0]
        return saved_id

    def intent(self, intent_id: str) -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM intents WHERE id=?", (intent_id,)).fetchone()
        if not row:
            raise KeyError(intent_id)
        return {**dict(row), "decision": json.loads(row["decision_json"])}

    def record_observation(self, observation: _ComputedObservation) -> dict[str, Any]:
        if type(observation) is not _ComputedObservation or observation._proof is not _COMPUTED:
            raise GovernanceError("Prospective observations must be computed from journal receipts and a prior intent")
        payload = json.loads(observation._payload)
        intent = self._conn.execute("SELECT * FROM intents WHERE id=?", (payload["intent_id"],)).fetchone()
        if not intent or intent["version_id"] != payload["version_id"]:
            raise GovernanceError("Prospective observation has no matching registered decision")
        decision = json.loads(intent["decision_json"])
        version = self.version(payload["version_id"])
        if not (version["created_ts_ms"] <= intent["registered_ts_ms"] <= payload["entry_ts_ms"] < payload["exit_ts_ms"] <= payload["outcome_available_ts_ms"] <= now_ms() + 2000):
            raise GovernanceError("Prospective evidence violates registration or outcome chronology")
        if decision["feature_available_ts_ms"] > payload["entry_ts_ms"] or payload.get("source") != "live":
            raise GovernanceError("Paper evidence must use observed live features available before entry")
        costs = version["artifact"]["costs"]
        economics = trade_economics(payload["entry_open"], payload["exit_open"], costs["fee_bps"], costs["slippage_bps"])
        interval = version["artifact"]["data_manifest"]["interval_ms"]
        holding = self.hypothesis(version["hypothesis_id"]).holding_bars
        path = payload.get("path_closes", [])
        if len(path) != holding or payload["exit_ts_ms"] - payload["entry_ts_ms"] != holding * interval:
            raise GovernanceError("Prospective paper outcome needs the complete declared holding path")
        for index, mark in enumerate(path):
            if (mark["open_ts_ms"] != payload["entry_ts_ms"] + index * interval
                    or mark["event_id"] not in payload["evidence_event_ids"]
                    or mark["received_ts_ms"] > payload["outcome_available_ts_ms"]):
                raise GovernanceError("Prospective paper marks are missing, late or outside their evidence set")
        payload["liquidation_mark_returns"] = [trade_economics(payload["entry_open"], mark["close"], **costs)["net_return"] for mark in path]
        payload.update(economics)
        payload["quote_notional"] = decision.get("quote_notional")
        payload["prior_observed_capacity"] = decision.get("prior_observed_capacity")
        payload["probability"] = None
        observation_id = "obs-" + fingerprint({"intent_id": payload["intent_id"], "version_id": payload["version_id"]})
        payload["id"] = observation_id
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            account = self.paper_account(payload["version_id"])
            cursor = self._conn.execute("INSERT OR IGNORE INTO observations VALUES(?,?,?,?,?,?,?)",
                (observation_id, payload["version_id"], payload["intent_id"], payload["entry_ts_ms"], payload["exit_ts_ms"], now_ms(), canonical_json(payload)))
            if cursor.rowcount:
                equity = account["equity"] * (1 + payload["net_return"])
                if not math.isfinite(equity) or equity <= 0:
                    raise GovernanceError("Paper wealth is outside the finite unlevered-account range")
                self._conn.execute("INSERT INTO paper_accounts VALUES(?,?,?,?) ON CONFLICT(version_id) DO UPDATE SET equity=excluded.equity,observation_count=excluded.observation_count,last_observation_id=excluded.last_observation_id",
                    (payload["version_id"], equity, account["observation_count"] + 1, observation_id))
                self._audit("prospective_observation", observation_id, {"version_id": payload["version_id"], "evidence_event_ids": payload["evidence_event_ids"]})
            saved = json.loads(self._conn.execute("SELECT observation_json FROM observations WHERE id=?", (observation_id,)).fetchone()[0])
        return saved

    def observations(self, version_id: str, *, limit: int | None = None) -> list[dict[str, Any]]:
        if limit is not None and (type(limit) is not int or limit < 1):
            raise ValueError("Observation window must be positive")
        query = "SELECT observation_json FROM observations WHERE version_id=? ORDER BY exit_ts_ms DESC,id DESC"
        rows = self._conn.execute(query + (" LIMIT ?" if limit else ""), (version_id, limit) if limit else (version_id,))
        return list(reversed([json.loads(row[0]) for row in rows]))

    def promotion_review(self, version_id: str) -> dict[str, Any]:
        version = self.version(version_id)
        artifact = version["artifact"]
        policy = ValidationPolicy(**artifact["policy"])
        count = self.stats()["trial_count"]
        blockers = []
        if artifact.get("provenance") != "live_gate_verified" or artifact.get("data_manifest", {}).get("sources") != ["live"]:
            blockers.append("The version lacks a verified live-data validation artifact")
        if version["state"] == "retired":
            blockers.append("Retired versions require new validation under a new version")
        for segment in ("validation", "holdout"):
            blockers.extend(f"{segment}: {reason}" for reason in performance_blockers(
                artifact[segment]["metrics"], policy, trial_count=count, trial_ordinal=version["trial_id"]))
        observations = self.observations(version_id)
        metrics = observation_metrics(observations)
        blockers.extend(performance_blockers(metrics, policy, trial_count=count, trial_ordinal=version["trial_id"], paper=True))
        champion = self._conn.execute("SELECT version_id FROM champions WHERE scope=?", (version["scope"],)).fetchone()
        comparison = None
        look = max(1, len(observations) - policy.min_paper_observations + 1)
        prospective_alpha = min(policy.alpha / max(count, 1), policy.alpha / (version["trial_id"] * (version["trial_id"] + 1))) / (look * (look + 1))
        if champion and champion[0] != version_id:
            previous = {(row["entry_ts_ms"], row["exit_ts_ms"]): row["net_return"] for row in self.observations(champion[0])}
            differences = [row["net_return"] - previous[(row["entry_ts_ms"], row["exit_ts_ms"])]
                for row in observations if (row["entry_ts_ms"], row["exit_ts_ms"]) in previous]
            comparison = {"champion_id": champion[0], "paired_count": len(differences),
                          "mean_net_return_improvement": sum(differences) / len(differences) if differences else None,
                          "sign_test_p_value": sign_test_p_value(differences)}
            threshold = prospective_alpha
            if len(differences) < policy.min_paper_observations or sum(differences) <= 0 or comparison["sign_test_p_value"] is None or comparison["sign_test_p_value"] > threshold:
                blockers.append("Challenger lacks significant improvement on identical prospective entry/exit windows")
        return {"version_id": version_id, "allowed": not blockers, "blockers": blockers,
                "paper_metrics": metrics, "lifetime_trial_count": count, "champion_comparison": comparison,
                "prospective_look_index": look, "prospective_sign_test_alpha": prospective_alpha,
                "scope": "approved shadow research only", "probability": None}

    def promote(self, version_id: str) -> dict[str, Any]:
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            review = self.promotion_review(version_id)
            if not review["allowed"]:
                self._audit("promotion_blocked", version_id, review)
            else:
                version = self.version(version_id)
                previous = self._conn.execute("SELECT version_id FROM champions WHERE scope=?", (version["scope"],)).fetchone()
                if previous and previous[0] != version_id:
                    self._conn.execute("UPDATE models SET state='superseded' WHERE id=?", (previous[0],))
                self._conn.execute("UPDATE models SET state='approved_shadow',promoted_ts_ms=COALESCE(promoted_ts_ms,?) WHERE id=?", (now_ms(), version_id))
                self._conn.execute("INSERT INTO champions VALUES(?,?) ON CONFLICT(scope) DO UPDATE SET version_id=excluded.version_id", (version["scope"], version_id))
                self._conn.execute("UPDATE hypotheses SET state='approved_shadow' WHERE id=?", (version["hypothesis_id"],))
                self._audit("shadow_promoted", version_id, {"previous_version_id": previous[0] if previous else None, **review})
        return review

    def retire(self, version_id: str, reason: str) -> dict[str, Any]:
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("Retirement needs a reason")
        version = self.version(version_id)
        with self._conn:
            self._conn.execute("UPDATE models SET state='retired',retired_reason=? WHERE id=?", (reason, version_id))
            self._conn.execute("DELETE FROM champions WHERE version_id=?", (version_id,))
            self._conn.execute("UPDATE hypotheses SET state='retired' WHERE id=?", (version["hypothesis_id"],))
            self._audit("model_retired", version_id, {"reason": reason})
        return self.version(version_id)

    def rollback(self, version_id: str, reason: str) -> dict[str, Any]:
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("Rollback needs a reason")
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            version = self.version(version_id)
            if not version["promoted_ts_ms"] or version["state"] not in {"superseded", "approved_shadow"}:
                raise GovernanceError("Rollback is limited to a previously approved, non-retired shadow version")
            current = self._conn.execute("SELECT version_id FROM champions WHERE scope=?", (version["scope"],)).fetchone()
            # Recheck its own evidence; rollback does not claim a new challenger win.
            if current:
                self._conn.execute("DELETE FROM champions WHERE scope=?", (version["scope"],))
            review = self.promotion_review(version_id)
            if not review["allowed"]:
                raise GovernanceError("Rollback target no longer passes evidence policy: " + "; ".join(review["blockers"]))
            if current and current[0] != version_id:
                self._conn.execute("UPDATE models SET state='superseded' WHERE id=?", (current[0],))
            self._conn.execute("INSERT INTO champions VALUES(?,?)", (version["scope"], version_id))
            self._conn.execute("UPDATE models SET state='approved_shadow' WHERE id=?", (version_id,))
            self._audit("shadow_rollback", version_id, {"from_version_id": current[0] if current else None, "reason": reason, "review": review})
        return self.version(version_id)

    def list_audit(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        self._page(limit, offset)
        return [{**dict(row), "details": json.loads(row["details_json"])} for row in
                self._conn.execute("SELECT * FROM audit ORDER BY id DESC LIMIT ? OFFSET ?", (limit, offset))]

    def stats(self) -> dict[str, Any]:
        return {"schema_version": SCHEMA_VERSION,
            "hypothesis_count": self._conn.execute("SELECT count(*) FROM hypotheses").fetchone()[0],
            "queued_hypothesis_count": self._conn.execute("SELECT count(*) FROM research_queue WHERE state='queued'").fetchone()[0],
            "trial_count": self._conn.execute("SELECT count(*) FROM trials").fetchone()[0],
            "trials_by_status": dict(self._conn.execute("SELECT status,count(*) FROM trials GROUP BY status")),
            "models_by_state": dict(self._conn.execute("SELECT state,count(*) FROM models GROUP BY state")),
            "prospective_observation_count": self._conn.execute("SELECT count(*) FROM observations").fetchone()[0],
            "holdouts_consumed": self._conn.execute("SELECT count(*) FROM holdouts").fetchone()[0],
            "registered_dataset_count": self._conn.execute("SELECT count(*) FROM datasets").fetchone()[0],
            "running_run_count": self._conn.execute("SELECT count(*) FROM runs WHERE status='running'").fetchone()[0],
            "champions": dict(self._conn.execute("SELECT scope,version_id FROM champions")),
            "audit_count": self._conn.execute("SELECT count(*) FROM audit").fetchone()[0]}
