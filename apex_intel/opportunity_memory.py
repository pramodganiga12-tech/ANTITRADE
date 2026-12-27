"""Permanent, local evidence memory for descriptive market opportunities.

This database is deliberately separate from the operational event journal.  A
page limit is a query budget, never a lifetime record limit.  Completed labels
are immutable; additional forensic reports are appended as auditable revisions.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterable, Iterator
import uuid

from .models import now_ms


SCHEMA_VERSION = 1
MEMORY_VERSION = "opportunity-memory-v1"
QUEUE_STATES = {"queued", "running", "completed", "blocked", "failed"}


class MemoryConflict(ValueError):
    """A write would revise immutable evidence or claim another worker's job."""


class MemoryRetentionError(RuntimeError):
    """Pending evidence collection makes raw-event deletion unsafe."""


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def label_fingerprint(label: dict[str, Any]) -> str:
    return hashlib.sha256(_json({key: value for key, value in label.items()
                               if key != "created_ts_ms"}).encode()).hexdigest()


def opportunity_id(label_id: str) -> str:
    if not isinstance(label_id, str) or not label_id:
        raise ValueError("A persisted label identity is required")
    return "opp_" + hashlib.sha256(f"{MEMORY_VERSION}:{label_id}".encode()).hexdigest()


def _ids(values: Iterable[str]) -> list[str]:
    if isinstance(values, (str, bytes)):
        raise ValueError("Evidence IDs must be a collection of strings")
    values = list(values)
    if any(not isinstance(value, str) or not value for value in values):
        raise ValueError("Evidence identities must be nonempty strings")
    return sorted(set(values))


def _page(limit: int, offset: int) -> None:
    if type(limit) is not int or not 1 <= limit <= 1000 or type(offset) is not int or offset < 0:
        raise ValueError("Page limit must be 1..1000 and offset must be nonnegative")


class OpportunityMemory:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.path, timeout=5)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        version = self._conn.execute("PRAGMA user_version").fetchone()[0]
        if version not in {0, SCHEMA_VERSION}:
            self._conn.close()
            raise ValueError("Unsupported opportunity-memory schema")
        self._conn.executescript("""
            CREATE TABLE IF NOT EXISTS opportunities(
                id TEXT PRIMARY KEY, label_id TEXT NOT NULL UNIQUE,
                venue TEXT NOT NULL, symbol TEXT NOT NULL,
                anchor_ts_ms INTEGER NOT NULL, horizon_ms INTEGER NOT NULL,
                event_family TEXT NOT NULL, outcome TEXT NOT NULL, regime TEXT,
                complete INTEGER NOT NULL, source TEXT NOT NULL,
                label_json TEXT NOT NULL, current_report_id TEXT NOT NULL,
                created_ts_ms INTEGER NOT NULL, updated_ts_ms INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS opportunity_instrument
                ON opportunities(venue,symbol,anchor_ts_ms,id);
            CREATE INDEX IF NOT EXISTS opportunity_outcome
                ON opportunities(outcome,anchor_ts_ms,id);
            CREATE INDEX IF NOT EXISTS opportunity_regime
                ON opportunities(regime,anchor_ts_ms,id);
            CREATE TABLE IF NOT EXISTS families(
                opportunity_id TEXT NOT NULL REFERENCES opportunities(id),
                family TEXT NOT NULL, PRIMARY KEY(opportunity_id,family));
            CREATE INDEX IF NOT EXISTS family_lookup ON families(family,opportunity_id);
            CREATE TABLE IF NOT EXISTS reports(
                id TEXT PRIMARY KEY, opportunity_id TEXT NOT NULL REFERENCES opportunities(id),
                created_ts_ms INTEGER NOT NULL, as_of_ms INTEGER NOT NULL, report_json TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS report_history ON reports(opportunity_id,created_ts_ms,id);
            CREATE TABLE IF NOT EXISTS evidence(
                report_id TEXT NOT NULL REFERENCES reports(id), event_id TEXT NOT NULL,
                role TEXT NOT NULL, PRIMARY KEY(report_id,event_id,role));
            CREATE INDEX IF NOT EXISTS evidence_identity ON evidence(event_id);
            CREATE TABLE IF NOT EXISTS outcome_links(
                report_id TEXT NOT NULL REFERENCES reports(id), kind TEXT NOT NULL,
                link_id TEXT NOT NULL, payload_json TEXT NOT NULL,
                PRIMARY KEY(report_id,kind,link_id));
            CREATE TABLE IF NOT EXISTS jobs(
                label_id TEXT PRIMARY KEY, label_fingerprint TEXT NOT NULL,
                status TEXT NOT NULL, queued_ts_ms INTEGER NOT NULL,
                updated_ts_ms INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                lease_id TEXT, report_id TEXT, error TEXT);
            CREATE INDEX IF NOT EXISTS job_status ON jobs(status,queued_ts_ms,label_id);
            CREATE TABLE IF NOT EXISTS queued_evidence(
                label_id TEXT NOT NULL REFERENCES jobs(label_id), event_id TEXT NOT NULL,
                PRIMARY KEY(label_id,event_id));
            CREATE TABLE IF NOT EXISTS audit(
                id INTEGER PRIMARY KEY AUTOINCREMENT, created_ts_ms INTEGER NOT NULL,
                action TEXT NOT NULL, subject TEXT NOT NULL, details_json TEXT NOT NULL);
            CREATE TRIGGER IF NOT EXISTS immutable_reports_update BEFORE UPDATE ON reports
                BEGIN SELECT RAISE(ABORT, 'Forensic reports are immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_reports_delete BEFORE DELETE ON reports
                BEGIN SELECT RAISE(ABORT, 'Forensic reports are permanent'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_evidence_update BEFORE UPDATE ON evidence
                BEGIN SELECT RAISE(ABORT, 'Evidence references are immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_evidence_delete BEFORE DELETE ON evidence
                BEGIN SELECT RAISE(ABORT, 'Evidence references are permanent'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_audit_update BEFORE UPDATE ON audit
                BEGIN SELECT RAISE(ABORT, 'Memory audit is immutable'); END;
            CREATE TRIGGER IF NOT EXISTS immutable_audit_delete BEFORE DELETE ON audit
                BEGIN SELECT RAISE(ABORT, 'Memory audit is permanent'); END;
        """)
        self._conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        self._conn.commit()

    def _audit(self, action: str, subject: str, details: dict[str, Any]) -> None:
        self._conn.execute("INSERT INTO audit(created_ts_ms,action,subject,details_json) VALUES(?,?,?,?)",
                           (now_ms(), action, subject, _json(details)))

    @staticmethod
    def _validate_label(label: dict[str, Any]) -> None:
        for key in ("id", "venue", "symbol", "anchor_event_id", "label_version", "source"):
            if not isinstance(label.get(key), str) or not label[key]:
                raise ValueError(f"Label requires {key}")
        for key in ("anchor_ts_ms", "anchor_available_ts_ms", "horizon_ms", "label_end_ts_ms"):
            if type(label.get(key)) is not int or label[key] <= 0:
                raise ValueError(f"Label requires a positive {key}")
        if label["label_end_ts_ms"] != label["anchor_ts_ms"] + label["horizon_ms"]:
            raise ValueError("Label horizon does not match its anchor")
        if type(label.get("complete")) is not bool:
            raise ValueError("Label completeness must be explicit")
        if label.get("outcome_type") not in {"expansion", "failed_breakout", "control", "censored"}:
            raise ValueError("Unknown outcome family")
        if not label["complete"] and label["outcome_type"] != "censored":
            raise ValueError("Incomplete outcomes must remain censored")
        if label["complete"] and (label["outcome_type"] == "censored" or not label.get("evidence_event_ids")):
            raise ValueError("Complete outcomes need actual source evidence")
        if label.get("probability") is not None:
            raise ValueError("Descriptive memory cannot manufacture calibrated probabilities")
        _json(label)

    def save_report(self, report: dict[str, Any], *, lease_id: str | None = None) -> dict[str, Any]:
        """Append an evidence revision; permit only censored-to-complete maturation."""
        label = report.get("label", {})
        self._validate_label(label)
        identity = opportunity_id(label["id"])
        if report.get("opportunity_id", identity) != identity:
            raise ValueError("Report identity does not match its source label")
        as_of = report.get("as_of_ms")
        if type(as_of) is not int or as_of <= 0:
            raise ValueError("A forensic report needs its actual as-of boundary")
        if label["complete"] and as_of < max(label["label_end_ts_ms"], label.get("outcome_available_ts_ms", 0)):
            raise ValueError("Outcome was unavailable at this report's as-of boundary")
        evidence = report.get("evidence", {})
        if not isinstance(evidence, dict):
            raise ValueError("Evidence must map roles to original event identities")
        normalized = {role: _ids(values) for role, values in evidence.items()}
        if any(not isinstance(role, str) or not role for role in normalized):
            raise ValueError("Evidence roles must be named")
        required = {label["anchor_event_id"], *label.get("evidence_event_ids", [])}
        if not required <= set().union(set(), *(set(values) for values in normalized.values())):
            raise ValueError("The report must retain every outcome source identity")
        value = {**report, "opportunity_id": identity, "evidence": normalized,
                 "memory_version": MEMORY_VERSION}
        value.pop("report_id", None)
        canonical = {key: item for key, item in value.items() if key != "created_ts_ms"}
        report_id = "forensic_" + hashlib.sha256(_json(canonical).encode()).hexdigest()
        value["report_id"] = report_id
        encoded = _json(value)
        created = now_ms()
        families = {label["outcome_type"]}
        if label.get("failed_breakout") is True:
            families.add("failed_breakout")
        if label.get("pump_reversal") is True:
            families.add("pump_reversal")
        # Regime remains unknown unless a separate, point-in-time observation
        # protocol is introduced. A present-day BTC chart is not such evidence.
        if (report.get("regime") or {}).get("value") is not None:
            raise ValueError("No validated point-in-time regime protocol is configured")
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            if lease_id is not None:
                job = self._conn.execute("SELECT status,lease_id FROM jobs WHERE label_id=?", (label["id"],)).fetchone()
                if not job or (job["status"], job["lease_id"]) != ("running", lease_id):
                    raise MemoryConflict("The reconstruction job is not owned by this worker")
            previous = self._conn.execute("SELECT * FROM opportunities WHERE id=?", (identity,)).fetchone()
            if previous:
                old = json.loads(previous["label_json"])
                if old["complete"] and label_fingerprint(old) != label_fingerprint(label):
                    raise MemoryConflict("A completed market outcome cannot be revised or downgraded")
                immutable = ("id", "venue", "symbol", "anchor_event_id", "anchor_ts_ms", "anchor_available_ts_ms",
                             "horizon_ms", "label_end_ts_ms", "label_version", "source", "entry_reference_price")
                if any(old.get(key) != label.get(key) for key in immutable):
                    raise MemoryConflict("Maturation cannot change a label's original observation window")
                self._conn.execute("UPDATE opportunities SET event_family=?,outcome=?,complete=?,label_json=?,current_report_id=?,updated_ts_ms=? WHERE id=?",
                    (label["outcome_type"], label["outcome_type"], int(label["complete"]), _json(label), report_id, created, identity))
            else:
                self._conn.execute("INSERT INTO opportunities VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (identity, label["id"], label["venue"], label["symbol"], label["anchor_ts_ms"], label["horizon_ms"],
                     label["outcome_type"], label["outcome_type"], None, int(label["complete"]), label["source"],
                     _json(label), report_id, created, created))
            cursor = self._conn.execute("INSERT OR IGNORE INTO reports VALUES(?,?,?,?,?)",
                                       (report_id, identity, created, as_of, encoded))
            if cursor.rowcount:
                self._conn.executemany("INSERT INTO evidence VALUES(?,?,?)",
                    [(report_id, event_id, role) for role, values in normalized.items() for event_id in values])
                for kind, rows in report.get("links", {}).items():
                    for row in rows:
                        self._conn.execute("INSERT INTO outcome_links VALUES(?,?,?,?)",
                                           (report_id, kind, str(row["id"]), _json(row)))
                self._audit("report_appended", identity,
                            {"report_id": report_id, "complete": label["complete"], "source_event_count": len(set().union(set(), *map(set, normalized.values())))})
            # The current families describe the matured label. Older reports and
            # their former censored classification remain available in history.
            self._conn.execute("DELETE FROM families WHERE opportunity_id=?", (identity,))
            self._conn.executemany("INSERT INTO families VALUES(?,?)", [(identity, family) for family in sorted(families)])
            if lease_id is not None:
                self._conn.execute("UPDATE jobs SET status='completed',updated_ts_ms=?,report_id=?,label_fingerprint=?,lease_id=NULL,error=NULL WHERE label_id=?",
                                   (created, report_id, label_fingerprint(label), label["id"]))
        return self.detail(identity)

    def summary(self) -> dict[str, Any]:
        counts = {row[0]: row[1] for row in self._conn.execute("SELECT outcome,count(*) FROM opportunities GROUP BY outcome")}
        jobs = {row[0]: row[1] for row in self._conn.execute("SELECT status,count(*) FROM jobs GROUP BY status")}
        return {"schema_version": SCHEMA_VERSION, "memory_version": MEMORY_VERSION,
                "opportunity_count": sum(counts.values()), "by_outcome": counts,
                "report_count": self._conn.execute("SELECT count(*) FROM reports").fetchone()[0],
                "queue": jobs, "pending_count": jobs.get("queued", 0) + jobs.get("running", 0),
                "lifetime_record_cap": None, "probability": None,
                "validated_missed_strategy_count": None,
                "regime_status": "UNAVAILABLE", "strategy_search_performed": False,
                "scope": "Descriptive observed outcomes and original receipts. Unknown monitoring eligibility is never a proved missed strategy."}

    def page(self, *, limit: int = 100, offset: int = 0, venue: str | None = None,
             symbol: str | None = None, event_family: str | None = None,
             outcome: str | None = None, regime: str | None = None) -> dict[str, Any]:
        _page(limit, offset)
        clauses, params = [], []
        for name, value in (("venue", venue), ("symbol", symbol), ("outcome", outcome)):
            if value is not None:
                clauses.append(f"o.{name}=?")
                params.append(value)
        if event_family is not None:
            clauses.append("EXISTS(SELECT 1 FROM families f WHERE f.opportunity_id=o.id AND f.family=?)")
            params.append(event_family)
        if regime is not None:
            if regime.lower() in {"unknown", "unavailable"}:
                clauses.append("o.regime IS NULL")
            else:
                clauses.append("o.regime=?")
                params.append(regime)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        total = self._conn.execute("SELECT count(*) FROM opportunities o" + where, params).fetchone()[0]
        rows = self._conn.execute("SELECT o.id,o.label_id,o.venue,o.symbol,o.anchor_ts_ms,o.horizon_ms,o.event_family,o.outcome,o.regime,o.complete,o.source,o.current_report_id,o.created_ts_ms,o.updated_ts_ms FROM opportunities o"
                                  + where + " ORDER BY o.anchor_ts_ms DESC,o.id LIMIT ? OFFSET ?", (*params, limit, offset))
        items = [{**dict(row), "complete": bool(row["complete"]), "regime_status": "UNAVAILABLE" if row["regime"] is None else "OBSERVED"}
                 for row in rows]
        return {"items": items, "total": total, "limit": limit, "offset": offset,
                "has_more": offset + len(items) < total, "regime_status": "UNAVAILABLE",
                "unavailable_covariates": ["point_in_time_regime", "wallet_cohorts", "holder_concentration", "token_contract_risk"]}

    def detail(self, identity: str) -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM opportunities WHERE id=? OR label_id=?", (identity, identity)).fetchone()
        if not row:
            raise KeyError(identity)
        result = json.loads(self._conn.execute("SELECT report_json FROM reports WHERE id=?", (row["current_report_id"],)).fetchone()[0])
        result["revision_count"] = self._conn.execute("SELECT count(*) FROM reports WHERE opportunity_id=?", (row["id"],)).fetchone()[0]
        result["event_families"] = [item[0] for item in self._conn.execute("SELECT family FROM families WHERE opportunity_id=? ORDER BY family", (row["id"],))]
        return result

    def report(self, report_id: str) -> dict[str, Any]:
        row = self._conn.execute("SELECT report_json FROM reports WHERE id=?", (report_id,)).fetchone()
        if not row:
            raise KeyError(report_id)
        return json.loads(row[0])

    def history(self, identity: str, *, limit: int = 100, offset: int = 0) -> dict[str, Any]:
        _page(limit, offset)
        row = self._conn.execute("SELECT id FROM opportunities WHERE id=? OR label_id=?", (identity, identity)).fetchone()
        if not row:
            raise KeyError(identity)
        total = self._conn.execute("SELECT count(*) FROM reports WHERE opportunity_id=?", (row[0],)).fetchone()[0]
        items = [dict(item) for item in self._conn.execute("SELECT id,created_ts_ms,as_of_ms FROM reports WHERE opportunity_id=? ORDER BY created_ts_ms DESC,id DESC LIMIT ? OFFSET ?",
                                                          (row[0], limit, offset))]
        return {"items": items, "total": total, "limit": limit, "offset": offset, "has_more": offset + len(items) < total}

    def enqueue(self, label: dict[str, Any], *, force: bool = False) -> dict[str, Any]:
        self._validate_label(label)
        stamp, fingerprint = now_ms(), label_fingerprint(label)
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            old = self._conn.execute("SELECT * FROM jobs WHERE label_id=?", (label["id"],)).fetchone()
            if old and old["status"] == "running":
                return dict(old)
            if old is None:
                self._conn.execute("INSERT INTO jobs(label_id,label_fingerprint,status,queued_ts_ms,updated_ts_ms) VALUES(?,?,'queued',?,?)",
                                   (label["id"], fingerprint, stamp, stamp))
                self._audit("queued", label["id"], {})
            elif force or old["label_fingerprint"] != fingerprint or old["status"] in {"blocked", "failed"}:
                self._conn.execute("UPDATE jobs SET label_fingerprint=?,status='queued',queued_ts_ms=?,updated_ts_ms=?,lease_id=NULL,error=NULL WHERE label_id=?",
                                   (fingerprint, stamp, stamp, label["id"]))
                self._audit("requeued", label["id"], {"previous_status": old["status"]})
            self._conn.executemany("INSERT OR IGNORE INTO queued_evidence VALUES(?,?)",
                [(label["id"], event_id) for event_id in _ids([label["anchor_event_id"], *label.get("evidence_event_ids", [])])])
        return self.job(label["id"])

    def job(self, label_id: str) -> dict[str, Any]:
        row = self._conn.execute("SELECT * FROM jobs WHERE label_id=?", (label_id,)).fetchone()
        if not row:
            raise KeyError(label_id)
        return dict(row)

    def queue(self, *, limit: int = 100, offset: int = 0, status: str | None = None) -> dict[str, Any]:
        _page(limit, offset)
        if status is not None and status not in QUEUE_STATES:
            raise ValueError("Unknown queue state")
        where, params = (" WHERE status=?", (status,)) if status else ("", ())
        total = self._conn.execute("SELECT count(*) FROM jobs" + where, params).fetchone()[0]
        items = [dict(row) for row in self._conn.execute("SELECT * FROM jobs" + where + " ORDER BY queued_ts_ms,label_id LIMIT ? OFFSET ?", (*params, limit, offset))]
        for item in items:
            item.pop("lease_id", None)
        return {"items": items, "total": total, "limit": limit, "offset": offset, "has_more": offset + len(items) < total}

    def claim(self, label_id: str | None = None) -> dict[str, Any] | None:
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            if label_id is None:
                row = self._conn.execute("SELECT label_id FROM jobs WHERE status='queued' ORDER BY queued_ts_ms,label_id LIMIT 1").fetchone()
            else:
                row = self._conn.execute("SELECT label_id FROM jobs WHERE status='queued' AND label_id=?", (label_id,)).fetchone()
            if not row:
                return None
            lease = uuid.uuid4().hex
            self._conn.execute("UPDATE jobs SET status='running',updated_ts_ms=?,attempts=attempts+1,lease_id=?,error=NULL WHERE label_id=?",
                               (now_ms(), lease, row[0]))
            self._audit("claimed", row[0], {})
        return self.job(row[0])

    def fail_job(self, label_id: str, lease_id: str, error: str, *, blocked: bool = False) -> None:
        with self._conn:
            cursor = self._conn.execute("UPDATE jobs SET status=?,updated_ts_ms=?,lease_id=NULL,error=? WHERE label_id=? AND status='running' AND lease_id=?",
                ("blocked" if blocked else "failed", now_ms(), str(error), label_id, lease_id))
            if cursor.rowcount != 1:
                raise MemoryConflict("Cannot finish another worker's reconstruction job")
            self._audit("blocked" if blocked else "failed", label_id, {"error": str(error)})

    def recover_job(self, label_id: str, *, reason: str) -> dict[str, Any]:
        """Explicit operator recovery; never silently steal a running worker."""
        if not reason.strip():
            raise ValueError("Recovery requires an operator reason")
        with self._conn:
            cursor = self._conn.execute("UPDATE jobs SET status='failed',updated_ts_ms=?,lease_id=NULL,error=? WHERE label_id=? AND status='running'",
                                        (now_ms(), reason, label_id))
            if cursor.rowcount != 1:
                raise MemoryConflict("Only an interrupted running job needs recovery")
            self._audit("recovered", label_id, {"reason": reason})
        return self.job(label_id)

    def protected_event_ids(self) -> set[str]:
        return {row[0] for row in self._conn.execute("SELECT event_id FROM evidence UNION SELECT event_id FROM queued_evidence")}

    @contextmanager
    def retention_guard(self) -> Iterator[set[str]]:
        """Freeze references and refuse deletion while reconstruction is pending."""
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            pending = self._conn.execute("SELECT count(*) FROM jobs WHERE status IN ('queued','running')").fetchone()[0]
            if pending:
                raise MemoryRetentionError("Pruning is blocked while opportunity reconstruction is queued, running, or requires explicit recovery")
            yield self.protected_event_ids()

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "OpportunityMemory":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()
