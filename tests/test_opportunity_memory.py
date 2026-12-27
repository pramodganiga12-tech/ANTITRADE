"""Synthetic persistence and governance checks, never a market study."""
from pathlib import Path
import tempfile
import unittest

from apex_intel.opportunity_memory import MemoryConflict, MemoryRetentionError, OpportunityMemory, opportunity_id
from apex_intel.research import MINUTE_MS, label_event, validate_candle
from apex_intel.storage import EventStore
from tests.test_research import BASE, candle


def label(*, complete=True, identity="anchor", high=150):
    anchor = validate_candle(candle(0, event_id=identity))
    path = [validate_candle(candle(1, high=high, event_id=identity + ":outcome"))] if complete else []
    return label_event(anchor, path, MINUTE_MS)


def report(value, *, extra=(), as_of=BASE + 3 * MINUTE_MS):
    return {"label": value, "as_of_ms": as_of, "evidence": {
        "outcome": [value["anchor_event_id"], *value.get("evidence_event_ids", [])], "precursor": list(extra)},
        "regime": {"value": None, "status": "UNAVAILABLE"}, "links": {}, "probability": None}


class OpportunityMemoryTests(unittest.TestCase):
    def setUp(self):
        self.memory = OpportunityMemory(":memory:")

    def tearDown(self):
        self.memory.close()

    def test_permanent_record_survives_reopen_and_query_filters(self):
        value = label()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "opportunities.sqlite3"
            with OpportunityMemory(path) as memory:
                saved = memory.save_report(report(value, extra=["precursor-original"]))
            with OpportunityMemory(path) as memory:
                self.assertEqual(memory.detail(value["id"])["report_id"], saved["report_id"])
                self.assertEqual(memory.page(venue="fixture", symbol="X/USDT", event_family="expansion")["total"], 1)
                self.assertEqual(memory.page(event_family="pump_reversal")["total"], 1)
                self.assertEqual(memory.page(outcome="failed_breakout")["total"], 0)
                self.assertEqual(memory.page(regime="bullish")["total"], 0)
                self.assertEqual(memory.page(regime="unknown")["total"], 1)
                self.assertIn("precursor-original", memory.protected_event_ids())

    def test_page_budget_never_caps_lifetime_records(self):
        for index in range(1003):
            self.memory.save_report(report(label(identity=f"record-{index}")))
        first = self.memory.page(limit=1000)
        last = self.memory.page(limit=1000, offset=1000)
        self.assertEqual(first["total"], 1003)
        self.assertTrue(first["has_more"])
        self.assertEqual(len(last["items"]), 3)
        self.assertFalse(last["has_more"])
        self.assertIsNone(self.memory.summary()["lifetime_record_cap"])

    def test_censored_label_matures_and_prior_report_is_preserved(self):
        censored, complete = label(complete=False), label()
        first = self.memory.save_report(report(censored, extra=["old-evidence"]))
        latest = self.memory.save_report(report(complete, extra=["new-evidence"]))
        self.assertEqual(latest["revision_count"], 2)
        self.assertFalse(self.memory.report(first["report_id"])["label"]["complete"])
        self.assertTrue(latest["label"]["complete"])
        self.assertEqual(self.memory.page(event_family="censored")["total"], 0)
        self.assertTrue({"old-evidence", "new-evidence"} <= self.memory.protected_event_ids())
        with self.assertRaises(MemoryConflict):
            self.memory.save_report(report(censored))

    def test_complete_label_is_immutable_but_context_can_be_appended(self):
        value = label()
        first = self.memory.save_report(report(value))
        self.memory.save_report(report(value))
        self.assertEqual(self.memory.summary()["report_count"], 1)
        altered = {**value, "mfe_return": .7}
        with self.assertRaises(MemoryConflict):
            self.memory.save_report(report(altered))
        self.memory.save_report(report(value, extra=["additional-original-record"], as_of=BASE + 4 * MINUTE_MS))
        self.assertEqual(self.memory.detail(first["opportunity_id"])["revision_count"], 2)

    def test_incomplete_label_cannot_change_its_anchor(self):
        value = label(complete=False)
        self.memory.save_report(report(value))
        altered = label()
        altered["entry_reference_price"] = 101
        with self.assertRaises(MemoryConflict):
            self.memory.save_report(report(altered))

    def test_report_must_retain_every_outcome_source_and_real_availability(self):
        value = label()
        with self.assertRaises(ValueError):
            self.memory.save_report({**report(value), "evidence": {"outcome": ["unrelated"]}})
        with self.assertRaises(ValueError):
            self.memory.save_report(report(value, as_of=BASE + MINUTE_MS))
        with self.assertRaises(ValueError):
            self.memory.save_report({**report(value), "regime": {"value": "bullish"}})

    def test_queue_claim_is_exclusive_and_job_save_is_atomic(self):
        value = label()
        self.memory.enqueue(value)
        job = self.memory.claim(value["id"])
        self.assertIsNone(self.memory.claim(value["id"]))
        with self.assertRaises(MemoryConflict):
            self.memory.save_report(report(value), lease_id="another-worker")
        saved = self.memory.save_report(report(value), lease_id=job["lease_id"])
        self.assertEqual(self.memory.job(value["id"])["status"], "completed")
        self.assertEqual(saved["opportunity_id"], opportunity_id(value["id"]))
        self.memory.enqueue(value)
        self.assertEqual(self.memory.job(value["id"])["status"], "completed")

    def test_pending_and_interrupted_jobs_block_pruning_until_explicit_resolution(self):
        value = label()
        self.memory.enqueue(value)
        with self.assertRaises(MemoryRetentionError):
            with self.memory.retention_guard():
                pass
        job = self.memory.claim()
        with self.assertRaises(MemoryRetentionError):
            with self.memory.retention_guard():
                pass
        self.memory.recover_job(value["id"], reason="Synthetic worker interruption was confirmed")
        with self.memory.retention_guard() as protected:
            self.assertIn(value["anchor_event_id"], protected)
        self.assertEqual(self.memory.job(value["id"])["status"], "failed")
        self.memory.enqueue(value)
        retry = self.memory.claim()
        self.assertNotEqual(retry["lease_id"], job["lease_id"])
        self.memory.fail_job(value["id"], retry["lease_id"], "Insufficient fixture coverage", blocked=True)
        self.assertEqual(self.memory.queue(status="blocked")["total"], 1)

    def test_pruning_preserves_all_memory_revisions_and_removes_unreferenced_events(self):
        with EventStore(":memory:") as events:
            values = [candle(0, event_id="anchor"), candle(1, event_id="anchor:outcome"),
                      candle(2, event_id="old-context"), candle(3, event_id="new-context"),
                      candle(4, event_id="unreferenced")]
            events.append_many(values)
            value = label()
            self.memory.save_report(report(value, extra=["old-context"]))
            self.memory.save_report(report(value, extra=["new-context"]))
            with self.memory.retention_guard() as protected:
                removed = events.prune(BASE + 10 * MINUTE_MS, extra_protected_ids=protected)
            self.assertEqual(removed, 1)
            self.assertEqual({event.event_id for event in events.replay()}, {event.event_id for event in values[:-1]})

    def test_schema_and_reports_cannot_silently_rewrite_audit(self):
        saved = self.memory.save_report(report(label()))
        with self.assertRaises(Exception):
            self.memory._conn.execute("DELETE FROM reports WHERE id=?", (saved["report_id"],))
        self.memory._conn.rollback()
        self.assertEqual(self.memory.summary()["opportunity_count"], 1)


if __name__ == "__main__":
    unittest.main()
