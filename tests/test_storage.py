"""Persistence and causal-replay tests use explicit synthetic fixture events."""
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from apex_intel.models import MarketEvent
from apex_intel.storage import EventStore


def trade(identity="a", event_ms=1000, receive_ms=1100, price=100):
    return MarketEvent(identity, "fixture", "X/USDT", "trade", event_ms, receive_ms,
                       {"price": price, "quantity": 1, "side": "buy"}, "fixture")


def output(identity="s", **extra):
    return {"id": identity, "created_ts_ms": 2000, "venue": "fixture", "symbol": "X/USDT", **extra}


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "nested" / "events.sqlite3"
        self.store = EventStore(self.path)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_duplicate_keeps_original_receive_time(self):
        self.assertTrue(self.store.append(trade()))
        self.assertFalse(self.store.append(trade(receive_ms=2500)))
        events = list(self.store.replay())
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].received_ts_ms, 1100)

    def test_conflicting_identity_is_not_silently_dropped(self):
        self.store.append(trade())
        with self.assertRaises(ValueError):
            self.store.append(trade(price=105))
        self.assertEqual(list(self.store.replay())[0].payload["price"], 100)

    def test_batch_rolls_back_on_conflict(self):
        self.store.append(trade())
        with self.assertRaises(ValueError):
            self.store.append_many([trade("b"), trade(price=101)])
        self.assertEqual(self.store.stats()["event_count"], 1)

    def test_replay_is_receive_order_with_stable_ties(self):
        self.store.append_many([trade("first", 3000, 4000), trade("second", 2000, 4000), trade("earliest", 1000, 2000)])
        self.assertEqual([x.event_id for x in self.store.replay()], ["earliest", "first", "second"])

    def test_asof_excludes_late_and_future_market_events(self):
        self.store.append_many([trade("known", 1000, 1100), trade("late", 900, 1800), trade("future", 2000, 1200)])
        self.assertEqual([x.event_id for x in self.store.replay(as_of_ms=1500)], ["known"])

    def test_outputs_and_account_state_commit_or_rollback_together(self):
        self.store.commit_outputs(signals=[output()], paper_trades=[output("fill")], states={"paper": {"cash": 100}})
        with self.assertRaises(ValueError):
            self.store.commit_outputs(signals=[output("new")], paper_trades=[output("fill", bad="conflict")],
                                      states={"paper": {"cash": 0}})
        self.assertEqual(len(self.store.list_signals()), 1)
        self.assertEqual(self.store.load_state("paper"), {"cash": 100})
        self.assertEqual(self.store.stats()["signal_count"], 1)
        self.assertEqual(self.store.stats()["paper_trade_count"], 1)

    def test_reopen_preserves_outputs_state_and_schema(self):
        self.store.append(trade())
        self.store.save_signal(output())
        self.store.save_state("paper", {"cash": 42})
        self.store.close()
        self.store = EventStore(self.path)
        self.assertEqual(self.store.stats()["schema_version"], 2)
        self.assertEqual(self.store.load_state("paper"), {"cash": 42})
        self.assertEqual(len(self.store.list_signals()), 1)
        self.assertEqual(self.store.stats()["event_count"], 1)

    def test_nonfinite_payload_is_refused(self):
        with self.assertRaises(ValueError):
            self.store.append(trade(price=float("nan")))
        self.assertEqual(self.store.stats()["event_count"], 0)

    def test_parameterized_lookup_treats_sql_as_text(self):
        self.store.append(trade())
        self.assertEqual(list(self.store.replay(symbol="'; DROP TABLE events; --")), [])
        self.assertEqual(self.store.stats()["event_count"], 1)

    def test_retention_preserves_signal_evidence(self):
        self.store.append_many([trade("keep"), trade("remove"), trade("new", 3000, 4000)])
        self.store.save_signal(output(evidence_event_ids=["keep"]))
        self.assertEqual(self.store.prune(3000), 1)
        self.assertEqual([x.event_id for x in self.store.replay()], ["keep", "new"])
        self.assertEqual(len(self.store.list_signals()), 1)

    def test_newer_schema_is_not_downgraded(self):
        other = Path(self.tmp.name) / "future.sqlite3"
        con = sqlite3.connect(other)
        con.execute("PRAGMA user_version=99")
        con.close()
        with self.assertRaises(RuntimeError):
            EventStore(other)

    def test_retention_reaches_unreferenced_rows_after_protected_batch(self):
        self.store.append_many([trade("protected-first"), trade("remove-second"), trade("remove-third")])
        self.store.save_signal(output(evidence_event_ids=["protected-first"]))
        self.assertEqual(self.store.prune(3000, limit=1), 1)
        self.assertEqual([x.event_id for x in self.store.replay()], ["protected-first", "remove-third"])

    def test_stats_counters_and_bounds_remain_correct_after_pruning(self):
        self.store.append_many([trade("a", 3000, 1000), trade("b", 1000, 2000), trade("c", 2000, 3000)])
        self.assertEqual(self.store.stats()["last_event_ts_ms"], 3000)
        self.assertEqual(self.store.prune(1500), 1)
        stats = self.store.stats()
        self.assertEqual(stats["event_count"], 2)
        self.assertEqual(stats["by_kind"], {"trade": 2})
        self.assertEqual(stats["first_event_ts_ms"], 1000)
        self.assertEqual(stats["last_event_ts_ms"], 2000)
        self.assertEqual(stats["first_received_ts_ms"], 2000)
        self.store.prune(4000)
        stats = self.store.stats()
        self.assertEqual(stats["event_count"], 0)
        self.assertEqual(stats["by_kind"], {})
        self.assertEqual(stats["by_source"], {})
        self.assertIsNone(stats["first_event_ts_ms"])
        self.assertIsNone(stats["last_received_ts_ms"])

    def test_stats_see_commits_from_another_store_without_stale_cache(self):
        self.store.append(trade("a"))
        self.assertEqual(self.store.stats()["event_count"], 1)
        with EventStore(self.path) as other:
            other.append(trade("b", 2000, 2100))
            other.save_signal(output("external"))
            self.assertEqual(self.store.stats()["event_count"], 2)
            self.assertEqual(self.store.stats()["signal_count"], 1)
            other.prune(1500)
            self.assertEqual(self.store.stats()["event_count"], 1)
            self.assertEqual(self.store.stats()["first_event_ts_ms"], 2000)

    def test_duplicate_insert_does_not_increase_persistent_counters(self):
        self.store.append(trade())
        self.store.append_many([trade(), trade(receive_ms=5000)])
        self.store.save_signal(output())
        self.store.save_signal(output())
        self.assertEqual(self.store.stats()["event_count"], 1)
        self.assertEqual(self.store.stats()["by_venue"], {"fixture": 1})
        self.assertEqual(self.store.stats()["signal_count"], 1)

    def test_stats_use_counters_and_indexed_extrema_without_event_aggregation(self):
        self.store.append(trade())
        queries = []
        self.store._conn.set_trace_callback(queries.append)
        self.store.stats()
        self.store._conn.set_trace_callback(None)
        self.assertFalse(any("COUNT(" in query.upper() or "GROUP BY" in query.upper() for query in queries))
        for column, expected_index in (("event_ts_ms", "event_timestamp_bounds"),
                                       ("received_ts_ms", "event_receipt_order")):
            plans = self.store._conn.execute(
                f"EXPLAIN QUERY PLAN SELECT {column} FROM events ORDER BY {column} LIMIT 1"
            ).fetchall()
            self.assertTrue(any(expected_index in row[3] for row in plans))

    def test_version_one_database_migrates_existing_data_and_counts(self):
        self.store.append_many([trade("a"), trade("b", 2000, 2100)])
        self.store.save_signal(output())
        self.store.save_paper_trade(output("fill"))
        self.store.save_state("paper", {"cash": 42})
        self.store.save_research_events([{**output("label"), "anchor_ts_ms": 1000,
                                         "horizon_ms": 60000, "complete": False}])
        self.store.close()
        # Version 1 has the same core tables; remove every version-2 addition
        # to construct the actual previous database format containing saved data.
        previous = sqlite3.connect(self.path)
        trigger_names = [row[0] for row in previous.execute("SELECT name FROM sqlite_master WHERE type='trigger'")]
        for name in trigger_names:
            previous.execute('DROP TRIGGER "' + name.replace('"', '""') + '"')
        previous.execute("DROP TABLE journal_counters")
        previous.execute("DROP INDEX event_timestamp_bounds")
        previous.execute("PRAGMA user_version=1")
        previous.commit()
        previous.close()
        self.store = EventStore(self.path)
        stats = self.store.stats()
        self.assertEqual(stats["schema_version"], 2)
        self.assertEqual(stats["event_count"], 2)
        self.assertEqual(stats["by_kind"], {"trade": 2})
        self.assertEqual(stats["signal_count"], 1)
        self.assertEqual(stats["paper_trade_count"], 1)
        self.assertEqual(stats["research_event_count"], 1)
        self.assertEqual(self.store.research_counts(), {"total": 1, "by_horizon_ms": {"60000": 1}})
        self.assertEqual(self.store.load_state("paper"), {"cash": 42})
        self.store.append(trade("after-migration", 3000, 3100))
        self.assertEqual(self.store.stats()["event_count"], 3)

    def test_raw_event_updates_cannot_bypass_immutable_journal(self):
        self.store.append(trade())
        with self.assertRaises(sqlite3.IntegrityError):
            self.store._conn.execute("UPDATE events SET received_ts_ms=1")
        self.store._conn.rollback()
        self.assertEqual(self.store.stats()["first_received_ts_ms"], 1100)


if __name__ == "__main__":
    unittest.main()
