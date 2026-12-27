"""Synthetic receipt, checkpoint and sequence correctness, not market research."""
from dataclasses import replace
import unittest
from unittest.mock import patch

from apex_intel.models import MarketEvent, Settings
from apex_intel.orderbook import OrderBookEngine
from apex_intel.replay import MarketReplay
from apex_intel.storage import EventStore


BASE = 1_700_000_000_000


def book(identity, receipt, *, sequence=10, kind="book_snapshot", epoch="epoch-a", policy="next", **extra):
    snapshot = kind == "book_snapshot"
    value = {"action": "snapshot" if snapshot else "update", "epoch_id": epoch,
        "sequence_policy": policy, "sequence": sequence, "quantity_verified": True,
        "quantity_multiplier": "1", "snapshot_complete": True, "event_time_verified": True,
        "bids": [["99", "2"], ["98", "3"]] if snapshot else [],
        "asks": [["101", "4"], ["102", "5"]] if snapshot else []}
    value.update(extra)
    return MarketEvent(identity, "test", "BTC/USD", kind, receipt, receipt, value, "fixture")


def trade(identity, stamp, receipt, *, source="fixture"):
    return MarketEvent(identity, "test", "BTC/USD", "trade", stamp, receipt,
                       {"price": 100, "quantity": 1, "side": "buy"}, source)


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.store = EventStore(":memory:")
        self.settings = Settings(stale_after_ms=100_000)
        self.replay = MarketReplay(self.store, self.settings)

    def tearDown(self):
        self.store.close()

    def timeline(self, **values):
        arguments = {"venue": "test", "symbol": "BTC/USD", "start_ms": BASE, "end_ms": BASE + 1000, "source": "fixture"}
        arguments.update(values)
        return self.replay.timeline(**arguments)

    def heatmap(self, **values):
        arguments = {"venue": "test", "symbol": "BTC/USD", "start_ms": BASE, "end_ms": BASE + 1000, "columns": 3, "source": "fixture"}
        arguments.update(values)
        return self.replay.heatmap(**arguments)

    def test_timeline_preserves_receipt_order_and_insertion_ties_with_pagination(self):
        self.store.append_many([trade("first", BASE + 20, BASE + 30), trade("second", BASE + 10, BASE + 40),
                                trade("tie-z", BASE + 5, BASE + 40), trade("tie-a", BASE + 5, BASE + 40)])
        first = self.timeline(limit=2)
        second = self.timeline(limit=2, cursor=first["next_cursor"])
        self.assertEqual([row["event_id"] for row in first["events"] + second["events"]], ["first", "second", "tie-z", "tie-a"])
        self.assertFalse(first["complete"])
        self.assertTrue(second["complete"])
        self.assertFalse(first["exhausted"])
        with self.assertRaises(ValueError):
            self.timeline(cursor=first["next_cursor"], end_ms=BASE + 2000)

    def test_as_of_excludes_late_receipts_and_future_market_timestamps(self):
        self.store.append_many([trade("late", BASE + 5, BASE + 20), trade("future-market", BASE + 20, BASE + 10),
                                trade("available", BASE + 5, BASE + 10)])
        value = self.timeline(as_of_ms=BASE + 15)
        self.assertEqual([row["event_id"] for row in value["events"]], ["available"])

    def test_timeline_budget_exhaustion_is_explicit_and_resumable(self):
        self.replay = MarketReplay(self.store, replace(self.settings, replay_event_budget=2))
        self.store.append_many(trade(str(index), BASE + index, BASE + index) for index in range(4))
        first = self.timeline(limit=10)
        self.assertTrue(first["exhausted"])
        self.assertEqual(first["count"], 2)
        self.assertEqual(self.timeline(cursor=first["next_cursor"])["count"], 2)

    def test_replay_never_mixes_import_and_live_provenance(self):
        self.store.append_many([trade("fixture", BASE, BASE), trade("live", BASE, BASE, source="live"),
                                trade("import", BASE, BASE, source="import")])
        self.assertEqual([row["event_id"] for row in self.timeline()["events"]], ["fixture"])
        self.assertEqual([row["event_id"] for row in self.timeline(source="live")["events"]], ["live"])

    def test_checkpoint_applies_every_intervening_delta_before_requested_start(self):
        self.store.append_many([book("snapshot", BASE), book("delta", BASE + 100, kind="book_delta", sequence=11, bids=[["99", "7"]])])
        before = self.store.stats()
        value = self.heatmap(start_ms=BASE + 200, end_ms=BASE + 300, include_evidence=True)
        self.assertTrue(value["complete"])
        self.assertEqual(value["frames"][0]["bids"][0], ["99", "7"])
        self.assertEqual(value["checkpoint_event_id"], "snapshot")
        self.assertEqual(value["evidence_event_ids"], ["snapshot", "delta"])
        self.assertEqual(self.store.stats()["event_count"], before["event_count"])
        self.assertEqual(self.store.stats()["signal_count"], 0)

    def test_future_snapshot_cannot_backfill_earlier_frames(self):
        self.store.append(book("future-checkpoint", BASE + 200))
        value = self.heatmap(start_ms=BASE + 100, end_ms=BASE + 300)
        self.assertFalse(value["frames"][0]["valid"])
        self.assertEqual(value["frames"][0]["bids"], [])
        self.assertTrue(value["frames"][-1]["valid"])
        self.assertIsNone(value["checkpoint_event_id"])

    def test_binance_checkpoint_replays_buffered_pre_snapshot_epoch(self):
        self.store.append_many([
            book("buffered-included", BASE, kind="book_delta", sequence=10, policy="range", first_sequence=8),
            book("buffered-bridge", BASE + 1, kind="book_delta", sequence=14, policy="range", first_sequence=11, bids=[["99", "8"]]),
            book("rest-snapshot", BASE + 2, sequence=10, policy="range"),
        ])
        value = self.heatmap(start_ms=BASE + 3, end_ms=BASE + 5, include_evidence=True)
        self.assertTrue(value["frames"][0]["valid"])
        self.assertEqual(value["frames"][0]["sequence"], 14)
        self.assertEqual(value["frames"][0]["bids"][0], ["99", "8"])
        self.assertEqual(value["evidence_event_ids"], ["buffered-included", "buffered-bridge", "rest-snapshot"])

    def test_missing_range_bridge_remains_unknown(self):
        self.store.append(book("snapshot", BASE, policy="range"))
        value = self.heatmap()
        self.assertFalse(value["complete"])
        self.assertEqual(value["frames"][0]["status"], "awaiting_bridge")
        self.assertEqual(value["frames"][0]["bids"], [])

    def test_sequence_gap_and_restart_remain_in_coverage(self):
        self.store.append_many([book("snapshot", BASE),
            book("gap", BASE + 100, kind="book_delta", sequence=12),
            book("resynced", BASE + 600, sequence=20, epoch="epoch-b")])
        value = self.heatmap()
        self.assertTrue(value["frames"][0]["valid"])
        self.assertFalse(value["frames"][1]["valid"])
        self.assertTrue(value["frames"][2]["valid"])
        self.assertFalse(value["coverage"]["continuity_verified"])
        self.assertTrue(any(gap["code"] == "BOOK_SEQUENCE_GAP" for gap in value["gaps"]))
        self.assertEqual(len(value["restarts"]), 1)

    def test_gap_between_samples_cannot_claim_continuous_coverage(self):
        self.store.append_many([book("snapshot", BASE),
            book("gap", BASE + 100, kind="book_delta", sequence=12),
            book("resynced", BASE + 200, sequence=20, epoch="epoch-b")])
        value = self.heatmap(columns=2)
        self.assertTrue(all(row["valid"] for row in value["frames"]))
        self.assertFalse(value["coverage"]["continuity_verified"])

    def test_transport_only_sequences_never_claim_exchange_continuity(self):
        self.store.append(book("snapshot", BASE, policy="transport"))
        value = self.heatmap()
        self.assertTrue(value["frames"][0]["valid"])
        self.assertFalse(value["coverage"]["continuity_verified"])

    def test_stale_interval_between_fresh_samples_is_preserved(self):
        self.replay = MarketReplay(self.store, replace(self.settings, stale_after_ms=100))
        self.store.append_many([book("snapshot", BASE),
            book("later-delta", BASE + 1000, kind="book_delta", sequence=11)])
        value = self.heatmap(columns=2)
        self.assertTrue(all(frame["valid"] for frame in value["frames"]))
        self.assertFalse(value["coverage"]["continuity_verified"])
        self.assertTrue(any(gap["code"] == "BOOK_STALE_INTERVAL" for gap in value["gaps"]))

    def test_wildcard_disconnect_invalidates_the_instrument(self):
        self.store.append_many([book("snapshot", BASE),
            MarketEvent("disconnect", "test", "*", "quality", BASE + 100, BASE + 100,
                        {"code": "DISCONNECTED", "severity": "error"}, "fixture")])
        value = self.heatmap()
        self.assertFalse(value["frames"][-1]["valid"])
        self.assertTrue(any(row["event_id"] == "disconnect" for row in self.timeline()["events"]))

    def test_stale_levels_are_unknown_not_zero_liquidity(self):
        self.store.append(book("snapshot", BASE))
        self.replay = MarketReplay(self.store, replace(self.settings, stale_after_ms=10))
        value = self.heatmap(start_ms=BASE + 20, end_ms=BASE + 30)
        self.assertEqual(value["frames"][0]["status"], "unknown_stale")
        self.assertFalse(value["frames"][0]["known_zero_liquidity"])
        self.assertEqual(value["frames"][0]["bids"], [])

    def test_display_limit_and_provider_depth_scope_are_separate(self):
        self.store.append(book("snapshot", BASE, snapshot_depth_limit=2, snapshot_complete=False))
        frame = self.heatmap(levels=1)["frames"][0]
        self.assertTrue(frame["valid"])
        self.assertTrue(frame["view_truncated"])
        self.assertFalse(frame["full_depth_known"])
        self.assertEqual(frame["known_bid_price_floor"], "98")

    def test_budget_exhaustion_never_extrapolates_partial_final_receipt(self):
        self.replay = MarketReplay(self.store, replace(self.settings, replay_event_budget=2))
        self.store.append_many([book("snapshot", BASE), book("delta-11", BASE + 100, kind="book_delta", sequence=11),
                               book("delta-12", BASE + 100, kind="book_delta", sequence=12)])
        value = self.heatmap(end_ms=BASE + 200)
        self.assertTrue(value["exhausted"])
        self.assertFalse(value["complete"])
        self.assertEqual(value["frames"][1]["status"], "unknown_budget_exhausted")
        self.assertEqual(value["frames"][-1]["bids"], [])

    def test_as_of_bounds_book_state_and_replay_starts_no_production_activity(self):
        self.store.append_many([book("snapshot", BASE),
            book("later-delta", BASE + 600, kind="book_delta", sequence=11, bids=[["99", "90"]])])
        value = self.heatmap(as_of_ms=BASE + 500)
        self.assertEqual(value["frames"][-1]["bids"][0], ["99", "2"])
        self.assertFalse(value["orders_or_strategies_executed"])
        self.assertEqual(value["effective_end_ms"], BASE + 500)

    def test_future_timestamp_receipt_blocks_later_unsequenced_or_monotonic_updates(self):
        for policy in ("transport", "monotonic"):
            with self.subTest(policy=policy):
                with EventStore(":memory:") as store:
                    reader = MarketReplay(store, self.settings)
                    future = replace(book("future-timestamp", BASE + 1, kind="book_delta", policy=policy,
                                          sequence=11, bids=[["99", "8"]]), event_ts_ms=BASE + 100)
                    store.append_many([book("snapshot", BASE, policy=policy), future,
                        book("later-receipt", BASE + 2, kind="book_delta", policy=policy, sequence=12, asks=[["101", "7"]])])
                    value = reader.heatmap(venue="test", symbol="BTC/USD", start_ms=BASE,
                                          end_ms=BASE + 10, source="fixture", columns=2)
                    self.assertFalse(value["complete"])
                    self.assertEqual(value["processed_event_count"], 1)
                    self.assertEqual(value["frames"][-1]["status"], "unknown_future_market_timestamp")
                    self.assertEqual(value["frames"][-1]["blocked_event_id"], "future-timestamp")
                    self.assertEqual(value["frames"][-1]["bids"], [])

    def test_resolved_future_timestamp_between_samples_still_marks_coverage_gap(self):
        future = replace(book("future-timestamp", BASE + 1, kind="book_delta", policy="transport", bids=[["99", "8"]]),
                         event_ts_ms=BASE + 100)
        self.store.append_many([book("snapshot", BASE, policy="transport"), future,
            book("later-receipt", BASE + 2, kind="book_delta", policy="transport", asks=[["101", "7"]])])
        value = self.heatmap(end_ms=BASE + 110, columns=2)
        self.assertTrue(value["frames"][-1]["valid"])
        self.assertEqual(value["frames"][-1]["bids"][0], ["99", "8"])
        self.assertEqual(value["frames"][-1]["asks"][0], ["101", "7"])
        self.assertFalse(value["complete"])
        self.assertTrue(any(gap["code"] == "FUTURE_MARKET_TIMESTAMP" for gap in value["gaps"]))

    def test_depth_work_budget_stops_before_a_partial_update_and_keeps_order(self):
        self.replay = MarketReplay(self.store, self.settings, work_budget=1008)
        self.store.append_many([book("snapshot", BASE),
            book("delta-11", BASE + 100, kind="book_delta", sequence=11, bids=[["99", "8"]]),
            book("delta-12", BASE + 200, kind="book_delta", sequence=12, asks=[["101", "7"]])])
        value = self.heatmap(end_ms=BASE + 200, include_evidence=True)
        self.assertEqual(value["processed_event_count"], 1)
        self.assertEqual(value["decoded_event_count"], 2)
        self.assertEqual(value["work_units_used"], 504)
        self.assertEqual(value["exhaustion_reason"], "work_budget")
        self.assertTrue(value["frames"][0]["valid"])
        self.assertEqual(value["frames"][1]["bids"], [])
        self.assertEqual(value["frames"][2]["status"], "unknown_budget_exhausted")
        self.assertEqual(value["unapplied_barrier_event_ids"], ["delta-11"])
        self.assertEqual(self.store.stats()["event_count"], 3)

    def test_bootstrap_work_reserves_buffered_delta_depth(self):
        self.replay = MarketReplay(self.store, self.settings, work_budget=2020)
        self.store.append_many([
            book("buffer-11", BASE, kind="book_delta", policy="range", sequence=11, first_sequence=11, bids=[["99", "3"]]),
            book("buffer-12", BASE + 1, kind="book_delta", policy="range", sequence=12, first_sequence=12, bids=[["99", "4"]]),
            book("buffer-13", BASE + 2, kind="book_delta", policy="range", sequence=13, first_sequence=13, bids=[["99", "5"]]),
            book("snapshot", BASE + 3, policy="range", sequence=10),
        ])
        value = self.heatmap(start_ms=BASE + 4, end_ms=BASE + 5)
        self.assertEqual(value["processed_event_count"], 3)
        self.assertEqual(value["exhaustion_reason"], "work_budget")
        self.assertEqual(value["frames"][0]["bids"], [])
        self.assertFalse(value["complete"])

    def test_cooperative_deadline_keeps_atomic_validation_and_avoids_eager_decoding(self):
        self.store.append_many([book("snapshot", BASE),
            book("delta-11", BASE + 100, kind="book_delta", sequence=11, bids=[["99", "8"]]),
            book("delta-12", BASE + 200, kind="book_delta", sequence=12, asks=[["101", "7"]])])
        self.replay = MarketReplay(self.store, self.settings, time_budget_seconds=1)
        clock = [0.0]
        original = OrderBookEngine.on_event
        calls = []
        def on_event(engine, event):
            outputs = original(engine, event)
            calls.append(event.event_id)
            if event.event_id == "delta-11":
                self.assertEqual(engine.levels("test", "BTC/USD")["bids"][0], ["99", "8"])
                clock[0] = 2.0
            return outputs
        with patch("apex_intel.replay.monotonic", side_effect=lambda: clock[0]), patch.object(OrderBookEngine, "on_event", on_event):
            value = self.heatmap(end_ms=BASE + 200, columns=2)
        self.assertEqual(calls, ["snapshot", "delta-11"])
        self.assertEqual(value["processed_event_count"], 2)
        self.assertEqual(value["decoded_event_count"], 2)
        self.assertEqual(value["exhaustion_reason"], "time_budget")
        self.assertEqual(value["deadline_scope"], "cooperative_between_atomic_operations")
        self.assertEqual(value["elapsed_seconds"], 2)
        self.assertEqual(value["frames"][-1]["bids"], [])

    def test_expiry_during_decode_never_applies_the_event(self):
        self.store.append(book("snapshot", BASE))
        self.replay = MarketReplay(self.store, self.settings, time_budget_seconds=1)
        clock = [0.0]
        decode = self.store._event
        def slow_decode(row):
            value = decode(row)
            clock[0] = 2.0
            return value
        with patch("apex_intel.replay.monotonic", side_effect=lambda: clock[0]), patch.object(self.store, "_event", slow_decode):
            value = self.heatmap()
        self.assertEqual(value["decoded_event_count"], 1)
        self.assertEqual(value["processed_event_count"], 0)
        self.assertEqual(value["exhaustion_reason"], "time_budget")
        self.assertFalse(value["complete"])

    def test_timeline_work_exhaustion_resumes_without_copying_or_mutating_raw_state(self):
        self.store.append_many([book("snapshot", BASE),
            book("delta-11", BASE + 100, kind="book_delta", sequence=11, bids=[["99", "8"]])])
        self.replay = MarketReplay(self.store, self.settings, work_budget=504)
        first = self.timeline(limit=10)
        self.assertEqual(first["exhaustion_reason"], "work_budget")
        self.assertEqual(first["count"], 1)
        first["events"][0]["payload"]["bids"][0][1] = "999"
        repeated = self.timeline(limit=1)
        self.assertEqual(repeated["events"][0]["payload"]["bids"][0][1], "2")
        second = self.timeline(limit=10, cursor=first["next_cursor"])
        self.assertEqual(second["events"][0]["event_id"], "delta-11")
        self.assertTrue(second["complete"])

    def test_time_and_work_constructor_overrides_are_bounded(self):
        for value in (0, -1, True, 1.1, 1_000_000_000_001):
            with self.subTest(work_budget=value), self.assertRaises(ValueError):
                MarketReplay(self.store, self.settings, work_budget=value)
        for value in (0, -1, True, float("inf"), float("nan"), 3601, "5"):
            with self.subTest(time_budget_seconds=value), self.assertRaises(ValueError):
                MarketReplay(self.store, self.settings, time_budget_seconds=value)
        for value in (0, -1, True, 1.1, 1024 * 1024 * 1024 + 1):
            with self.subTest(byte_budget=value), self.assertRaises(ValueError):
                MarketReplay(self.store, self.settings, byte_budget=value)

    def test_metadata_enumeration_and_checkpoint_never_return_full_payload(self):
        self.store.append(book("snapshot", BASE))
        checkpoint, beginning = self.replay._checkpoint("test", "BTC/USD", "fixture", BASE)
        rows = self.replay._rows(venue="test", symbol="BTC/USD", source="fixture", start=beginning,
                                end=BASE + 1000, cutoff=BASE + 1000,
                                kinds=("book_snapshot", "book_delta", "quality"), limit=100)
        self.assertNotIn("payload", checkpoint.keys())
        self.assertEqual(checkpoint["epoch_id"], "epoch-a")
        self.assertNotIn("payload", rows[0].keys())
        self.assertGreater(rows[0]["payload_bytes"], 0)

    def test_many_large_rows_are_not_loaded_past_raw_byte_budget(self):
        bids = [[str(100000 - index), "2"] for index in range(2000)]
        asks = [[str(100001 + index), "3"] for index in range(2000)]
        self.store.append_many(book(f"snapshot-{index}", BASE + index * 100,
                                   sequence=10 + index, bids=bids, asks=asks) for index in range(25))
        raw_size = self.store._conn.execute("SELECT length(CAST(payload AS BLOB)) FROM events WHERE event_id='snapshot-0'").fetchone()[0]
        self.replay = MarketReplay(self.store, self.settings, byte_budget=raw_size + 10)
        with patch.object(self.replay, "_load_event", wraps=self.replay._load_event) as load:
            value = self.heatmap(end_ms=BASE + 2400, columns=2)
        self.assertEqual(load.call_count, 1)
        self.assertEqual(value["raw_bytes_read"], raw_size)
        self.assertEqual(value["decoded_event_count"], 1)
        self.assertEqual(value["exhaustion_reason"], "byte_budget")
        self.assertEqual(value["unapplied_barrier_event_ids"], ["snapshot-1"])
        self.assertTrue(value["frames"][0]["valid"])
        self.assertEqual(value["frames"][-1]["status"], "unknown_budget_exhausted")
        with patch.object(self.replay, "_load_event", wraps=self.replay._load_event) as load:
            page = self.timeline(end_ms=BASE + 2400, limit=1000)
        self.assertEqual(load.call_count, 1)
        self.assertEqual(page["count"], 1)
        self.assertEqual(page["exhaustion_reason"], "byte_budget")
        self.assertIsNotNone(page["next_cursor"])

    def test_first_record_over_byte_budget_has_no_skipping_cursor_or_state(self):
        self.store.append(book("snapshot", BASE))
        self.replay = MarketReplay(self.store, self.settings, byte_budget=1)
        with patch.object(self.replay, "_load_event", wraps=self.replay._load_event) as load:
            page = self.timeline()
            state = self.heatmap()
        self.assertEqual(load.call_count, 0)
        self.assertEqual(page["raw_bytes_read"], 0)
        self.assertEqual(page["events"], [])
        self.assertIsNone(page["next_cursor"])
        self.assertTrue(page["has_more"])
        self.assertEqual(page["exhaustion_reason"], "byte_budget")
        self.assertEqual(state["exhaustion_reason"], "byte_budget")
        self.assertEqual(state["processed_event_count"], 0)
        self.assertFalse(state["complete"])
        self.assertEqual(state["frames"][0]["bids"], [])


if __name__ == "__main__":
    unittest.main()
