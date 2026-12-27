"""Synthetic protocol correctness only; no strategy or historical performance search."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal, localcontext
import unittest
import zlib

from apex_intel.models import MarketEvent, Settings
from apex_intel.orderbook import OrderBookEngine, calculate_checksum

STAMP = 1_800_000_000_000


def event(kind="book_snapshot", seq=10, *, bids=None, asks=None, policy="next", epoch="epoch-a",
          identity=None, received=STAMP, stamp=None, **fields):
    snapshot = kind == "book_snapshot"
    payload = {"action": "snapshot" if snapshot else "update", "epoch_id": epoch,
               "sequence_policy": policy, "sequence": seq, "quantity_verified": True,
               "quantity_multiplier": "1", "snapshot_complete": True, "snapshot_depth_limit": None,
               "event_time_verified": True, "base_asset": "BTC", "quote_asset": "USD", "market_type": "spot",
               "bids": [["99.00", "2"], ["98.00", "3"]] if bids is None and snapshot else bids or [],
               "asks": [["101.00", "4"], ["102.00", "5"]] if asks is None and snapshot else asks or []}
    payload.update(fields)
    return MarketEvent(identity or f"test:{epoch}:{kind}:{seq}:{received}", "test", "BTC/USD", kind,
                       stamp or received, received, payload, source="fixture")


class OrderBookReconstructionTests(unittest.TestCase):
    def setUp(self):
        self.engine = OrderBookEngine(Settings())

    def state(self):
        return self.engine.levels("test", "BTC/USD")

    def test_snapshot_and_absolute_update_insert_replace_and_delete(self):
        first = self.engine.on_event(event())[0]
        self.assertEqual(first.kind, "book")
        update = event("book_delta", 11, bids=[["99", "7"], ["98", "0"], ["97", "1"]],
                       asks=[["101", "3"]], received=STAMP + 1)
        projected = self.engine.on_event(update)[0]
        self.assertEqual(self.state()["bids"], [["99", "7"], ["97", "1"]])
        self.assertEqual(self.state()["asks"], [["101", "3"], ["102.00", "5"]])
        self.assertEqual(projected.payload["book_change_summary"]["bid_added_base"], "6")
        self.assertEqual(projected.payload["book_change_summary"]["bid_reduced_base"], "3")
        self.assertEqual(projected.payload["book_change_summary"]["ask_reduced_base"], "1")
        self.assertEqual(projected.payload["book_change_summary"]["changed_level_count"], 4)

    def test_decimal_identity_deletes_equivalent_spelling(self):
        self.engine.on_event(event())
        self.engine.on_event(event("book_delta", 11, bids=[["99.0000000000", "0"]]))
        self.assertEqual(self.state()["bids"], [["98.00", "3"]])

    def test_duplicate_decimal_price_is_rejected_even_with_different_spelling(self):
        result = self.engine.on_event(event(bids=[["99.00", "2"], ["99", "3"]]))
        self.assertEqual(result[0].payload["code"], "BOOK_INVALID_LEVEL")
        self.assertFalse(self.state()["valid"])

    def test_crossed_delta_invalidates_whole_candidate_and_never_leaks_partial_state(self):
        self.engine.on_event(event())
        result = self.engine.on_event(event("book_delta", 11, bids=[["103", "2"]], asks=[["101", "9"]]))
        self.assertEqual(result[0].payload["code"], "BOOK_CROSSED")
        self.assertEqual(self.state()["bids"], [])
        self.assertEqual(self.engine.on_event(event("book_delta", 12, bids=[["99", "8"]])), [])
        self.assertFalse(self.state()["valid"])
        self.assertEqual(self.engine.on_event(event(seq=20, epoch="resynced"))[0].kind, "book")

    def test_nonfinite_negative_float_and_oversized_numeric_levels_are_rejected(self):
        for price, quantity in [("NaN", "1"), ("Infinity", "1"), ("-1", "1"), ("0", "1"),
                                ("99", "-1"), (99.0, "1"), ("99", True), ("1e9999", "1"),
                                ("9_9", "1"), ("９９", "1")]:
            with self.subTest(price=price, quantity=quantity):
                engine = OrderBookEngine(Settings())
                result = engine.on_event(event(bids=[[price, quantity]]))
                self.assertEqual(result[0].kind, "quality")
                self.assertTrue(result[0].payload["resync_required"])

    def test_snapshot_sides_must_be_sorted_nonempty_and_nonzero(self):
        for bids in [[], [["98", "1"], ["99", "2"]], [["99", "0"]]]:
            with self.subTest(bids=bids):
                self.assertEqual(OrderBookEngine(Settings()).on_event(event(bids=bids))[0].kind, "quality")

    def test_snapshot_without_verified_units_fails(self):
        self.assertEqual(self.engine.on_event(event(quantity_verified=False))[0].payload["code"],
                         "BOOK_UNVERIFIED_QUANTITY")

    def test_float_projection_cannot_silently_collapse_distinct_decimal_prices(self):
        result = self.engine.on_event(event(bids=[["99.000000000000000002", "1"],
                                                   ["99.000000000000000001", "1"]]))
        self.assertEqual(result[0].payload["code"], "BOOK_PROJECTION_PRECISION")

    def test_next_sequence_gap_and_regression_request_resync(self):
        for seq in [9, 12]:
            with self.subTest(seq=seq):
                engine = OrderBookEngine(Settings())
                engine.on_event(event())
                result = engine.on_event(event("book_delta", seq))
                self.assertEqual(result[0].kind, "quality")
                self.assertTrue(result[0].payload["resync_required"])

    def test_exact_duplicate_is_idempotent_without_refreshing_receipt(self):
        self.engine.on_event(event())
        update = event("book_delta", 11, identity="update11", received=STAMP + 1)
        self.engine.on_event(update)
        self.assertEqual(self.engine.on_event(replace(update, received_ts_ms=STAMP + 10)), [])
        self.assertEqual(self.state()["last_received_ts_ms"], STAMP + 1)

    def test_range_snapshot_waits_for_bridge_and_ignores_included_ranges(self):
        self.assertEqual(self.engine.on_event(event(policy="range")), [])
        self.assertEqual(self.state()["status"], "awaiting_bridge")
        self.assertEqual(self.engine.on_event(event("book_delta", 10, policy="range", first_sequence=8)), [])
        result = self.engine.on_event(event("book_delta", 14, policy="range", first_sequence=11))
        self.assertEqual(result[0].kind, "book")
        self.assertTrue(result[0].payload["continuity_verified"])
        self.assertFalse(result[0].payload["sequence_contiguous"])

    def test_range_bootstrap_preserves_pre_snapshot_events_and_actual_availability(self):
        covered = event("book_delta", 10, policy="range", first_sequence=8, received=STAMP)
        latest = event("book_delta", 14, policy="range", first_sequence=11,
                       bids=[["99", "8"]], received=STAMP + 1)
        self.assertEqual(self.engine.on_event(covered), [])
        self.assertEqual(self.engine.on_event(latest), [])
        snapshot = event(policy="range", received=STAMP + 50)
        result = self.engine.on_event(snapshot)
        self.assertEqual(len(result), 1)
        projected = result[0]
        self.assertEqual(projected.received_ts_ms, STAMP + 50)
        self.assertEqual(projected.event_ts_ms, STAMP + 1)
        self.assertEqual(projected.payload["bids"][0], [99.0, 8.0])
        self.assertEqual(projected.payload["source_event_ids"], [snapshot.event_id, latest.event_id])

    def test_range_gap_after_snapshot_is_not_filled_with_stale_pending_data(self):
        self.engine.on_event(event("book_delta", 16, policy="range", first_sequence=13))
        result = self.engine.on_event(event(policy="range"))
        self.assertEqual(result[0].payload["code"], "BOOK_SEQUENCE_GAP")
        self.assertFalse(self.state()["valid"])

    def test_range_can_overlap_previous_last_id(self):
        self.engine.on_event(event(policy="range"))
        result = self.engine.on_event(event("book_delta", 14, policy="range", first_sequence=9))
        self.assertEqual(result[0].kind, "book")

    def test_previous_chain_allows_documented_sequence_reset_and_empty_keepalive(self):
        self.engine.on_event(event(policy="previous"))
        reset = self.engine.on_event(event("book_delta", 3, policy="previous", previous_sequence=10))
        self.assertEqual(reset[0].kind, "book")
        self.assertEqual(reset[0].payload["sequence"], 3)
        self.assertEqual(reset[0].payload["analysis_sequence"], 1)
        keepalive = self.engine.on_event(event("book_delta", 3, policy="previous", previous_sequence=3,
                                              received=STAMP + 1))
        self.assertEqual(keepalive[0].kind, "book")
        self.assertFalse(keepalive[0].payload["sequence_contiguous"])
        self.assertTrue(keepalive[0].payload["continuity_verified"])
        self.assertEqual(keepalive[0].payload["analysis_sequence"], 1)
        self.assertEqual(keepalive[0].payload["sequence_chain"]["updates_applied"], 2)

    def test_previous_chain_rejects_mismatch_and_same_sequence_mutation(self):
        for previous, seq, bids in [(9, 11, []), (10, 10, [["99", "8"]])]:
            engine = OrderBookEngine(Settings())
            engine.on_event(event(policy="previous"))
            result = engine.on_event(event("book_delta", seq, policy="previous", previous_sequence=previous, bids=bids))
            self.assertEqual(result[0].kind, "quality")

    def test_monotonic_sequence_does_not_pretend_to_verify_missing_updates(self):
        self.engine.on_event(event(policy="monotonic"))
        result = self.engine.on_event(event("book_delta", 100, policy="monotonic"))[0]
        self.assertFalse(result.payload["continuity_verified"])
        self.assertEqual(result.payload["gap_detection"], "monotonic_only")

    def test_transport_policy_is_explicit_about_missing_sequence_evidence(self):
        result = self.engine.on_event(event(seq=None, policy="transport"))[0]
        self.assertFalse(result.payload["sequence_contiguous"])
        self.assertEqual(result.payload["gap_detection"], "transport_only")
        update = event("book_delta", None, policy="transport", identity="transport-2", bids=[["99", "5"]])
        self.assertEqual(self.engine.on_event(update)[0].payload["bids"][0][1], 5.0)

    def test_new_epoch_delta_never_uses_previous_epoch_snapshot(self):
        self.engine.on_event(event())
        self.assertEqual(self.engine.on_event(event("book_delta", 11, epoch="other")), [])
        self.assertEqual(self.state()["status"], "awaiting_snapshot")
        self.assertEqual(self.state()["bids"], [])

    def test_source_provenance_cannot_mix_in_one_epoch(self):
        self.engine.on_event(event())
        result = self.engine.on_event(replace(event("book_delta", 11), source="import"))
        self.assertEqual(result[0].payload["code"], "BOOK_PROVENANCE_MISMATCH")

    def test_retired_epoch_cannot_reanimate_stale_snapshot_after_reconnect(self):
        self.engine.on_event(event())
        self.engine.on_event(event(seq=20, epoch="new", received=STAMP+10))
        result = self.engine.on_event(event(seq=11, epoch="epoch-a", received=STAMP+20))
        self.assertEqual(result[0].payload["code"], "BOOK_STALE_EPOCH")
        self.assertFalse(self.state()["valid"])

    def test_regressive_raw_receipt_cannot_refresh_live_state(self):
        self.engine.on_event(event(received=STAMP+10))
        result = self.engine.on_event(event("book_delta", 11, received=STAMP))
        self.assertEqual(result[0].payload["code"], "BOOK_RECEIPT_REGRESSION")

    def test_source_changes_cannot_hide_behind_new_epoch(self):
        self.engine.on_event(event())
        result = self.engine.on_event(replace(event(seq=20, epoch="new"), source="import"))
        self.assertEqual(result[0].payload["code"], "BOOK_PROVENANCE_MISMATCH")

    def test_quality_fault_invalidates_and_requests_a_new_snapshot(self):
        self.engine.on_event(event())
        fault = MarketEvent("fault", "test", "BTC/USD", "quality", STAMP, STAMP,
                            {"code": "processing_backlog", "severity": "error"}, source="fixture")
        result = self.engine.on_event(fault)
        self.assertEqual(result[0].payload["code"], "BOOK_INVALIDATED")
        self.assertTrue(result[0].payload["resync_required"])
        self.assertFalse(self.state()["valid"])

    def test_informational_quality_does_not_reset_but_connected_does(self):
        self.engine.on_event(event())
        info = MarketEvent("info", "test", "BTC/USD", "quality", STAMP, STAMP,
                           {"code": "status", "severity": "info"}, source="fixture")
        self.assertEqual(self.engine.on_event(info), [])
        self.assertTrue(self.state()["valid"])
        self.assertEqual(self.engine.on_event(replace(info, payload={"code": "CONNECTED", "severity": "info"})), [])
        self.assertFalse(self.state()["valid"])

    def test_explicit_trade_only_fault_does_not_break_verified_book_chain(self):
        for code in ("TRADE_SEQUENCE_GAP", "TRADE_SEQUENCE_REGRESSION", "TRADE_DELAYED_PUBLICATION"):
            engine = OrderBookEngine(Settings())
            engine.on_event(event())
            fault = MarketEvent(f"fault:{code}", "test", "BTC/USD", "quality", STAMP, STAMP,
                {"code": code, "severity": "error", "channel": "trades", "resync_required": False}, source="fixture")
            self.assertEqual(engine.on_event(fault), [])
            self.assertTrue(engine.levels("test", "BTC/USD")["valid"])
            self.assertEqual(engine.on_event(event("book_delta", 11))[0].kind, "book")

    def test_unscoped_or_book_trade_named_fault_still_invalidates_book(self):
        for payload in ({"code": "TRADE_SEQUENCE_GAP", "severity": "error"},
                        {"code": "TRADE_SEQUENCE_GAP", "severity": "error", "channel": "book", "resync_required": False},
                        {"code": "DISCONNECTED", "severity": "error", "channel": "trades", "resync_required": False}):
            engine = OrderBookEngine(Settings())
            engine.on_event(event())
            engine.on_event(MarketEvent("fault", "test", "BTC/USD", "quality", STAMP, STAMP, payload, source="fixture"))
            self.assertFalse(engine.levels("test", "BTC/USD")["valid"])

    def test_decimal_measurement_view_preserves_known_boundaries_and_retains_full_state(self):
        self.engine.on_event(event(bids=[["99.9", "2"], ["99.8", "3"], ["98", "4"]],
            asks=[["100.1", "5"], ["100.2", "6"], ["102", "7"]], snapshot_complete=False, snapshot_depth_limit=3))
        view = self.engine.measurement_depth("test", "BTC/USD", 25)
        self.assertTrue(view["validated_decimal_depth"])
        self.assertEqual(view["bids"], [(Decimal("99.9"), Decimal(2)), (Decimal("99.8"), Decimal(3))])
        self.assertEqual(view["asks"], [(Decimal("100.1"), Decimal(5)), (Decimal("100.2"), Decimal(6))])
        self.assertEqual(view["bid_levels"], 3)
        self.assertEqual(len(self.state()["bids"]), 3)
        self.assertFalse(view["full_depth_known"])
        self.assertEqual(view["known_bid_price_floor"], "98")

    def test_decimal_measurement_view_converts_native_quote_amount_at_each_price(self):
        self.engine.on_event(event(bids=[["99", "198"]], asks=[["101", "303"]],
                                   quantity_conversion="quote_to_base_at_level_price"))
        view = self.engine.measurement_depth("test", "BTC/USD")
        self.assertEqual(view["bids"], [(Decimal(99), Decimal(2))])
        self.assertEqual(view["asks"], [(Decimal(101), Decimal(3))])

    def test_sorted_depth_after_quantity_changes_deletions_insertions_and_reset(self):
        self.engine.on_event(event())
        self.engine.on_event(event("book_delta", 11, bids=[["99", "8"]]))
        self.assertEqual(self.state()["bids"], [["99", "8"], ["98.00", "3"]])
        self.engine.on_event(event("book_delta", 12, bids=[["99", "0"], ["98.5", "7"]],
                                   asks=[["101", "0"], ["101.5", "6"]]))
        self.assertEqual(self.state()["bids"], [["98.5", "7"], ["98.00", "3"]])
        self.assertEqual(self.state()["asks"], [["101.5", "6"], ["102.00", "5"]])
        # The fresh snapshot replaces every cached price, including deleted keys.
        self.engine.on_event(event(seq=1, epoch="b", bids=[["90", "1"]], asks=[["110", "2"]]))
        view = self.engine.measurement_depth("test", "BTC/USD")
        self.assertEqual(view["bids"], [(Decimal(90), Decimal(1))])
        self.assertEqual(view["asks"], [(Decimal(110), Decimal(2))])
        self.engine.on_event(event("book_delta", 3, epoch="b"))
        self.assertEqual(self.engine.measurement_depth("test", "BTC/USD")["bids"], [])

    def test_measurement_view_never_hides_invalid_book_or_resource_failure(self):
        engine = OrderBookEngine(Settings(orderbook_max_levels_per_side=2))
        engine.on_event(event())
        engine.on_event(event("book_delta", 11, bids=[["97", "3"]]))
        self.assertFalse(engine.measurement_depth("test", "BTC/USD")["valid"])
        self.assertEqual(engine.measurement_depth("test", "BTC/USD")["asks"], [])

    def test_resource_cap_rejects_snapshot_or_growth_without_silent_truncation(self):
        for snapshot_only in [True, False]:
            engine = OrderBookEngine(Settings(orderbook_max_levels_per_side=2))
            if not snapshot_only:
                engine.on_event(event())
                candidate = event("book_delta", 11, bids=[["97", "1"]])
            else:
                candidate = event(bids=[["99", "1"], ["98", "1"], ["97", "1"]])
            result = engine.on_event(candidate)
            self.assertEqual(result[0].payload["code"], "BOOK_RESOURCE_LIMIT")

    def test_buffer_is_bounded_and_overflow_needs_fresh_snapshot(self):
        engine = OrderBookEngine(Settings(orderbook_max_buffered_deltas=1))
        self.assertEqual(engine.on_event(event("book_delta", 11)), [])
        result = engine.on_event(event("book_delta", 12))
        self.assertEqual(result[0].payload["code"], "BOOK_BOOTSTRAP_OVERFLOW")
        self.assertEqual(engine.levels("test", "BTC/USD")["buffered_deltas"], 0)

    def test_base_conversion_uses_exact_contract_multiplier(self):
        result = self.engine.on_event(event(quantity_multiplier="0.001"))[0]
        self.assertEqual(result.payload["bids"][0], [99.0, .002])
        self.assertEqual(self.state()["native_bids"][0], ["99.00", "2"])
        self.assertEqual(self.state()["bids"][0], ["99.00", "0.002"])

    def test_quote_notional_is_converted_at_each_level_price(self):
        self.engine.on_event(event(bids=[["100", "200"]], asks=[["125", "500"]],
                                   quantity_conversion="quote_to_base_at_level_price"))
        self.assertEqual(self.state()["bids"], [["100", "2"]])
        self.assertEqual(self.state()["asks"], [["125", "4"]])

    def test_mid_epoch_conversion_changes_fail(self):
        self.engine.on_event(event())
        result = self.engine.on_event(event("book_delta", 11, quantity_multiplier="0.001"))
        self.assertEqual(result[0].payload["code"], "BOOK_UNIT_CHANGED")

    def test_bounded_snapshot_does_not_claim_all_depth_or_project_unknown_gaps(self):
        first = self.engine.on_event(event(snapshot_complete=False, snapshot_depth_limit=2))[0]
        self.assertFalse(first.payload["full_depth_known"])
        self.assertEqual(first.payload["known_bid_price_floor"], "98.00")
        result = self.engine.on_event(event("book_delta", 11, bids=[["98", "0"], ["97", "3"]]))
        self.assertEqual(result[0].payload["code"], "BOOK_COVERAGE_EXHAUSTED")

    def test_first_observation_outside_known_range_is_not_assumed_new_liquidity(self):
        engine = OrderBookEngine(Settings(orderbook_projection_depth=1))
        engine.on_event(event(snapshot_complete=False, snapshot_depth_limit=2))
        projected = engine.on_event(event("book_delta", 11, bids=[["97", "5"]]))[0]
        self.assertEqual(projected.kind, "book")
        self.assertEqual(projected.payload["book_change_summary"]["bid_added_base"], "0")
        self.assertEqual(projected.payload["book_change_summary"]["unknown_prior_size_level_count"], 1)

    def test_descending_coverage_bisect_does_not_round_distinct_long_prices(self):
        for precision in (8, 28):
            with self.subTest(precision=precision), localcontext() as context:
                context.prec = precision
                engine = OrderBookEngine(Settings(orderbook_projection_depth=1))
                original = "99.00000000000000000000000000002"
                deeper = "99.00000000000000000000000000001"
                self.assertEqual(engine.on_event(event(bids=[[original, "1"]], asks=[["101", "1"]],
                    snapshot_complete=False, snapshot_depth_limit=1))[0].kind, "book")
                result = engine.on_event(event("book_delta", 11, bids=[[original, "0"], [deeper, "1"]]))
                self.assertEqual(result[0].payload["code"], "BOOK_COVERAGE_EXHAUSTED")
                self.assertFalse(engine.levels("test", "BTC/USD")["valid"])

    def test_measurement_bisect_preserves_known_boundary_beyond_80_digits(self):
        engine = OrderBookEngine(Settings(orderbook_projection_depth=1))
        original, deeper = "99."+"0"*87+"2", "99."+"0"*87+"1"
        engine.on_event(event(bids=[[original, "1"]], asks=[["101", "1"]],
            snapshot_complete=False, snapshot_depth_limit=1))
        self.assertEqual(engine.on_event(event("book_delta", 11, bids=[[deeper, "2"]]))[0].kind, "book")
        view = engine.measurement_depth("test", "BTC/USD")
        self.assertEqual(view["bids"], [(Decimal(original), Decimal(1))])
        self.assertEqual(len(engine.levels("test", "BTC/USD")["bids"]), 2)

    def test_freshness_is_explicit_and_does_not_use_wall_clock(self):
        self.engine.on_event(event())
        self.assertTrue(self.engine.snapshot(STAMP + 1)[0]["fresh"])
        self.assertFalse(self.engine.snapshot(STAMP + 20_000)[0]["fresh"])
        self.assertTrue(self.state()["valid"])

    def test_lineage_does_not_grow_with_update_count(self):
        snapshot = event()
        self.engine.on_event(snapshot)
        for sequence in range(11, 61):
            update = event("book_delta", sequence, received=STAMP + sequence)
            result = self.engine.on_event(update)[0]
            self.assertEqual(result.payload["source_event_ids"], [snapshot.event_id, update.event_id])
        self.assertEqual(result.payload["sequence_chain"]["updates_applied"], 50)

    def test_forget_removes_book_and_unavailable_has_no_levels(self):
        self.engine.on_event(event())
        self.engine.forget("test", "BTC/USD")
        self.assertEqual(self.state()["status"], "unavailable")
        self.assertEqual(self.engine.snapshot(STAMP), [])


class OrderBookChecksumTests(unittest.TestCase):
    def test_delta_documented_lexical_example(self):
        bids = [["99.04", "87"], ["98.65", "102"], ["98.30", "16"]]
        asks = [["100.00", "23"], ["100.05", "34"]]
        text = "100.00:23,100.05:34|99.04:87,98.65:102,98.30:16"
        self.assertEqual(calculate_checksum(bids, asks, "delta_crc32"), zlib.crc32(text.encode()) & 0xFFFFFFFF)
        self.assertNotEqual(calculate_checksum(bids, asks, "delta_crc32"),
                            calculate_checksum(bids, [["100", "23"], asks[1]], "delta_crc32"))

    def test_checksum_is_validated_before_quantity_conversion(self):
        snapshot = event(quantity_multiplier="0.001", checksum_scheme="delta_crc32")
        snapshot.payload["checksum"] = calculate_checksum(snapshot.payload["bids"], snapshot.payload["asks"], "delta_crc32")
        engine = OrderBookEngine(Settings())
        projected = engine.on_event(snapshot)[0]
        self.assertTrue(projected.payload["checksum_verified"])
        self.assertEqual(projected.payload["bids"][0][1], .002)

    def test_checksum_mismatch_and_missing_checksum_both_fail_closed(self):
        for checksum in [1, None]:
            candidate = event(checksum_scheme="delta_crc32", checksum=checksum)
            result = OrderBookEngine(Settings()).on_event(candidate)[0]
            self.assertEqual(result.kind, "quality")
            self.assertTrue(result.payload["resync_required"])

    def test_updated_checksum_covers_the_resulting_book_not_just_delta(self):
        snapshot = event(checksum_scheme="delta_crc32")
        snapshot.payload["checksum"] = calculate_checksum(snapshot.payload["bids"], snapshot.payload["asks"], "delta_crc32")
        engine = OrderBookEngine(Settings())
        engine.on_event(snapshot)
        update = event("book_delta", 11, bids=[["99.00", "7"]], checksum_scheme="delta_crc32",
                       checksum=calculate_checksum([["99.00", "7"], ["98.00", "3"]], snapshot.payload["asks"], "delta_crc32"))
        self.assertEqual(engine.on_event(update)[0].kind, "book")
        invalid = event("book_delta", 12, asks=[["101.00", "8"]], checksum_scheme="delta_crc32", checksum=1)
        self.assertEqual(engine.on_event(invalid)[0].payload["code"], "BOOK_CHECKSUM_MISMATCH")
        self.assertEqual(engine.levels("test", "BTC/USD")["bids"], [])

    def test_historical_okx_checksum_is_signed_and_interleaves_sides(self):
        bids, asks = [["99", "2"], ["98", "3"]], [["101", "4"]]
        expected = zlib.crc32(b"99:2:101:4:98:3") & 0xFFFFFFFF
        if expected >= 2**31:
            expected -= 2**32
        self.assertEqual(calculate_checksum(bids, asks, "okx_crc32"), expected)


if __name__ == "__main__":
    unittest.main()
