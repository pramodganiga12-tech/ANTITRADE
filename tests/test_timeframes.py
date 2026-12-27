"""Calendar, receipt-time and aggregation tests using synthetic bar fixtures."""

from __future__ import annotations

import unittest
from datetime import datetime, timezone
from types import SimpleNamespace

from apex_intel.indicators import IndicatorRegistry
from apex_intel.models import MarketEvent
from apex_intel.timeframes import TIMEFRAMES, MultiTimeframeEngine, event_bar, timeframe_bounds


def stamp(year, month, day, hour=0, minute=0, second=0):
    return int(datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc).timestamp() * 1000)


def candle(opened, price=100.0, *, interval="1m", volume=1.0, historical=False, received=None, suffix=""):
    start, end = timeframe_bounds(opened, interval)
    payload = {"open_ts_ms": start, "close_ts_ms": end - 1, "interval_ms": end - start,
               "interval": interval, "open": price, "high": price + 1, "low": price - 1,
               "close": price, "volume": volume, "closed": True, "fixture": True}
    return MarketEvent(f"synthetic:{interval}:{start}:{suffix}", "binance", "BTC/USDT",
                       "history_candle" if historical else "candle", end - 1,
                       received if received is not None else end, payload,
                       source="import" if historical else "fixture")


def native_series(engine, interval, opened, count, *, initial=100, step=1, received=None):
    for index in range(count):
        event = candle(opened, initial + index * step, interval=interval, historical=True, received=received)
        engine.on_event(event)
        opened = timeframe_bounds(opened, interval)[1]
    return opened


class TimeframeTests(unittest.TestCase):
    def setUp(self):
        self.engine = MultiTimeframeEngine(SimpleNamespace(indicator_bars=240))
        self.start = stamp(2024, 1, 1)

    def frame(self, interval, now):
        return self.engine.snapshot(now)[0]["timeframes"][interval]

    def test_fixed_interval_boundaries_are_utc(self):
        instant = stamp(2024, 1, 1, 13, 37, 45)
        self.assertEqual(timeframe_bounds(instant, "1m"), (stamp(2024, 1, 1, 13, 37), stamp(2024, 1, 1, 13, 38)))
        self.assertEqual(timeframe_bounds(instant, "5m"), (stamp(2024, 1, 1, 13, 35), stamp(2024, 1, 1, 13, 40)))
        self.assertEqual(timeframe_bounds(instant, "15m"), (stamp(2024, 1, 1, 13, 30), stamp(2024, 1, 1, 13, 45)))
        self.assertEqual(timeframe_bounds(instant, "4h"), (stamp(2024, 1, 1, 12), stamp(2024, 1, 1, 16)))
        self.assertEqual(timeframe_bounds(instant, "1d"), (stamp(2024, 1, 1), stamp(2024, 1, 2)))

    def test_weeks_start_monday_and_cross_years(self):
        self.assertEqual(timeframe_bounds(stamp(2024, 1, 7, 23, 59), "1w"), (stamp(2024, 1, 1), stamp(2024, 1, 8)))
        self.assertEqual(timeframe_bounds(stamp(2025, 1, 1), "1w"), (stamp(2024, 12, 30), stamp(2025, 1, 6)))

    def test_months_use_calendar_lengths_and_leap_years(self):
        self.assertEqual(timeframe_bounds(stamp(2024, 2, 29, 18), "1M"), (stamp(2024, 2, 1), stamp(2024, 3, 1)))
        self.assertEqual(timeframe_bounds(stamp(2023, 2, 28, 18), "1M"), (stamp(2023, 2, 1), stamp(2023, 3, 1)))
        self.assertEqual(timeframe_bounds(stamp(2024, 12, 31), "1M"), (stamp(2024, 12, 1), stamp(2025, 1, 1)))
        self.assertNotEqual(timeframe_bounds(stamp(2024, 2, 1), "1M")[1] - stamp(2024, 2, 1), 30 * 86_400_000)

    def test_only_complete_minute_groups_produce_larger_candles(self):
        for index in range(4):
            self.engine.on_event(candle(self.start + index * 60_000, 100 + index, volume=index + 1))
        self.assertEqual(self.engine.bars("binance", "BTC/USDT", "5m"), [])
        self.engine.on_event(candle(self.start + 4 * 60_000, 104, volume=5))
        result = self.engine.bars("binance", "BTC/USDT", "5m")
        self.assertEqual(len(result), 1)
        bar = result[0]
        self.assertEqual((bar["open"], bar["high"], bar["low"], bar["close"], bar["volume"]), (100, 105, 99, 104, 15))
        self.assertEqual(bar["component_bars"], 5)
        self.assertEqual(bar["end_ts_ms"], self.start + 300_000)
        self.assertFalse(bar["native"])
        self.assertEqual(self.engine.bars("binance", "BTC/USDT", "15m"), [])

    def test_starting_mid_interval_never_synthesizes_missing_open(self):
        for index in range(1, 10):
            self.engine.on_event(candle(self.start + index * 60_000, 100 + index))
        result = self.engine.bars("binance", "BTC/USDT", "5m")
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["open_ts_ms"], self.start + 300_000)
        self.assertGreaterEqual(self.frame("5m", self.start + 600_000)["quality"]["incomplete_groups"], 1)

    def test_missing_minute_invalidates_only_its_group(self):
        for index in [0, 1, 3, 4, 5, 6, 7, 8, 9]:
            self.engine.on_event(candle(self.start + index * 60_000, 100 + index))
        result = self.engine.bars("binance", "BTC/USDT", "5m")
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["open_ts_ms"], self.start + 300_000)
        self.assertEqual(len(self.engine.bars("binance", "BTC/USDT", "1m")), 9)
        minute = self.frame("1m", self.start + 600_000)
        self.assertEqual(minute["quality"]["gaps_in_retained_history"], 1)
        self.assertEqual(minute["contiguous_bars"], 7)

    def test_late_minute_does_not_rewrite_completed_aggregate(self):
        for index in [0, 1, 3, 4, 5]:
            self.engine.on_event(candle(self.start + index * 60_000))
        self.engine.on_event(candle(self.start + 2 * 60_000, received=self.start + 7 * 60_000))
        self.assertEqual(len(self.engine.bars("binance", "BTC/USDT", "1m")), 6)
        self.assertEqual(self.engine.bars("binance", "BTC/USDT", "5m"), [])

    def test_duplicate_bars_do_not_inflate_volume_or_count(self):
        for index in range(5):
            event = candle(self.start + index * 60_000)
            self.engine.on_event(event)
            duplicate = candle(self.start + index * 60_000, received=event.received_ts_ms + 20, suffix="duplicate")
            self.engine.on_event(duplicate)
        self.assertEqual(len(self.engine.bars("binance", "BTC/USDT", "1m")), 5)
        self.assertEqual(self.engine.bars("binance", "BTC/USDT", "5m")[0]["volume"], 5)

    def test_conflicting_component_removes_its_derived_bar(self):
        for index in range(5):
            self.engine.on_event(candle(self.start + index * 60_000))
        conflict = candle(self.start + 2 * 60_000, 200, received=self.start + 300_001, suffix="conflict")
        self.engine.on_event(conflict)
        self.assertEqual(len(self.engine.bars("binance", "BTC/USDT", "1m")), 4)
        self.assertEqual(self.engine.bars("binance", "BTC/USDT", "5m"), [])
        self.assertEqual(self.frame("1m", self.start + 300_001)["quality"]["conflicting_intervals"], 1)

    def test_gap_restarts_indicator_warmup(self):
        asof = self.start + 60 * 60_000
        for index in range(60):
            if index == 50:
                continue
            self.engine.on_event(candle(self.start + index * 60_000, 100 + index, historical=True, received=asof))
        frame = self.frame("1m", asof)
        self.assertEqual(frame["bars_stored"], 59)
        self.assertEqual(frame["contiguous_bars"], 9)
        self.assertEqual(frame["status"], "unavailable")
        self.assertEqual(frame["indicators"]["ema_50"]["status"], "unavailable")

    def test_direction_and_conflicts_are_independent_by_horizon(self):
        asof = stamp(2025, 1, 1)
        native_series(self.engine, "1m", asof - 60 * 60_000, 60, initial=200, step=-1, received=asof)
        native_series(self.engine, "1d", asof - 60 * 86_400_000, 60, initial=100, step=1, received=asof)
        result = self.engine.snapshot(asof)[0]
        self.assertEqual(result["timeframes"]["1m"]["direction"], "bearish")
        self.assertEqual(result["timeframes"]["1d"]["direction"], "bullish")
        self.assertEqual(result["timeframes"]["1w"]["direction"], "unavailable")
        self.assertTrue(result["conflict"]["present"])
        self.assertEqual(result["conflict"]["bullish"], ["1d"])
        self.assertEqual(result["conflict"]["bearish"], ["1m"])
        self.assertIsNone(result["probability"])
        for interval in ("1m", "1d"):
            frame = result["timeframes"][interval]
            self.assertTrue(frame["evidence"])
            self.assertIsNotNone(frame["levels"]["support"])
            self.assertIsNotNone(frame["invalidation"])
            self.assertIsNone(frame["probability"])
            self.assertTrue(frame["historical_context"])
            self.assertEqual(frame["available_at_ms"], asof)

    def test_flat_window_reports_neutral_without_invented_confidence(self):
        asof = self.start + 60 * 60_000
        native_series(self.engine, "1m", self.start, 60, step=0, received=asof)
        frame = self.frame("1m", asof)
        self.assertEqual(frame["direction"], "neutral")
        self.assertEqual(frame["regime"], "range")
        self.assertIsNone(frame["invalidation"])
        self.assertIsNone(frame["probability"])

    def test_calendar_month_history_is_independent_and_not_thirty_day_buckets(self):
        asof = stamp(2025, 1, 1)
        native_series(self.engine, "1M", stamp(2020, 1, 1), 60, received=asof)
        frame = self.frame("1M", asof)
        self.assertEqual(frame["status"], "ready")
        self.assertEqual(frame["contiguous_bars"], 60)
        self.assertEqual(frame["bar"]["open_ts_ms"], stamp(2024, 12, 1))
        self.assertEqual(frame["last_close_ts_ms"], asof - 1)
        self.assertEqual(self.frame("1w", asof)["status"], "unavailable")

    def test_actual_receipt_time_controls_current_availability(self):
        received = self.start + 120_000
        self.engine.on_event(candle(self.start, historical=True, received=received))
        self.assertEqual(self.frame("1m", received - 1)["bars_stored"], 0)
        frame = self.frame("1m", received)
        self.assertEqual(frame["bars_stored"], 1)
        self.assertEqual(frame["available_at_ms"], received)
        self.assertTrue(frame["historical_context"])
        self.assertEqual(self.engine.bars("binance", "BTC/USDT", "5m"), [])

    def test_missing_latest_closed_interval_marks_context_stale(self):
        asof = self.start + 60 * 60_000
        native_series(self.engine, "1m", self.start, 60, received=asof)
        self.assertEqual(self.frame("1m", asof)["direction"], "bullish")
        frame = self.frame("1m", asof + 60_000)
        self.assertEqual(frame["status"], "stale")
        self.assertEqual(frame["direction"], "unavailable")
        self.assertEqual(frame["direction_as_of_last_bar"], "bullish")
        self.assertTrue(frame["quality"]["stale"])

    def test_invalid_open_future_or_inconsistent_bars_are_rejected(self):
        event = candle(self.start)
        for replacement in ({"closed": False}, {"high": 1}, {"interval_ms": 61_000},
                            {"open_ts_ms": self.start + 1}, {"volume": -1}, {"interval": "2m"}):
            invalid = MarketEvent(event.event_id, event.venue, event.symbol, event.kind, event.event_ts_ms,
                                  event.received_ts_ms, event.payload | replacement, event.source)
            self.engine.on_event(invalid)
        early = MarketEvent("early", event.venue, event.symbol, event.kind, event.event_ts_ms,
                            self.start + 1000, event.payload, event.source)
        self.engine.on_event(early)
        self.assertEqual(self.engine.bars("binance", "BTC/USDT", "1m"), [])
        self.assertEqual(self.engine.snapshot(self.start + 60_000)[0]["quality"]["invalid_events"], 7)

    def test_native_week_alignment_and_history_provenance_are_validated(self):
        event = candle(stamp(2024, 1, 1), interval="1w", historical=True)
        invalid = MarketEvent("bad-week", event.venue, event.symbol, event.kind, event.event_ts_ms,
                              event.received_ts_ms, event.payload | {"open_ts_ms": stamp(2023, 12, 31)}, event.source)
        with self.assertRaises(ValueError):
            event_bar(invalid)
        bad_source = MarketEvent("bad-source", event.venue, event.symbol, event.kind, event.event_ts_ms,
                                event.received_ts_ms, event.payload, "live")
        with self.assertRaises(ValueError):
            event_bar(bad_source)
        ordinary_import = MarketEvent("wrong-history-kind", event.venue, event.symbol, "candle", event.event_ts_ms,
                                      event.received_ts_ms, event.payload, "import")
        with self.assertRaises(ValueError):
            event_bar(ordinary_import)
        future_publication = MarketEvent("future-publication", event.venue, event.symbol, "candle", event.received_ts_ms + 2001,
                                        event.received_ts_ms, event.payload, "live")
        with self.assertRaises(ValueError):
            event_bar(future_publication)

    def test_rolling_budget_and_rotation_forget_bound_state(self):
        engine = MultiTimeframeEngine(SimpleNamespace(indicator_bars=10))
        for index in range(80):
            engine.on_event(candle(self.start + index * 60_000, 100 + index))
        for interval in TIMEFRAMES:
            self.assertLessEqual(len(engine.bars("binance", "BTC/USDT", interval)), 10)
        rows = engine.bars("binance", "BTC/USDT", "1m")
        rows[-1]["close"] = -1
        self.assertGreater(engine.bars("binance", "BTC/USDT", "1m")[-1]["close"], 0)
        engine.forget("binance", "BTC/USDT")
        self.assertEqual(engine.snapshot(self.start + 80 * 60_000), [])

    def test_market_without_candles_has_eight_truthful_unavailable_horizons(self):
        self.engine.on_event(MarketEvent("tick", "delta", "BTC/USD", "ticker", self.start, self.start, {"price": 100}))
        result = self.engine.snapshot(self.start)[0]
        self.assertEqual(tuple(result["timeframes"]), TIMEFRAMES)
        self.assertTrue(all(frame["status"] == "unavailable" for frame in result["timeframes"].values()))
        self.assertEqual(result["conflict"]["summary"], "unavailable")

    def test_excess_active_markets_are_visibly_rejected_and_rotation_frees_capacity(self):
        engine = MultiTimeframeEngine(SimpleNamespace(indicator_bars=240, max_symbols=1))
        engine.on_event(candle(self.start))
        other = MarketEvent("eth", "binance", "ETH/USDT", "ticker", self.start, self.start, {"price": 20})
        engine.on_event(other)
        self.assertEqual(len(engine.snapshot(self.start + 60_000)), 1)
        self.assertEqual(engine.status()["capacity_rejections"], 1)
        self.assertEqual(engine.status()["last_capacity_rejection"]["symbol"], "ETH/USDT")
        engine.forget("binance", "BTC/USDT")
        engine.on_event(other)
        self.assertEqual(engine.snapshot(self.start + 60_000)[0]["symbol"], "ETH/USDT")

    def test_malformed_custom_numeric_feature_does_not_break_display(self):
        registry = IndicatorRegistry()
        registry.register("ema", lambda rows, period: {"value": "invalid numeric feature"}, defaults={"period": 20})
        registry.register("rsi", lambda rows: {"value": 60})
        engine = MultiTimeframeEngine(SimpleNamespace(indicator_bars=240), registry=registry)
        asof = self.start + 60 * 60_000
        native_series(engine, "1m", self.start, 60, received=asof)
        self.assertEqual(engine.snapshot(asof)[0]["timeframes"]["1m"]["direction"], "unavailable")


if __name__ == "__main__":
    unittest.main()
