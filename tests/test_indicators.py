"""Synthetic arithmetic fixtures; these are not historical trading experiments."""

from __future__ import annotations

import math
import unittest

from apex_intel.indicators import DEFAULT_REGISTRY, IndicatorRegistry, ema, normalize_bars, sma, wilder, wma


def bars(closes, volumes=None, *, timestamps=False, spread=1.0):
    result = []
    for index, close in enumerate(closes):
        item = {"open": close, "high": close + spread, "low": max(close - spread, close / 2),
                "close": close, "volume": volumes[index] if volumes is not None else 1.0, "closed": True}
        if timestamps:
            item.update(open_ts_ms=1_704_067_200_000 + index * 60_000,
                        end_ts_ms=1_704_067_260_000 + index * 60_000,
                        received_ts_ms=1_704_067_260_000 + index * 60_000)
        result.append(item)
    return result


class IndicatorTests(unittest.TestCase):
    def value(self, name, data, key="value", **params):
        result = DEFAULT_REGISTRY.compute(name, data, **params)
        self.assertEqual(result["status"], "ready", result)
        return result["values"][key]

    def test_seeded_averages_and_full_windows(self):
        self.assertEqual(sma([1, 2, 3, 8], 3), [None, None, 2, 13 / 3])
        self.assertEqual(ema([1, 2, 3, 8], 3), [None, None, 2, 5])
        self.assertEqual(wilder([1, 2, 3, 8], 3), [None, None, 2, 4])
        self.assertEqual(wma([1, 2, 3, 8], 3), [None, None, 14 / 6, 32 / 6])
        for name in ("sma", "ema", "wma"):
            self.assertEqual(DEFAULT_REGISTRY.compute(name, bars([10, 11]), period=3)["status"], "unavailable")
            self.assertAlmostEqual(self.value(name, bars([10, 11, 12]), period=1), 12)

    def test_wilder_rsi_known_small_example(self):
        self.assertAlmostEqual(self.value("rsi", bars([10, 11, 12, 11]), period=3), 100 * 2 / 3)
        self.assertAlmostEqual(self.value("rsi", bars([10, 11, 12, 11, 11, 13]), period=3), 100 * 6.5 / 7.5)
        self.assertEqual(self.value("rsi", bars([10] * 16)), 50)
        self.assertEqual(self.value("rsi", bars(range(10, 26))), 100)
        self.assertEqual(self.value("rsi", bars(range(30, 14, -1))), 0)
        self.assertEqual(DEFAULT_REGISTRY.compute("rsi", bars(range(10, 24)))["status"], "unavailable")

    def test_atr_excludes_missing_previous_close(self):
        data = [dict(open=10, high=11, low=9, close=10, volume=1),
                dict(open=12, high=13, low=11, close=12, volume=1),
                dict(open=12, high=14, low=10, close=11, volume=1),
                dict(open=15, high=16, low=14, close=15, volume=1)]
        self.assertEqual(DEFAULT_REGISTRY.compute("atr", data[:2], period=2)["status"], "unavailable")
        self.assertEqual(self.value("atr", data[:3], period=2), 3.5)
        self.assertEqual(self.value("atr", data, period=2), 4.25)

    def test_macd_linear_series_and_warmup(self):
        data = bars(range(10, 24))
        self.assertEqual(DEFAULT_REGISTRY.compute("macd", data[:5], fast=3, slow=5, signal=2)["status"], "unavailable")
        self.assertAlmostEqual(self.value("macd", data, fast=3, slow=5, signal=2), 1)
        self.assertAlmostEqual(self.value("macd", data, "signal", fast=3, slow=5, signal=2), 1)
        self.assertAlmostEqual(self.value("macd", data, "histogram", fast=3, slow=5, signal=2), 0)

    def test_adx_direction_and_warmup(self):
        data = bars(range(10, 30))
        self.assertEqual(DEFAULT_REGISTRY.compute("adx", data[:5], period=3)["status"], "unavailable")
        self.assertEqual(self.value("adx", data[:6], period=3), 100)
        self.assertEqual(self.value("adx", data, "minus_di", period=3), 0)
        self.assertEqual(self.value("adx", data, "plus_di", period=3), 50)
        self.assertEqual(self.value("adx", bars([10] * 28)), 0)

    def test_population_bollinger_and_zscore(self):
        data = bars([10, 11, 12, 13, 14])
        self.assertEqual(self.value("bollinger", data, period=5), 12)
        self.assertAlmostEqual(self.value("bollinger", data, "upper", period=5), 12 + 2 * math.sqrt(2))
        self.assertAlmostEqual(self.value("bollinger", data, "lower", period=5), 12 - 2 * math.sqrt(2))
        self.assertAlmostEqual(self.value("zscore", data, period=5), math.sqrt(2))
        self.assertIsNone(self.value("bollinger", bars([10] * 5), "percent_b", period=5))
        self.assertEqual(DEFAULT_REGISTRY.compute("zscore", bars([10] * 5), period=5)["status"], "unavailable")

    def test_keltner_formula_and_supertrend_reversal(self):
        data = bars(range(10, 50))
        middle = self.value("ema", data, period=20)
        self.assertEqual(self.value("keltner", data, "upper"), middle + 4)
        self.assertEqual(self.value("keltner", data, "lower"), middle - 4)
        self.assertEqual(self.value("supertrend", data, "direction", period=3, multiplier=1), "bullish")
        reversed_data = data + bars([5])
        self.assertEqual(self.value("supertrend", reversed_data, "direction", period=3, multiplier=1), "bearish")
        self.assertGreater(self.value("supertrend", reversed_data, period=3, multiplier=1), 5)

    def test_ichimoku_cloud_is_shifted_from_known_past(self):
        data = bars(range(100, 200))
        self.assertEqual(DEFAULT_REGISTRY.compute("ichimoku", data[:77])["status"], "unavailable")
        values = DEFAULT_REGISTRY.compute("ichimoku", data)["values"]
        self.assertEqual(values["conversion"], 195)
        self.assertEqual(values["base"], 186.5)
        self.assertEqual(values["cloud_a"], (169 + 160.5) / 2)
        self.assertEqual(values["cloud_b"], 147.5)
        self.assertEqual(values["span_b_projection"], 173.5)
        self.assertNotIn("lagging_close", values)

    def test_stochastic_smoothing_and_zero_range(self):
        data = bars([10, 11, 12, 13, 14])
        self.assertEqual(DEFAULT_REGISTRY.compute("stochastic", data[:4], period=3, smooth_k=2, smooth_d=2)["status"], "unavailable")
        self.assertEqual(self.value("stochastic", data, period=3, smooth_k=2, smooth_d=2), 75)
        self.assertEqual(self.value("stochastic", data, "d", period=3, smooth_k=2, smooth_d=2), 75)
        self.assertEqual(self.value("stochastic", bars([10] * 18, spread=0)), 50)

    def test_obv_uses_zero_anchor_and_signed_current_volume(self):
        self.assertEqual(self.value("obv", bars([10, 11, 10, 10, 12], [2, 3, 5, 7, 11])), 9)

    def test_mfi_uses_directional_typical_money_flow(self):
        self.assertAlmostEqual(self.value("mfi", bars([10, 11, 9, 12], [1, 2, 3, 4]), period=3), 7000 / 97)
        self.assertEqual(DEFAULT_REGISTRY.compute("mfi", bars([10] * 15))["status"], "unavailable")

    def test_vwap_declares_exact_or_approximated_basis(self):
        data = bars([10, 20, 30], [1, 2, 3], spread=2)
        self.assertAlmostEqual(self.value("vwap", data, period=3), 140 / 6)
        self.assertIn("approximation", self.value("vwap", data, "method", period=3))
        for row, quote in zip(data, [10, 42, 93]):
            row["quote_volume"] = quote
        self.assertAlmostEqual(self.value("vwap", data, period=3), 145 / 6)
        self.assertEqual(self.value("vwap", data, "method", period=3), "quote_volume/base_volume")
        self.assertEqual(DEFAULT_REGISTRY.compute("vwap", bars([10, 20], [0, 0]), period=2)["status"], "unavailable")

    def test_anchor_must_really_exist_in_retained_history(self):
        data = bars([10, 20, 30], [1, 2, 3], timestamps=True)
        self.assertEqual(DEFAULT_REGISTRY.compute("anchored_vwap", data)["status"], "unavailable")
        self.assertAlmostEqual(self.value("anchored_vwap", data, anchor_ts_ms=data[1]["open_ts_ms"]), 26)
        self.assertEqual(DEFAULT_REGISTRY.compute("anchored_vwap", data[1:], anchor_ts_ms=data[0]["open_ts_ms"])["status"], "unavailable")

    def test_log_volatility_and_explicit_annualization(self):
        data = bars([2, 4, 2, 4], spread=0.2)
        expected = math.log(2) * math.sqrt(8 / 9)
        self.assertAlmostEqual(self.value("realized_volatility", data, period=3), expected)
        self.assertAlmostEqual(self.value("realized_volatility", data, "realized_variation", period=3), math.log(2) * math.sqrt(3))
        self.assertIsNone(self.value("realized_volatility", data, "annualized", period=3))
        self.assertAlmostEqual(self.value("realized_volatility", data, "annualized", period=3, bars_per_year=4), expected * 2)

    def test_roc_is_percent_not_probability(self):
        self.assertAlmostEqual(self.value("roc", bars([10, 15, 12]), period=2), 20)
        self.assertEqual(self.value("roc", bars([10, 15, 12]), "unit", period=2), "percent")

    def test_volume_profile_preserves_volume_and_contiguous_value_area(self):
        data = bars([10, 11, 12, 13], [1, 5, 2, 1])
        values = DEFAULT_REGISTRY.compute("volume_profile", data, period=4, bins=3)["values"]
        self.assertEqual(values["point_of_control"], 11.5)
        self.assertEqual(values["value_area_low"], 11)
        self.assertEqual(values["value_area_high"], 13)
        self.assertAlmostEqual(values["value_area_fraction"], 8 / 9)
        self.assertEqual(sum(row["volume"] for row in values["bins"]), 9)
        flat = DEFAULT_REGISTRY.compute("volume_profile", bars([10] * 4), period=4, bins=3)
        self.assertEqual(flat["values"]["point_of_control"], 10)
        self.assertEqual(len(flat["values"]["bins"]), 1)

    def test_causal_breakout_and_three_bar_gap(self):
        values = DEFAULT_REGISTRY.compute("structure", bars([10, 11, 12, 20]), period=3)["values"]
        self.assertEqual(values["support"], 9)
        self.assertEqual(values["resistance"], 13)
        self.assertEqual(values["breakout"], "bullish")
        self.assertEqual(values["fair_value_gap"], {"direction": "bullish", "low": 12, "high": 19})

    def test_additional_volume_and_channel_features(self):
        data = bars([10, 11, 12, 13], [2, 2, 2, 6])
        self.assertEqual(self.value("volume_ratio", data, period=3), 3)
        self.assertEqual(self.value("donchian", data, "upper", period=3), 14)
        self.assertEqual(self.value("donchian", data, "lower", period=3), 10)
        for row in data:
            row["close"] = row["high"]
        self.assertEqual(self.value("chaikin_money_flow", data, period=3), 1)

    def test_all_default_families_compute_or_explicitly_report_availability(self):
        data = bars([100 + index * 0.7 + math.sin(index) for index in range(120)], timestamps=True)
        specs = DEFAULT_REGISTRY.list_specs()
        self.assertEqual(len(specs), 24)
        for spec in specs:
            with self.subTest(name=spec["name"]):
                result = DEFAULT_REGISTRY.compute(spec["name"], data)
                self.assertEqual(result["status"], "unavailable" if spec["name"] == "anchored_vwap" else "ready", result)
                if result["status"] == "ready":
                    self.assertEqual(result["available_at_ms"], data[-1]["received_ts_ms"])
                    self.assertEqual(result["as_of_close_ts_ms"], data[-1]["end_ts_ms"] - 1)

    def test_invalid_inputs_and_parameters_are_not_coerced_into_signals(self):
        for replacement in [float("nan"), float("inf"), True, 0, -1]:
            data = bars([10] * 30)
            data[-1]["close"] = replacement
            self.assertEqual(DEFAULT_REGISTRY.compute("ema", data)["status"], "invalid")
        invalid = bars([10] * 30)
        invalid[-1]["closed"] = False
        self.assertEqual(DEFAULT_REGISTRY.compute("ema", invalid)["status"], "invalid")
        for params in [{"period": 0}, {"period": True}, {"period": 2.5}, {"unexpected": 5}]:
            self.assertEqual(DEFAULT_REGISTRY.compute("ema", bars([10] * 30), **params)["status"], "invalid")
        self.assertEqual(DEFAULT_REGISTRY.compute("macd", bars([10] * 40), fast=26, slow=12)["status"], "invalid")
        self.assertEqual(DEFAULT_REGISTRY.compute("volume_profile", bars([10] * 100), bins=1_000_000)["status"], "invalid")

    def test_timestamp_order_overlap_and_gaps_are_rejected(self):
        data = bars([10, 11, 12], timestamps=True)
        for malformed in [[data[0], data[0]], [data[1], data[0]], [data[0], data[2]]]:
            with self.subTest(malformed=malformed):
                self.assertEqual(DEFAULT_REGISTRY.compute("ema", malformed, period=1)["status"], "invalid")
        data[-1]["received_ts_ms"] = data[-1]["open_ts_ms"]
        with self.assertRaises(ValueError):
            normalize_bars(data)

    def test_registry_extensions_are_callable_and_catalogue_has_no_count_cap(self):
        registry = IndicatorRegistry()
        for index in range(300):
            registry.register(f"custom_{index}", lambda rows: {"value": rows[-1].close}, description="Trusted local test")
        self.assertEqual(len(registry.list_specs()), 300)
        self.assertEqual(registry.compute("custom_299", bars([10]))["values"]["value"], 10)
        with self.assertRaises(ValueError):
            registry.register("loaded_code", "os.system")
        with self.assertRaises(ValueError):
            registry.register("custom_299", lambda rows: {})
        registry.register("bad_plugin", lambda rows: {"value": float("inf")})
        self.assertEqual(registry.compute("bad_plugin", bars([10]))["status"], "invalid")
        self.assertEqual(registry.compute("absent", bars([10]))["status"], "invalid")

    def test_prefix_results_do_not_mutate_when_later_data_arrives(self):
        data = bars([100 + index * 0.3 + math.sin(index / 2) for index in range(130)])
        for spec in DEFAULT_REGISTRY.list_specs():
            name = spec["name"]
            before = DEFAULT_REGISTRY.compute(name, data[:110])
            DEFAULT_REGISTRY.compute(name, data)
            future_price = data[-1]["close"] + 1000
            data[-1].update(open=future_price, close=future_price, high=future_price + 1, low=future_price - 1)
            # Even a large later-bar perturbation cannot enter an earlier prefix.
            self.assertEqual(before, DEFAULT_REGISTRY.compute(name, data[:110]))


if __name__ == "__main__":
    unittest.main()
