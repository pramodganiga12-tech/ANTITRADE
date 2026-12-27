import json
from pathlib import Path
import tempfile
import unittest

from apex_intel.config import load_settings, validate_settings
from apex_intel.models import Settings


class ConfigurationTests(unittest.TestCase):
    def test_default_is_local_shadow(self):
        s = load_settings()
        self.assertEqual(s.mode, "shadow")
        self.assertEqual(s.host, "127.0.0.1")

    def test_cannot_enable_live_orders_or_public_binding(self):
        for overrides in ({"mode": "live"}, {"host": "0.0.0.0"}):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                validate_settings(Settings(**overrides))

    def test_stream_limit_is_enforced(self):
        with self.assertRaises(ValueError):
            validate_settings(Settings(max_symbols=2))

    def test_finite_cost_and_quantity_configuration(self):
        for overrides in ({"paper_fee_bps": float("nan")}, {"paper_participation": 0}, {"paper_initial_cash": -10}, {"min_trades": True}):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                validate_settings(Settings(**overrides))

    def test_unknown_configuration_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "config.json"
            p.write_text(json.dumps({"live_trading": True}))
            with self.assertRaises(ValueError):
                load_settings(p)

    def test_offline_starts_no_collectors(self):
        s = load_settings(offline=True)
        self.assertFalse(s.enable_binance)
        self.assertFalse(s.enable_delta)

    def test_impossible_window_rejected(self):
        with self.assertRaises(ValueError):
            validate_settings(Settings(min_window_seconds=200))

if __name__ == "__main__":
    unittest.main()
