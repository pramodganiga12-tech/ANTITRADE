"""Read-only API and empty-state correctness using temporary databases."""
from pathlib import Path
import tempfile
import unittest

from fastapi.testclient import TestClient

from apex_intel.api import create_app
from apex_intel.models import Settings


class APITests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.settings = Settings(database_path=str(Path(self.directory.name)/"test.sqlite3"),enable_binance=False,enable_delta=False)
        self.client = TestClient(create_app(self.settings,collectors=False))
        self.client.__enter__()

    def tearDown(self):
        self.client.__exit__(None,None,None)
        self.directory.cleanup()

    def test_empty_dashboard_has_no_fabricated_data(self):
        response = self.client.get("/api/snapshot")
        self.assertEqual(response.status_code,200)
        result = response.json()
        self.assertEqual(result["candidates"],[])
        self.assertEqual(result["alerts"],[])
        self.assertEqual(result["database"]["event_count"],0)
        self.assertEqual(result["paper"]["positions"],[])
        self.assertEqual(result["paper"]["equity"],self.settings.paper_initial_cash)
        self.assertFalse(result["research"]["historical_strategy_search_allowed"])

    def test_local_dashboard_assets_are_served(self):
        page = self.client.get("/")
        self.assertEqual(page.status_code,200)
        self.assertIn("Follow the evidence.",page.text)
        self.assertEqual(self.client.get("/static/app.js").status_code,200)
        self.assertEqual(self.client.get("/static/style.css").status_code,200)
        self.assertIn("frame-ancestors 'none'",page.headers["Content-Security-Policy"])

    def test_hostile_host_and_writes_are_rejected(self):
        self.assertEqual(self.client.get("/api/status",headers={"Host":"attacker.example"}).status_code,400)
        self.assertEqual(self.client.post("/api/paper",json={"side":"buy"}).status_code,405)
        self.assertEqual(self.client.post("/api/orders",json={"side":"buy"}).status_code,404)

    def test_replay_parameters_are_bounded(self):
        self.assertEqual(self.client.get("/api/events?limit=10000000").status_code,422)
        self.assertEqual(self.client.get("/api/events?kind=orders").status_code,422)
        self.assertEqual(self.client.get("/api/events?as_of_ms=-1").status_code,422)
        self.assertEqual(self.client.get("/api/events").json()["items"],[])

    def test_research_and_paper_endpoints_do_not_run_research(self):
        r = self.client.get("/api/research").json()
        self.assertFalse(r["historical_strategy_search_enabled"])
        self.assertEqual(r["catalog"],[])
        self.assertEqual(self.client.get("/api/paper").json()["trades"],[])


if __name__ == "__main__":
    unittest.main()
