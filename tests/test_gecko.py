"""Public pool protocol fixtures; no implied token safety or real market prices."""
import unittest
from unittest.mock import AsyncMock, patch
import httpx

from apex_intel.feeds.gecko import GeckoDiscovery, normalize_pool

STAMP = 1_800_000_000_000


def fixture_pool():
    return {"id": "fixture_0xpool", "attributes": {"address": "0xpool", "name": "FAKE / TEST",
        "reserve_in_usd": "1000", "volume_usd": {"h24": "25000"}, "base_token_price_usd": "0.5",
        "transactions": {"h24": {"buys": 12, "sells": 8, "buyers": 11}}},
        "relationships": {"network": {"data": {"id": "fixture"}},
                          "base_token": {"data": {"id": "fixture_0xtoken"}}}}


class NormalizationTests(unittest.TestCase):
    def test_facts_are_qualified_and_unknown_risk_fields_stay_null(self):
        result = normalize_pool(fixture_pool(), {"fixture_0xtoken": {"attributes": {"address": "0xtoken"}}}, STAMP, "new")
        self.assertEqual(result["reserve_usd"], 1000)
        self.assertEqual(result["buy_transactions_24h"], 12)
        self.assertEqual(result["base_token_address"], "0xtoken")
        self.assertEqual(result["safety_status"], "unverified")
        self.assertTrue(all(value is None for value in result["unknown_risk_fields"].values()))
        self.assertFalse(result["eligible"])
        self.assertEqual({r["kind"] for r in result["risk_flags"]}, {"thin_reported_liquidity", "high_turnover"})

    def test_invalid_price_and_undated_creation_do_not_become_zero_or_now(self):
        item = fixture_pool()
        item["attributes"].update(base_token_price_usd="NaN", reserve_in_usd=-2, pool_created_at="2026-01-01")
        result = normalize_pool(item, {}, STAMP, "new")
        self.assertIsNone(result["price_usd"])
        self.assertIsNone(result["reserve_usd"])
        self.assertIsNone(result["pool_created_ts_ms"])
        self.assertNotIn("new_pool", [r["kind"] for r in result["risk_flags"]])


class PublicProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def test_public_allowlist_version_header_and_endpoint_boundary(self):
        requests = []
        def handler(request):
            requests.append(request)
            return httpx.Response(200, json={"data": [fixture_pool()], "included": []})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler), trust_env=False) as client:
            adapter = GeckoDiscovery(client=client)
            with patch("apex_intel.feeds.common.pause", new_callable=AsyncMock) as pause:
                result = await adapter.page("new", 10)
                await adapter.page("trending", 1)
                self.assertGreater(pause.call_args.args[0], 12)
            self.assertIsNone(result["next_page"])
            self.assertFalse(result["complete_global_universe"])
            self.assertEqual(requests[0].headers["Accept"], "application/json;version=20230203")
            self.assertEqual(str(requests[0].url.host), "api.geckoterminal.com")
            self.assertNotIn("authorization", requests[0].headers)
            with self.assertRaises(ValueError): await adapter.page("new", 11)
            with self.assertRaises(ValueError): await adapter.api.get_json("/private/orders")

    async def test_bad_rows_count_as_missing_data_not_invented_pools(self):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200,json={"data": [{},fixture_pool()]})), trust_env=False) as client:
            result = await GeckoDiscovery(client=client).page()
            self.assertEqual(result["rejected_rows"], 1)
            self.assertEqual(len(result["items"]), 1)


if __name__ == "__main__":
    unittest.main()
