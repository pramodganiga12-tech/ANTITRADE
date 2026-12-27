"""Keyless GeckoTerminal pool discovery; observations are never execution feeds."""
from __future__ import annotations

import asyncio
from datetime import datetime
import math
from typing import Any

import httpx

from ..models import now_ms
from .common import PublicHTTP

ORIGIN = "https://api.geckoterminal.com"
# This is the public endpoint's documented pagination boundary, not a catalogue cap.
PROVIDER_MAX_PAGE = 10


def optional_number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        result = float(value)
        return result if math.isfinite(result) and result >= 0 else None
    except (TypeError, ValueError):
        return None


def optional_count(value: Any) -> int | None:
    number = optional_number(value)
    return int(number) if number is not None and number.is_integer() and number <= 2**53 - 1 else None


def normalize_pool(item: dict, included: dict[str, dict], observed_ms: int, scope: str) -> dict:
    attributes, relationships = item.get("attributes") or {}, item.get("relationships") or {}
    identity, address = item.get("id"), attributes.get("address")
    if not isinstance(identity, str) or not identity or not isinstance(address, str) or not address:
        raise ValueError("Pool identity is missing")
    def related(name: str) -> tuple[str | None, dict]:
        rel_id = (relationships.get(name, {}).get("data") or {}).get("id")
        return rel_id, included.get(rel_id, {}).get("attributes", {})
    base_id, base = related("base_token")
    quote_id, quote = related("quote_token")
    network_id, network = related("network")
    dex_id, dex = related("dex")
    # The resource ID encodes the network; keep its provenance when relationship
    # data is not returned rather than inferring a chain from an address format.
    network_id = network_id or identity.rsplit("_", 1)[0]
    expected = str(network_id) + "_" + address
    consistent = identity.lower() == expected.lower() if address.startswith("0x") else identity == expected
    if not consistent:
        raise ValueError("Pool resource ID, address and network disagree")
    reserve = optional_number(attributes.get("reserve_in_usd"))
    volume = optional_number((attributes.get("volume_usd") or {}).get("h24"))
    transaction_data = (attributes.get("transactions") or {}).get("h24") or {}
    created = None
    try:
        stamp = datetime.fromisoformat(str(attributes.get("pool_created_at", "")).replace("Z", "+00:00"))
        if stamp.tzinfo is not None:
            created = int(stamp.timestamp() * 1000)
            if created <= 0 or created > observed_ms:
                created = None
    except (ValueError, OverflowError):
        pass
    risks = []
    if reserve is not None and reserve < 50_000:
        risks.append({"kind": "thin_reported_liquidity", "basis": "Reported reserve is below USD 50,000; executable depth is unverified"})
    if reserve and volume is not None and volume / reserve > 20:
        risks.append({"kind": "high_turnover", "basis": "24h volume exceeds 20 times current reserves; this does not prove wash trading"})
    if created is not None and observed_ms - created < 86_400_000:
        risks.append({"kind": "new_pool", "basis": "Provider reports pool creation within 24 hours; this is not token creation time"})
    return {"venue": "geckoterminal", "native_symbol": identity, "symbol": str(attributes.get("name") or identity)[:300],
            "market_type": "dex_pool", "network": network_id, "network_name": network.get("name"),
            "dex": dex_id, "dex_name": dex.get("name"), "pool_address": address,
            "base_token_address": base.get("address"), "quote_token_address": quote.get("address"),
            "base_token_id": base_id, "quote_token_id": quote_id,
            "price_usd": optional_number(attributes.get("base_token_price_usd")),
            "reserve_usd": reserve, "volume_24h_usd": volume,
            "buy_transactions_24h": optional_count(transaction_data.get("buys")),
            "sell_transactions_24h": optional_count(transaction_data.get("sells")),
            "pool_created_ts_ms": created, "observed_ts_ms": observed_ms,
            "source_url": ORIGIN + "/api/v2/networks/" + scope + "_pools",
            "eligible": False, "ineligibility_reasons": ["Discovery only; no verified streaming execution adapter"],
            "risk_flags": risks, "safety_status": "unverified",
            "unknown_risk_fields": {"holder_concentration": None, "unique_buyers": None,
                "mint_authority": None, "freeze_authority": None, "lp_lock": None, "honeypot": None},
            "limitations": ["Public provider snapshot may be cached; not tick-level order flow",
                "Transaction counts are not unique wallet counts", "Reported reserves are not guaranteed executable liquidity",
                "No holder, authority, LP-lock or honeypot verification is available from this endpoint"]}


class GeckoDiscovery:
    def __init__(self, *, client: httpx.AsyncClient | None = None, stop: asyncio.Event | None = None):
        self.api = PublicHTTP(ORIGIN, client=client, stop=stop)

    async def page(self, scope: str = "new", page: int = 1) -> dict:
        if scope not in {"new", "trending"} or type(page) is not int or not 1 <= page <= PROVIDER_MAX_PAGE:
            raise ValueError("Unknown GeckoTerminal scope or provider page")
        response = await self.api.get_json("/api/v2/networks/" + scope + "_pools",
                                          {"include": "base_token,quote_token,dex,network", "page": page})
        if not isinstance(response, dict) or not isinstance(response.get("data"), list):
            raise ValueError("Provider did not return a pool list")
        included = {item["id"]: item for item in response.get("included", []) if isinstance(item, dict) and "id" in item}
        timestamp, rows, rejected = now_ms(), [], 0
        for item in response["data"]:
            try:
                rows.append(normalize_pool(item, included, timestamp, scope))
            except (TypeError, ValueError, AttributeError):
                rejected += 1
        return {"items": rows, "observed_ts_ms": timestamp, "scope": scope, "page": page,
                "rejected_rows": rejected, "provider_page_limit": PROVIDER_MAX_PAGE,
                "next_page": page + 1 if response["data"] and page < PROVIDER_MAX_PAGE else None,
                "complete_global_universe": False,
                "coverage": "Provider-visible new/trending pools within the free endpoint's page window"}
