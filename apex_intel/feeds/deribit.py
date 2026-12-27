"""Public Deribit inverse-perpetual 100ms trades and complete book snapshots.

Amounts on the supported inverse instruments are already USD notionals. They
must not be multiplied by contract_size. Base-equivalent quantity is USD/price,
computed separately for each execution and each book level.
"""
from __future__ import annotations

import asyncio
from decimal import Decimal
import json

import httpx

from .common import PublicHTTP, integer
from .multivenue import PublicVenueCollector, decimal_text

REST_ORIGIN = "https://www.deribit.com"
WS_ORIGIN = "wss://www.deribit.com/ws/api/v2"


def parse_deribit_instruments(response: dict) -> list[dict]:
    if response.get("error") or not isinstance(response.get("result"), list):
        raise ValueError("Deribit public instrument metadata failed")
    rows = []
    for item in response["result"]:
        if not isinstance(item, dict):
            raise ValueError("Malformed Deribit instrument")
        native, base, quote = item.get("instrument_name"), item.get("base_currency"), item.get("quote_currency")
        reasons = []
        if not all(isinstance(s, str) and s for s in (native, base, quote)) or native != f"{base}-PERPETUAL":
            reasons.append("Only explicit base-PERPETUAL instrument identities are supported")
        if item.get("kind") != "future" or item.get("settlement_period") != "perpetual":
            reasons.append("Only perpetual futures are supported")
        if item.get("instrument_type") != "reversed" or quote != "USD" or item.get("settlement_currency") != base:
            reasons.append("Only metadata-verified USD inverse perpetual units are supported")
        if item.get("is_active") is not True or item.get("state") != "open":
            reasons.append("Instrument is not active and open")
        try:
            contract_size = decimal_text(item.get("contract_size"), positive=True)
        except (ValueError, TypeError):
            contract_size = None
            reasons.append("Contract size is unverified")
        rows.append({"venue": "deribit", "native_symbol": native, "symbol": f"{base}/{quote}:PERP",
            "base_asset": base, "quote_asset": quote, "market_type": "perpetual", "status": item.get("state"),
            "eligible": not reasons, "ineligibility_reasons": reasons, "quantity_unit": "base",
            "quantity_verified": not reasons, "native_quantity_unit": "quote_notional",
            "quantity_conversion": "quote_to_base_at_level_price", "contract_size": contract_size,
            "instrument_type": "inverse", "settlement_currency": item.get("settlement_currency"),
            "point_in_time_universe": False})
    return rows


async def discover_deribit_products(client: httpx.AsyncClient | None = None, *,
                                     stop: asyncio.Event | None = None) -> list[dict]:
    response = await PublicHTTP(REST_ORIGIN, client=client, stop=stop).get_json(
        "/api/v2/public/get_instruments", {"currency": "any", "kind": "future", "expired": "false"})
    return parse_deribit_instruments(response)


def _book_levels(rows: list, *, snapshot: bool) -> list[list[str]]:
    if not isinstance(rows, list) or len(rows) > 100_000:
        raise ValueError("Invalid Deribit book size")
    output = []
    for row in rows:
        if not isinstance(row, list) or len(row) != 3 or row[0] not in {"new", "change", "delete"}:
            raise ValueError("Invalid Deribit level action")
        if snapshot and row[0] != "new":
            raise ValueError("Deribit snapshot contains a non-new level action")
        price, amount = decimal_text(row[1], positive=True), decimal_text(row[2])
        if row[0] == "delete":
            amount = "0"
        elif Decimal(amount) == 0:
            raise ValueError("Deribit new/change level must have positive amount")
        output.append([price, amount])
    return output


class DeribitCollector(PublicVenueCollector):
    venue = "deribit"

    def __init__(self, settings):
        super().__init__(settings, getattr(settings, "deribit_symbols", ["BTC-PERPETUAL", "ETH-PERPETUAL"]))
        self._book_seen: set[str] = set()

    async def discover(self, stop):
        return await discover_deribit_products(stop=stop)

    def websocket_url(self) -> str:
        return WS_ORIGIN

    async def subscribe(self, websocket) -> None:
        self.new_session(websocket)
        self._book_seen.clear()
        channels = [f"{channel}.{native}.100ms" for native in self.native_symbols for channel in ("book", "trades")]
        await websocket.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "public/subscribe",
                                        "params": {"channels": channels}}))

    async def heartbeat(self, websocket) -> None:
        await websocket.send(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "public/test", "params": {}}))

    async def control_message(self, message: dict, websocket) -> bool:
        if message.get("method") == "heartbeat":
            if (message.get("params") or {}).get("type") == "test_request":
                await self.heartbeat(websocket)
            return True
        return False

    def parse_message(self, message: dict, received_ts_ms: int) -> list:
        if message.get("error"):
            raise ValueError(f"Deribit public subscription error: {str(message['error'])[:250]}")
        if message.get("method") != "subscription":
            return []
        params = message.get("params")
        if not isinstance(params, dict) or not isinstance(params.get("channel"), str):
            raise ValueError("Invalid Deribit public notification")
        parts = params["channel"].split(".")
        if len(parts) != 3 or parts[0] not in {"book", "trades"} or parts[2] != "100ms":
            return []
        channel, native, _ = parts
        if native not in self.symbols:
            return []
        data = params.get("data")
        if channel == "trades":
            if not isinstance(data, list) or len(data) > 20_000:
                raise ValueError("Invalid Deribit public trade batch")
            output = []
            for item in data:
                if not isinstance(item, dict) or item.get("instrument_name") != native:
                    raise ValueError("Deribit trade channel/instrument mismatch")
                output.extend(self.trade(native, item["trade_id"], item["price"], item["amount"],
                    item["direction"], integer(item["timestamp"], minimum=1), received_ts_ms, item,
                    sequence=integer(item["trade_seq"]), native_quantity_unit="quote_notional",
                    publication_ts_ms=item.get("block_delayed"),
                    quantity_conversion="quote_notional_divided_by_execution_price",
                    is_block_trade=bool(item.get("block_trade_id")), block_delayed=item.get("block_delayed"),
                    liquidation=item.get("liquidation")))
            return output
        if not isinstance(data, dict) or data.get("instrument_name") != native:
            raise ValueError("Deribit book channel/instrument mismatch")
        kind = data.get("type")
        if kind not in {None, "snapshot", "change"}:
            raise ValueError("Unknown Deribit book action")
        snapshot = kind == "snapshot" or (kind is None and "prev_change_id" not in data and native not in self._book_seen)
        if snapshot and "prev_change_id" in data:
            raise ValueError("Deribit snapshot cannot continue an old sequence chain")
        previous = None if snapshot else integer(data["prev_change_id"])
        event = self.book(native, snapshot=snapshot, bids=_book_levels(data["bids"], snapshot=snapshot),
            asks=_book_levels(data["asks"], snapshot=snapshot), sequence=integer(data["change_id"]),
            previous_sequence=previous, event_ts_ms=integer(data["timestamp"], minimum=1),
            received_ts_ms=received_ts_ms, raw=message, policy="previous", depth=None,
            channel="book.100ms", aggregation_ms=100, native_quantity_unit="quote_notional",
            quantity_conversion="quote_to_base_at_level_price")
        self._book_seen.add(native)
        return [event]
