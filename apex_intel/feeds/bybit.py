"""Public Bybit spot trades and bounded 1000-level incremental books."""
from __future__ import annotations

import asyncio
import json

import httpx

from .common import PublicHTTP, integer
from .multivenue import PublicVenueCollector, levels, spot_market

REST_ORIGIN = "https://api.bybit.com"
WS_ORIGIN = "wss://stream.bybit.com/v5/public/spot"


def parse_bybit_instruments(response: dict) -> list[dict]:
    result = response.get("result", {})
    if response.get("retCode") != 0 or result.get("category") != "spot" or not isinstance(result.get("list"), list):
        raise ValueError("Bybit response is not successful spot instrument metadata")
    rows = []
    for item in result["list"]:
        if not isinstance(item, dict):
            raise ValueError("Malformed Bybit instrument")
        native, base, quote = item.get("symbol"), item.get("baseCoin"), item.get("quoteCoin")
        reasons = [] if native == f"{base}{quote}" else ["Native identity does not match spot metadata"]
        if item.get("symbolType") == "xstocks":
            reasons.append("Tokenized-stock multipliers are outside this crypto spot adapter")
        rows.append(spot_market("bybit", native, base, quote,
                    active=item.get("status") == "Trading", status=item.get("status"), reasons=reasons))
    return rows


async def discover_bybit_symbols(client: httpx.AsyncClient | None = None, *,
                                  stop: asyncio.Event | None = None) -> list[dict]:
    # Spot has no pagination; limit/cursor are invalid for this category.
    response = await PublicHTTP(REST_ORIGIN, client=client, stop=stop).get_json(
        "/v5/market/instruments-info", {"category": "spot", "status": "Trading"})
    return parse_bybit_instruments(response)


class BybitCollector(PublicVenueCollector):
    venue = "bybit"

    def __init__(self, settings):
        super().__init__(settings, getattr(settings, "bybit_symbols", ["BTCUSDT", "ETHUSDT"]))

    async def discover(self, stop):
        return await discover_bybit_symbols(stop=stop)

    def websocket_url(self) -> str:
        return WS_ORIGIN

    async def subscribe(self, websocket) -> None:
        self.new_session(websocket)
        args = [f"{channel}.{native}" for native in self.native_symbols
                for channel in ("publicTrade", "orderbook.1000")]
        # Public spot permits at most ten topics per subscription message.
        for offset in range(0, len(args), 10):
            await websocket.send(json.dumps({"op": "subscribe", "args": args[offset:offset + 10]}))

    async def heartbeat(self, websocket) -> None:
        await websocket.send(json.dumps({"op": "ping"}))

    def parse_message(self, message: dict, received_ts_ms: int) -> list:
        if message.get("success") is False or message.get("retCode", 0) != 0:
            raise ValueError(f"Bybit public subscription error: {str(message)[:250]}")
        topic = message.get("topic", "")
        if not isinstance(topic, str):
            raise ValueError("Malformed Bybit topic")
        if topic.startswith("publicTrade."):
            native = topic.removeprefix("publicTrade.")
            if native not in self.symbols:
                return []
            data = message.get("data")
            if not isinstance(data, list) or len(data) > 1024:
                raise ValueError("Malformed Bybit trade batch")
            output = []
            for item in data:
                if not isinstance(item, dict) or item.get("s") != native or item.get("S") not in {"Buy", "Sell"}:
                    raise ValueError("Bybit channel/instrument/side mismatch")
                output.extend(self.trade(native, item["i"], item["p"], item["v"], item["S"].lower(),
                    integer(item["T"], minimum=1), received_ts_ms, item,
                    publish_ts_ms=integer(message["ts"], minimum=1),
                    is_block_trade=item.get("BT", False), is_rpi_trade=item.get("RPI", False)))
            return output
        if topic.startswith("orderbook.1000."):
            native = topic.removeprefix("orderbook.1000.")
            if native not in self.symbols:
                return []
            item = message.get("data")
            if not isinstance(item, dict) or item.get("s") != native:
                raise ValueError("Bybit channel/instrument mismatch")
            kind = message.get("type")
            if kind not in {"snapshot", "delta"}:
                raise ValueError("Unknown Bybit book action")
            sequence = integer(item["u"], minimum=1)
            if sequence == 1 and kind != "snapshot":
                raise ValueError("Bybit service reset must provide a snapshot")
            published = integer(message["ts"], minimum=1)
            timestamp = integer(message.get("cts", published), minimum=1)
            return [self.book(native, snapshot=kind == "snapshot", bids=levels(item["b"]), asks=levels(item["a"]),
                sequence=sequence, event_ts_ms=timestamp, received_ts_ms=received_ts_ms, raw=message,
                policy="monotonic", depth=1000, cross_sequence=integer(item["seq"]),
                channel="orderbook.1000", publish_ts_ms=published, aggregation_ms=200,
                excludes_rpi=True, gap_detection_available=False,
                sequence_note="Bounded-stream u is monotonic; consecutiveness is not documented")]
        return []
