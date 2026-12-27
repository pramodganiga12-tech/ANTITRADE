"""Unauthenticated OKX spot trades and 400-level, 100ms incremental books."""
from __future__ import annotations

import asyncio
import json

import httpx

from .common import PublicHTTP, integer, quality
from .multivenue import PublicVenueCollector, levels, spot_market

REST_ORIGIN = "https://www.okx.com"
# OKX retires port8443 on 2027-01-11; port443 is already the current public endpoint.
WS_ORIGIN = "wss://ws.okx.com/ws/v5/public"


def parse_okx_instruments(response: dict) -> list[dict]:
    if response.get("code") != "0" or not isinstance(response.get("data"), list):
        raise ValueError("OKX public instrument metadata failed")
    rows = []
    for item in response["data"]:
        if not isinstance(item, dict):
            raise ValueError("Malformed OKX instrument")
        base, quote, native = item.get("baseCcy"), item.get("quoteCcy"), item.get("instId")
        reasons = [] if native == f"{base}-{quote}" else ["Native identity does not match spot metadata"]
        rows.append(spot_market("okx", native, base, quote,
                    active=item.get("instType") == "SPOT" and item.get("state") == "live",
                    status=item.get("state"), reasons=reasons))
    return rows


async def discover_okx_symbols(client: httpx.AsyncClient | None = None, *,
                                stop: asyncio.Event | None = None) -> list[dict]:
    response = await PublicHTTP(REST_ORIGIN, client=client, stop=stop).get_json(
        "/api/v5/public/instruments", {"instType": "SPOT"})
    return parse_okx_instruments(response)


class OKXCollector(PublicVenueCollector):
    venue = "okx"

    def __init__(self, settings):
        super().__init__(settings, getattr(settings, "okx_symbols", ["BTC-USDT", "ETH-USDT"]))

    async def discover(self, stop):
        return await discover_okx_symbols(stop=stop)

    def websocket_url(self) -> str:
        return WS_ORIGIN

    async def subscribe(self, websocket) -> None:
        self.new_session(websocket)
        args = [{"channel": channel, "instId": native} for native in self.native_symbols
                for channel in ("trades", "books")]
        await websocket.send(json.dumps({"op": "subscribe", "args": args}))

    async def heartbeat(self, websocket) -> None:
        await websocket.send("ping")

    def parse_message(self, message: dict, received_ts_ms: int) -> list:
        if message.get("event") == "notice":
            if message.get("code") == "64008":
                self.request_resync("*")
            return [quality(self.venue, "PROVIDER_NOTICE", str(message.get("msg", "Public service notice")),
                            timestamp=received_ts_ms, severity="info")]
        if message.get("event") == "error" or message.get("code", "0") != "0":
            raise ValueError(f"OKX public subscription error: {str(message)[:250]}")
        if "event" in message:
            return []
        arg = message.get("arg", {})
        native, channel = arg.get("instId"), arg.get("channel")
        if native not in self.symbols or channel not in {"trades", "books"}:
            return []
        data = message.get("data")
        if not isinstance(data, list) or len(data) > 2048:
            raise ValueError("Malformed OKX public data batch")
        output = []
        for item in data:
            if not isinstance(item, dict):
                raise ValueError("Malformed OKX public data row")
            if channel == "trades":
                if item.get("instId") != native:
                    raise ValueError("OKX channel/instrument mismatch")
                count = integer(item.get("count", "1"), minimum=1)
                output.extend(self.trade(native, integer(item["tradeId"]), item["px"], item["sz"],
                    item["side"], integer(item["ts"], minimum=1), received_ts_ms, item,
                    aggregation="provider_aggregated", aggregated_trade_count=count))
            else:
                action = message.get("action")
                if action not in {"snapshot", "update"}:
                    raise ValueError("Unknown OKX book action")
                snapshot = action == "snapshot"
                previous = item.get("prevSeqId")
                if snapshot:
                    if previous != -1:
                        raise ValueError("OKX snapshot must start a new sequence chain")
                    previous = None
                else:
                    previous = integer(previous)
                # Current official docs deprecate checksum and fix it to zero.
                # Retain the raw value but never pretend zero verifies the book.
                output.append(self.book(native, snapshot=snapshot, bids=levels(item["bids"], columns=4),
                    asks=levels(item["asks"], columns=4), sequence=integer(item["seqId"]),
                    previous_sequence=previous, event_ts_ms=integer(item["ts"], minimum=1),
                    received_ts_ms=received_ts_ms, raw=message, policy="previous", depth=400,
                    checksum_deprecated=True, channel="books", aggregation_ms=100))
        return output
