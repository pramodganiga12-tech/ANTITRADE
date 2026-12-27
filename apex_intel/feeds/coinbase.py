"""Coinbase Exchange public matches and unauthenticated level2_batch books.

The ordinary level2 channel requires authentication. level2_batch is public,
aggregates at 50ms and has no exchange book sequence number. Its local message
counter is explicitly transport-only, never evidence of exchange continuity.
"""
from __future__ import annotations

import asyncio
from decimal import Decimal
import json

import httpx

from .common import PublicHTTP, integer
from .multivenue import PublicVenueCollector, decimal_text, iso_timestamp_ms, levels, spot_market

REST_ORIGIN = "https://api.exchange.coinbase.com"
WS_ORIGIN = "wss://ws-feed.exchange.coinbase.com"


def parse_coinbase_products(response: list) -> list[dict]:
    if not isinstance(response, list):
        raise ValueError("Coinbase public products must be a list")
    rows = []
    for item in response:
        if not isinstance(item, dict):
            raise ValueError("Malformed Coinbase product")
        native, base, quote = item.get("id"), item.get("base_currency"), item.get("quote_currency")
        reasons = [] if native == f"{base}-{quote}" else ["Native identity does not match product metadata"]
        active = item.get("status") == "online" and not any(item.get(flag, False) for flag in
            ("trading_disabled", "cancel_only", "post_only", "limit_only", "auction_mode"))
        rows.append(spot_market("coinbase", native, base, quote, active=active,
                                status=item.get("status"), reasons=reasons))
    return rows


async def discover_coinbase_symbols(client: httpx.AsyncClient | None = None, *,
                                     stop: asyncio.Event | None = None) -> list[dict]:
    response = await PublicHTTP(REST_ORIGIN, client=client, stop=stop).get_json("/products")
    return parse_coinbase_products(response)


class CoinbaseCollector(PublicVenueCollector):
    venue = "coinbase"

    def __init__(self, settings):
        super().__init__(settings, getattr(settings, "coinbase_symbols", ["BTC-USD", "ETH-USD"]))
        self._book_counter: dict[str, int] = {}
        self._heartbeat_gap: dict[str, int] = {}

    async def discover(self, stop):
        return await discover_coinbase_symbols(stop=stop)

    def websocket_url(self) -> str:
        return WS_ORIGIN

    async def subscribe(self, websocket) -> None:
        self.new_session(websocket)
        self._book_counter.clear()
        self._heartbeat_gap.clear()
        await websocket.send(json.dumps({"type": "subscribe", "product_ids": self.native_symbols,
                                         "channels": ["matches", "heartbeat", "level2_batch"]}))

    def parse_message(self, message: dict, received_ts_ms: int) -> list:
        kind = message.get("type")
        if kind == "error":
            raise ValueError(f"Coinbase public subscription error: {str(message)[:250]}")
        native = message.get("product_id")
        if native not in self.symbols:
            return []
        if kind == "last_match":
            # This is a historical initial marker, not a newly observed trade.
            trade_id = integer(message["trade_id"])
            prior = self._last_trade.get(native)
            previous_session = self._last_trade_session.get(native)
            if prior is None:
                self._last_trade[native] = trade_id
                self._last_trade_session[native] = self.epoch_id
            elif trade_id > prior and previous_session != self.epoch_id:
                previous_ids = [self._last_trade_event[native]] if native in self._last_trade_event else []
                event = self.trade_quality(native, "TRADE_SEQUENCE_GAP",
                    f"Subscription marker reports trade {trade_id} after previously observed {prior}; offline executions were not received",
                    received_ts_ms, previous_sequence=prior, reported_last_trade_id=trade_id,
                    missing_sequence_start=prior + 1, missing_sequence_end=trade_id,
                    missing_count_at_receipt=trade_id - prior,
                    previous_connection_epoch_id=previous_session, across_connections=True,
                    observation="historical subscription marker; no execution emitted",
                    cause="unobserved while disconnected; no backfill fabricated",
                    source_event_ids=previous_ids, raw=message)
                self._last_trade[native] = trade_id
                self._last_trade_session[native] = self.epoch_id
                self._last_trade_event[native] = event.event_id
                return [event]
            return []
        if kind == "match":
            maker_side = message.get("side")
            if maker_side not in {"buy", "sell"}:
                raise ValueError("Coinbase maker side is invalid")
            trade_id = integer(message["trade_id"])
            return self.trade(native, trade_id, message["price"], message["size"],
                "sell" if maker_side == "buy" else "buy", iso_timestamp_ms(message["time"]),
                received_ts_ms, message, sequence=trade_id, maker_side=maker_side,
                exchange_message_sequence=integer(message["sequence"]))
        if kind == "heartbeat":
            last = integer(message["last_trade_id"])
            observed = self._last_trade.get(native)
            if observed is not None and last > observed and self._heartbeat_gap.get(native) != last:
                self._heartbeat_gap[native] = last
                return [self.trade_quality(native, "TRADE_SEQUENCE_GAP",
                    f"Heartbeat reports trade {last}; newest locally observed trade is {observed}; matches may be dropped",
                    received_ts_ms, previous_sequence=observed, reported_last_trade_id=last,
                    previous_connection_epoch_id=self._last_trade_session.get(native),
                    source_event_ids=([self._last_trade_event[native]] if native in self._last_trade_event else []),
                    observation="heartbeat without all matching public trade receipts", raw=message,
                    cause="unknown; a heartbeat mismatch does not by itself prove transport loss")]
            return []
        if kind not in {"snapshot", "l2update"}:
            return []
        snapshot = kind == "snapshot"
        if snapshot:
            bids, asks = levels(message["bids"]), levels(message["asks"])
            counter = 0
            timestamp = received_ts_ms
        else:
            changes = message.get("changes")
            if not isinstance(changes, list) or len(changes) > 100_000:
                raise ValueError("Malformed Coinbase book update")
            # A batch may update a level more than once. Apply its last absolute
            # size, while retaining every original operation in raw provenance.
            by_side: dict[str, dict[Decimal, list[str]]] = {"buy": {}, "sell": {}}
            for change in changes:
                if not isinstance(change, list) or len(change) != 3 or change[0] not in by_side:
                    raise ValueError("Malformed Coinbase price-level change")
                price, size = decimal_text(change[1], positive=True), decimal_text(change[2])
                by_side[change[0]][Decimal(price)] = [price, size]
            bids, asks = list(by_side["buy"].values()), list(by_side["sell"].values())
            counter = self._book_counter.get(native, 0) + 1
            timestamp = iso_timestamp_ms(message["time"])
        event = self.book(native, snapshot=snapshot, bids=bids, asks=asks, sequence=counter,
            event_ts_ms=timestamp, received_ts_ms=received_ts_ms, raw=message, policy="transport", depth=None,
            event_time_verified=not snapshot, sequence_origin="local_message_counter",
            exchange_sequence_available=False, gap_detection_available=False,
            channel="level2_batch", aggregation_ms=50)
        self._book_counter[native] = counter
        return [event]
