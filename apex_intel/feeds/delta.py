"""Current Delta India public channels, with explicit contract-to-base conversion."""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from contextlib import suppress
import json
import time
from uuid import uuid4

import httpx

from ..models import MarketEvent, Settings, finite_number, now_ms
from ..orderbook import decimal_value
from .common import (Emit, PublicHTTP, StreamingCollector, fingerprint, integer,
                     microseconds_to_ms, nonnegative, quality, validate_levels)

REST_ORIGIN = "https://api.india.delta.exchange"
WS_ORIGIN = "wss://public-socket.india.delta.exchange"


def normalize_product(product: dict) -> dict:
    native = product.get("symbol")
    base = (product.get("underlying_asset") or {}).get("symbol")
    quote = (product.get("quoting_asset") or {}).get("symbol")
    unit = product.get("contract_unit_currency")
    reasons = []
    if not all(isinstance(value, str) and value for value in (native, base, quote)):
        reasons.append("Missing instrument identities")
    if product.get("contract_type") != "perpetual_futures":
        reasons.append("Only perpetual futures are supported by this adapter")
    if product.get("state") != "live":
        reasons.append("Product is not live")
    if product.get("trading_status") != "operational":
        reasons.append("Product is not operational")
    if product.get("notional_type") != "vanilla" or product.get("is_quanto") is not False:
        reasons.append("Inverse/quanto/unspecified contract conversion is unsupported")
    if unit != base:
        reasons.append("Contract value is not denominated in its underlying asset")
    try:
        multiplier = finite_number(product.get("contract_value"), positive=True)
        exact_multiplier = str(decimal_value(str(product.get("contract_value")), positive=True))
    except (ValueError, TypeError):
        multiplier = None
        exact_multiplier = None
        reasons.append("Invalid contract value")
    return {"venue": "delta", "native_symbol": native, "symbol": f"{base}/{quote}:PERP",
            "base_asset": base, "quote_asset": quote, "market_type": "perpetual",
            "status": product.get("state"), "trading_status": product.get("trading_status"),
            "eligible": not reasons, "ineligibility_reasons": reasons,
            "quantity_unit": "base", "quantity_verified": not reasons,
            "contract_value": multiplier, "contract_value_decimal": exact_multiplier, "contract_unit_currency": unit,
            "product_id": product.get("id"), "point_in_time_universe": False}


async def discover_delta_products(client: httpx.AsyncClient | None = None, *,
                                  stop: asyncio.Event | None = None) -> list[dict]:
    """Read current live perpetual metadata, retaining reasons for rejected units."""
    api = PublicHTTP(REST_ORIGIN, client=client, stop=stop)
    cursor, seen_cursors, rows = None, set(), {}
    while True:
        params = {"contract_types": "perpetual_futures", "states": "live", "page_size": 100}
        if cursor:
            params["after"] = cursor
        response = await api.get_json("/v2/products", params)
        if response.get("success") is not True or not isinstance(response.get("result"), list):
            raise ValueError("Delta did not return successful public product metadata")
        for product in response["result"]:
            if not isinstance(product, dict):
                raise ValueError("Invalid Delta product metadata row")
            normalized = normalize_product(product)
            if normalized["native_symbol"]:
                rows[normalized["native_symbol"]] = normalized
        cursor = (response.get("meta") or {}).get("after")
        if not cursor:
            return sorted(rows.values(), key=lambda item: item["native_symbol"])
        if not isinstance(cursor, str) or cursor in seen_cursors:
            raise ValueError("Delta product pagination failed to progress")
        seen_cursors.add(cursor)


class DeltaCollector(StreamingCollector):
    venue = "delta"

    def __init__(self, settings: Settings):
        super().__init__()
        self.settings = settings
        self.native_symbols = list(dict.fromkeys(settings.delta_symbols))
        if len(self.native_symbols) > settings.max_symbols:
            raise ValueError("Delta symbols exceed the configured resource cap")
        if any(not isinstance(s, str) or not s.isalnum() or len(s) > 80 for s in self.native_symbols):
            raise ValueError("Only explicit perpetual Delta symbols are accepted")
        self.symbols: dict[str, dict] = {}
        self._metadata_at = 0.0
        self._last_book: dict[str, int] = {}
        self._seen_trades: OrderedDict[str, None] = OrderedDict()
        self._blocked: set[str] = set()
        self._system_blocked = False
        self.incremental = getattr(settings, "enable_incremental_books", True)
        self._epoch_id = uuid4().hex
        self._book_epochs: dict[str, str] = {}
        self._last_l2_sequence: dict[str, int] = {}
        self._socket = None
        self._close_task: asyncio.Task | None = None
        self._resync_requested = False

    async def prepare(self, emit: Emit, stop: asyncio.Event) -> None:
        if not self.native_symbols:
            self.status["symbols"] = []
            return
        if self.symbols and time.monotonic() - self._metadata_at < 3600:
            return
        discovered = await discover_delta_products(stop=stop)
        by_native = {row["native_symbol"]: row for row in discovered}
        unavailable = [s for s in self.native_symbols if s not in by_native or not by_native[s]["eligible"]]
        if unavailable:
            descriptions = [f"{s}: {by_native.get(s, {}).get('ineligibility_reasons', ['metadata unavailable'])}"
                            for s in unavailable]
            raise ValueError("Unverified Delta markets or unit conversion: " + "; ".join(descriptions))
        self.symbols = {symbol: by_native[symbol] for symbol in self.native_symbols}
        self.status["symbols"] = [self.symbols[s]["symbol"] for s in self.native_symbols]
        self._metadata_at = time.monotonic()
        timestamp = now_ms()
        await emit(MarketEvent(f"delta:universe:{timestamp}", self.venue, "*", "universe", timestamp,
                               timestamp, {"markets": discovered, "subscribed": self.native_symbols,
                                           "observed_ts_ms": timestamp, "historical_universe": False}))

    def websocket_url(self) -> str:
        return WS_ORIGIN

    async def subscribe(self, websocket) -> None:
        await self._cancel_close()
        self._socket = websocket
        self._epoch_id = uuid4().hex
        self._book_epochs.clear()
        self._last_l2_sequence.clear()
        self._last_book.clear()
        self._resync_requested = False
        book_channel = "ob_updates" if self.incremental else "ob_l2"
        channels = [{"name": channel, "symbols": self.native_symbols}
                    for channel in ("trades", book_channel, "ticker", "funding_rate")]
        channels.extend([{"name": "system_status"}, {"name": "product_updates"}])
        await websocket.send(json.dumps({"type": "subscribe", "payload": {"channels": channels}}))

    async def _cancel_close(self) -> None:
        if self._close_task is not None:
            self._close_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await self._close_task
            self._close_task = None

    async def run(self, emit: Emit, stop: asyncio.Event) -> None:
        try:
            await super().run(emit, stop)
        finally:
            await self._cancel_close()
            self._socket = None

    def request_resync(self, symbol: str = "*") -> None:
        self._resync_requested = True
        if self._socket is not None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return
            if self._close_task is None or self._close_task.done():
                self._close_task = loop.create_task(self._socket.close(code=1012, reason="Public book resynchronization"))

    def parse_message(self, message: dict, received_ts_ms: int) -> list[MarketEvent]:
        if self._resync_requested:
            raise ConnectionError("Delta book resynchronization requested")
        kind = message.get("type")
        if kind == "ob_updates" and message.get("action") == "error" and self.incremental:
            native = message.get("symbol", message.get("sy"))
            symbol = self.symbols.get(native, {}).get("symbol", "*")
            diagnostic = quality(self.venue, "BOOK_SNAPSHOT_ERROR", str(message.get("msg", "Snapshot failed")),
                                 symbol=symbol, timestamp=received_ts_ms)
            diagnostic.payload.update({"channel": "book", "resync_required": True, "raw": message})
            self.request_resync(symbol)
            return [diagnostic]
        if kind == "error" or message.get("success") is False or message.get("error"):
            raise ValueError(f"Delta stream error: {str(message)[:250]}")
        if kind == "system_status":
            state = message.get("status")
            self._system_blocked = state != "live"
            return [quality(self.venue, "EXCHANGE_STATUS", f"Delta system status: {state}",
                            timestamp=received_ts_ms, severity="error" if self._system_blocked else "info")]
        if kind == "product_updates":
            product = message.get("product") or {}
            native = product.get("symbol")
            if native not in self.symbols:
                return []
            state = product.get("trading_status")
            if state == "operational":
                self._blocked.discard(native)
            else:
                self._blocked.add(native)
            return [quality(self.venue, "PRODUCT_STATUS", f"Delta trading status: {state}",
                            symbol=self.symbols[native]["symbol"], timestamp=received_ts_ms,
                            severity="info" if state == "operational" else "error")]
        if self._system_blocked:
            return []
        if kind == "ticker":
            return self._parse_tickers(message, received_ts_ms)
        native = message.get("sy")
        if native not in self.symbols or native in self._blocked:
            return []
        metadata = self.symbols[native]
        if not metadata.get("quantity_verified"):
            return [quality(self.venue, "UNVERIFIED_QUANTITY", "Contract units are not verified; payload excluded",
                            symbol=metadata["symbol"], timestamp=received_ts_ms)]
        symbol, multiplier = metadata["symbol"], metadata["contract_value"]
        if kind == "trades":
            stamp = microseconds_to_ms(message["t"])
            price = finite_number(message["p"], positive=True)
            contracts = finite_number(message["s"], positive=True)
            quantity = finite_number(contracts * multiplier, positive=True)
            side = {"m": "sell", "t": "buy"}.get(message.get("r"), "unknown")
            identity = fingerprint(message)
            if identity in self._seen_trades:
                return []
            self._seen_trades[identity] = None
            if len(self._seen_trades) > 20_000:
                self._seen_trades.popitem(last=False)
            payload = {"price": price, "quantity": quantity, "quantity_contracts": contracts,
                       "quote_quantity": finite_number(quantity * price, positive=True),
                       "side": side, "side_verified": side != "unknown", "trade_id": None,
                       "quantity_verified": True, "contract_value": multiplier,
                       "event_time_verified": True, "exchange_trade_ts_us": integer(message["t"], minimum=1),
                       "publish_ts_ms": microseconds_to_ms(message["ts"]),
                       "deduplication": "payload_fingerprint_not_exchange_trade_id", "raw": message}
            event = MarketEvent(f"delta:trade:{native}:{identity}", self.venue, symbol,
                                "trade", stamp, received_ts_ms, payload)
            if side == "unknown":
                return [quality(self.venue, "UNKNOWN_TRADE_SIDE", "Unknown buyer role; directional flow excluded",
                                symbol=symbol, timestamp=received_ts_ms), event]
            return [event]
        if kind == "ob_updates" and self.incremental:
            action = message.get("action")
            if action not in {"snapshot", "update"}:
                raise ValueError("Unknown Delta incremental book action")
            sequence = integer(message["seq"])
            previous = self._last_l2_sequence.get(native)
            events = []
            if action == "snapshot":
                # An unsolicited fresh snapshot is a new per-instrument epoch.
                self._book_epochs[native] = uuid4().hex if previous is not None else self._epoch_id
            elif previous is None or sequence != previous + 1:
                diagnostic = quality(self.venue, "BOOK_SEQUENCE_GAP", "Delta incremental sequence must increase by one",
                                     symbol=symbol, timestamp=received_ts_ms)
                diagnostic.payload.update({"channel": "book", "resync_required": True,
                                           "epoch_id": self._book_epochs.get(native, self._epoch_id)})
                events.append(diagnostic)
                self.request_resync(symbol)
            epoch = self._book_epochs.get(native, self._epoch_id)
            stamp = microseconds_to_ms(message["ts"])
            payload = {"bids": message["b"], "asks": message["a"], "sequence": sequence,
                       "action": action, "sequence_policy": "next", "epoch_id": epoch,
                       "snapshot_depth_limit": None, "snapshot_complete": True, "depth_scope": "full_snapshot",
                       "quantity_multiplier": metadata.get("contract_value_decimal") or str(multiplier),
                       "quantity_conversion": "base", "quantity_verified": True, "native_symbol": native,
                       "base_asset": metadata.get("base_asset"), "quote_asset": metadata.get("quote_asset"),
                       "market_type": "perpetual", "contract_value": multiplier,
                       "checksum": message.get("cs"), "checksum_scheme": "delta_crc32", "checksum_available": True,
                       "event_time_verified": True, "timestamp_source": "exchange_publish",
                       "exchange_timestamp_available": True, "raw": message}
            self._last_l2_sequence[native] = sequence
            events.append(MarketEvent(f"delta:{action}:{native}:{epoch}:{sequence}", self.venue, symbol,
                                      "book_snapshot" if action == "snapshot" else "book_delta",
                                      stamp, received_ts_ms, payload))
            return events
        if kind == "ob_l2" and not self.incremental:
            publish_us = integer(message["ts"], minimum=1)
            previous = self._last_book.get(native)
            if previous is not None and publish_us < previous:
                return [quality(self.venue, "BOOK_TIMESTAMP_REGRESSION", "Regressive Delta snapshot rejected",
                                symbol=symbol, timestamp=received_ts_ms)]
            bids = validate_levels(message["b"], descending=True, multiplier=multiplier, limit=15)
            asks = validate_levels(message["a"], descending=False, multiplier=multiplier, limit=15)
            if bids[0][0] >= asks[0][0]:
                raise ValueError("Crossed or locked Delta order book")
            last_update = microseconds_to_ms(message["lts"])
            published = microseconds_to_ms(publish_us)
            clock_skew_ms = max(0, last_update - published)
            if clock_skew_ms > self.settings.max_clock_skew_ms:
                raise ValueError("Delta order-book update/publish clock skew exceeds configured tolerance")
            payload = {"bids": bids, "asks": asks, "sequence": None,
                       "synchronized": True, "scope": "top_15_snapshot", "sequence_contiguous": False,
                       "quantity_verified": True, "contract_value": multiplier,
                       "event_time_verified": True, "timestamp_source": "exchange_publish",
                       "exchange_timestamp_available": True, "last_book_update_ts_ms": last_update,
                       "book_clock_skew_ms": clock_skew_ms,
                       "raw": message}
            self._last_book[native] = publish_us
            return [MarketEvent(f"delta:book:{native}:{publish_us}", self.venue, symbol,
                                "book", published, received_ts_ms, payload)]
        if kind == "funding_rate":
            stamp = microseconds_to_ms(message["ts"])
            # The compact API sample does not establish percent-vs-fraction semantics.
            # Retain the exact native rate; never convert it into a fake calibrated metric.
            payload = {"channel": "funding_rate", "funding_rate_native": finite_number(message["fr"]),
                       "funding_rate_unit": "exchange_native_unverified",
                       "funding_rate_unit_verified": False,
                       "funding_interval_seconds": integer(message["fi"], minimum=1),
                       "next_funding_ts_ms": microseconds_to_ms(message["nfr"]),
                       "event_time_verified": True, "raw": message}
            return [MarketEvent(f"delta:funding:{native}:{message['ts']}", self.venue, symbol,
                                "ticker", stamp, received_ts_ms, payload)]
        return []

    def _parse_tickers(self, message: dict, received_ts_ms: int) -> list[MarketEvent]:
        rows = message.get("d")
        if not isinstance(rows, list):
            raise ValueError("Malformed compact Delta ticker array")
        stamp = microseconds_to_ms(message["ts"])
        result = []
        for row in rows:
            native = row.get("s")
            if native not in self.symbols or native in self._blocked:
                continue
            metadata = self.symbols[native]
            if not metadata.get("quantity_verified"):
                result.append(quality(self.venue, "UNVERIFIED_QUANTITY", "Ticker units unavailable",
                                      symbol=metadata["symbol"], timestamp=received_ts_ms))
                continue
            mark = finite_number(row["m"], positive=True)
            payload = {"channel": "ticker", "mark_price": mark, "event_time_verified": True,
                       "quantity_verified": True, "raw": row}
            oi = row.get("oi")
            if isinstance(oi, list) and oi and oi[0] is not None:
                contracts = nonnegative(oi[0])
                payload.update({"open_interest_contracts": contracts,
                                "open_interest_base": finite_number(contracts * metadata["contract_value"]),
                                "open_interest_unit": "base",
                                "open_interest": finite_number(contracts * metadata["contract_value"])})
                payload["open_interest_quote"] = finite_number(payload["open_interest"] * mark)
            if message.get("sy") == native and message.get("sp") is not None:
                payload["index_price"] = finite_number(message["sp"], positive=True)
                payload["basis_bps"] = (mark / payload["index_price"] - 1) * 10_000
            if isinstance(row.get("to"), list) and len(row["to"]) > 1 and row["to"][1] is not None:
                payload["turnover_24h_usd"] = nonnegative(row["to"][1])
            result.append(MarketEvent(f"delta:ticker:{native}:{message['ts']}", self.venue,
                                      metadata["symbol"], "ticker", stamp, received_ts_ms, payload))
        return result
