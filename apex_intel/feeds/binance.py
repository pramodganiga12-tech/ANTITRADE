"""Binance Spot snapshot-plus-diff capture, with optional v0.2 top-20 mode.

Raw diffs are journaled while the REST snapshot request runs. Reconstruction,
including the mandatory snapshot/range bridge, belongs to OrderBookEngine.
"""
from __future__ import annotations

import asyncio
from contextlib import suppress
import time
from typing import Any
from urllib.parse import quote
from uuid import uuid4

import httpx

from ..models import MarketEvent, Settings, finite_number, now_ms
from .common import Emit, PublicHTTP, StreamingCollector, integer, nonnegative, quality, validate_levels

REST_ORIGIN = "https://data-api.binance.vision"
WS_ORIGIN = "wss://data-stream.binance.vision"


def parse_exchange_info(response: dict, quote_assets: tuple[str, ...] | None = ("USDT", "USDC")) -> list[dict]:
    rows = response.get("symbols")
    if not isinstance(rows, list):
        raise ValueError("Binance exchangeInfo did not return symbols")
    result = []
    for row in rows:
        spot_allowed = row.get("isSpotTradingAllowed") is True or "SPOT" in row.get("permissions", [])
        if row.get("status") != "TRADING" or not spot_allowed:
            continue
        native, base, quote_asset = row.get("symbol"), row.get("baseAsset"), row.get("quoteAsset")
        if not all(isinstance(item, str) and item and len(item) <= 80 for item in (native, base, quote_asset)):
            continue
        if quote_assets is not None and quote_asset not in quote_assets:
            continue
        result.append({"venue": "binance", "native_symbol": native,
                       "symbol": f"{base}/{quote_asset}", "base_asset": base,
                       "quote_asset": quote_asset, "market_type": "spot", "status": "TRADING",
                       "eligible": True, "quantity_unit": "base", "quantity_verified": True,
                       "point_in_time_universe": False})
    return sorted(result, key=lambda item: item["native_symbol"])


async def discover_binance_symbols(client: httpx.AsyncClient | None = None, *,
                                   quote_assets: tuple[str, ...] | None = ("USDT", "USDC"),
                                   stop: asyncio.Event | None = None) -> list[dict]:
    """List currently trading spot pairs. No gain ranking or automatic subscription."""
    response = await PublicHTTP(REST_ORIGIN, client=client, stop=stop).get_json(
        "/api/v3/exchangeInfo", {"showPermissionSets": "false", "permissions": "SPOT", "symbolStatus": "TRADING"})
    return parse_exchange_info(response, quote_assets)


def _validate_candle(values: dict) -> None:
    if values["high"] < max(values["open"], values["close"], values["low"]):
        raise ValueError("Candle high is inconsistent with OHLC")
    if values["low"] > min(values["open"], values["close"], values["high"]):
        raise ValueError("Candle low is inconsistent with OHLC")
    if values["close_ts_ms"] - values["open_ts_ms"] + 1 != values["interval_ms"]:
        raise ValueError("Candle interval does not match its timestamps")


class BinanceCollector(StreamingCollector):
    venue = "binance"

    def __init__(self, settings: Settings):
        super().__init__()
        self.settings = settings
        self.native_symbols = list(dict.fromkeys(settings.binance_symbols))
        if len(self.native_symbols) > settings.max_symbols:
            raise ValueError("Binance symbols exceed the configured resource cap")
        if any(not isinstance(s, str) or not s.isalnum() or len(s) > 80 for s in self.native_symbols):
            raise ValueError("Invalid Binance symbol")
        self.symbols: dict[str, dict] = {}
        self._metadata_at = 0.0
        self._last_trade: dict[str, int] = {}
        self._last_book: dict[str, int] = {}
        self.incremental = getattr(settings, "enable_incremental_books", True)
        self._epoch_id = uuid4().hex
        self._first_depth: dict[str, asyncio.Event] = {}
        self._first_update: dict[str, int] = {}
        self._last_depth: dict[str, int] = {}
        self._bootstrap_task: asyncio.Task | None = None
        self._close_task: asyncio.Task | None = None
        self._socket = None
        self._emit: Emit | None = None
        self._stop: asyncio.Event | None = None
        self._resync_requested = False

    async def prepare(self, emit: Emit, stop: asyncio.Event) -> None:
        self._emit, self._stop = emit, stop
        if not self.native_symbols:
            self.status["symbols"] = []
            return
        if self.symbols and time.monotonic() - self._metadata_at < 3600:
            return
        discovered = await discover_binance_symbols(quote_assets=None, stop=stop)
        by_native = {row["native_symbol"]: row for row in discovered}
        missing = [symbol for symbol in self.native_symbols if symbol not in by_native]
        if missing:
            raise ValueError(f"Binance symbols not verified as active spot markets: {', '.join(missing)}")
        self.symbols = {symbol: by_native[symbol] for symbol in self.native_symbols}
        self.status["symbols"] = [self.symbols[s]["symbol"] for s in self.native_symbols]
        self._metadata_at = time.monotonic()
        timestamp = now_ms()
        await emit(MarketEvent(f"binance:universe:{timestamp}", self.venue, "*", "universe",
                               timestamp, timestamp,
                               {"markets": discovered, "subscribed": self.native_symbols,
                                "observed_ts_ms": timestamp, "historical_universe": False}))

    def websocket_url(self) -> str:
        depth_channel = "depth@100ms" if self.incremental else "depth20"
        streams = [f"{symbol.lower()}@{channel}"
                   for symbol in self.native_symbols for channel in ("aggTrade", depth_channel, "kline_1m")]
        return WS_ORIGIN + "/stream?streams=" + "/".join(quote(s, safe="@_") for s in streams)

    async def subscribe(self, websocket) -> None:
        await self._cancel_bootstrap()
        await self._cancel_close()
        self._socket = websocket
        self._epoch_id = uuid4().hex
        self._resync_requested = False
        self._last_book.clear()
        self._last_depth.clear()
        self._first_update.clear()
        self._first_depth = {native: asyncio.Event() for native in self.native_symbols}
        if self.incremental:
            self._bootstrap_task = asyncio.create_task(self._bootstrap(self._epoch_id))

    async def _cancel_bootstrap(self) -> None:
        if self._bootstrap_task is not None:
            self._bootstrap_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._bootstrap_task
            self._bootstrap_task = None

    async def run(self, emit: Emit, stop: asyncio.Event) -> None:
        try:
            await super().run(emit, stop)
        finally:
            await self._cancel_bootstrap()
            await self._cancel_close()
            self._socket = None

    async def _cancel_close(self) -> None:
        if self._close_task is not None:
            self._close_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await self._close_task
            self._close_task = None

    def request_resync(self, symbol: str = "*") -> None:
        """A runtime checksum/sequence failure invalidates the connection epoch."""
        self._resync_requested = True
        if self._socket is not None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return
            if self._close_task is None or self._close_task.done():
                self._close_task = loop.create_task(self._socket.close(code=1012, reason="Public book resynchronization"))

    async def _bootstrap(self, epoch: str) -> None:
        api = PublicHTTP(REST_ORIGIN, stop=self._stop)
        try:
            async with asyncio.TaskGroup() as group:
                for native in self.native_symbols:
                    group.create_task(self._bootstrap_symbol(native, epoch, api))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if epoch == self._epoch_id and self._emit and not (self._stop and self._stop.is_set()):
                diagnostic = quality(self.venue, "BOOK_BOOTSTRAP_FAILED",
                                     f"Snapshot bootstrap failed: {type(exc).__name__}: {str(exc)[:250]}")
                diagnostic.payload.update({"channel": "book", "resync_required": True, "epoch_id": epoch})
                await self._emit(diagnostic)
                self.request_resync()

    async def _bootstrap_symbol(self, native: str, epoch: str, api: PublicHTTP) -> None:
        # Waiting for an actually received diff proves the stream is buffering
        # before the REST request. The common reader continues emitting raw data.
        await asyncio.wait_for(self._first_depth[native].wait(), timeout=30.0)
        limit = int(getattr(self.settings, "orderbook_snapshot_depth", 5_000))
        for _ in range(4):
            response = await api.get_json("/api/v3/depth", {"symbol": native, "limit": limit})
            received = now_ms()
            if epoch != self._epoch_id or self._resync_requested or self.status["state"] != "connected":
                return
            sequence = integer(response["lastUpdateId"])
            if sequence < self._first_update[native]:
                continue  # Official bootstrap rule: REST snapshot is behind the first received U.
            event = self.snapshot_event(native, response, received)
            if self._emit:
                await self._emit(event)
            return
        raise ConnectionError("Binance REST snapshot did not catch up with the buffered stream")

    def snapshot_event(self, native: str, response: dict, received_ts_ms: int) -> MarketEvent:
        """Normalize the real REST response; never invent its exchange timestamp."""
        sequence = integer(response["lastUpdateId"])
        metadata = self.symbols[native]
        payload = {"bids": response["bids"], "asks": response["asks"], "sequence": sequence,
                   "action": "snapshot", "sequence_policy": "range", "epoch_id": self._epoch_id,
                   "snapshot_depth_limit": int(getattr(self.settings, "orderbook_snapshot_depth", 5_000)),
                   "snapshot_complete": False, "depth_scope": "bounded_rest_snapshot_plus_diff",
                   "quantity_multiplier": "1", "quantity_verified": True, "quantity_conversion": "base",
                   "native_symbol": native, "base_asset": metadata.get("base_asset"),
                   "quote_asset": metadata.get("quote_asset"), "market_type": "spot",
                   "event_time_verified": False, "timestamp_source": "receive_only",
                   "exchange_timestamp_available": False, "checksum_available": False,
                   "bootstrap_requires_bridge": True, "raw": response}
        return MarketEvent(f"binance:snapshot:{native}:{self._epoch_id}:{sequence}", self.venue,
                           metadata["symbol"], "book_snapshot", received_ts_ms, received_ts_ms, payload)

    def parse_message(self, message: dict, received_ts_ms: int) -> list[MarketEvent]:
        if self._resync_requested:
            raise ConnectionError("Binance book resynchronization requested")
        if "code" in message:
            raise ValueError(f"Binance stream error: {message.get('code')} {message.get('msg', '')}")
        stream, data = message.get("stream", ""), message.get("data", message)
        if not isinstance(data, dict):
            raise ValueError("Malformed combined stream payload")
        if data.get("e") == "serverShutdown":
            raise ConnectionError("Binance announced a server shutdown; reconnecting")
        native = data.get("s") or stream.split("@", 1)[0].upper()
        if native not in self.symbols:
            return []
        symbol = self.symbols[native]["symbol"]
        events = []
        if data.get("e") == "aggTrade":
            trade_id = integer(data["a"])
            previous = self._last_trade.get(native)
            if previous is not None and trade_id <= previous:
                return []
            price, quantity = finite_number(data["p"], positive=True), finite_number(data["q"], positive=True)
            if not isinstance(data["m"], bool):
                raise ValueError("Buyer-maker flag is not boolean")
            stamp = integer(data["T"], minimum=1)
            if previous is not None and trade_id != previous + 1:
                diagnostic = quality(self.venue, "TRADE_SEQUENCE_GAP",
                    f"Aggregate trade IDs jumped from {previous} to {trade_id}; rolling trade evidence reset",
                    symbol=symbol, timestamp=received_ts_ms)
                diagnostic.payload.update({"channel": "trades", "resync_required": False})
                events.append(diagnostic)
            payload = {"price": price, "quantity": quantity,
                       "quote_quantity": finite_number(price * quantity, positive=True),
                       "side": "sell" if data["m"] else "buy", "trade_id": str(trade_id),
                       "quantity_verified": True, "side_verified": True,
                       "event_time_verified": True, "publish_ts_ms": integer(data["E"], minimum=1),
                       "aggregation": "single_taker_order", "raw": data}
            events.append(MarketEvent(f"binance:trade:{native}:{trade_id}", self.venue, symbol,
                                      "trade", stamp, received_ts_ms, payload))
            self._last_trade[native] = trade_id
        elif data.get("e") == "depthUpdate" and self.incremental:
            first, sequence = integer(data["U"]), integer(data["u"])
            if first > sequence:
                raise ValueError("Binance first update ID exceeds final update ID")
            previous = self._last_depth.get(native)
            if previous is not None and first > previous + 1:
                self.request_resync(symbol)
                diagnostic = quality(self.venue, "BOOK_SEQUENCE_GAP", "Binance diff stream missed an update range",
                                     symbol=symbol, timestamp=received_ts_ms)
                diagnostic.payload.update({"channel": "book", "resync_required": True,
                                           "epoch_id": self._epoch_id})
                # Preserve the offending raw frame too: the journal explains the gap.
                events.append(diagnostic)
            if native not in self._first_update:
                self._first_update[native] = first
                self._first_depth.setdefault(native, asyncio.Event()).set()
            self._last_depth[native] = max(previous or 0, sequence)
            metadata = self.symbols[native]
            stamp = integer(data["E"], minimum=1)
            payload = {"bids": data["b"], "asks": data["a"], "first_sequence": first, "sequence": sequence,
                       "action": "update", "sequence_policy": "range", "epoch_id": self._epoch_id,
                       "quantity_multiplier": "1", "quantity_verified": True, "quantity_conversion": "base",
                       "native_symbol": native, "base_asset": metadata.get("base_asset"),
                       "quote_asset": metadata.get("quote_asset"), "market_type": "spot",
                       "event_time_verified": True, "timestamp_source": "exchange_publish",
                       "exchange_timestamp_available": True, "checksum_available": False, "raw": data}
            events.append(MarketEvent(f"binance:delta:{native}:{self._epoch_id}:{first}:{sequence}", self.venue,
                                      symbol, "book_delta", stamp, received_ts_ms, payload))
        elif "lastUpdateId" in data and "bids" in data and "asks" in data and not self.incremental:
            sequence = integer(data["lastUpdateId"])
            previous = self._last_book.get(native)
            if previous is not None and sequence < previous:
                return [quality(self.venue, "BOOK_SEQUENCE_REGRESSION", "Regressive top-20 snapshot rejected",
                                symbol=symbol, timestamp=received_ts_ms)]
            bids = validate_levels(data["bids"], descending=True, limit=20)
            asks = validate_levels(data["asks"], descending=False, limit=20)
            if bids[0][0] >= asks[0][0]:
                raise ValueError("Crossed or locked Binance order book")
            payload = {"bids": bids, "asks": asks, "sequence": sequence,
                       "synchronized": True, "scope": "top_20_snapshot", "sequence_contiguous": False,
                       "quantity_verified": True, "event_time_verified": False,
                       "timestamp_source": "receive_only", "exchange_timestamp_available": False,
                       "latency_ms": None, "raw": data}
            # Same exchange sequence can be reobserved; each receipt refreshes observation freshness.
            events.append(MarketEvent(f"binance:book:{native}:{sequence}:{received_ts_ms}", self.venue,
                                      symbol, "book", received_ts_ms, received_ts_ms, payload))
            self._last_book[native] = sequence
        elif data.get("e") == "kline":
            candle = data["k"]
            if candle.get("x") is not True:
                return []
            if candle.get("i") != "1m":
                raise ValueError("Only configured one-minute candles are accepted")
            payload = {"open_ts_ms": integer(candle["t"], minimum=1),
                       "close_ts_ms": integer(candle["T"], minimum=1),
                       "open": finite_number(candle["o"], positive=True),
                       "high": finite_number(candle["h"], positive=True),
                       "low": finite_number(candle["l"], positive=True),
                       "close": finite_number(candle["c"], positive=True),
                       "volume": nonnegative(candle["v"]), "quote_volume": nonnegative(candle["q"]),
                       "interval_ms": 60_000, "closed": True, "event_time_verified": True,
                       "quantity_verified": True, "raw": data}
            _validate_candle(payload)
            stamp = integer(data["E"], minimum=1)
            if stamp < payload["close_ts_ms"]:
                raise ValueError("Closed candle was published before its closing time")
            events.append(MarketEvent(f"binance:candle:{native}:1m:{payload['open_ts_ms']}",
                                      self.venue, symbol, "candle", stamp, received_ts_ms, payload))
        return events


async def fetch_binance_candles(native_symbol: str, canonical_symbol: str, start_ms: int,
                                end_ms: int, *, client: httpx.AsyncClient | None = None,
                                stop: asyncio.Event | None = None, max_candles: int = 100_000) -> list[MarketEvent]:
    """Bounded explicit import, never automatic research or a fabricated as-of history.

    Imported records preserve actual download time as received_ts_ms and source=import.
    This helper makes no claim that those records were available to this system earlier.
    """
    start_ms, end_ms = integer(start_ms, minimum=1), integer(end_ms, minimum=1)
    if end_ms <= start_ms or end_ms - start_ms > max_candles * 60_000:
        raise ValueError("Historical import range exceeds its bound or is reversed")
    if not native_symbol.isalnum() or "/" not in canonical_symbol or max_candles <= 0:
        raise ValueError("Invalid candle import parameters")
    api = PublicHTTP(REST_ORIGIN, client=client, stop=stop)
    cursor, result = start_ms, []
    while cursor < end_ms:
        rows = await api.get_json("/api/v3/klines", {"symbol": native_symbol, "interval": "1m",
                                                   "startTime": cursor, "endTime": end_ms - 1, "limit": 1000})
        received = now_ms()
        if not isinstance(rows, list):
            raise ValueError("Expected historical candle array")
        if not rows:
            break
        previous = cursor - 1
        for row in rows:
            if not isinstance(row, list) or len(row) < 8:
                raise ValueError("Malformed historical candle")
            opened, closed = integer(row[0], minimum=1), integer(row[6], minimum=1)
            if opened <= previous:
                raise ValueError("Historical candles are not strictly chronological")
            previous = opened
            if opened < cursor or closed >= end_ms or closed >= received:
                continue
            payload = {"open_ts_ms": opened, "close_ts_ms": closed,
                       "open": finite_number(row[1], positive=True), "high": finite_number(row[2], positive=True),
                       "low": finite_number(row[3], positive=True), "close": finite_number(row[4], positive=True),
                       "volume": nonnegative(row[5]), "quote_volume": nonnegative(row[7]),
                       "closed": True, "interval_ms": 60_000, "event_time_verified": True,
                       "quantity_verified": True, "availability_note": "Downloaded at received_ts_ms; historical receipt unknown"}
            _validate_candle(payload)
            result.append(MarketEvent(f"binance:archive:candle:{native_symbol}:1m:{opened}", "binance",
                                      canonical_symbol, "candle", closed, received, payload, source="import"))
            if len(result) > max_candles:
                raise ValueError("Historical candle count exceeds configured import bound")
        next_cursor = integer(rows[-1][0], minimum=1) + 60_000
        if next_cursor <= cursor:
            raise ValueError("Historical pagination made no progress")
        cursor = next_cursor
    return result
