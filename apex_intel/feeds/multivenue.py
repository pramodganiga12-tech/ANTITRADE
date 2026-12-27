"""Small shared transport for optional public research feeds.

This module sends public subscriptions and public heartbeats only. A malformed
packet or a reconstruction failure closes the connection: a new session must
start with fresh snapshots before its order books can be used again.
"""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
import json
import random
import re
import time
from uuid import uuid4

from ..models import MarketEvent, finite_number, now_ms
from .common import Emit, StreamingCollector, fingerprint, integer, pause, public_websocket, quality, retry_after


def decimal_text(value, *, positive: bool = False) -> str:
    """Retain decimal identities, rejecting booleans, NaN and negative sizes."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise ValueError("Expected an exact decimal market value")
    text = str(value)
    if len(text) > 100:
        raise ValueError("Market decimal exceeds the representation budget")
    try:
        number = Decimal(text)
    except InvalidOperation as exc:
        raise ValueError("Invalid decimal market value") from exc
    if not number.is_finite() or number < 0 or (positive and number == 0):
        raise ValueError("Market decimal must be finite and in range")
    # Downstream compatibility uses floats; do not admit overflow/underflow.
    converted = finite_number(number, positive=positive)
    if number > 0 and converted == 0:
        raise ValueError("Market decimal is below the supported numeric range")
    return text


def levels(rows, *, columns: int = 2) -> list[list[str]]:
    if not isinstance(rows, list) or len(rows) > 100_000:
        raise ValueError("Invalid or excessive order-book levels")
    output = []
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) != columns:
            raise ValueError("Invalid order-book level schema")
        output.append([decimal_text(row[0], positive=True), decimal_text(row[1])])
    return output


def iso_timestamp_ms(value: str) -> int:
    if not isinstance(value, str) or len(value) > 40:
        raise ValueError("Expected an ISO exchange timestamp")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("Exchange timestamp must contain its UTC offset")
    delta = parsed.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return integer(delta.days * 86_400_000 + delta.seconds * 1_000 + delta.microseconds // 1_000,
                   minimum=1)


def spot_market(venue: str, native: str, base: str, quote: str, *, active: bool,
                status: str, reasons: list[str] | None = None) -> dict:
    reasons = list(reasons or [])
    if not all(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9._-]{1,80}", value)
               for value in (native, base, quote)):
        reasons.append("Instrument identities are missing or malformed")
    if not active:
        reasons.append("Instrument is not fully operational spot trading")
    return {"venue": venue, "native_symbol": native, "symbol": f"{base}/{quote}",
            "base_asset": base, "quote_asset": quote, "market_type": "spot", "status": status,
            "eligible": not reasons, "ineligibility_reasons": reasons,
            "quantity_unit": "base", "quantity_verified": not reasons,
            "point_in_time_universe": False}


class PublicVenueCollector(StreamingCollector):
    """Metadata-gated, bounded, reconnectable public data collection."""

    def __init__(self, settings, native_symbols):
        super().__init__()
        self.settings = settings
        self.native_symbols = list(dict.fromkeys(native_symbols))
        if len(self.native_symbols) > settings.max_symbols:
            raise ValueError(f"{self.venue} symbols exceed max_symbols")
        if any(not isinstance(s, str) or not re.fullmatch(r"[A-Z0-9._-]{1,80}", s)
               for s in self.native_symbols):
            raise ValueError("Explicit native instrument symbols are required")
        self.symbols: dict[str, dict] = {}
        self.epoch_id = uuid4().hex
        self._book_epochs: dict[str, str] = {}
        self._metadata_at = 0.0
        self._websocket = None
        self._resync_requested = False
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._last_trade: dict[str, int] = {}
        self._last_trade_session: dict[str, str] = {}
        self._last_trade_event: dict[str, str] = {}

    async def discover(self, stop: asyncio.Event) -> list[dict]:
        raise NotImplementedError

    async def prepare(self, emit: Emit, stop: asyncio.Event) -> None:
        if not self.native_symbols:
            self.status["symbols"] = []
            return
        if self.symbols and time.monotonic() - self._metadata_at < 3600:
            return
        rows = await self.discover(stop)
        markets = {row["native_symbol"]: row for row in rows}
        missing = [s for s in self.native_symbols if not markets.get(s, {}).get("eligible")]
        if missing:
            raise ValueError(f"{self.venue} metadata cannot verify configured markets: {missing}")
        self.symbols = {s: markets[s] for s in self.native_symbols}
        self.status["symbols"] = [self.symbols[s]["symbol"] for s in self.native_symbols]
        self._metadata_at = time.monotonic()
        timestamp = now_ms()
        await emit(MarketEvent(f"{self.venue}:universe:{timestamp}", self.venue, "*", "universe",
                               timestamp, timestamp, {"markets": rows, "subscribed": self.native_symbols,
                               "observed_ts_ms": timestamp, "historical_universe": False}))

    def new_session(self, websocket) -> None:
        self._websocket = websocket
        self.epoch_id = uuid4().hex
        self._book_epochs.clear()
        self._resync_requested = False
        # Keep the trade high-water marks across sockets so missed receipts
        # remain auditable. A trade gap resets flow, not the independent book
        # chain: reconnecting a book cannot recover already missed trades.

    def request_resync(self, symbol: str) -> None:
        canonical = {row["symbol"] for row in self.symbols.values()}
        if symbol != "*" and symbol not in canonical and symbol not in self.native_symbols:
            return
        # The receive loop observes this within one second and closes its own
        # context safely. No detached close task can affect a later connection.
        self._resync_requested = True

    async def heartbeat(self, websocket) -> None:
        """Additional provider heartbeat; WebSocket ping/pong is always enabled."""

    async def control_message(self, message: dict, websocket) -> bool:
        return False

    def trade_quality(self, native: str, code: str, message: str, received_ts_ms: int,
                      *, severity: str = "error", **evidence) -> MarketEvent:
        """Trade-only evidence fault/context; never a book resync request."""
        payload = {"code": code, "reason": code, "detail": message[:500], "message": message[:500],
                   "severity": severity, "channel": "trades", "resync_required": False,
                   "flow_reset_required": severity != "info", "book_continuity_affected": False,
                   "native_symbol": native, "connection_epoch_id": self.epoch_id,
                   "live_gate_eligible": False, **evidence}
        identity = f"{self.venue}:quality:trades:{native}:{received_ts_ms}:{fingerprint(payload)}"
        return MarketEvent(identity, self.venue, self.symbols[native]["symbol"], "quality",
                           received_ts_ms, received_ts_ms, payload)

    def _remember_trade(self, identity: str) -> None:
        self._seen[identity] = None
        while len(self._seen) > 20_000:
            self._seen.popitem(last=False)

    def trade(self, native: str, trade_id, price, quantity, side: str, event_ts_ms: int,
              received_ts_ms: int, raw: dict, *, sequence: int | None = None,
              native_quantity_unit: str = "base", publication_ts_ms: int | None = None,
              **extra) -> list[MarketEvent]:
        if native not in self.symbols:
            return []
        if side not in {"buy", "sell"} or not isinstance(trade_id, (str, int)) or isinstance(trade_id, bool):
            raise ValueError("Unverified trade identity or aggressor side")
        if not str(trade_id) or len(str(trade_id)) > 160:
            raise ValueError("Invalid trade identity")
        p = Decimal(decimal_text(price, positive=True))
        q_native = Decimal(decimal_text(quantity, positive=True))
        if native_quantity_unit not in {"base", "quote_notional"}:
            raise ValueError("Unsupported native trade quantity unit")
        with localcontext() as context:
            context.prec = 80
            q = q_native / p if native_quantity_unit == "quote_notional" else q_native
            quote = q_native if native_quantity_unit == "quote_notional" else p * q
        qty_float = finite_number(q, positive=True)
        quote_float = finite_number(quote, positive=True)
        timestamp = integer(event_ts_ms, minimum=1)
        if sequence is not None:
            sequence = integer(sequence)
        if publication_ts_ms is not None:
            publication_ts_ms = integer(publication_ts_ms, minimum=timestamp)
        identity = f"{self.venue}:trade:{native}:{trade_id}"
        if identity in self._seen:
            return []
        prior = self._last_trade.get(native)
        prior_session = self._last_trade_session.get(native)
        previous_ids = [self._last_trade_event[native]] if native in self._last_trade_event else []
        payload = {"price": float(p), "quantity": qty_float, "quote_quantity": quote_float,
                   "price_decimal": str(p), "quantity_decimal": str(q),
                   "quote_quantity_decimal": str(quote), "native_quantity": str(q_native),
                   "native_quantity_unit": native_quantity_unit, "quantity_unit": "base",
                   "native_symbol": native, "side": side, "trade_id": str(trade_id),
                   "quantity_verified": True, "side_verified": True, "event_time_verified": True,
                   "base_asset": self.symbols[native]["base_asset"],
                   "quote_asset": self.symbols[native]["quote_asset"],
                   "market_type": self.symbols[native]["market_type"],
                   "connection_epoch_id": self.epoch_id, "trade_sequence": sequence,
                   "sequence_continuity_verified": (sequence is not None and prior is not None
                       and sequence == prior + 1 and prior_session == self.epoch_id),
                   "raw": raw, **extra}
        if publication_ts_ms is not None:
            # Deribit deliberately publishes some Block RFQ prints later with
            # their original sequence and execution timestamp. Preserve them
            # as received context without rewriting the current tape or its
            # high-water mark, and without misclassifying them as live flow.
            event = self.trade_quality(native, "TRADE_DELAYED_PUBLICATION",
                "Provider-delayed public execution retained as audit context; excluded from current trade flow",
                received_ts_ms, severity="info", execution_ts_ms=timestamp,
                publication_ts_ms=publication_ts_ms, observed_trade=payload,
                previous_sequence=prior, source_event_ids=previous_ids,
                availability="known only at this actual receipt; no earlier visibility inferred")
            self._remember_trade(identity)
            return [event]
        if sequence is not None and prior is not None and sequence <= prior:
            # Unknown regressive prints are not silently discarded. They also
            # cannot replace a newer flow baseline or invalidate a valid L2
            # chain. Duplicate IDs were removed above.
            event = self.trade_quality(native, "TRADE_SEQUENCE_REGRESSION",
                f"New trade identity arrived at sequence {sequence} after {prior}; retained outside current flow",
                received_ts_ms, execution_ts_ms=timestamp, observed_trade=payload,
                previous_sequence=prior, observed_sequence=sequence,
                previous_connection_epoch_id=prior_session, source_event_ids=previous_ids,
                cause="unknown; no conclusion about transport loss")
            self._remember_trade(identity)
            return [event]
        events = []
        if sequence is not None and prior is not None and sequence != prior + 1:
            events.append(self.trade_quality(native, "TRADE_SEQUENCE_GAP",
                f"Expected observed trade sequence {prior + 1}; received {sequence}; missing public receipts are not fabricated",
                received_ts_ms, previous_sequence=prior, observed_sequence=sequence,
                missing_sequence_start=prior + 1, missing_sequence_end=sequence - 1,
                missing_count_at_receipt=sequence - prior - 1,
                previous_connection_epoch_id=prior_session,
                across_connections=prior_session is not None and prior_session != self.epoch_id,
                source_event_ids=previous_ids + [identity],
                cause="unknown; transport interruption or deferred provider publication are not distinguished"))
        events.append(MarketEvent(identity, self.venue, self.symbols[native]["symbol"], "trade",
                                  timestamp, received_ts_ms, payload))
        self._remember_trade(identity)
        if sequence is not None:
            self._last_trade[native] = sequence
            self._last_trade_session[native] = self.epoch_id
            self._last_trade_event[native] = identity
        return events

    def book(self, native: str, *, snapshot: bool, bids: list, asks: list, sequence: int,
             event_ts_ms: int, received_ts_ms: int, raw: dict, policy: str,
             depth: int | None, event_time_verified: bool = True, **extra) -> MarketEvent:
        metadata = self.symbols[native]
        if snapshot:
            # Exchange restarts can reset one instrument's sequence while
            # other books on the same socket remain healthy (Bybit u=1).
            self._book_epochs[native] = uuid4().hex
        epoch = self._book_epochs.setdefault(native, self.epoch_id)
        payload = {"bids": bids, "asks": asks, "sequence": sequence,
                   "sequence_policy": policy, "epoch_id": epoch, "connection_epoch_id": self.epoch_id,
                   "action": "snapshot" if snapshot else "update",
                   "snapshot_depth_limit": depth, "snapshot_complete": depth is None,
                   "depth_scope": "full_snapshot" if depth is None else "bounded_snapshot",
                   "quantity_multiplier": "1", "quantity_verified": True, "quantity_unit": "base",
                   "native_symbol": native, "base_asset": metadata["base_asset"],
                   "quote_asset": metadata["quote_asset"], "market_type": metadata["market_type"],
                   "event_time_verified": event_time_verified,
                   "timestamp_source": "exchange" if event_time_verified else "receive_time_only",
                   "checksum_available": False, "raw": raw, **extra}
        kind = "book_snapshot" if snapshot else "book_delta"
        identity = f"{self.venue}:{kind}:{native}:{epoch}:{sequence}:{fingerprint(payload)}"
        return MarketEvent(identity, self.venue, metadata["symbol"], kind,
                           integer(event_ts_ms, minimum=1), received_ts_ms, payload)

    async def run(self, emit: Emit, stop: asyncio.Event) -> None:
        attempt = 0
        while not stop.is_set():
            session_start = time.monotonic()
            try:
                self.status["state"] = "connecting"
                await self.prepare(emit, stop)
                if not self.status["symbols"]:
                    self.status["state"] = "disabled"
                    return
                async with public_websocket(self.websocket_url(), open_timeout=12, close_timeout=3,
                        ping_interval=20, ping_timeout=10, max_size=12_000_000, max_queue=16) as websocket:
                    await self.subscribe(websocket)
                    self.status.update(state="connected", last_error=None)
                    await emit(quality(self.venue, "CONNECTED", "Public stream connected; awaiting fresh books",
                                       severity="info"))
                    last_receive = last_ping = time.monotonic()
                    while not stop.is_set():
                        if self._resync_requested:
                            raise ConnectionError("Fresh public book snapshot required")
                        if time.monotonic() - last_ping >= 20:
                            await self.heartbeat(websocket)
                            last_ping = time.monotonic()
                        try:
                            raw = await asyncio.wait_for(websocket.recv(), timeout=1)
                        except asyncio.TimeoutError:
                            if time.monotonic() - last_receive > 60:
                                raise TimeoutError("No public messages for 60 seconds")
                            continue
                        last_receive = time.monotonic()
                        received = now_ms()
                        self.status["last_message_ts_ms"] = received
                        if raw == "pong":
                            continue
                        try:
                            message = json.loads(raw)
                            if not isinstance(message, dict):
                                raise ValueError("Expected a JSON object")
                            if await self.control_message(message, websocket):
                                continue
                            events = self.parse_message(message, received)
                        except (KeyError, ValueError, TypeError, IndexError, OverflowError) as exc:
                            await emit(quality(self.venue, "MALFORMED_MESSAGE",
                                f"{type(exc).__name__}: {exc}; fresh snapshot required", timestamp=received))
                            raise ValueError("Public packet rejected; restarting snapshot epoch") from exc
                        for event in events:
                            await emit(event)
            except asyncio.CancelledError:
                self.status["state"] = "stopped"
                raise
            except Exception as exc:
                self.status.update(state="disconnected", last_error=f"{type(exc).__name__}: {str(exc)[:350]}")
                self.status["reconnects"] += 1
                await emit(quality(self.venue, "DISCONNECTED", self.status["last_error"]))
                if time.monotonic() - session_start > 60:
                    attempt = 0
                attempt = min(attempt + 1, 7)
                delay = min(60.0, 2 ** attempt) + random.uniform(0, 1)
                response = getattr(exc, "response", None)
                if getattr(response, "status_code", None) in (403, 418, 429, 451):
                    delay = max(delay, retry_after(response.headers.get("Retry-After"), 600))
                if not stop.is_set():
                    await pause(delay, stop)
            finally:
                self._websocket = None
        self.status["state"] = "stopped"
