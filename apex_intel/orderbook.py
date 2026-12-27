"""Bounded, deterministic reconstruction of journaled public L2 events.

Native decimal spellings are retained for exchange checksums.  Float conversion
is confined to the small compatibility projection consumed by the v0.2 engines.
The engine performs no I/O and never replaces an exchange timestamp with now().
"""
from __future__ import annotations

from dataclasses import dataclass, field
from bisect import bisect_right
from decimal import Decimal, InvalidOperation, localcontext
import math
import re
from typing import Any
import zlib

from .models import MarketEvent, Settings

_DECIMAL_TEXT = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


def price_band_edges(best_bid: Decimal, best_ask: Decimal, widths: tuple[int, ...]) -> tuple[Decimal, dict]:
    """Exact finite-decimal midpoint and price edges for accepted native prices.

    Inputs accepted by decimal_value have at most 96 characters and adjusted
    exponents within +/-96. Their sum, division by two and multiplication by a
    four-decimal-place bps factor need fewer than 300 significant digits. Using
    384 here keeps membership comparisons independent of ambient precision;
    dividing a price by mid and rounding its distance must never decide whether
    a boundary-adjacent level belongs to a band.
    """
    if any(type(width) is not int or not 1 <= width <= 10_000 for width in widths):
        raise ValueError("Measurement distance must be 1..10000 basis points")
    best_bid = decimal_value(best_bid, positive=True)
    best_ask = decimal_value(best_ask, positive=True)
    with localcontext() as context:
        context.prec = 384
        mid = (best_bid + best_ask) / 2
        edges = {width: (mid * (1 - Decimal(width) / 10_000), mid * (1 + Decimal(width) / 10_000))
                 for width in widths}
    return mid, edges


class BookError(ValueError):
    def __init__(self, code: str, detail: str):
        super().__init__(detail)
        self.code = code


def decimal_value(value: Any, *, positive: bool = False) -> Decimal:
    """Parse finite bounded decimals without using a float as a price identity."""
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise BookError("BOOK_INVALID_LEVEL", "Prices and sizes require exact decimal strings")
    text = str(value)
    if not text or len(text) > 96 or _DECIMAL_TEXT.fullmatch(text) is None:
        raise BookError("BOOK_INVALID_LEVEL", "Invalid or oversized decimal representation")
    try:
        number = Decimal(text)
    except InvalidOperation as exc:
        raise BookError("BOOK_INVALID_LEVEL", "Invalid decimal representation") from exc
    if not number.is_finite() or number < 0 or (positive and number <= 0):
        raise BookError("BOOK_INVALID_LEVEL", "Prices must be positive and sizes nonnegative")
    if number and abs(number.adjusted()) > 96:
        raise BookError("BOOK_INVALID_LEVEL", "Decimal exponent exceeds the supported numeric range")
    return number


def _sequence(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise BookError("BOOK_INVALID_SEQUENCE", "Sequence must be a nonnegative exact integer")
    if isinstance(value, str) and (not value.isascii() or not value.isdigit() or len(value) > 40):
        raise BookError("BOOK_INVALID_SEQUENCE", "Invalid sequence representation")
    result = int(value)
    if result < 0:
        raise BookError("BOOK_INVALID_SEQUENCE", "Sequence must be nonnegative")
    return result


@dataclass(frozen=True, slots=True)
class _Level:
    price_text: str
    quantity_text: str
    quantity: Decimal


def _read_levels(rows: Any, *, snapshot: bool, descending: bool, cap: int) -> dict[Decimal, _Level]:
    if not isinstance(rows, list) or len(rows) > cap:
        raise BookError("BOOK_RESOURCE_LIMIT", "Level array is missing or exceeds the configured cap")
    result: dict[Decimal, _Level] = {}
    last = None
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) != 2:
            raise BookError("BOOK_INVALID_LEVEL", "Every level must contain exactly price and size")
        price = decimal_value(row[0], positive=True)
        quantity = decimal_value(row[1])
        if price in result:
            raise BookError("BOOK_INVALID_LEVEL", "Duplicate decimal price in one message")
        if snapshot and (quantity == 0 or (last is not None and
                ((descending and price >= last) or (not descending and price <= last)))):
            raise BookError("BOOK_INVALID_LEVEL", "Snapshot levels must be nonzero and strictly sorted")
        result[price] = _Level(str(row[0]), str(row[1]), quantity)
        last = price
    return result


def calculate_checksum(bids: list[list[str]], asks: list[list[str]], scheme: str) -> int:
    """Return the protocol CRC32 of already sorted, native-unit string levels."""
    if scheme == "delta_crc32":
        text = ",".join(f"{p}:{q}" for p, q in asks[:10]) + "|" + ",".join(
            f"{p}:{q}" for p, q in bids[:10])
        return zlib.crc32(text.encode("utf-8")) & 0xFFFFFFFF
    if scheme == "okx_crc32":
        # Retained for explicitly supplied historical records. Current OKX books
        # publishes a deprecated zero checksum, which its adapter must omit.
        parts = []
        for index in range(max(min(25, len(bids)), min(25, len(asks)))):
            if index < len(bids[:25]):
                parts.extend(bids[index])
            if index < len(asks[:25]):
                parts.extend(asks[index])
        number = zlib.crc32(":".join(parts).encode("utf-8")) & 0xFFFFFFFF
        return number if number < 2**31 else number - 2**32
    raise BookError("BOOK_CHECKSUM_UNSUPPORTED", "Unknown declared checksum scheme")


@dataclass(slots=True)
class _Book:
    venue: str
    symbol: str
    epoch_id: str
    source: str
    bids: dict[Decimal, _Level] = field(default_factory=dict)
    asks: dict[Decimal, _Level] = field(default_factory=dict)
    bid_prices: tuple[Decimal, ...] = ()
    ask_prices: tuple[Decimal, ...] = ()
    pending: list[MarketEvent] = field(default_factory=list)
    pending_rows: int = 0
    status: str = "awaiting_snapshot"
    sequence: int | None = None
    policy: str = ""
    snapshot_event_id: str | None = None
    current_event_id: str | None = None
    last_delta_event_id: str | None = None
    snapshot_sequence: int | None = None
    snapshot_received_ts_ms: int | None = None
    last_received_ts_ms: int | None = None
    last_event_ts_ms: int | None = None
    multiplier: Decimal = Decimal(1)
    conversion: str = "base"
    metadata: dict = field(default_factory=dict)
    complete: bool = False
    initial_bid_boundary: Decimal | None = None
    initial_ask_boundary: Decimal | None = None
    bid_boundary_unbounded: bool = False
    ask_boundary_unbounded: bool = False
    snapshot_depth_limit: int | None = None
    initial_bid_count: int = 0
    initial_ask_count: int = 0
    updates_applied: int = 0
    analysis_sequence: int = 0
    checksum_verified: bool | None = None
    checksum_scheme: str | None = None
    last_error: str | None = None
    event_time_verified: bool = False
    resync_required: bool = False
    last_change: dict = field(default_factory=dict)


class OrderBookEngine:
    """Reconstruct public native books; emit only verified compatibility views.

    Journal the raw event *before* calling on_event. On returned quality events
    with resync_required=True, the runtime requests a fresh collector connection.
    This engine is equally usable in isolated historical replay or fixtures.
    """

    def __init__(self, settings: Settings):
        self.settings = settings
        self.max_levels = int(getattr(settings, "orderbook_max_levels_per_side", 10_000))
        self.max_pending = int(getattr(settings, "orderbook_max_buffered_deltas", 2_000))
        self.projection_depth = int(getattr(settings, "orderbook_projection_depth", 20))
        self.max_books = int(settings.max_symbols)
        if min(self.max_levels, self.max_pending, self.projection_depth, self.max_books) <= 0:
            raise ValueError("Order-book resource caps must be positive")
        self._books: dict[tuple[str, str], _Book] = {}
        self._retired_epochs: dict[tuple[str, str], list[str]] = {}

    def forget(self, venue: str, symbol: str) -> None:
        self._books.pop((venue, symbol), None)
        self._retired_epochs.pop((venue, symbol), None)

    def on_event(self, event: MarketEvent) -> list[MarketEvent]:
        if event.kind == "quality":
            code = event.payload.get("code", event.payload.get("reason", ""))
            if (event.payload.get("channel") == "trades" and event.payload.get("resync_required") is False
                    and code in {"TRADE_SEQUENCE_GAP", "TRADE_SEQUENCE_REGRESSION", "TRADE_DELAYED_PUBLICATION"}):
                # A trade-publication fault resets flow consumers, but does not
                # break an independently verified public order-book chain.
                return []
            reset = event.payload.get("severity") != "info" or code == "CONNECTED"
            result = []
            if reset:
                for key, book in list(self._books.items()):
                    if key[0] == event.venue and event.symbol in {"*", key[1]} and book.source == event.source:
                        self._invalidate(book, str(code))
                        if code != "CONNECTED":
                            result.append(MarketEvent(f"{event.event_id}:book_reset:{key[1]}", book.venue,
                                book.symbol, "quality", event.event_ts_ms, event.received_ts_ms,
                                {"code": "BOOK_INVALIDATED", "reason": "BOOK_INVALIDATED", "severity": "error",
                                 "channel": "book", "detail": f"Book invalidated by {code}",
                                 "resync_required": True, "source_event_ids": [event.event_id],
                                 "epoch_id": book.epoch_id}, source=book.source))
            return result
        if event.kind not in {"book_snapshot", "book_delta"}:
            return []
        key = event.venue, event.symbol
        book = self._books.get(key)
        try:
            epoch = event.payload.get("epoch_id")
            if not isinstance(epoch, str) or not epoch or len(epoch) > 160:
                raise BookError("BOOK_INVALID_EPOCH", "A bounded connection epoch_id is required")
            if book is not None and book.source != event.source:
                raise BookError("BOOK_PROVENANCE_MISMATCH", "One reconstruction instance cannot mix source provenance")
            if book is not None and book.last_received_ts_ms is not None and event.received_ts_ms < book.last_received_ts_ms:
                raise BookError("BOOK_RECEIPT_REGRESSION", "Raw journal receipts must be processed chronologically")
            if book is None:
                if len(self._books) >= self.max_books:
                    raise BookError("BOOK_RESOURCE_LIMIT", "Tracked books exceed the global symbol cap")
                book = self._books[key] = _Book(*key, epoch, event.source)
            elif book.epoch_id != epoch:
                retired = self._retired_epochs.setdefault(key, [])
                if epoch in retired:
                    raise BookError("BOOK_STALE_EPOCH", "A retired connection epoch cannot replace the current book")
                retired.append(book.epoch_id)
                del retired[:-8]
                book = self._books[key] = _Book(*key, epoch, event.source)
            if event.kind == "book_snapshot":
                return self._snapshot(book, event)
            if not book.snapshot_event_id:
                if book.resync_required:
                    return []  # Failed epochs require a fresh snapshot; never repair with a delta.
                self._buffer(book, event)
                return []
            changed = self._update(book, event)
            return [self._projection(book, event)] if changed else []
        except (BookError, ArithmeticError) as exc:
            code = exc.code if isinstance(exc, BookError) else "BOOK_NUMERIC_ERROR"
            if book is not None:
                self._invalidate(book, code)
            return [self._quality(event, code, str(exc))]

    def _buffer(self, book: _Book, event: MarketEvent) -> None:
        # Validate before retaining, including sequence syntax and message size.
        self._policy(event.payload)
        bids = _read_levels(event.payload.get("bids"), snapshot=False, descending=True, cap=self.max_levels)
        asks = _read_levels(event.payload.get("asks"), snapshot=False, descending=False, cap=self.max_levels)
        count = len(bids) + len(asks)
        if len(book.pending) >= self.max_pending or book.pending_rows + count > self.max_levels * 4:
            raise BookError("BOOK_BOOTSTRAP_OVERFLOW", "Pre-snapshot buffer exceeded its event or level cap")
        book.pending.append(event)
        book.pending_rows += count
        book.last_received_ts_ms = event.received_ts_ms
        book.last_event_ts_ms = event.event_ts_ms

    @staticmethod
    def _policy(payload: dict) -> str:
        policy = payload.get("sequence_policy")
        if policy not in {"range", "next", "previous", "monotonic", "transport"}:
            raise BookError("BOOK_INVALID_SEQUENCE", "A recognized sequence policy is required")
        if policy != "transport":
            _sequence(payload.get("sequence"))
        if policy == "range" and payload.get("action") != "snapshot":
            first, last = _sequence(payload.get("first_sequence")), _sequence(payload.get("sequence"))
            if first > last:
                raise BookError("BOOK_INVALID_SEQUENCE", "First update ID exceeds final update ID")
        return policy

    def _snapshot(self, book: _Book, event: MarketEvent) -> list[MarketEvent]:
        payload = event.payload
        if payload.get("action", "snapshot") != "snapshot":
            raise BookError("BOOK_INVALID_ACTION", "book_snapshot must declare snapshot action")
        policy = self._policy(dict(payload, action="snapshot"))
        bids = _read_levels(payload.get("bids"), snapshot=True, descending=True, cap=self.max_levels)
        asks = _read_levels(payload.get("asks"), snapshot=True, descending=False, cap=self.max_levels)
        sequence = None if policy == "transport" else _sequence(payload.get("sequence"))
        if book.snapshot_event_id and book.sequence is not None and sequence is not None:
            # A new exchange snapshot starts a new epoch. Same-epoch regression
            # usually indicates delayed data incorrectly reused after reconnect.
            if sequence < book.sequence:
                raise BookError("BOOK_SEQUENCE_REGRESSION", "Regressive snapshot in the same connection epoch")
        if payload.get("quantity_verified") is not True:
            raise BookError("BOOK_UNVERIFIED_QUANTITY", "Native quantity conversion is not verified")
        multiplier = decimal_value(payload.get("quantity_multiplier", "1"), positive=True)
        conversion = payload.get("quantity_conversion", "base")
        if conversion not in {"base", "quote_to_base_at_level_price"}:
            raise BookError("BOOK_UNVERIFIED_QUANTITY", "Unsupported native quantity conversion")
        depth_limit = payload.get("snapshot_depth_limit")
        if depth_limit is not None:
            depth_limit = _sequence(depth_limit)
            if depth_limit <= 0:
                raise BookError("BOOK_RESOURCE_LIMIT", "Snapshot depth limit must be positive")
        bid_prices, ask_prices = tuple(bids), tuple(asks)  # Strict snapshot ordering was already checked.
        self._check_book(bids, asks, payload, bid_prices, ask_prices)
        book.bids, book.asks = bids, asks
        book.bid_prices, book.ask_prices = bid_prices, ask_prices
        book.policy, book.sequence = policy, sequence
        book.snapshot_sequence = sequence
        book.multiplier, book.conversion = multiplier, conversion
        book.snapshot_depth_limit = depth_limit
        book.complete = payload.get("snapshot_complete") is True and depth_limit is None
        book.initial_bid_count, book.initial_ask_count = len(bids), len(asks)
        book.initial_bid_boundary, book.initial_ask_boundary = min(bids), max(asks)
        book.bid_boundary_unbounded = book.complete or (depth_limit is not None and len(bids) < depth_limit)
        book.ask_boundary_unbounded = book.complete or (depth_limit is not None and len(asks) < depth_limit)
        book.snapshot_event_id = book.current_event_id = event.event_id
        book.last_delta_event_id = None
        book.snapshot_received_ts_ms = book.last_received_ts_ms = event.received_ts_ms
        book.last_event_ts_ms = event.event_ts_ms
        book.event_time_verified = payload.get("event_time_verified") is True
        book.metadata = {key: payload[key] for key in ("base_asset", "quote_asset", "market_type",
                         "native_symbol", "depth_scope", "checksum_available") if key in payload}
        book.checksum_scheme = payload.get("checksum_scheme")
        book.checksum_verified = True if payload.get("checksum") is not None else None
        book.updates_applied = 0
        book.analysis_sequence = 0
        book.last_change = {}
        book.last_error = None
        book.resync_required = False
        book.status = "awaiting_bridge" if policy == "range" else "synchronized"
        pending, book.pending = book.pending, []
        book.pending_rows = 0
        last_event = event
        for buffered in pending:
            if self._update(book, buffered):
                last_event = buffered
        if book.status != "synchronized":
            return []
        return [self._projection(book, last_event)]

    def _update(self, book: _Book, event: MarketEvent) -> bool:
        payload = event.payload
        if payload.get("action", "update") != "update":
            raise BookError("BOOK_INVALID_ACTION", "book_delta must declare update action")
        policy = self._policy(payload)
        if policy != book.policy:
            raise BookError("BOOK_SEQUENCE_POLICY_CHANGED", "Sequence policy changed inside an epoch")
        if payload.get("quantity_verified", True) is not True:
            raise BookError("BOOK_UNVERIFIED_QUANTITY", "Unverified update quantity")
        if "quantity_multiplier" in payload and decimal_value(payload["quantity_multiplier"], positive=True) != book.multiplier:
            raise BookError("BOOK_UNIT_CHANGED", "Quantity multiplier changed without a new snapshot")
        if payload.get("quantity_conversion", book.conversion) != book.conversion:
            raise BookError("BOOK_UNIT_CHANGED", "Quantity conversion changed without a new snapshot")
        sequence = None if policy == "transport" else _sequence(payload.get("sequence"))
        if policy in {"range", "next", "monotonic"} and sequence <= book.sequence:
            if sequence == book.sequence and event.event_id == book.current_event_id:
                return False
            if policy == "range":
                return False  # Snapshot already incorporates this inclusive range.
            raise BookError("BOOK_SEQUENCE_REGRESSION", "Duplicate or regressive update sequence")
        if policy == "range" and _sequence(payload.get("first_sequence")) > book.sequence + 1:
            raise BookError("BOOK_SEQUENCE_GAP", "Binance update range does not bridge the current sequence")
        if policy == "next" and sequence != book.sequence + 1:
            raise BookError("BOOK_SEQUENCE_GAP", "Expected exactly the next update sequence")
        if policy == "previous" and _sequence(payload.get("previous_sequence")) != book.sequence:
            raise BookError("BOOK_SEQUENCE_GAP", "Previous update ID does not match the current sequence")
        bids_delta = _read_levels(payload.get("bids"), snapshot=False, descending=True, cap=self.max_levels)
        asks_delta = _read_levels(payload.get("asks"), snapshot=False, descending=False, cap=self.max_levels)
        if policy == "previous" and sequence == book.sequence and (bids_delta or asks_delta):
            raise BookError("BOOK_SEQUENCE_REGRESSION", "Same-sequence message may only be an empty keepalive")
        unchanged_keepalive = policy == "previous" and sequence == book.sequence and not bids_delta and not asks_delta
        if policy == "transport" and event.event_id == book.current_event_id:
            return False
        # Atomic candidate: never publish a partially applied or crossed update.
        bids, asks = book.bids.copy(), book.asks.copy()
        changed_membership = {"bid": False, "ask": False}
        change = {"bid_added_base": Decimal(0), "bid_reduced_base": Decimal(0),
                  "ask_added_base": Decimal(0), "ask_reduced_base": Decimal(0), "changed_level_count": 0,
                  "unknown_prior_size_level_count": 0}
        for side_name, target, changes in (("bid", bids, bids_delta), ("ask", asks, asks_delta)):
            for price, level in changes.items():
                old = target.get(price)
                prior_known = old is not None or (book.bid_boundary_unbounded or price >= book.initial_bid_boundary
                    if side_name == "bid" else book.ask_boundary_unbounded or price <= book.initial_ask_boundary)
                with localcontext() as context:
                    context.prec = 80
                    difference = (level.quantity - (old.quantity if old else Decimal(0))) * book.multiplier
                    if book.conversion == "quote_to_base_at_level_price":
                        difference /= price
                    if prior_known:
                        change[f"{side_name}_{'added' if difference >= 0 else 'reduced'}_base"] += abs(difference)
                    else:
                        change["unknown_prior_size_level_count"] += 1
                if difference and prior_known:
                    change["changed_level_count"] += 1
                if level.quantity == 0:
                    changed_membership[side_name] |= price in target
                    target.pop(price, None)
                else:
                    changed_membership[side_name] |= price not in target
                    target[price] = level
            if len(target) > self.max_levels:
                raise BookError("BOOK_RESOURCE_LIMIT", "Reconstructed side exceeds its configured level cap")
        if book.checksum_scheme and payload.get("checksum_scheme") != book.checksum_scheme:
            raise BookError("BOOK_CHECKSUM_MISSING", "Declared checksum is missing or changed within an epoch")
        bid_prices = tuple(sorted(bids, reverse=True)) if changed_membership["bid"] else book.bid_prices
        ask_prices = tuple(sorted(asks)) if changed_membership["ask"] else book.ask_prices
        self._check_book(bids, asks, payload, bid_prices, ask_prices)
        book.bids, book.asks, book.sequence = bids, asks, sequence
        book.bid_prices, book.ask_prices = bid_prices, ask_prices
        book.status = "synchronized"
        book.current_event_id = book.last_delta_event_id = event.event_id
        book.last_received_ts_ms = max(book.last_received_ts_ms or 0, event.received_ts_ms)
        book.last_event_ts_ms = event.event_ts_ms
        book.event_time_verified = payload.get("event_time_verified") is True
        book.checksum_verified = True if payload.get("checksum") is not None else None
        book.updates_applied += 1
        if not unchanged_keepalive:
            book.analysis_sequence += 1
        book.last_change = {key: str(value) if isinstance(value, Decimal) else value
                            for key, value in change.items()}
        book.last_change["attribution"] = "known_prior_visible_size_changes; unknown prior sizes excluded; reductions are not identified cancellations"
        return True

    def _check_book(self, bids: dict, asks: dict, payload: dict,
                    bid_prices: tuple[Decimal, ...], ask_prices: tuple[Decimal, ...]) -> None:
        if not bids or not asks:
            raise BookError("BOOK_EMPTY_SIDE", "Both visible sides are required for an executable projection")
        if bid_prices[0] >= ask_prices[0]:
            raise BookError("BOOK_CROSSED", "Crossed or locked reconstructed order book")
        scheme = payload.get("checksum_scheme")
        if scheme:
            expected = payload.get("checksum")
            if isinstance(expected, bool) or not isinstance(expected, (int, str)):
                raise BookError("BOOK_CHECKSUM_MISSING", "Declared exchange checksum is required")
            try:
                expected = int(expected)
            except ValueError as exc:
                raise BookError("BOOK_CHECKSUM_MISSING", "Malformed exchange checksum") from exc
            actual = calculate_checksum(self._native(bids, bid_prices, 25), self._native(asks, ask_prices, 25), scheme)
            if expected != actual:
                raise BookError("BOOK_CHECKSUM_MISMATCH", "Native-unit exchange checksum verification failed")
        elif payload.get("checksum") is not None:
            raise BookError("BOOK_CHECKSUM_UNSUPPORTED", "Checksum provided without its scheme")

    @staticmethod
    def _native(side: dict[Decimal, _Level], prices: tuple[Decimal, ...], limit: int) -> list[list[str]]:
        return [[side[price].price_text, side[price].quantity_text]
                for price in prices[:limit]]

    @staticmethod
    def _invalidate(book: _Book, code: str) -> None:
        book.bids.clear()
        book.asks.clear()
        book.bid_prices = book.ask_prices = ()
        book.pending.clear()
        book.pending_rows = 0
        book.snapshot_event_id = None
        book.status = "resync_required"
        book.last_error = code
        book.resync_required = True
        book.checksum_verified = None

    @staticmethod
    def _quality(event: MarketEvent, code: str, detail: str) -> MarketEvent:
        return MarketEvent(f"{event.event_id}:reconstruction:{code}", event.venue, event.symbol,
                           "quality", event.event_ts_ms, event.received_ts_ms,
                           {"code": code, "reason": code, "severity": "error", "channel": "book",
                            "detail": detail, "message": detail, "resync_required": True,
                            "source_event_ids": [event.event_id], "epoch_id": event.payload.get("epoch_id")},
                           source=event.source)

    def _base_levels(self, book: _Book, side: dict, prices: tuple[Decimal, ...], limit: int) -> list[list[str]]:
        result = []
        with localcontext() as context:
            context.prec = 80
            for price in prices[:limit]:
                quantity = side[price].quantity * book.multiplier
                if book.conversion == "quote_to_base_at_level_price":
                    quantity /= price
                result.append([side[price].price_text, format(quantity, "f")])
        return result

    def measurement_depth(self, venue: str, symbol: str, distance_bps: int = 100) -> dict:
        """Verified Decimal view for live band calculations; never a JSON API.

        All raw/state depth is retained. Only the measurement view is bounded to
        a declared distance from mid, and unknown snapshot ranges are excluded.
        This avoids formatting and reparsing tens of thousands of levels merely
        to measure the innermost one percent. Callers may not assume deeper zero
        liquidity or use this view as an all-level snapshot.
        """
        if type(distance_bps) is not int or not 1 <= distance_bps <= 10_000:
            raise ValueError("Measurement distance must be 1..10000 basis points")
        book = self._books.get((venue, symbol))
        if book is None or book.status != "synchronized":
            return self.levels(venue, symbol, 0)
        _, edges = price_band_edges(book.bid_prices[0], book.ask_prices[0], (distance_bps,))
        floor, ceiling = edges[distance_bps]
        with localcontext() as context:
            context.prec = 80
            if not book.bid_boundary_unbounded:
                floor = max(floor, book.initial_bid_boundary)
            if not book.ask_boundary_unbounded:
                ceiling = min(ceiling, book.initial_ask_boundary)
            # Keep best quotes even for a spread wider than the measurement
            # band, so callers can still calculate mid and honest zero in-band
            # depth. Other levels outside the requested band remain omitted.
            bid_count = max(1, bisect_right(book.bid_prices, floor.copy_negate(), key=Decimal.copy_negate))
            ask_count = max(1, bisect_right(book.ask_prices, ceiling))
            result = {}
            for name, side, prices, count in (("bids", book.bids, book.bid_prices, bid_count),
                                              ("asks", book.asks, book.ask_prices, ask_count)):
                if book.multiplier == 1 and book.conversion == "base":
                    result[name] = [(price, side[price].quantity) for price in prices[:count]]
                else:
                    result[name] = [(price, side[price].quantity * book.multiplier /
                                     (price if book.conversion == "quote_to_base_at_level_price" else 1))
                                    for price in prices[:count]]
        return {**self._metadata(book), **result, "validated_decimal_depth": True,
                "measurement_distance_bps": distance_bps}

    def _metadata(self, book: _Book, now_ms: int | None = None) -> dict:
        synchronized = book.status == "synchronized"
        fresh = None if now_ms is None or book.last_received_ts_ms is None else (
            0 <= now_ms - book.last_received_ts_ms <= self.settings.stale_after_ms)
        return {"venue": book.venue, "symbol": book.symbol, "source": book.source,
                "epoch_id": book.epoch_id, "status": book.status, "synchronized": synchronized,
                "valid": synchronized, "fresh": fresh, "sequence": book.sequence,
                "analysis_sequence": book.analysis_sequence,
                "sequence_policy": book.policy or None,
                "sequence_contiguous": synchronized and book.policy == "next",
                "continuity_verified": synchronized and book.policy in {"range", "next", "previous"},
                "gap_detection": "exchange_sequence" if book.policy in {"range", "next", "previous"}
                    else "monotonic_only" if book.policy == "monotonic" else "transport_only",
                "snapshot_event_id": book.snapshot_event_id, "current_event_id": book.current_event_id,
                "last_delta_event_id": book.last_delta_event_id, "snapshot_sequence": book.snapshot_sequence,
                "snapshot_received_ts_ms": book.snapshot_received_ts_ms,
                "last_received_ts_ms": book.last_received_ts_ms, "last_event_ts_ms": book.last_event_ts_ms,
                "bid_levels": len(book.bids), "ask_levels": len(book.asks),
                "initial_bid_levels": book.initial_bid_count, "initial_ask_levels": book.initial_ask_count,
                "max_levels_per_side": self.max_levels, "buffered_deltas": len(book.pending),
                "updates_applied": book.updates_applied,
                "snapshot_depth_limit": book.snapshot_depth_limit,
                "full_depth_known": book.complete and synchronized,
                "known_bid_price_floor": None if book.bid_boundary_unbounded or book.initial_bid_boundary is None
                    else str(book.initial_bid_boundary),
                "known_ask_price_ceiling": None if book.ask_boundary_unbounded or book.initial_ask_boundary is None
                    else str(book.initial_ask_boundary),
                "depth_coverage": "exchange_full_snapshot_plus_updates" if book.complete else
                    "initial_snapshot_range_plus_changed_levels; unchanged deeper levels may be unknown",
                "quantity_unit": "base", "quantity_verified": synchronized,
                "quantity_multiplier": str(book.multiplier), "quantity_conversion": book.conversion,
                "checksum_verified": book.checksum_verified, "checksum_scheme": book.checksum_scheme,
                "last_error": book.last_error, "resync_required": book.resync_required,
                **book.metadata}

    def snapshot(self, now_ms: int) -> list[dict]:
        return [self._metadata(book, now_ms) for _, book in sorted(self._books.items())]

    def levels(self, venue: str, symbol: str, limit: int | None = None) -> dict:
        book = self._books.get((venue, symbol))
        if book is None:
            return {"venue": venue, "symbol": symbol, "valid": False, "synchronized": False,
                    "status": "unavailable", "bids": [], "asks": [], "native_bids": [], "native_asks": []}
        count = self.max_levels if limit is None else max(0, min(int(limit), self.max_levels))
        valid = book.status == "synchronized"
        return {**self._metadata(book),
                "bids": self._base_levels(book, book.bids, book.bid_prices, count) if valid else [],
                "asks": self._base_levels(book, book.asks, book.ask_prices, count) if valid else [],
                "native_bids": self._native(book.bids, book.bid_prices, count) if valid else [],
                "native_asks": self._native(book.asks, book.ask_prices, count) if valid else []}

    def _projection(self, book: _Book, cause: MarketEvent) -> MarketEvent:
        depth = min(15 if book.venue == "delta" else 20, self.projection_depth)
        levels = self.levels(book.venue, book.symbol, depth)
        bids = [[float(p), float(q)] for p, q in levels["bids"]]
        asks = [[float(p), float(q)] for p, q in levels["asks"]]
        if any(not math.isfinite(x) or x <= 0 for row in bids + asks for x in row):
            raise BookError("BOOK_PROJECTION_PRECISION", "Base projection is outside finite float range")
        if len({p for p, _ in bids}) != len(bids) or len({p for p, _ in asks}) != len(asks) or bids[0][0] >= asks[0][0]:
            raise BookError("BOOK_PROJECTION_PRECISION", "Float compatibility projection collapses distinct prices")
        # Known-range checks protect a bounded Binance snapshot when its visible
        # edge is depleted. Newly observed deep levels cannot fill unknown gaps.
        known_bids = (bisect_right(book.bid_prices, book.initial_bid_boundary.copy_negate(), key=Decimal.copy_negate)
                      if not book.bid_boundary_unbounded else len(book.bids))
        known_asks = bisect_right(book.ask_prices, book.initial_ask_boundary) if not book.ask_boundary_unbounded else len(book.asks)
        if known_bids < min(depth, len(book.bids)) or known_asks < min(depth, len(book.asks)):
            raise BookError("BOOK_COVERAGE_EXHAUSTED", "Projection extends beyond the verified initial snapshot range")
        ids = list(dict.fromkeys([book.snapshot_event_id, book.current_event_id]))
        payload = {**self._metadata(book), "bids": bids, "asks": asks,
                   "scope": "reconstructed_top_15" if depth == 15 else f"reconstructed_top_{depth}",
                   "projection_depth": depth, "source_event_ids": ids,
                   "book_change_summary": book.last_change,
                   "sequence_chain": {"epoch_id": book.epoch_id, "snapshot_sequence": book.snapshot_sequence,
                                      "sequence": book.sequence, "updates_applied": book.updates_applied},
                   "event_time_verified": book.event_time_verified,
                   "timestamp_source": "exchange" if book.event_time_verified else "receive_only",
                   "exchange_timestamp_available": book.event_time_verified,
                   "reconstruction": True}
        return MarketEvent(f"{book.current_event_id}:projection:{book.snapshot_event_id}", book.venue, book.symbol,
                           "book", book.last_event_ts_ms, book.last_received_ts_ms, payload, source=book.source)
