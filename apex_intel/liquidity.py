"""Live, bounded liquidity observations and explicitly uncalibrated hypotheses.

This overlay never changes the seven-state engine or requests an order. Snapshot
changes cannot identify cancellations, hidden orders, wallets or beneficial owners.
"""
from __future__ import annotations

from collections import Counter, deque
from dataclasses import asdict, dataclass, field
import hashlib
import math
import statistics
from typing import Any

from .intelligence import MAX_TRADES_PER_INSTRUMENT, analysis_book_sequence, checked_book
from .models import MarketEvent, Settings, finite_number

MAX_BOOK_OBSERVATIONS = 2_400
MAX_TICKER_OBSERVATIONS = 1_200
MAX_REPLENISHMENT_CYCLES = 256
MAX_SEEN_IDENTITIES = 40_000
THRESHOLD_VERSION = "v0.2-liquidity-hypotheses"
HYPOTHESIS_KINDS = (
    "PRE_ACCUMULATION_WATCH", "ABSORPTION_PERSISTENCE", "BID_REPLENISHMENT_WATCH",
    "LIQUIDITY_DETERIORATION", "LIQUIDITY_MIGRATION_WATCH", "LARGE_EXECUTED_PRINT",
    "SUPPLY_PRESSURE_WATCH", "OI_PRICE_DIVERGENCE",
)
LIMITATIONS = (
    "These explicit heuristic thresholds are uncalibrated; confidence labels are qualitative and probability is unavailable.",
    "Displayed depth covers only the supplied snapshot levels, not the entire order book.",
    "A level leaving a bounded snapshot cannot establish cancellation, spoofing or liquidity removal.",
    "Replenishment-like observations do not identify an iceberg, a hidden order, a wallet or a whale.",
    "Executed print frequency depends on the venue's aggregation rules; it is not a count of investors or necessarily individual fills.",
    "Markets remain separated by venue and canonical instrument; USD, USDT, spot and perpetuals are not pooled.",
)
UNAVAILABLE = (
    "Actual cancellations, spoofing and hidden/iceberg orders require information absent from these snapshots.",
    "Holder activity, wallet ownership, exchange wallet flows and whale identity are unavailable.",
    "Liquidation maps and total liquidity outside the observed depth are unavailable.",
    "Cross-venue lead/lag and spot-versus-futures positioning are unavailable without verified instrument equivalence and clock alignment.",
    "Calibrated forecast probabilities are unavailable.",
)


@dataclass(frozen=True, slots=True)
class LiquidityParameters:
    """Reviewable research thresholds; none is a fitted or validated predictor."""

    relative_activity_min: float = 1.5
    sell_fraction_min: float = 0.65
    stable_return_bps: float = 10.0
    stable_range_bps: float = 30.0
    absorption_buckets: int = 3
    replenishment_depletion_fraction: float = 0.10
    replenishment_executed_fraction: float = 0.05
    replenishment_recovery_fraction: float = 0.80
    replenishment_count_min: int = 2
    depth_drop_fraction: float = 0.30
    spread_expansion_ratio: float = 2.0
    common_depth_fraction_min: float = 0.80
    centroid_move_bps: float = 5.0
    large_print_multiple: float = 5.0
    oi_change_fraction: float = 0.03
    oi_price_move_bps: float = 5.0

    def __post_init__(self) -> None:
        for name, value in asdict(self).items():
            finite_number(value, positive=True)
            if name in {"absorption_buckets", "replenishment_count_min"}:
                if isinstance(value, bool) or not isinstance(value, int) or value < 2:
                    raise ValueError(f"{name} must be an integer of at least two")
        for name in ("sell_fraction_min", "replenishment_depletion_fraction", "replenishment_executed_fraction",
                     "replenishment_recovery_fraction", "depth_drop_fraction", "common_depth_fraction_min",
                     "oi_change_fraction"):
            if not 0 < getattr(self, name) <= 1:
                raise ValueError(f"{name} must be in (0, 1]")


@dataclass(frozen=True, slots=True)
class _Trade:
    event_id: str
    timestamp: int
    event_timestamp: int
    ordinal: int
    price: float
    quantity: float
    quote: float
    side: str


@dataclass(frozen=True, slots=True)
class _Book:
    event_id: str
    timestamp: int
    event_timestamp: int
    ordinal: int
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]
    sequence: int | None
    scope: str
    exchange_time_verified: bool


@dataclass(slots=True)
class _Market:
    venue: str
    symbol: str
    trades: deque = field(default_factory=lambda: deque(maxlen=MAX_TRADES_PER_INSTRUMENT))
    books: deque = field(default_factory=lambda: deque(maxlen=MAX_BOOK_OBSERVATIONS))
    oi: deque = field(default_factory=lambda: deque(maxlen=MAX_TICKER_OBSERVATIONS))
    replenishments: deque = field(default_factory=lambda: deque(maxlen=MAX_REPLENISHMENT_CYCLES))
    pending_replenishments: dict = field(default_factory=dict)
    last_book: _Book | None = None
    funding: dict | None = None
    oi_unavailable: str = "No verified open-interest observations have arrived."
    first_trade_ms: int | None = None
    first_trade_id: str | None = None
    last_trade_ms: int | None = None
    last_received_ms: int = 0
    event_times: dict = field(default_factory=dict)
    evaluation_times: dict = field(default_factory=dict)
    overflow_until_ms: int = 0
    ordinal: int = 0
    seen: set = field(default_factory=set)
    seen_order: deque = field(default_factory=deque)
    blockers: set = field(default_factory=set)
    hypotheses: dict = field(default_factory=dict)
    last_alert_ms: dict = field(default_factory=dict)
    last_support_id: dict = field(default_factory=dict)
    transition_counter: int = 0
    rejected_events: int = 0
    last_reset_reason: str | None = None


def _sum(values) -> float:
    """Overflow must block evidence instead of producing JSON infinity."""
    return finite_number(math.fsum(values))


def _ratio(numerator: float, denominator: float) -> float | None:
    if denominator <= 0:
        return None
    return finite_number(numerator / denominator)


def _unique(values) -> list[str]:
    return list(dict.fromkeys(values))


class LiquidityEngine:
    def __init__(self, settings: Settings, *, parameters: LiquidityParameters | None = None):
        self.settings = settings
        self.parameters = parameters or LiquidityParameters()
        self.window_ms = int(finite_number(getattr(settings, "liquidity_window_seconds", 60), positive=True) * 1000)
        self.cooldown_ms = int(finite_number(getattr(settings, "liquidity_alert_cooldown_seconds", 120), positive=True) * 1000)
        if self.window_ms < 3_000:
            raise ValueError("Liquidity observation window must be at least three seconds")
        self._markets: dict[tuple[str, str], _Market] = {}

    def forget(self, venue: str, symbol: str) -> None:
        """Release the active budget when a subscription rotates; no catalogue limit."""
        self._markets.pop((venue, symbol), None)

    def _market(self, event: MarketEvent) -> _Market:
        key = event.venue, event.symbol
        if key not in self._markets:
            if len(self._markets) >= self.settings.max_symbols:
                raise ValueError("Active liquidity instrument budget reached; forget an unsubscribed instrument before rotation")
            self._markets[key] = _Market(*key)
        return self._markets[key]

    def _remember(self, item: _Market, identity: str) -> None:
        item.seen.add(identity)
        item.seen_order.append(identity)
        while len(item.seen_order) > MAX_SEEN_IDENTITIES:
            item.seen.discard(item.seen_order.popleft())

    def _reset(self, item: _Market, reason: str) -> None:
        item.trades.clear()
        item.books.clear()
        item.oi.clear()
        item.replenishments.clear()
        item.pending_replenishments.clear()
        item.last_book = item.funding = None
        item.first_trade_ms = item.last_trade_ms = None
        item.first_trade_id = None
        item.event_times.clear()
        item.evaluation_times.clear()
        item.overflow_until_ms = 0
        item.oi_unavailable = "Open-interest evidence reset after a feed discontinuity."
        item.blockers = {reason}
        item.last_reset_reason = reason

    def _reject(self, item: _Market, event: MarketEvent, reason: str) -> list[dict]:
        item.rejected_events += 1
        emitted = self._end_active(item, event, "HYPOTHESIS_INVALIDATED", reason, "blocked")
        item.last_received_ms = max(item.last_received_ms, event.received_ts_ms)
        self._reset(item, reason)
        return emitted

    def on_event(self, event: MarketEvent) -> list[dict]:
        # Historical display seeds, imported candles and synthetic fixtures cannot
        # accidentally become current trading evidence.
        if event.source != "live":
            return []
        if event.kind == "quality":
            if event.payload.get("severity") == "info":
                return []
            reason = str(event.payload.get("code") or event.payload.get("reason") or
                         event.payload.get("message") or "feed_quality_fault")[:160]
            emitted = []
            for (venue, symbol), item in self._markets.items():
                if venue == event.venue and event.symbol in ("*", symbol):
                    emitted.extend(self._reject(item, event, reason))
            return emitted
        if event.kind not in ("trade", "book", "ticker") or event.symbol == "*":
            return []
        item = self._market(event)
        identities = ["event:" + event.event_id]
        if event.kind == "trade" and event.payload.get("trade_id") is not None:
            identities.append("trade:" + str(event.payload["trade_id"]))
        if any(identity in item.seen for identity in identities):
            return []
        for identity in identities:
            self._remember(item, identity)
        if event.received_ts_ms < item.last_received_ms:
            return self._reject(item, event, "receive_order_regression")
        lag = event.received_ts_ms - event.event_ts_ms
        if lag < -self.settings.max_clock_skew_ms:
            return self._reject(item, event, "exchange_clock_ahead")
        if lag > self.settings.max_event_lag_ms:
            return self._reject(item, event, "delayed_event")
        order_key = event.kind if event.kind != "ticker" else "ticker:" + str(event.payload.get("channel", "ticker"))
        if event.event_ts_ms < item.event_times.get(order_key, 0):
            return self._reject(item, event, "exchange_timestamp_regression")
        item.last_received_ms = event.received_ts_ms
        item.ordinal += 1
        emitted = self._expire(item, event)
        try:
            if event.kind == "trade":
                emitted.extend(self._trade(item, event))
            elif event.kind == "book":
                emitted.extend(self._book(item, event))
            else:
                self._ticker(item, event)
            item.event_times[order_key] = event.event_ts_ms
            self._prune(item, event.received_ts_ms)
            # A malformed payload above resets evidence; valid observations restart
            # warmup. Tickers alone cannot clear a trade/book data fault.
            if event.kind != "ticker":
                item.blockers.clear()
            if event.received_ts_ms - item.evaluation_times.get(event.kind, 0) >= 1000:
                item.evaluation_times[event.kind] = event.received_ts_ms
                emitted.extend(self._evaluate(item, event))
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            emitted.extend(self._reject(item, event, "invalid_market_payload:" + str(exc)[:120]))
        return emitted

    def _trade(self, item: _Market, event: MarketEvent) -> list[dict]:
        payload = event.payload
        if payload.get("quantity_verified") is not True or payload.get("side_verified") is not True:
            raise ValueError("unverified_quantity_or_aggressor_side")
        if payload.get("side") not in ("buy", "sell") or payload.get("event_time_verified") is not True:
            raise ValueError("unverified_trade_side_or_timestamp")
        price = finite_number(payload["price"], positive=True)
        quantity = finite_number(payload["quantity"], positive=True)
        computed_quote = finite_number(price * quantity, positive=True)
        quote = finite_number(payload.get("quote_quantity", computed_quote), positive=True)
        if not math.isclose(quote, computed_quote, rel_tol=1e-6, abs_tol=1e-8):
            raise ValueError("quote_quantity_unit_mismatch")
        emitted = []
        if item.last_trade_ms is not None and event.received_ts_ms - item.last_trade_ms > self.settings.stale_after_ms:
            emitted.extend(self._reject(item, event, "trade_stream_gap"))
        if item.first_trade_ms is None:
            item.first_trade_ms = event.received_ts_ms
            item.first_trade_id = event.event_id
        item.last_trade_ms = event.received_ts_ms
        if len(item.trades) == item.trades.maxlen:
            item.overflow_until_ms = max(item.overflow_until_ms, item.trades[0].timestamp + 2 * self.window_ms)
        item.trades.append(_Trade(event.event_id, event.received_ts_ms, event.event_ts_ms,
                                  item.ordinal, price, quantity, quote, payload["side"]))
        return emitted

    def _book(self, item: _Market, event: MarketEvent) -> list[dict]:
        if event.payload.get("quantity_verified") is not True:
            raise ValueError("unverified_book_quantity")
        bids, asks = checked_book(event.payload)
        # Public connectors currently supply top 20 / top 15. Limit accepted depth
        # separately from checked_book's general-purpose parser capacity.
        if max(len(bids), len(asks)) > 100:
            raise ValueError("liquidity_snapshot_level_budget_exceeded")
        for price, quantity in bids + asks:
            finite_number(price * quantity, positive=True)
        verified_time = event.payload.get("event_time_verified") is True
        if verified_time and event.payload.get("exchange_timestamp_available") is False:
            raise ValueError("conflicting_book_timestamp_provenance")
        if not verified_time and not (event.payload.get("timestamp_source") == "receive_only" and
                                       event.event_ts_ms == event.received_ts_ms):
            raise ValueError("unverified_book_timestamp_provenance")
        sequence = analysis_book_sequence(event.payload)
        if sequence is not None and (isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0):
            raise ValueError("invalid_book_sequence")
        previous = item.last_book
        if previous and previous.sequence is not None and sequence is not None:
            if sequence < previous.sequence:
                raise ValueError("book_sequence_regression")
            if sequence == previous.sequence and (tuple(bids) != previous.bids or tuple(asks) != previous.asks):
                raise ValueError("same_sequence_conflicting_snapshot")
            if event.payload.get("sequence_contiguous") and sequence not in (previous.sequence, previous.sequence + 1):
                raise ValueError("book_sequence_gap")
        emitted = []
        if previous and event.received_ts_ms - previous.timestamp > self.settings.stale_after_ms:
            emitted.extend(self._reject(item, event, "book_stream_gap"))
            previous = None
        book = _Book(event.event_id, event.received_ts_ms, event.event_ts_ms, item.ordinal,
                     tuple(bids), tuple(asks), sequence, str(event.payload.get("scope", "unspecified_snapshot")), verified_time)
        if previous and previous.scope == book.scope:
            self._replenishment(item, previous, book)
        else:
            item.pending_replenishments.clear()
            item.replenishments.clear()
        item.last_book = book
        # Store at most one depth observation per second. This bounds expensive
        # comparisons without pretending every identical snapshot is new evidence.
        if item.books and item.books[-1].timestamp // 1000 == book.timestamp // 1000:
            item.books[-1] = book
        else:
            if len(item.books) == item.books.maxlen:
                item.overflow_until_ms = max(item.overflow_until_ms, item.books[0].timestamp + 2 * self.window_ms)
            item.books.append(book)
        return emitted

    def _replenishment(self, item: _Market, previous: _Book, current: _Book) -> None:
        old, new = dict(previous.bids), dict(current.bids)
        p = self.parameters
        for price, pending in list(item.pending_replenishments.items()):
            if price not in old or price not in new or current.timestamp - pending["timestamp"] > self.window_ms:
                # A vanished price may only have crossed the visible boundary.
                del item.pending_replenishments[price]
                continue
            recovered = new[price] >= pending["original"] * p.replenishment_recovery_fraction
            increased = new[price] - pending["low"] >= pending["original"] * p.replenishment_depletion_fraction
            if recovered and increased:
                if len(item.replenishments) == item.replenishments.maxlen:
                    item.overflow_until_ms = max(item.overflow_until_ms, item.replenishments[0]["timestamp"] + self.window_ms)
                item.replenishments.append({"timestamp": current.timestamp, "price": price,
                    "ids": _unique(pending["ids"] + [current.event_id]), "support_id": current.event_id})
                del item.pending_replenishments[price]
        if old == new:
            return
        relevant = [trade for trade in reversed(item.trades)
                    if trade.ordinal > previous.ordinal and trade.timestamp <= current.timestamp and trade.side == "sell"]
        for price in old.keys() & new.keys():
            if price in item.pending_replenishments or old[price] - new[price] < old[price] * p.replenishment_depletion_fraction:
                continue
            executions = [trade for trade in relevant if trade.price == price and
                          (not previous.exchange_time_verified or trade.event_timestamp >= previous.event_timestamp) and
                          (not current.exchange_time_verified or trade.event_timestamp <= current.event_timestamp)]
            if _sum(trade.quantity for trade in executions) < old[price] * p.replenishment_executed_fraction:
                continue
            item.pending_replenishments[price] = {"original": old[price], "low": new[price],
                "timestamp": current.timestamp,
                "ids": [previous.event_id] + [trade.event_id for trade in executions] + [current.event_id]}

    def _ticker(self, item: _Market, event: MarketEvent) -> None:
        payload = event.payload
        if payload.get("event_time_verified") is not True:
            raise ValueError("unverified_ticker_timestamp")
        if "funding_rate_native" in payload:
            item.funding = {"event_id": event.event_id, "timestamp": event.received_ts_ms,
                "value": finite_number(payload["funding_rate_native"]),
                "unit": str(payload.get("funding_rate_unit", "unknown")),
                "verified": payload.get("funding_rate_unit_verified") is True}
        if "open_interest" not in payload and "open_interest_base" not in payload:
            return
        if not item.symbol.endswith(":PERP") or payload.get("quantity_verified") is not True or payload.get("open_interest_unit") != "base" or payload.get("open_interest_unit_verified") is False:
            item.oi.clear()
            item.oi_unavailable = "Open-interest units or perpetual instrument identity are not verified."
            return
        value = finite_number(payload.get("open_interest_base", payload.get("open_interest")))
        if value < 0:
            raise ValueError("negative_open_interest")
        if "open_interest" in payload and not math.isclose(value, finite_number(payload["open_interest"]), rel_tol=1e-6, abs_tol=1e-8):
            raise ValueError("open_interest_unit_mismatch")
        price = finite_number(payload["mark_price"], positive=True)
        if item.oi and event.received_ts_ms - item.oi[-1]["timestamp"] > self.settings.stale_after_ms:
            item.oi.clear()
        if len(item.oi) == item.oi.maxlen:
            item.overflow_until_ms = max(item.overflow_until_ms, item.oi[0]["timestamp"] + 2 * self.window_ms)
        item.oi.append({"event_id": event.event_id, "timestamp": event.received_ts_ms,
                        "value": value, "price": price})
        item.oi_unavailable = "At least two sufficiently separated, fresh verified OI observations are required."

    def _prune(self, item: _Market, timestamp: int) -> None:
        for values in (item.trades, item.books, item.oi):
            while values:
                first = values[0]
                first_ms = first["timestamp"] if isinstance(first, dict) else first.timestamp
                if first_ms >= timestamp - 2 * self.window_ms:
                    break
                values.popleft()
        while item.replenishments and item.replenishments[0]["timestamp"] < timestamp - self.window_ms:
            item.replenishments.popleft()
        for price, pending in list(item.pending_replenishments.items()):
            if pending["timestamp"] < timestamp - self.window_ms:
                del item.pending_replenishments[price]

    def _measure(self, item: _Market, timestamp: int) -> tuple[dict, list[str], list[str], list[str]]:
        self._prune(item, timestamp)
        boundary = timestamp - self.window_ms
        current = [trade for trade in item.trades if trade.timestamp >= boundary]
        baseline = [trade for trade in item.trades if trade.timestamp < boundary]
        blockers = set(item.blockers)
        ids = ([item.first_trade_id] if item.first_trade_id is not None else []) + [trade.event_id for trade in item.trades]
        unavailable = list(UNAVAILABLE)
        if item.last_trade_ms is None or timestamp - item.last_trade_ms > self.settings.stale_after_ms:
            blockers.add("stale_or_missing_trades")
        if item.first_trade_ms is None or timestamp - item.first_trade_ms < 2 * self.window_ms:
            blockers.add("two_window_warmup")
        if min(len(current), len(baseline)) < self.settings.min_trades:
            blockers.add("insufficient_current_or_baseline_trades")
        if item.overflow_until_ms > timestamp:
            blockers.add("observation_buffer_capacity_exceeded")
        if timestamp < item.last_received_ms:
            blockers.add("snapshot_time_precedes_observation")
        metrics: dict[str, Any] = {
            "window_seconds": self.window_ms / 1000, "trade_count": len(current),
            "observation_seconds": 0 if item.first_trade_ms is None else max(0, timestamp - item.first_trade_ms) / 1000,
            "baseline_trade_count": len(baseline), "price": None, "quote_volume": 0.0,
            "baseline_quote_volume": 0.0, "base_cvd": 0.0, "flow_imbalance": None,
            "sell_fraction": None, "price_change_bps": None, "range_bps": None,
            "trade_frequency_per_second": len(current) * 1000 / self.window_ms,
            "relative_trade_frequency": _ratio(len(current), len(baseline)),
            "relative_quote_volume": None, "large_print_median_multiple": None,
            "large_print_count": 0, "large_print_side": None, "large_print_event_id": None,
            "absorption_buckets": 0, "absorption_bucket_total": self.parameters.absorption_buckets,
            "replenishment_count": 0, "replenishment_total_count": len(item.replenishments),
            "replenishment_price": None, "replenishment_event_id": None,
            "trade_age_ms": None if item.last_trade_ms is None else max(0, timestamp - item.last_trade_ms),
            "book_age_ms": None, "book_scope": None, "book_transport_lag_ms": None,
            "depth_comparison_seconds": None,
            "spread_bps": None, "spread_ratio": None, "bid_depth_quote": None, "ask_depth_quote": None,
            "common_bid_depth_change": None, "common_ask_depth_change": None,
            "common_bid_depth_fraction": None, "common_ask_depth_fraction": None,
            "bid_centroid_move_bps": None, "ask_centroid_move_bps": None,
            "bid_levels_no_longer_visible": None, "ask_levels_no_longer_visible": None,
            "open_interest_base": None, "open_interest_change_fraction": None,
            "oi_price_change_bps": None, "oi_age_ms": None,
            "oi_comparison_seconds": None,
            "funding_rate_native": None, "funding_rate_unit": None,
            "funding_rate_unit_verified": False, "funding_age_ms": None,
        }
        if current:
            quotes = [trade.quote for trade in current]
            total = _sum(quotes)
            sell = _sum(trade.quote for trade in current if trade.side == "sell")
            low, high = min(trade.price for trade in current), max(trade.price for trade in current)
            metrics.update(price=current[-1].price, quote_volume=total,
                base_cvd=_sum(trade.quantity if trade.side == "buy" else -trade.quantity for trade in current),
                sell_fraction=_ratio(sell, total), flow_imbalance=finite_number(1 - 2 * sell / total),
                price_change_bps=finite_number((current[-1].price / current[0].price - 1) * 10_000),
                range_bps=finite_number((high / low - 1) * 10_000))
            if baseline:
                base_total = _sum(trade.quote for trade in baseline)
                median = statistics.median(trade.quote for trade in baseline)
                large = [trade for trade in current if trade.quote / median >= self.parameters.large_print_multiple]
                largest = max(current, key=lambda trade: trade.quote)
                metrics.update(baseline_quote_volume=base_total, relative_quote_volume=_ratio(total, base_total),
                    large_print_median_multiple=_ratio(largest.quote, median), large_print_count=len(large),
                    large_print_side=largest.side, large_print_event_id=large[-1].event_id if large else None)
            for index in range(self.parameters.absorption_buckets):
                start = boundary + self.window_ms * index / self.parameters.absorption_buckets
                end = boundary + self.window_ms * (index + 1) / self.parameters.absorption_buckets
                part = [trade for trade in current if start <= trade.timestamp < end or
                        (index == self.parameters.absorption_buckets - 1 and trade.timestamp == end)]
                if len(part) < max(2, math.ceil(self.settings.min_trades / self.parameters.absorption_buckets)):
                    continue
                volume = _sum(trade.quote for trade in part)
                pressure = _sum(trade.quote for trade in part if trade.side == "sell") / volume
                change = abs((part[-1].price / part[0].price - 1) * 10_000)
                span = (max(trade.price for trade in part) / min(trade.price for trade in part) - 1) * 10_000
                if pressure >= self.parameters.sell_fraction_min and change <= self.parameters.stable_return_bps and span <= self.parameters.stable_range_bps:
                    metrics["absorption_buckets"] += 1
        if item.replenishments:
            price, count = Counter(cycle["price"] for cycle in item.replenishments).most_common(1)[0]
            cycles = [cycle for cycle in item.replenishments if cycle["price"] == price]
            metrics.update(replenishment_price=price, replenishment_count=count,
                           replenishment_event_id=cycles[-1]["support_id"])
            for cycle in item.replenishments:
                ids.extend(cycle["ids"])
        self._book_metrics(item, timestamp, metrics, blockers, unavailable, ids)
        if item.oi:
            latest = item.oi[-1]
            ids.append(latest["event_id"])
            metrics["oi_age_ms"] = max(0, timestamp - latest["timestamp"])
            if metrics["oi_age_ms"] <= self.settings.stale_after_ms:
                metrics["open_interest_base"] = latest["value"]
                prior = next((value for value in reversed(item.oi) if value["timestamp"] <= latest["timestamp"] - self.window_ms), None)
                if prior and prior["value"] > 0:
                    metrics["open_interest_change_fraction"] = finite_number(latest["value"] / prior["value"] - 1)
                    metrics["oi_price_change_bps"] = finite_number((latest["price"] / prior["price"] - 1) * 10_000)
                    metrics["oi_comparison_seconds"] = (latest["timestamp"] - prior["timestamp"]) / 1000
                    ids.extend([prior["event_id"], latest["event_id"]])
                else:
                    unavailable.append(item.oi_unavailable)
            else:
                unavailable.append("Verified open-interest observations are stale.")
        else:
            unavailable.append(item.oi_unavailable)
        if item.funding:
            funding = item.funding
            metrics.update(funding_rate_native=funding["value"], funding_rate_unit=funding["unit"],
                funding_rate_unit_verified=funding["verified"], funding_age_ms=max(0, timestamp - funding["timestamp"]))
            ids.append(funding["event_id"])
            if not funding["verified"]:
                unavailable.append("Funding fraction/percent semantics are unverified; the native value is not normalized or used in a directional hypothesis.")
            if metrics["funding_age_ms"] > self.settings.stale_after_ms:
                unavailable.append("The displayed native funding observation is stale.")
        else:
            unavailable.append("No native funding observation has arrived.")
        # Catch arithmetic extremes, including ratios of individually finite inputs.
        for value in metrics.values():
            if isinstance(value, float):
                finite_number(value)
        return metrics, sorted(blockers), _unique(unavailable), _unique(ids)

    def _book_metrics(self, item: _Market, timestamp: int, metrics: dict, blockers: set,
                      unavailable: list[str], ids: list[str]) -> None:
        book = item.last_book
        if book is None:
            blockers.add("stale_or_missing_book")
            return
        metrics.update(book_age_ms=max(0, timestamp - book.timestamp), book_scope=book.scope)
        if timestamp - book.timestamp > self.settings.stale_after_ms:
            blockers.add("stale_or_missing_book")
            return
        ids.append(book.event_id)
        bid, ask = book.bids[0][0], book.asks[0][0]
        metrics.update(spread_bps=finite_number((ask - bid) / (bid / 2 + ask / 2) * 10_000),
            bid_depth_quote=_sum(p * q for p, q in book.bids), ask_depth_quote=_sum(p * q for p, q in book.asks))
        if book.exchange_time_verified:
            metrics["book_transport_lag_ms"] = book.timestamp - book.event_timestamp
        else:
            unavailable.append("Book timestamp is local receive time; exchange transport latency and exact execution/book causality are unavailable.")
        reference = next((old for old in reversed(item.books) if old.timestamp <= timestamp - self.window_ms), None)
        if reference is None or reference.timestamp < timestamp - self.window_ms - self.settings.stale_after_ms or reference.scope != book.scope:
            unavailable.append("Comparable depth observations covering one full window are unavailable.")
            return
        ids.append(reference.event_id)
        metrics["depth_comparison_seconds"] = (book.timestamp - reference.timestamp) / 1000
        prior_bid, prior_ask = reference.bids[0][0], reference.asks[0][0]
        old_spread = finite_number((prior_ask - prior_bid) / (prior_bid / 2 + prior_ask / 2) * 10_000)
        metrics["spread_ratio"] = _ratio(metrics["spread_bps"], old_spread)
        for side in ("bid", "ask"):
            old = dict(getattr(reference, side + "s"))
            new = dict(getattr(book, side + "s"))
            common = old.keys() & new.keys()
            metrics[side + "_levels_no_longer_visible"] = len(old.keys() - new.keys())
            prior_quote = _sum(price * old[price] for price in common)
            current_quote = _sum(price * new[price] for price in common)
            old_total = _sum(price * quantity for price, quantity in old.items())
            new_total = _sum(price * quantity for price, quantity in new.items())
            coverage = min(prior_quote / old_total, current_quote / new_total)
            metrics["common_" + side + "_depth_fraction"] = finite_number(coverage)
            if not common or coverage < self.parameters.common_depth_fraction_min:
                unavailable.append(f"{side.capitalize()} depth change/migration has insufficient common-price coverage; snapshot-boundary movement is unresolved.")
                continue
            metrics["common_" + side + "_depth_change"] = finite_number(current_quote / prior_quote - 1)
            old_center = prior_quote / _sum(old[price] for price in common)
            new_center = current_quote / _sum(new[price] for price in common)
            metrics[side + "_centroid_move_bps"] = finite_number((new_center / old_center - 1) * 10_000)

    def _candidates(self, item: _Market, metrics: dict) -> dict[str, dict]:
        p, m, result = self.parameters, metrics, {}
        active = (m["relative_quote_volume"] or 0) >= p.relative_activity_min or (m["relative_trade_frequency"] or 0) >= p.relative_activity_min
        selling = m["sell_fraction"] is not None and m["sell_fraction"] >= p.sell_fraction_min
        stable = m["price_change_bps"] is not None and abs(m["price_change_bps"]) <= p.stable_return_bps and m["range_bps"] <= p.stable_range_bps
        depth_drop = m["common_bid_depth_change"] is not None and m["common_bid_depth_change"] <= -p.depth_drop_fraction
        spread_bad = m["spread_bps"] is not None and (m["spread_bps"] > self.settings.max_spread_bps or
                      (m["spread_ratio"] is not None and m["spread_ratio"] >= p.spread_expansion_ratio))
        support = item.trades[-1].event_id if item.trades else ""

        def add(kind: str, inference: str, confidence: str = "limited", support_id: str | None = None) -> None:
            result[kind] = {"inference": inference, "confidence": confidence, "support_id": support_id or support}

        if active and selling and stable and not depth_drop and not spread_bad:
            add("PRE_ACCUMULATION_WATCH", "Elevated executed activity with sell-dominant flow and limited price displacement is consistent with absorption-like behavior; accumulation is unproven.")
            if m["absorption_buckets"] == p.absorption_buckets:
                add("ABSORPTION_PERSISTENCE", "Absorption-like observations persisted across adjacent non-overlapping subwindows; buyer identity and future direction remain unknown.", "corroborated")
        if m["replenishment_count"] >= p.replenishment_count_min:
            add("BID_REPLENISHMENT_WATCH", "Repeated depletion and recovery of the same displayed bid price followed observed aggressive sells at that price; replenishment is inferred, not a detected hidden order.", support_id=m["replenishment_event_id"])
        if depth_drop or spread_bad:
            add("LIQUIDITY_DETERIORATION", "Observed spread widening or a reduction of displayed bid quantity at comparable prices indicates weaker observed execution conditions; cancellations are unknown.", support_id=item.last_book.event_id if item.last_book else None)
        moves = [m[key] for key in ("bid_centroid_move_bps", "ask_centroid_move_bps") if m[key] is not None]
        if any(abs(value) >= p.centroid_move_bps for value in moves):
            add("LIQUIDITY_MIGRATION_WATCH", "The quantity-weighted center of displayed depth shifted within sufficiently overlapping observed prices; this is bounded liquidity redistribution, not identified order migration.", support_id=item.last_book.event_id if item.last_book else None)
        if m["large_print_count"]:
            add("LARGE_EXECUTED_PRINT", "An executed print is large relative to the preceding window's median print; trader identity and intent are unavailable.", support_id=m["large_print_event_id"])
        if active and selling and (depth_drop or (m["price_change_bps"] is not None and m["price_change_bps"] < -p.stable_return_bps)):
            add("SUPPLY_PRESSURE_WATCH", "Elevated aggressive selling accompanies falling prices or weaker comparable bid depth; this is distribution-like supply pressure, not proof of holder distribution.", "corroborated")
        oi, price = m["open_interest_change_fraction"], m["oi_price_change_bps"]
        if oi is not None and price is not None and abs(oi) >= p.oi_change_fraction and abs(price) >= p.oi_price_move_bps and oi * price < 0:
            add("OI_PRICE_DIVERGENCE", "Verified base-denominated open interest and same-instrument mark price moved in opposite directions; long/short initiation and liquidation causes remain unknown.", support_id=item.oi[-1]["event_id"])
        return result

    @staticmethod
    def _facts(metrics: dict) -> list[str]:
        facts = [f"Observed {metrics['trade_count']} executed prints in the current window and {metrics['baseline_trade_count']} in the preceding window."]
        for key, label in (("relative_trade_frequency", "Current/prior executed-print frequency"),
                           ("relative_quote_volume", "Current/prior quote-volume rate"),
                           ("sell_fraction", "Aggressive-sell share of executed quote volume"),
                           ("price_change_bps", "Current-window executed-price change in bps"),
                           ("spread_bps", "Latest observed spread in bps"),
                           ("common_bid_depth_change", "Displayed bid-depth fractional change at comparable prices"),
                           ("large_print_median_multiple", "Largest current print/prior median print"),
                           ("open_interest_change_fraction", "Verified same-instrument OI fractional change")):
            value = metrics.get(key)
            if value is not None:
                facts.append(f"{label}: {value:.6g}.")
        if metrics.get("replenishment_count"):
            facts.append(f"Observed {metrics['replenishment_count']} depletion/recovery cycles at bid price {metrics['replenishment_price']:.12g}, paired with executed selling.")
        return facts

    @staticmethod
    def _quality(blockers: list[str]) -> str:
        warmup = {"two_window_warmup", "insufficient_current_or_baseline_trades"}
        return "healthy" if not blockers else "warming_up" if set(blockers) <= warmup else "blocked"

    def _evaluate(self, item: _Market, event: MarketEvent) -> list[dict]:
        metrics, blockers, unavailable, ids = self._measure(item, event.received_ts_ms)
        quality = self._quality(blockers)
        if blockers:
            return self._end_active(item, event, "HYPOTHESIS_INVALIDATED", ", ".join(blockers), quality)
        candidates = self._candidates(item, metrics)
        emitted = []
        for kind, hypothesis in list(item.hypotheses.items()):
            if hypothesis["status"] == "active" and kind not in candidates:
                emitted.append(self._end(item, kind, event, "HYPOTHESIS_INVALIDATED",
                    "The observed conditions no longer meet this hypothesis's stated thresholds.", quality))
        for kind, candidate in candidates.items():
            previous = item.hypotheses.get(kind)
            if previous and previous["status"] == "active":
                continue
            if event.received_ts_ms - item.last_alert_ms.get(kind, 0) < self.cooldown_ms or candidate["support_id"] == item.last_support_id.get(kind):
                continue
            expiry = event.received_ts_ms + self.window_ms
            evidence = self._facts(metrics)
            alert = self._signal(item, event, kind, previous["status"] if previous else "OBSERVING",
                evidence, metrics, quality, ids, kind, expiry)
            alert.update(facts=evidence, inferences=[candidate["inference"]], unavailable=unavailable,
                         confidence=candidate["confidence"], parameters=asdict(self.parameters))
            item.hypotheses[kind] = {"kind": kind, "status": "active", "created_ts_ms": event.received_ts_ms,
                "expires_ts_ms": expiry, "confidence": candidate["confidence"], "inference": candidate["inference"],
                "evidence_event_ids": list(alert["evidence_event_ids"]), "signal_id": alert["id"], "reason": None}
            item.last_alert_ms[kind] = event.received_ts_ms
            item.last_support_id[kind] = candidate["support_id"]
            emitted.append(alert)
        return emitted

    def _signal(self, item: _Market, event: MarketEvent, state: str, previous: str, evidence: list,
                metrics: dict, quality: str, ids: list[str], kind: str, expiry: int) -> dict:
        item.transition_counter += 1
        identity = f"{item.venue}:{item.symbol}:{event.event_id}:{kind}:{state}:{item.transition_counter}"
        return {"id": "liq_" + hashlib.sha256(identity.encode()).hexdigest()[:24],
            "created_ts_ms": max(event.received_ts_ms, item.last_received_ms), "venue": item.venue,
            "symbol": item.symbol, "state": state, "previous_state": previous,
            "evidence": evidence, "evidence_event_ids": _unique(ids + [event.event_id]), "metrics": dict(metrics),
            "quality": quality, "probability": None, "channel": "liquidity", "hypothesis": True,
            "hypothesis_kind": kind, "expires_ts_ms": expiry, "source_event_id": event.event_id,
            "research_only": True, "threshold_version": THRESHOLD_VERSION}

    def _end(self, item: _Market, kind: str, event: MarketEvent, state: str, reason: str, quality: str) -> dict:
        hypothesis = item.hypotheses[kind]
        alert = self._signal(item, event, state, kind, [reason], {}, quality,
            hypothesis["evidence_event_ids"], kind, hypothesis["expires_ts_ms"])
        alert.update(facts=[reason], inferences=[], unavailable=list(UNAVAILABLE), confidence="unavailable",
                     original_signal_id=hypothesis["signal_id"])
        hypothesis["status"] = "expired" if state == "HYPOTHESIS_EXPIRED" else "invalidated"
        hypothesis["reason"] = reason
        hypothesis["ended_ts_ms"] = alert["created_ts_ms"]
        return alert

    def _end_active(self, item: _Market, event: MarketEvent, state: str, reason: str, quality: str) -> list[dict]:
        return [self._end(item, kind, event, state, reason, quality)
                for kind, value in item.hypotheses.items() if value["status"] == "active"]

    def _expire(self, item: _Market, event: MarketEvent) -> list[dict]:
        return [self._end(item, kind, event, "HYPOTHESIS_EXPIRED",
                    "The fixed evidence lifetime elapsed; a subsequent observation cannot extend the old hypothesis.", "blocked")
                for kind, value in item.hypotheses.items()
                if value["status"] == "active" and event.received_ts_ms >= value["expires_ts_ms"]]

    def snapshot(self, now_ms: int) -> list[dict]:
        result = []
        for item in self._markets.values():
            try:
                metrics, blockers, unavailable, ids = self._measure(item, now_ms)
            except (TypeError, ValueError, OverflowError) as exc:
                metrics, blockers, unavailable, ids = {}, ["invalid_derived_metrics:" + str(exc)[:120]], list(UNAVAILABLE), []
            quality = self._quality(blockers)
            candidates = self._candidates(item, metrics) if quality == "healthy" else {}
            hypotheses = []
            for value in item.hypotheses.values():
                view = {key: entry for key, entry in value.items() if key != "evidence_event_ids"}
                if view["status"] == "active" and now_ms >= view["expires_ts_ms"]:
                    view["status"] = "expired"
                    view["reason"] = "The fixed evidence lifetime elapsed."
                elif view["status"] == "active" and quality != "healthy":
                    view["status"] = "unavailable"
                    view["reason"] = ", ".join(blockers)
                elif view["status"] == "active" and view["kind"] not in candidates:
                    view["status"] = "invalidated"
                    view["reason"] = "Current observations no longer support the stated thresholds."
                remaining = max(0, view["expires_ts_ms"] - now_ms)
                freshness = ("fresh" if remaining > self.window_ms / 2 else "aging") if view["status"] == "active" else view["status"]
                view.update(active=view["status"] == "active", remaining_ms=max(0, view["expires_ts_ms"] - now_ms),
                    age_ms=max(0, now_ms - view["created_ts_ms"]),
                    evidence_freshness=freshness,
                    confidence=(view["confidence"] if freshness == "fresh" else "limited") if view["status"] == "active" else "unavailable",
                    evidence_event_ids=value["evidence_event_ids"][-20:],
                    evidence_event_count=len(value["evidence_event_ids"]),
                    evidence_event_ids_truncated=len(value["evidence_event_ids"]) > 20,
                    probability=None)
                hypotheses.append(view)
            active = [value for value in hypotheses if value["active"]]
            state_order = {"SUPPLY_PRESSURE_WATCH": 0, "LIQUIDITY_DETERIORATION": 1, "ABSORPTION_PERSISTENCE": 2}
            active.sort(key=lambda value: (state_order.get(value["kind"], 3), value["kind"]))
            facts = self._facts(metrics) if metrics else []
            result.append({"venue": item.venue, "symbol": item.symbol, "channel": "liquidity",
                "state": active[0]["kind"] if active else "OBSERVING", "quality": quality, "blockers": blockers,
                "metrics": metrics, "facts": facts, "evidence": facts,
                "inferences": [value["inference"] for value in active], "unavailable": unavailable,
                "limitations": list(LIMITATIONS), "hypotheses": hypotheses, "active_hypothesis_count": len(active),
                "evidence_event_ids": ids[-20:], "evidence_event_count": len(ids), "evidence_event_ids_truncated": len(ids) > 20,
                "probability": None, "rejected_events": item.rejected_events,
                "last_reset_reason": item.last_reset_reason, "threshold_version": THRESHOLD_VERSION,
                "parameters": asdict(self.parameters)})
        return sorted(result, key=lambda row: (row["quality"] != "healthy", -row["active_hypothesis_count"], row["venue"], row["symbol"]))
