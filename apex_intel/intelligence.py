"""Deterministic, bounded evidence engine. Thresholds are hypotheses, not forecasts."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import hashlib
import math
import statistics
from typing import Any

from .models import MarketEvent, Settings, finite_number

STATES = ("RADAR", "ACCUMULATION_WATCH", "PRE_BREAKOUT", "BREAKOUT_CONFIRMED",
          "MOMENTUM_EXPANSION", "DISTRIBUTION_WARNING", "INVALIDATED")
MAX_TRADES_PER_INSTRUMENT = 20_000


def analysis_book_sequence(payload: dict) -> int | None:
    """Use local projection order after native continuity has been validated.

    Some exchanges reset their native sequence while preserving the previous
    link. That native value remains in the event for audit; it is not a suitable
    monotonic counter for legacy consumers. Unreconstructed snapshots retain
    their existing native-sequence validation behavior.
    """
    if payload.get("reconstruction") is True:
        sequence = payload.get("analysis_sequence")
        if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
            raise ValueError("invalid_reconstruction_analysis_sequence")
        return sequence
    return payload.get("sequence")


def checked_book(payload: dict) -> tuple[list[tuple[float, float]], list[tuple[float, float]]]:
    """A full bounded snapshot is usable only if both sides are valid and uncrossed."""
    if payload.get("synchronized") is not True or payload.get("quantity_verified") is False:
        raise ValueError("unsynchronized_or_unknown_book_units")
    sides = []
    for key, reverse in (("bids", True), ("asks", False)):
        levels = payload.get(key)
        if not isinstance(levels, list) or not levels or len(levels) > 10_000:
            raise ValueError("empty_or_unbounded_book")
        parsed = [(finite_number(p, positive=True), finite_number(q, positive=True)) for p, q in levels]
        if len({p for p, _ in parsed}) != len(parsed):
            raise ValueError("duplicate_book_price")
        sides.append(sorted(parsed, reverse=reverse))
    bids, asks = sides
    if bids[0][0] >= asks[0][0]:
        raise ValueError("crossed_book")
    return bids, asks


@dataclass(slots=True)
class _Instrument:
    venue: str
    symbol: str
    trades: deque = field(default_factory=lambda: deque(maxlen=MAX_TRADES_PER_INSTRUMENT))
    book: MarketEvent | None = None
    book_levels: tuple | None = None
    state: str = "RADAR"
    state_since_ms: int = 0
    first_trade_ms: int | None = None
    last_trade_received_ms: int | None = None
    last_received_ms: int = 0
    last_event_times: dict = field(default_factory=dict)
    last_book_sequence: int | None = None
    blockers: set = field(default_factory=set)
    invalidation_price: float | None = None
    breakout_level: float | None = None
    breakout_price: float | None = None
    transition_counter: int = 0
    rejected_events: int = 0
    last_reset_reason: str | None = None
    seen: set = field(default_factory=set)
    seen_ids: deque = field(default_factory=deque)
    overflow_until_ms: int = 0
    last_evaluation_ms: int = 0


class IntelligenceEngine:
    def __init__(self, settings: Settings):
        self.settings = settings
        self._markets: dict[tuple[str, str], _Instrument] = {}

    def forget(self, venue: str, symbol: str) -> None:
        """Release inactive streaming state after subscription rotation."""
        self._markets.pop((venue, symbol), None)

    def _market(self, event: MarketEvent) -> _Instrument:
        key = event.venue, event.symbol
        if key not in self._markets:
            if len(self._markets) >= self.settings.max_symbols:
                raise ValueError("Maximum monitored instruments reached")
            self._markets[key] = _Instrument(*key)
        return self._markets[key]

    def _clear(self, item: _Instrument, reason: str) -> None:
        item.trades.clear()
        item.book = item.book_levels = None
        item.first_trade_ms = item.last_trade_received_ms = None
        item.last_event_times.clear()
        item.last_book_sequence = None
        item.blockers = {reason}
        item.last_reset_reason = reason
        item.overflow_until_ms = 0

    def _reject(self, item: _Instrument, event: MarketEvent, reason: str) -> list[dict]:
        item.rejected_events += 1
        self._clear(item, reason)
        if item.state not in ("RADAR", "INVALIDATED"):
            return [self._transition(item, "INVALIDATED", event, {}, [reason], "blocked")]
        return []

    def on_event(self, event: MarketEvent) -> list[dict]:
        if event.kind == "quality":
            if event.payload.get("severity") == "info":
                return []
            selected = [m for (venue, symbol), m in self._markets.items()
                        if venue == event.venue and (event.symbol == "*" or symbol == event.symbol)]
            result = []
            for item in selected:
                result.extend(self._reject(item, event, str(event.payload.get("reason") or event.payload.get("message") or "feed_quality_fault")))
            return result
        if event.kind not in ("trade", "book"):
            return []
        item = self._market(event)
        if event.event_id in item.seen:
            return []
        item.seen.add(event.event_id)
        item.seen_ids.append(event.event_id)
        if len(item.seen_ids) > 40_000:
            item.seen.discard(item.seen_ids.popleft())
        if event.received_ts_ms < item.last_received_ms:
            return self._reject(item, event, "receive_order_regression")
        item.last_received_ms = event.received_ts_ms
        lag = event.received_ts_ms - event.event_ts_ms
        if lag < -self.settings.max_clock_skew_ms:
            return self._reject(item, event, "exchange_clock_ahead")
        if lag > self.settings.max_event_lag_ms:
            return self._reject(item, event, "delayed_event")
        last_ts = item.last_event_times.get(event.kind, 0)
        if event.event_ts_ms < last_ts:
            return self._reject(item, event, "exchange_timestamp_regression")
        item.last_event_times[event.kind] = event.event_ts_ms
        try:
            if event.kind == "trade":
                return self._trade(item, event)
            return self._book(item, event)
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            return self._reject(item, event, "invalid_market_payload:" + str(exc)[:120])

    def _trade(self, item: _Instrument, event: MarketEvent) -> list[dict]:
        payload = event.payload
        if payload.get("quantity_verified") is False or payload.get("side") not in ("buy", "sell"):
            raise ValueError("unverified_quantity_or_aggressor_side")
        price = finite_number(payload["price"], positive=True)
        quantity = finite_number(payload["quantity"], positive=True)
        quote = finite_number(payload.get("quote_quantity", price * quantity), positive=True)
        if not math.isclose(quote, price * quantity, rel_tol=1e-6, abs_tol=1e-8):
            raise ValueError("quote_quantity_unit_mismatch")
        emitted = []
        if item.last_trade_received_ms is not None and event.received_ts_ms - item.last_trade_received_ms > self.settings.stale_after_ms:
            emitted.extend(self._reject(item, event, "trade_stream_gap"))
        item.last_trade_received_ms = event.received_ts_ms
        item.first_trade_ms = item.first_trade_ms or event.received_ts_ms
        if len(item.trades) == item.trades.maxlen:
            item.overflow_until_ms = max(item.overflow_until_ms, item.trades[0].received_ts_ms + self.settings.baseline_window_seconds * 1000)
        item.trades.append(event)
        item.blockers.clear()
        self._prune(item, event.received_ts_ms)
        emitted.extend(self._evaluate(item, event))
        return emitted

    def _book(self, item: _Instrument, event: MarketEvent) -> list[dict]:
        levels = checked_book(event.payload)
        sequence = analysis_book_sequence(event.payload)
        if sequence is not None:
            if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
                raise ValueError("invalid_book_sequence")
            if item.last_book_sequence is not None:
                if sequence == item.last_book_sequence:
                    if event.payload.get("sequence_contiguous"):
                        return []
                    if item.book_levels is not None and levels != item.book_levels:
                        raise ValueError("same_sequence_conflicting_snapshot")
                    # A fresh atomic observation of unchanged depth refreshes liveness.
                if sequence < item.last_book_sequence:
                    raise ValueError("book_sequence_regression")
                if event.payload.get("sequence_contiguous") and sequence != item.last_book_sequence + 1:
                    raise ValueError("book_sequence_gap")
            item.last_book_sequence = sequence
        item.book = event
        item.book_levels = levels
        # Lifecycle decisions are driven by an actual new trade; snapshots only refresh liquidity evidence.
        return []

    def _prune(self, item: _Instrument, timestamp: int) -> None:
        cutoff = timestamp - self.settings.baseline_window_seconds * 1000
        while item.trades and item.trades[0].received_ts_ms < cutoff:
            item.trades.popleft()

    def _measure(self, item: _Instrument, timestamp: int) -> tuple[dict, list[str], list[str]]:
        self._prune(item, timestamp)
        cutoff = timestamp - self.settings.feature_window_seconds * 1000
        current = [event for event in item.trades if event.received_ts_ms >= cutoff]
        baseline = [event for event in item.trades if event.received_ts_ms < cutoff]
        blockers = sorted(item.blockers)
        limitations = ["Thresholds are uncalibrated research hypotheses; no probability is estimated."]
        if not current or item.last_trade_received_ms is None or timestamp - item.last_trade_received_ms > self.settings.stale_after_ms:
            blockers.append("stale_or_missing_trades")
        if len(current) < self.settings.min_trades:
            blockers.append("insufficient_trades")
        observed_ms = 0 if item.first_trade_ms is None else timestamp - item.first_trade_ms
        if observed_ms < self.settings.min_window_seconds * 1000:
            blockers.append("observation_warmup")
        if item.overflow_until_ms > timestamp:
            blockers.append("trade_buffer_capacity_exceeded")
        metrics: dict[str, Any] = {"price": None, "trade_count": len(current), "baseline_trade_count": len(baseline),
            "observation_seconds": round(observed_ms / 1000, 3), "window_seconds": self.settings.feature_window_seconds,
            "quote_volume": 0.0, "quote_delta": 0.0, "base_cvd": 0.0, "flow_imbalance": None,
            "relative_quote_volume": None, "range_bps": None, "spread_bps": None, "book_imbalance": None,
            "book_scope": None, "large_trade_median_multiple": None, "trade_frequency_per_second": None,
            "book_age_ms": None, "trade_age_ms": None, "book_transport_lag_ms": None,
            "invalidation_price": item.invalidation_price, "breakout_level": item.breakout_level}
        if item.last_trade_received_ms:
            metrics["trade_age_ms"] = max(0, timestamp - item.last_trade_received_ms)
        if current:
            prices = [finite_number(t.payload["price"], positive=True) for t in current]
            quantities = [finite_number(t.payload["quantity"], positive=True) for t in current]
            quotes = [p * q for p, q in zip(prices, quantities)]
            buys = sum(q for q, t in zip(quotes, current) if t.payload["side"] == "buy")
            sells = sum(quotes) - buys
            metrics.update(price=prices[-1], quote_volume=sum(quotes), quote_delta=buys - sells,
                flow_imbalance=(buys - sells) / sum(quotes), range_bps=(max(prices) / min(prices) - 1) * 10_000,
                base_cvd=sum(q if t.payload["side"] == "buy" else -q for q, t in zip(quantities, current)),
                range_low=min(prices), range_high=max(prices),
                large_trade_median_multiple=max(quotes) / statistics.median(quotes),
                trade_frequency_per_second=len(current) / max(1.0, min(self.settings.feature_window_seconds, observed_ms / 1000)))
            if baseline and cutoff - baseline[0].received_ts_ms >= self.settings.min_window_seconds * 1000:
                base_quote = sum(finite_number(t.payload["price"]) * finite_number(t.payload["quantity"]) for t in baseline)
                base_seconds = (cutoff - baseline[0].received_ts_ms) / 1000
                current_seconds = self.settings.feature_window_seconds
                if base_quote > 0:
                    metrics["relative_quote_volume"] = (sum(quotes) / current_seconds) / (base_quote / base_seconds)
            else:
                blockers.append("baseline_warmup")
        if item.book is None or timestamp - item.book.received_ts_ms > self.settings.stale_after_ms:
            blockers.append("stale_or_missing_book")
        elif item.book_levels:
            book = item.book
            bids, asks = item.book_levels
            bid, ask = bids[0][0], asks[0][0]
            bid_quote = sum(p * q for p, q in bids)
            ask_quote = sum(p * q for p, q in asks)
            spread = (ask - bid) / ((ask + bid) / 2) * 10_000
            metrics.update(spread_bps=spread, book_imbalance=(bid_quote - ask_quote) / (bid_quote + ask_quote),
                bid_depth_quote=bid_quote, ask_depth_quote=ask_quote, best_bid=bid, best_ask=ask,
                book_scope=book.payload.get("scope", "unspecified_snapshot"), book_age_ms=max(0, timestamp - book.received_ts_ms))
            if spread > self.settings.max_spread_bps:
                blockers.append("spread_exceeds_limit")
            if book.payload.get("event_time_verified") is False or book.payload.get("exchange_timestamp_available") is False:
                limitations.append("Book timestamp is local receive time; exchange-to-client depth latency is unavailable.")
            else:
                metrics["book_transport_lag_ms"] = book.received_ts_ms - book.event_ts_ms
            limitations.append("Displayed liquidity is a bounded snapshot and may be cancelled; it is not executed demand.")
        return metrics, list(dict.fromkeys(blockers)), limitations

    def _evaluate(self, item: _Instrument, event: MarketEvent) -> list[dict]:
        # Preserve tick ingestion while bounding O(window) feature work on small PCs.
        if event.received_ts_ms - item.last_evaluation_ms < 1000:
            return []
        item.last_evaluation_ms = event.received_ts_ms
        metrics, blockers, _ = self._measure(item, event.received_ts_ms)
        if blockers:
            return []
        price, flow = metrics["price"], metrics["flow_imbalance"]
        volume = metrics["relative_quote_volume"]
        book_imbalance = metrics["book_imbalance"]
        if price is None or volume is None or flow is None or book_imbalance is None:
            return []
        next_state = None
        reasons = []
        if item.state not in ("RADAR", "INVALIDATED") and item.invalidation_price and price <= item.invalidation_price:
            next_state, reasons = "INVALIDATED", ["Observed trade broke the frozen setup invalidation level."]
        elif item.state == "RADAR" and flow >= 0.15 and volume >= 1.15:
            next_state, reasons = "ACCUMULATION_WATCH", ["Aggressive net buying and elevated quote-volume rate."]
            item.invalidation_price = metrics["range_low"] * 0.999
        elif item.state == "ACCUMULATION_WATCH":
            if flow <= -0.15:
                next_state, reasons = "INVALIDATED", ["Executed flow reversed toward selling."]
            elif event.received_ts_ms - item.state_since_ms >= self.settings.min_window_seconds * 1000 and flow >= 0.20 and volume >= 1.25 and book_imbalance >= 0.10 and metrics["range_bps"] <= 35:
                next_state, reasons = "PRE_BREAKOUT", ["Persistent aggressive buying, compressed trade range and positive displayed-depth imbalance."]
                item.breakout_level = metrics["range_high"]
        elif item.state == "PRE_BREAKOUT":
            if flow <= -0.15:
                next_state, reasons = "INVALIDATED", ["Pre-breakout executed buying failed."]
            elif event.kind == "trade" and item.breakout_level and price >= item.breakout_level * 1.0015 and flow >= 0.20 and volume >= 1.50:
                next_state, reasons = "BREAKOUT_CONFIRMED", ["Actual trade displaced at least 15 bps beyond the frozen range with executed-flow and volume confirmation."]
                item.breakout_price = price
        elif item.state in ("BREAKOUT_CONFIRMED", "MOMENTUM_EXPANSION"):
            if flow <= -0.15:
                next_state, reasons = "DISTRIBUTION_WARNING", ["Recent aggressive selling dominates after confirmed expansion."]
            elif item.state == "BREAKOUT_CONFIRMED" and item.breakout_price and price >= item.breakout_price * 1.005 and flow >= 0.15:
                next_state, reasons = "MOMENTUM_EXPANSION", ["Observed price expanded a further 50 bps with positive executed flow."]
        elif item.state == "DISTRIBUTION_WARNING" and flow <= -0.30:
            next_state, reasons = "INVALIDATED", ["Persistent aggressive selling invalidated continuation."]
        elif item.state == "INVALIDATED" and event.received_ts_ms - item.state_since_ms >= self.settings.baseline_window_seconds * 1000:
            next_state, reasons = "RADAR", ["Cooldown elapsed with a fresh valid observation window."]
            item.invalidation_price = item.breakout_level = item.breakout_price = None
        if next_state:
            return [self._transition(item, next_state, event, metrics, reasons, "healthy")]
        return []

    def _transition(self, item: _Instrument, new_state: str, event: MarketEvent, metrics: dict, evidence: list[str], quality: str) -> dict:
        old_state = item.state
        item.state, item.state_since_ms = new_state, event.received_ts_ms
        item.transition_counter += 1
        ids = [e.event_id for e in item.trades]
        if item.book:
            ids.append(item.book.event_id)
        if event.event_id not in ids:
            ids.append(event.event_id)
        identity = f"{item.venue}:{item.symbol}:{event.event_id}:{old_state}:{new_state}:{item.transition_counter}"
        return {"id": "sig_" + hashlib.sha256(identity.encode()).hexdigest()[:24],
            "created_ts_ms": event.received_ts_ms, "venue": item.venue, "symbol": item.symbol,
            "state": new_state, "previous_state": old_state, "evidence": evidence,
            "evidence_event_ids": ids, "metrics": {**metrics, "invalidation_price": item.invalidation_price, "breakout_level": item.breakout_level}, "invalidation_price": item.invalidation_price,
            "probability": None, "quality": quality, "source_event_id": event.event_id,
            "research_only": True, "threshold_version": "v0.1-hypotheses"}

    def snapshot(self, now_ms: int) -> list[dict]:
        result = []
        for item in self._markets.values():
            metrics, blockers, limitations = self._measure(item, now_ms)
            warm = {"insufficient_trades", "observation_warmup", "baseline_warmup"}
            quality = "healthy" if not blockers else "warming_up" if set(blockers) <= warm else "blocked"
            evidence = []
            if metrics["flow_imbalance"] is not None:
                evidence.append(f"Executed-flow imbalance {metrics['flow_imbalance']:.3f} over the trailing window.")
            if metrics["relative_quote_volume"] is not None:
                evidence.append(f"Quote-volume rate {metrics['relative_quote_volume']:.2f}x the preceding observation window.")
            if metrics["book_imbalance"] is not None:
                evidence.append(f"Displayed-depth imbalance {metrics['book_imbalance']:.3f}; cancellations remain possible.")
            result.append({"venue": item.venue, "symbol": item.symbol, "state": item.state,
                "state_since_ms": item.state_since_ms, "quality": quality, "blockers": blockers,
                "metrics": metrics, "evidence": evidence, "limitations": limitations,
                "evidence_event_ids": [e.event_id for e in list(item.trades)[-20:]],
                "invalidation_price": item.invalidation_price, "probability": None,
                "rejected_events": item.rejected_events, "last_reset_reason": item.last_reset_reason})
        state_order = {"PRE_BREAKOUT": 0, "ACCUMULATION_WATCH": 1, "BREAKOUT_CONFIRMED": 2, "MOMENTUM_EXPANSION": 3, "RADAR": 4, "DISTRIBUTION_WARNING": 5, "INVALIDATED": 6}
        return sorted(result, key=lambda row: (row["quality"] != "healthy", state_order[row["state"]], row["venue"], row["symbol"]))
