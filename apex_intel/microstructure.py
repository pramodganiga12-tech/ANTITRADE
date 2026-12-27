"""Displayed-depth measurements and static execution-cost research.

Recorded size reductions are deliberately not relabelled cancellations. The
aggregated L2 feed cannot attribute those reductions to individual orders.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal, localcontext
from typing import Callable

from .models import MarketEvent, Settings, finite_number
from .orderbook import decimal_value, price_band_edges


def known_levels(book: dict, side: str) -> list[tuple[Decimal, Decimal]]:
    if side not in {"bids", "asks"}:
        raise ValueError("Unknown order-book side")
    if book.get("valid") is not True or book.get("quantity_verified") is not True:
        raise ValueError("A synchronized book with verified base units is required")
    boundary_key = "known_bid_price_floor" if side == "bids" else "known_ask_price_ceiling"
    boundary = book.get(boundary_key)
    boundary = decimal_value(boundary, positive=True) if boundary is not None else None
    levels = []
    seen = set()
    decimal_view = book.get("validated_decimal_depth") is True
    previous = None
    for price, quantity in book.get(side, []):
        if decimal_view:
            # Internal OrderBookEngine measurement view: preserve exact verified
            # values rather than format and reparse the entire deep book.
            if (not isinstance(price, Decimal) or not isinstance(quantity, Decimal)
                    or not price.is_finite() or not quantity.is_finite() or price <= 0 or quantity <= 0):
                raise ValueError("Malformed verified Decimal measurement depth")
            p, q = price, quantity
            if previous is not None and (p >= previous if side == "bids" else p <= previous):
                raise ValueError("Decimal measurement levels must be unique and sorted")
            previous = p
        else:
            p, q = decimal_value(price, positive=True), decimal_value(quantity, positive=True)
            if p in seen:
                raise ValueError("Duplicate decimal price in displayed depth")
            seen.add(p)
        if boundary is None or (p >= boundary if side == "bids" else p <= boundary):
            levels.append((p, q))
    return levels if decimal_view else sorted(levels, reverse=side == "bids")


def displayed_impact(book: dict, *, side: str, quantity_base, timestamp: int,
                     stale_after_ms: int, participation=1, fee_bps=0) -> dict:
    """Sweep observed price levels, with no refill, queue or latency assumption."""
    if side not in {"buy", "sell"}:
        raise ValueError("side must be buy or sell")
    requested = decimal_value(str(quantity_base) if not isinstance(quantity_base, bool) else quantity_base, positive=True)
    fraction = decimal_value(str(participation) if not isinstance(participation, bool) else participation, positive=True)
    fee = decimal_value(str(fee_bps) if not isinstance(fee_bps, bool) else fee_bps)
    if fraction > 1 or fee > 1000:
        raise ValueError("Participation must be <=1 and fee_bps <=1000")
    stamp = book.get("last_received_ts_ms")
    if type(stamp) is not int or not 0 <= timestamp-stamp <= stale_after_ms:
        raise ValueError("A fresh book is required for displayed-cost research")
    bids, asks = known_levels(book, "bids"), known_levels(book, "asks")
    if not bids or not asks or bids[0][0] >= asks[0][0]:
        raise ValueError("Verified executable depth is unavailable")
    with localcontext() as context:
        context.prec = 64
        mid = (bids[0][0] + asks[0][0]) / 2
        remaining, gross, count, worst = requested, Decimal(0), 0, None
        for p, q in asks if side == "buy" else bids:
            fill = min(remaining, q * fraction)
            if fill:
                gross += fill * p
                remaining -= fill
                count += 1
                worst = p
            if remaining == 0:
                break
        filled = requested - remaining
        vwap = gross / filled if filled else None
        fees = gross * fee / 10000
        cost = ((vwap / mid - 1) * (1 if side == "buy" else -1) * 10000) if vwap else None
        return {"venue": book.get("venue"), "symbol": book.get("symbol"), "side": side,
            "status": "covered_by_displayed_depth" if remaining == 0 else "partial_known_depth",
            "requested_base": str(requested), "filled_base": str(filled), "unfilled_base": str(remaining),
            "participation": str(fraction), "reference_mid": str(mid),
            "displayed_vwap": str(vwap) if vwap is not None else None,
            "worst_displayed_price": str(worst) if worst is not None else None,
            "quote_notional": str(gross), "fee_quote": str(fees), "fee_bps": str(fee),
            "cost_from_mid_bps": str(cost) if cost is not None else None,
            "cost_including_fee_bps": str(cost + fee) if cost is not None else None,
            "levels_used": count, "observed_ts_ms": stamp, "evaluated_ts_ms": timestamp,
            "evidence_event_ids": [v for v in (book.get("snapshot_event_id"), book.get("current_event_id")) if v],
            "epoch_id": book.get("epoch_id"), "sequence": book.get("sequence"), "source": book.get("source"),
            "depth_coverage": book.get("depth_coverage"), "quote_asset": book.get("quote_asset"),
            "assumptions": ["Static visible book; no forecast of subsequent liquidity",
                "Participation is applied to each displayed price level",
                "Unknown depth, latency, hidden liquidity, adverse selection and queue priority are not simulated",
                "Partial fills are not extrapolated to a price for the remaining quantity"],
            "orders_submitted": False}


@dataclass(slots=True)
class _Depth:
    venue: str
    symbol: str
    epoch_id: str | None = None
    since_ms: int = 0
    last_sample_ms: int = 0
    last_receipt_ms: int = 0
    latest: dict = field(default_factory=dict)
    history: deque = field(default_factory=deque)
    changes: deque = field(default_factory=deque)
    trades: deque = field(default_factory=deque)
    overflow_until_ms: int = 0


class MicrostructureEngine:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.window_ms = settings.liquidity_window_seconds * 1000
        self._markets: dict[tuple[str, str], _Depth] = {}

    def forget(self, venue: str, symbol: str) -> None:
        self._markets.pop((venue, symbol), None)

    def _prune(self, item: _Depth, timestamp: int) -> None:
        cutoff = timestamp - self.window_ms
        while item.changes and item.changes[0][0] < cutoff:
            item.changes.popleft()
        while item.trades and item.trades[0].received_ts_ms < cutoff:
            item.trades.popleft()
        history_cutoff = timestamp-max(self.window_ms,
            self.settings.microstructure_history_samples*self.settings.microstructure_sample_ms)
        while item.history and item.history[0]["observed_ts_ms"] < history_cutoff:
            item.history.popleft()

    def on_event(self, event: MarketEvent, levels: Callable[[str, str], dict]) -> None:
        if event.source != "live":
            return
        if event.kind == "quality":
            if (event.payload.get("severity") != "info" or
                    event.payload.get("code", event.payload.get("reason")) == "CONNECTED"):
                for key in list(self._markets):
                    if key[0] == event.venue and event.symbol in {"*", key[1]}:
                        self._markets.pop(key, None)
            return
        if event.kind not in {"book", "trade"}:
            return
        if event.kind == "book" and event.payload.get("reconstruction") is not True:
            return
        if event.kind == "trade":
            if event.payload.get("quantity_verified") is not True or event.payload.get("side_verified") is not True:
                return
            try:
                finite_number(event.payload.get("quantity"), positive=True)
                finite_number(event.payload.get("price"), positive=True)
                if event.payload.get("side") not in {"buy", "sell"}:
                    return
            except (ValueError, TypeError, OverflowError):
                return
        key = event.venue, event.symbol
        item = self._markets.get(key)
        if item is None:
            if len(self._markets) >= self.settings.max_symbols:
                return
            item = self._markets[key] = _Depth(*key, since_ms=event.received_ts_ms)
        if item.last_receipt_ms and event.received_ts_ms < item.last_receipt_ms:
            self._markets.pop(key, None)
            return
        if item.last_receipt_ms and event.received_ts_ms-item.last_receipt_ms > self.settings.stale_after_ms:
            item = self._markets[key] = _Depth(*key, since_ms=event.received_ts_ms)
        item.last_receipt_ms = event.received_ts_ms
        self._prune(item, event.received_ts_ms)
        if event.kind == "trade":
            if len(item.trades) >= 20_000:
                item.trades.popleft()
                item.overflow_until_ms = event.received_ts_ms + self.window_ms
            item.trades.append(event)
            return
        epoch = event.payload.get("epoch_id")
        if item.epoch_id and item.epoch_id != epoch:
            item = self._markets[key] = _Depth(*key, since_ms=event.received_ts_ms)
            item.last_receipt_ms = event.received_ts_ms
        item.epoch_id = epoch
        change = event.payload.get("book_change_summary")
        if change:
            try:
                if not isinstance(change, dict):
                    raise ValueError("Malformed visible size summary")
                normalized = {name: str(decimal_value(change[name])) for name in
                    ("bid_added_base", "bid_reduced_base", "ask_added_base", "ask_reduced_base")}
                for value in normalized.values():
                    finite_number(value)
            except (ValueError, TypeError, KeyError, OverflowError):
                self._markets.pop(key, None)
                return
            if len(item.changes) >= 20_000:
                item.changes.popleft()
                item.overflow_until_ms = event.received_ts_ms + self.window_ms
            item.changes.append((event.received_ts_ms, event.event_id, normalized, event.event_ts_ms))
        if event.received_ts_ms - item.last_sample_ms < self.settings.microstructure_sample_ms:
            return
        book = levels(event.venue, event.symbol)
        try:
            stamp = book.get("last_received_ts_ms")
            if (type(stamp) is not int or not 0 <= event.received_ts_ms-stamp <= self.settings.stale_after_ms or
                    book.get("epoch_id") != epoch):
                raise ValueError("Depth snapshot is unavailable at the event receipt or belongs to another epoch")
            bids, asks = known_levels(book, "bids"), known_levels(book, "asks")
        except ValueError:
            self._markets.pop(key, None)
            return
        if not bids or not asks or bids[0][0] >= asks[0][0]:
            self._markets.pop(key, None)
            return
        widths = (10, 25, 50, 100)
        mid, edges = price_band_edges(bids[0][0], asks[0][0], widths)
        bands = [{"distance_bps": width} for width in widths]
        for label, side, boundary_key in (("bid", bids, "known_bid_price_floor"), ("ask", asks, "known_ask_price_ceiling")):
            totals = [[Decimal(0), Decimal(0), Decimal(0), 0] for _ in widths]
            for p, q in side:
                outer_edge = edges[widths[-1]][0 if label == "bid" else 1]
                outside = p < outer_edge if label == "bid" else p > outer_edge
                if outside:
                    break  # Compare exact prices, not a rounded ratio at the boundary.
                distance = abs(p / mid - 1) * 10000
                quote, weighted_distance = p*q, q*distance
                for width, totals_row in zip(widths, totals):
                    edge = edges[width][0 if label == "bid" else 1]
                    inside = p >= edge if label == "bid" else p <= edge
                    if inside:
                        totals_row[0] += q
                        totals_row[1] += quote
                        totals_row[2] += weighted_distance
                        totals_row[3] += 1
            for width, row, totals_row in zip(widths, bands, totals):
                base, quote, weighted, count = totals_row
                centroid = weighted / base if base else None
                boundary = book.get(boundary_key)
                edge = edges[width][0 if label == "bid" else 1]
                complete = boundary is None or (decimal_value(boundary) <= edge if label == "bid" else decimal_value(boundary) >= edge)
                complete = complete and book.get("measurement_distance_bps", widths[-1]) >= width
                row.update({label + "_base": float(base), label + "_quote": float(quote),
                            label + "_levels": count, label + "_distance_centroid_bps": float(centroid) if centroid is not None else None,
                            label + "_band_complete": complete})
        near = bands[1]
        previous = item.latest.get("bands", [None, None])[1] if item.latest else None
        comparable = (previous is not None and event.received_ts_ms-item.last_sample_ms <= self.settings.stale_after_ms
                      and all(near[k] and previous[k] for k in ("bid_band_complete", "ask_band_complete")))
        change_summary = {}
        for label in ("bid", "ask"):
            prior = previous[label + "_quote"] if comparable else 0
            change_summary[label + "_depth_drop_fraction"] = max(0., 1-near[label + "_quote"]/prior) if prior > 0 else None
            a, b = (near[label + "_distance_centroid_bps"], previous[label + "_distance_centroid_bps"]) if comparable else (None, None)
            change_summary[label + "_distance_migration_bps"] = a-b if a is not None and b is not None else None
        current = {"venue": event.venue, "symbol": event.symbol, "observed_ts_ms": event.received_ts_ms,
            "event_ts_ms": event.event_ts_ms,
            "mid": float(mid), "spread_bps": float((asks[0][0]-bids[0][0])/mid*10000), "bands": bands,
            "sample_interval_ms": self.settings.microstructure_sample_ms,
            "comparison_interval_ms": event.received_ts_ms-item.last_sample_ms if comparable else None,
            "depth_change": change_summary, "quote_asset": book.get("quote_asset"), "base_asset": book.get("base_asset"),
            "market_type": book.get("market_type"), "depth_coverage": book.get("depth_coverage"),
            "bid_levels": book.get("bid_levels"), "ask_levels": book.get("ask_levels"),
            "known_bid_price_floor": book.get("known_bid_price_floor"), "known_ask_price_ceiling": book.get("known_ask_price_ceiling"),
            "full_depth_known": book.get("full_depth_known", False), "continuity_verified": book.get("continuity_verified", False),
            "gap_detection": book.get("gap_detection"), "epoch_id": item.epoch_id,
            "evidence_event_ids": [event.event_id, *event.payload.get("source_event_ids", [])]}
        # Capacity is a displayed-depth scenario under an explicit participation
        # fraction, never a claim about sustainable strategy size.
        capacity = bands[2]
        current["displayed_capacity_50bps"] = {"participation": self.settings.paper_participation,
            "buy_base": capacity["ask_base"] * self.settings.paper_participation,
            "sell_base": capacity["bid_base"] * self.settings.paper_participation,
            "buy_quote": capacity["ask_quote"] * self.settings.paper_participation,
            "sell_quote": capacity["bid_quote"] * self.settings.paper_participation,
            "buy_band_complete": capacity["ask_band_complete"], "sell_band_complete": capacity["bid_band_complete"],
            "sustainable_strategy_capacity_estimated": False}
        item.latest = current
        item.last_sample_ms = event.received_ts_ms
        item.history.append({"observed_ts_ms": current["observed_ts_ms"], "mid": current["mid"],
                             "event_ts_ms": current["event_ts_ms"],
                             "bands": bands, "evidence_event_ids": current["evidence_event_ids"]})
        while len(item.history) > self.settings.microstructure_history_samples:
            item.history.popleft()

    def snapshot(self, timestamp: int) -> list[dict]:
        output = []
        for _, item in sorted(self._markets.items()):
            if not item.latest or item.last_sample_ms > timestamp or item.latest["event_ts_ms"] > timestamp:
                continue
            self._prune(item, timestamp)
            sums = {name: 0. for name in ("bid_added_base", "bid_reduced_base", "ask_added_base", "ask_reduced_base")}
            changes_available = [(stamp, identity, changes) for stamp, identity, changes, event_stamp in item.changes
                                 if stamp <= timestamp and event_stamp <= timestamp]
            for _, _, changes in changes_available:
                for name in sums:
                    sums[name] += float(changes.get(name, 0))
            trades_available = [e for e in item.trades if e.received_ts_ms <= timestamp and e.event_ts_ms <= timestamp]
            buy = sum(float(e.payload["quantity"]) for e in trades_available if e.payload["side"] == "buy")
            sell = sum(float(e.payload["quantity"]) for e in trades_available if e.payload["side"] == "sell")
            age = timestamp - item.last_sample_ms
            output.append({**item.latest, "age_ms": age,
                "status": "observed" if 0 <= age <= self.settings.stale_after_ms else "stale",
                "flow_accounting": {**sums, "executed_buy_base": buy, "executed_sell_base": sell,
                    "window_start_ms": timestamp-self.window_ms, "window_end_ms": timestamp,
                    "continuous_observation_ms": max(0, timestamp-item.since_ms),
                    "full_window_observed": timestamp-item.since_ms >= self.window_ms and item.overflow_until_ms <= timestamp
                        and 0 <= age <= self.settings.stale_after_ms,
                    "buffer_exhausted": item.overflow_until_ms > timestamp,
                    "observed_updates": len(changes_available), "observed_trades": len(trades_available),
                    "cancelled_base": None, "executed_to_cancelled_ratio": None,
                    "attribution": "Executed trades and visible reductions are separate, potentially overlapping observations; do not subtract to infer cancellations"},
                "history": [row for row in item.history if row["observed_ts_ms"] <= timestamp and row["event_ts_ms"] <= timestamp], "limits": [
                    "Displayed public liquidity, not institutional identities or hidden-order ownership",
                    "Depth changes and relative centroid migration are descriptive sampled measurements",
                    "Band completeness refers to the published feed's known range",
                    "Exact cancelled volume requires order-level events unavailable on these public L2 feeds"]})
        return output
