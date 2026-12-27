"""Descriptive, receipt-aligned price discovery across verified public venues.

No quote conversion, interpolation, causal claim, forecast or order routing is
performed. Spot and perpetual prices are separate comparison groups; their
basis is reported only when base and quote assets match exactly.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import itertools
import math
import statistics

from .intelligence import checked_book
from .models import MarketEvent, Settings, finite_number


@dataclass(slots=True)
class _Market:
    venue: str
    symbol: str
    metadata: dict
    since_ms: int
    book: MarketEvent | None = None
    mid: float | None = None
    prices: deque = field(default_factory=deque)
    trades: deque = field(default_factory=deque)
    overflow_until_ms: int = 0
    last_receipt_ms: int = 0


class PriceDiscoveryEngine:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.window_ms = settings.cross_venue_window_seconds * 1000
        self._metadata: dict[tuple[str, str], dict] = {}
        self._markets: dict[tuple[str, str], _Market] = {}
        self._faults: dict[tuple[str, str], str] = {}

    def set_markets(self, venue: str, rows: list[dict]) -> None:
        """Runtime supplies active, verified metadata only, keeping memory bounded."""
        for row in rows:
            key = venue, row.get("symbol", "")
            if (not key[1] or row.get("eligible") is not True or
                    row.get("quantity_verified") is not True or
                    not all(isinstance(row.get(x), str) and row[x] for x in
                            ("base_asset", "quote_asset", "market_type"))):
                continue
            if key not in self._metadata and len(self._metadata) >= self.settings.max_symbols:
                continue
            old = self._metadata.get(key)
            if old and any(old.get(x) != row.get(x) for x in
                           ("base_asset", "quote_asset", "market_type", "quantity_verified")):
                self._markets.pop(key, None)
            self._metadata[key] = {name: row.get(name) for name in
                ("base_asset", "quote_asset", "market_type", "quantity_verified",
                 "contract_unit_currency", "settlement_asset", "native_symbol")}

    def forget(self, venue: str, symbol: str) -> None:
        key = venue, symbol
        self._markets.pop(key, None)
        self._metadata.pop(key, None)
        self._faults.pop(key, None)

    def _prune(self, item: _Market, timestamp: int) -> None:
        cutoff = timestamp - self.window_ms
        while item.trades and item.trades[0].received_ts_ms < cutoff:
            item.trades.popleft()
        while item.prices and item.prices[0][1] < cutoff - 1000:
            item.prices.popleft()

    def on_event(self, event: MarketEvent) -> None:
        if event.source != "live":
            return
        key = event.venue, event.symbol
        if event.kind == "quality":
            code = event.payload.get("code", event.payload.get("reason", "quality_fault"))
            if event.payload.get("severity") != "info" or code == "CONNECTED":
                for selected in list(self._markets):
                    if selected[0] == event.venue and event.symbol in ("*", selected[1]):
                        self._markets.pop(selected, None)
                        self._faults[selected] = str(code)
            return
        if event.kind not in {"trade", "book"} or key not in self._metadata:
            return
        item = self._markets.get(key)
        if item is None:
            if len(self._markets) >= self.settings.max_symbols:
                return
            item = self._markets[key] = _Market(*key, self._metadata[key], event.received_ts_ms)
        if event.received_ts_ms < item.last_receipt_ms:
            self._markets.pop(key, None)
            self._faults[key] = "receipt_clock_regression"
            return
        if item.last_receipt_ms and event.received_ts_ms-item.last_receipt_ms > self.settings.stale_after_ms:
            item = self._markets[key] = _Market(*key, self._metadata[key], event.received_ts_ms)
        try:
            if event.kind == "book":
                if event.payload.get("quantity_verified") is not True:
                    raise ValueError("Book quantity is not verified")
                bids, asks = checked_book(event.payload)
                item.mid = finite_number(bids[0][0] / 2 + asks[0][0] / 2, positive=True)
                item.book = event
                sample = (event.received_ts_ms // 1000, event.received_ts_ms, item.mid, event.event_id,
                          event.event_ts_ms)
                if item.prices and item.prices[-1][0] == sample[0]:
                    item.prices[-1] = sample
                else:
                    item.prices.append(sample)
            else:
                if (event.payload.get("side_verified") is not True or
                        event.payload.get("quantity_verified") is not True or
                        event.payload.get("side") not in {"buy", "sell"}):
                    raise ValueError("Trade side or units are not verified")
                price = finite_number(event.payload["price"], positive=True)
                quantity = finite_number(event.payload["quantity"], positive=True)
                finite_number(price * quantity, positive=True)
                self._prune(item, event.received_ts_ms)
                if len(item.trades) >= 20_000:
                    item.trades.popleft()
                    item.overflow_until_ms = event.received_ts_ms + self.window_ms
                item.trades.append(event)
        except (ValueError, TypeError, KeyError, OverflowError):
            self._markets.pop(key, None)
            self._faults[key] = "unverified_comparison_input"
            return
        item.last_receipt_ms = event.received_ts_ms
        self._faults.pop(key, None)
        self._prune(item, event.received_ts_ms)

    def _flow(self, item: _Market, timestamp: int) -> dict:
        self._prune(item, timestamp)
        midpoint = timestamp - self.window_ms // 2
        buy = sell = early = late = 0.0
        trades = [trade for trade in item.trades if trade.received_ts_ms <= timestamp and trade.event_ts_ms <= timestamp]
        for trade in trades:
            quote = float(trade.payload["price"]) * float(trade.payload["quantity"])
            if trade.payload["side"] == "buy":
                buy += quote
            else:
                sell += quote
            if trade.received_ts_ms < midpoint:
                early += quote
            else:
                late += quote
        ready = (timestamp - item.since_ms >= self.window_ms and
                 len(trades) >= self.settings.min_trades and
                 item.overflow_until_ms <= timestamp and bool(trades) and
                 timestamp - trades[-1].received_ts_ms <= self.settings.stale_after_ms)
        total = buy + sell
        return {"status": "observed" if ready else "insufficient_window",
                "window_start_ms": timestamp - self.window_ms, "window_end_ms": timestamp,
                "trade_count": len(trades), "buy_quote": buy, "sell_quote": sell,
                "total_quote": total, "imbalance": (buy - sell) / total if total else None,
                "early_half_quote": early, "late_half_quote": late,
                "buffer_exhausted": item.overflow_until_ms > timestamp,
                "first_event_id": trades[0].event_id if trades else None,
                "last_event_id": trades[-1].event_id if trades else None}

    def _pair(self, lhs: _Market, rhs: _Market, timestamp: int) -> dict:
        left = {p[0]: p for p in lhs.prices if p[1] <= timestamp and p[4] <= timestamp}
        right = {p[0]: p for p in rhs.prices if p[1] <= timestamp and p[4] <= timestamp}
        matched = [second for second in sorted(left.keys() & right.keys())
                   if abs(left[second][1] - right[second][1]) <= self.settings.cross_venue_max_skew_ms]
        spreads = [(right[s][2] / left[s][2] - 1) * 10000 for s in matched]
        current_spread = (rhs.mid / lhs.mid - 1) * 10000
        # The last observation is excluded from its own descriptive baseline.
        baseline = spreads[:-1]
        median = statistics.median(baseline) if len(baseline) >= 30 else None
        mad = statistics.median(abs(s - median) for s in baseline) if median is not None else None
        score = (current_spread - median) / (1.4826 * mad) if mad is not None and mad > 1e-12 else None
        returns_left = {s: math.log(left[s][2]) - math.log(left[s-1][2]) for s in left if s-1 in left}
        returns_right = {s: math.log(right[s][2]) - math.log(right[s-1][2]) for s in right if s-1 in right}
        correlations = []
        for lag in range(-3, 4):
            seconds = [s for s in returns_left if s + lag in returns_right and
                       abs((right[s+lag][1] - left[s][1]) - lag * 1000) <= self.settings.cross_venue_max_skew_ms and
                       abs((right[s+lag-1][1] - left[s-1][1]) - lag * 1000) <= self.settings.cross_venue_max_skew_ms]
            if len(seconds) < 30:
                continue
            xs, ys = [returns_left[s] for s in seconds], [returns_right[s+lag] for s in seconds]
            try:
                corr = statistics.correlation(xs, ys)
            except statistics.StatisticsError:
                continue
            if math.isfinite(corr):
                correlations.append({"lag_seconds": lag, "correlation": corr, "paired_returns": len(seconds)})
        best = max(correlations, key=lambda c: (abs(c["correlation"]), -abs(c["lag_seconds"])), default=None)
        return {"left": lhs.venue + "|" + lhs.symbol, "right": rhs.venue + "|" + rhs.symbol,
                "right_premium_bps": current_spread, "paired_price_samples": len(matched),
                "historical_median_bps": median, "median_absolute_deviation_bps": mad,
                "robust_deviation_score": score,
                "unusual_relative_to_observed_baseline": abs(score) >= 3.5 if score is not None else None,
                "lead_lag": {"status": "descriptive_only" if best else "insufficient_variation_or_pairs",
                    "best_observed": best, "candidates": correlations,
                    "clock": "local_receipt_seconds",
                    "positive_lag_means": "Left receipt returns precede right receipt returns",
                    "causality_established": False, "multiple_lags_tested": 7},
                "evidence_event_ids": [lhs.book.event_id, rhs.book.event_id]}

    def snapshot(self, timestamp: int) -> dict:
        groups: dict[tuple[str, str, str], list[_Market]] = {}
        eligible, excluded = [], []
        for key in self._metadata.keys() - self._markets.keys():
            excluded.append({"venue": key[0], "symbol": key[1], "reason": "no_verified_observations", "age_ms": None})
        for key, item in self._markets.items():
            self._prune(item, timestamp)
            age = timestamp - item.book.received_ts_ms if item.book else None
            if age is None or age < 0 or age > self.settings.stale_after_ms:
                excluded.append({"venue": key[0], "symbol": key[1], "reason": "missing_or_stale_book", "age_ms": age})
                continue
            if item.book.event_ts_ms > timestamp:
                excluded.append({"venue": key[0], "symbol": key[1], "reason": "exchange_event_after_as_of", "age_ms": age})
                continue
            identity = tuple(item.metadata[k] for k in ("base_asset", "quote_asset", "market_type"))
            groups.setdefault(identity, []).append(item)
            eligible.append(item)
        comparisons, bases = [], []
        for identity, items in sorted(groups.items()):
            newest = max(i.book.received_ts_ms for i in items)
            aligned = [i for i in items if newest - i.book.received_ts_ms <= self.settings.cross_venue_max_skew_ms]
            for item in items:
                if item not in aligned:
                    excluded.append({"venue": item.venue, "symbol": item.symbol, "reason": "cross_venue_receipt_skew"})
            median = statistics.median(i.mid for i in aligned)
            flows = {i.venue + "|" + i.symbol: self._flow(i, timestamp) for i in aligned}
            qualified = {k: v for k, v in flows.items() if v["status"] == "observed"}
            early_total = sum(v["early_half_quote"] for v in qualified.values())
            late_total = sum(v["late_half_quote"] for v in qualified.values())
            migration = []
            if len(qualified) >= 2 and early_total > 0 and late_total > 0:
                for key, flow in qualified.items():
                    before, after = flow["early_half_quote"] / early_total, flow["late_half_quote"] / late_total
                    migration.append({"market": key, "early_share": before, "late_share": after,
                                      "share_change_percentage_points": (after-before) * 100})
            signs = [1 if f["imbalance"] > .1 else -1 if f["imbalance"] < -.1 else 0 for f in qualified.values()]
            agreement = max(signs.count(1), signs.count(-1), signs.count(0)) / len(signs) if len(signs) >= 2 else None
            comparisons.append({"base_asset": identity[0], "quote_asset": identity[1], "market_type": identity[2],
                "status": "comparable" if len(aligned) >= 2 else "needs_another_fresh_venue",
                "median_mid": median, "venues": [{"venue": i.venue, "symbol": i.symbol,
                    "mid": i.mid, "deviation_from_median_bps": (i.mid / median - 1) * 10000,
                    "book_age_ms": timestamp-i.book.received_ts_ms,
                    "book_scope": i.book.payload.get("depth_coverage", i.book.payload.get("scope")),
                    "flow": flows[i.venue + "|" + i.symbol]} for i in aligned],
                "pairs": [self._pair(a, b, timestamp) for a, b in itertools.combinations(aligned, 2)],
                "flow_agreement_fraction": agreement, "flow_eligible_venues": len(signs),
                "flow_sign_deadband": .1, "volume_migration": migration})
        for spot in eligible:
            if spot.metadata["market_type"] != "spot":
                continue
            for perp in eligible:
                if (perp.metadata["market_type"] != "perpetual" or
                        any(spot.metadata[k] != perp.metadata[k] for k in ("base_asset", "quote_asset")) or
                        abs(spot.book.received_ts_ms-perp.book.received_ts_ms) > self.settings.cross_venue_max_skew_ms):
                    continue
                bases.append({"base_asset": spot.metadata["base_asset"], "quote_asset": spot.metadata["quote_asset"],
                    "spot": spot.venue + "|" + spot.symbol, "perpetual": perp.venue + "|" + perp.symbol,
                    "perpetual_premium_bps": (perp.mid / spot.mid - 1) * 10000,
                    "evidence_event_ids": [spot.book.event_id, perp.book.event_id]})
        return {"groups": comparisons, "spot_perpetual_basis": bases, "excluded": excluded,
                "recent_resets": [{"venue": v, "symbol": s, "reason": reason} for (v, s), reason in self._faults.items()],
                "window_ms": self.window_ms, "receipt_skew_limit_ms": self.settings.cross_venue_max_skew_ms,
                "quote_conversion": "none; USD, USDT and USDC remain distinct",
                "limitations": ["Provider-visible public flow only; silent trade omissions may be undetectable",
                    "Receipt-clock lead/lag is sensitive to batching, network paths and sampling",
                    "Descriptive correlations and divergences are not calibrated predictions or executable arbitrage",
                    "Volumes are compared only within identical base, quote and market-type groups"],
                "probabilities_calibrated": False}
