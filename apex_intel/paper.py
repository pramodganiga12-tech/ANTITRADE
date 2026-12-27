"""Conservative spot-only simulated fills. There is no exchange order interface."""
from __future__ import annotations

from copy import deepcopy
import hashlib
import math
from typing import Any

from .intelligence import analysis_book_sequence, checked_book
from .models import MarketEvent, Settings, finite_number, now_ms


class PaperEngine:
    def __init__(self, settings: Settings):
        self.settings = settings
        for value in (settings.paper_participation, settings.paper_fee_bps, settings.paper_slippage_bps, settings.paper_initial_cash, settings.paper_order_quote):
            finite_number(value)
        if not 0 < settings.paper_participation <= 1 or settings.paper_fee_bps < 0 or not 0 <= settings.paper_slippage_bps < 10_000:
            raise ValueError("Invalid paper participation or execution cost settings")
        if settings.paper_initial_cash <= 0 or settings.paper_order_quote <= 0 or settings.paper_max_positions < 1:
            raise ValueError("Invalid paper account limits")
        self.cash = float(settings.paper_initial_cash)
        self.realized_pnl = 0.0
        self.fees_paid = 0.0
        self.positions: dict[str, dict] = {}
        self.pending: dict[str, dict] = {}
        self.marks: dict[str, dict] = {}
        self.last_book_sequence: dict[str, int] = {}
        self.last_book_received: dict[str, int] = {}
        self.last_book_event: dict[str, int] = {}
        self.last_book_levels: dict[str, tuple] = {}
        self._seen_signal_ids: list[str] = []
        self._seen_books: set[str] = set()
        self._seen_book_order: list[str] = []
        self.fills_count = 0
        self.rejections: list[dict] = []

    @staticmethod
    def _key(venue: str, symbol: str) -> str:
        return venue + "|" + symbol

    def _reject(self, reason: str, timestamp: int, **details: Any) -> None:
        self.rejections.append({"reason": reason, "created_ts_ms": timestamp, **details})
        del self.rejections[:-100]

    def on_signal(self, signal: dict, event_or_none: MarketEvent | None = None) -> None:
        identity = str(signal.get("id", ""))
        if not identity or identity in self._seen_signal_ids:
            return
        self._seen_signal_ids.append(identity)
        del self._seen_signal_ids[:-10_000]
        symbol, venue = str(signal.get("symbol", "")), str(signal.get("venue", ""))
        timestamp = int(signal.get("created_ts_ms", 0))
        key = self._key(venue, symbol)
        if signal.get("state") in ("DISTRIBUTION_WARNING", "INVALIDATED"):
            self.pending.pop(key, None)
            if key in self.positions:
                self.positions[key]["exit_requested_ms"] = timestamp
                self.positions[key]["exit_reason"] = signal["state"].lower()
            return
        if signal.get("state") != "BREAKOUT_CONFIRMED":
            return
        if not symbol.endswith("/USDT") or ":" in symbol:
            self._reject("paper_supports_spot_USDT_only", timestamp, symbol=symbol, venue=venue)
            return
        if signal.get("quality") != "healthy" or key in self.positions or key in self.pending:
            self._reject("unhealthy_or_existing_position", timestamp, symbol=symbol, venue=venue)
            return
        try:
            stop = finite_number(signal["invalidation_price"], positive=True)
        except (KeyError, TypeError, ValueError):
            self._reject("missing_valid_invalidation", timestamp, symbol=symbol, venue=venue)
            return
        if len(self.positions) + len(self.pending) >= self.settings.paper_max_positions:
            self._reject("position_limit", timestamp, symbol=symbol, venue=venue)
            return
        self.pending[key] = {"signal_id": identity, "created_ts_ms": timestamp,
            "source_event_id": signal.get("source_event_id"), "venue": venue, "symbol": symbol,
            "invalidation_price": stop}

    def on_event(self, event: MarketEvent) -> list[dict]:
        timestamp = event.received_ts_ms
        for key in list(self.pending):
            if timestamp - self.pending[key]["created_ts_ms"] > self.settings.stale_after_ms:
                intent = self.pending.pop(key)
                self._reject("entry_intent_expired", timestamp, symbol=intent["symbol"])
        if event.kind == "quality" and event.payload.get("severity") != "info":
            for key, intent in list(self.pending.items()):
                if intent["venue"] == event.venue and (event.symbol == "*" or intent["symbol"] == event.symbol):
                    self.pending.pop(key)
                    self._reject("entry_cancelled_feed_fault", timestamp, symbol=intent["symbol"])
            for key in list(self.last_book_sequence):
                if key.startswith(event.venue + "|"):
                    self.last_book_sequence.pop(key, None)
                    self.last_book_levels.pop(key, None)
            for key in list(self.marks):
                if key.startswith(event.venue + "|"):
                    self.marks.pop(key, None)
            return []
        if event.kind != "book":
            return []
        if event.event_id in self._seen_books:
            return []
        self._seen_books.add(event.event_id)
        self._seen_book_order.append(event.event_id)
        if len(self._seen_book_order) > 20_000:
            self._seen_books.discard(self._seen_book_order.pop(0))
        key = self._key(event.venue, event.symbol)
        if not event.symbol.endswith("/USDT") or ":" in event.symbol:
            return []
        try:
            lag = timestamp - event.event_ts_ms
            if lag > self.settings.max_event_lag_ms or lag < -self.settings.max_clock_skew_ms:
                raise ValueError("stale_or_future_book")
            if timestamp < self.last_book_received.get(key, 0) or event.event_ts_ms < self.last_book_event.get(key, 0):
                raise ValueError("book_timestamp_regression")
            bids, asks = checked_book(event.payload)
            sequence = analysis_book_sequence(event.payload)
            unchanged_snapshot = False
            if sequence is not None:
                if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
                    raise ValueError("invalid_book_sequence")
                previous = self.last_book_sequence.get(key)
                if previous is not None and sequence == previous:
                    if event.payload.get("sequence_contiguous"):
                        return []
                    if key in self.last_book_levels and self.last_book_levels[key] != (bids, asks):
                        raise ValueError("same_sequence_conflicting_snapshot")
                    unchanged_snapshot = True
                if previous is not None and sequence < previous:
                    raise ValueError("book_sequence_regression")
                if previous is not None and event.payload.get("sequence_contiguous") and sequence != previous + 1:
                    raise ValueError("book_sequence_gap")
                self.last_book_sequence[key] = sequence
            self.last_book_levels[key] = (bids, asks)
            self.last_book_received[key] = timestamp
            self.last_book_event[key] = event.event_ts_ms
            if (asks[0][0] - bids[0][0]) / ((asks[0][0] + bids[0][0]) / 2) * 10_000 > self.settings.max_spread_bps:
                raise ValueError("spread_exceeds_limit")
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            self._reject(str(exc), timestamp, symbol=event.symbol)
            self.pending.pop(key, None)
            return []
        self.marks[key] = {"bid": bids[0][0], "ask": asks[0][0], "received_ts_ms": timestamp,
            "event_ts_ms": event.event_ts_ms, "event_time_verified": event.payload.get("event_time_verified", event.payload.get("exchange_timestamp_available", True))}
        if unchanged_snapshot:
            # Refresh marks, but never consume the same displayed liquidity twice.
            return []
        position = self.positions.get(key)
        if position:
            if timestamp <= position["entry_ts_ms"] or event.event_ts_ms <= position["entry_event_ts_ms"]:
                return []
            exit_requested = position.get("exit_requested_ms")
            stopped = bids[0][0] <= position["invalidation_price"]
            if stopped or (exit_requested is not None and timestamp > exit_requested and event.event_ts_ms > exit_requested):
                return [self._sell(key, event, bids, "invalidation_stop" if stopped else position.get("exit_reason", "exit_requested"))]
        intent = self.pending.get(key)
        if intent:
            if timestamp <= intent["created_ts_ms"] or event.event_ts_ms <= intent["created_ts_ms"] or event.event_id == intent["source_event_id"]:
                return []
            self.pending.pop(key)
            if bids[0][0] <= intent["invalidation_price"]:
                self._reject("setup_invalid_before_fill", timestamp, symbol=event.symbol)
                return []
            fill = self._buy(key, event, asks, intent)
            return [fill] if fill else []
        return []

    def _execution(self, levels: list[tuple[float, float]], requested_quantity: float, buying: bool) -> tuple[float, float]:
        remaining = requested_quantity
        quantity = notional = 0.0
        for price, available in levels:
            take = min(remaining, available * self.settings.paper_participation)
            if take <= 0:
                continue
            quantity += take
            notional += take * price
            remaining -= take
            if remaining <= 1e-12:
                break
        if quantity <= 0:
            return 0.0, 0.0
        adverse = 1 + (self.settings.paper_slippage_bps / 10_000) * (1 if buying else -1)
        return quantity, notional / quantity * adverse

    def _buy(self, key: str, event: MarketEvent, asks: list, intent: dict) -> dict | None:
        if len(self.positions) >= self.settings.paper_max_positions:
            self._reject("position_limit_at_fill", event.received_ts_ms, symbol=event.symbol)
            return None
        fee_rate = self.settings.paper_fee_bps / 10_000
        budget = min(self.settings.paper_order_quote, self.cash / (1 + fee_rate))
        if budget <= 0:
            self._reject("insufficient_cash", event.received_ts_ms, symbol=event.symbol)
            return None
        # Worst displayed price bounds cost even when multiple price levels are consumed.
        worst_price = asks[-1][0] * (1 + self.settings.paper_slippage_bps / 10_000)
        quantity, price = self._execution(asks, budget / worst_price, True)
        cost, fee = quantity * price, quantity * price * fee_rate
        if quantity <= 1e-12 or cost + fee > self.cash + 1e-8:
            self._reject("insufficient_executable_depth_or_cash", event.received_ts_ms, symbol=event.symbol)
            return None
        self.cash -= cost + fee
        self.fees_paid += fee
        self.positions[key] = {"venue": event.venue, "symbol": event.symbol, "quantity": quantity,
            "entry_price": price, "entry_cost": cost + fee, "entry_fee": fee,
            "entry_ts_ms": event.received_ts_ms, "entry_event_ts_ms": event.event_ts_ms,
            "invalidation_price": intent["invalidation_price"], "signal_id": intent["signal_id"]}
        return self._fill(event, "buy", quantity, price, fee, 0.0, "breakout_confirmed", intent["signal_id"])

    def _sell(self, key: str, event: MarketEvent, bids: list, reason: str) -> dict:
        position = self.positions[key]
        previous_quantity = position["quantity"]
        quantity, price = self._execution(bids, previous_quantity, False)
        proceeds = quantity * price
        fee = proceeds * self.settings.paper_fee_bps / 10_000
        cost_basis = position["entry_cost"] * quantity / previous_quantity
        realized = proceeds - fee - cost_basis
        self.cash += proceeds - fee
        self.fees_paid += fee
        self.realized_pnl += realized
        position["quantity"] -= quantity
        position["entry_cost"] -= cost_basis
        position["entry_fee"] *= max(0.0, position["quantity"] / previous_quantity)
        if position["quantity"] <= 1e-12:
            self.positions.pop(key)
        else:
            position["exit_requested_ms"] = event.received_ts_ms
            position["exit_reason"] = reason
        return self._fill(event, "sell", quantity, price, fee, realized, reason, position["signal_id"])

    def _fill(self, event: MarketEvent, side: str, quantity: float, price: float, fee: float, pnl: float, reason: str, signal_id: str) -> dict:
        self.fills_count += 1
        identity = f"{signal_id}:{event.event_id}:{side}:{self.fills_count}"
        return {"id": "paper_" + hashlib.sha256(identity.encode()).hexdigest()[:24],
            "created_ts_ms": event.received_ts_ms, "venue": event.venue, "symbol": event.symbol,
            "side": side, "quantity": quantity, "price": price, "quote_notional": quantity * price,
            "fee": fee, "realized_pnl": pnl, "reason": reason, "signal_id": signal_id,
            "evidence_event_ids": [event.event_id], "paper": True, "quote_currency": "USDT",
            "slippage_bps": self.settings.paper_slippage_bps, "depth_participation": self.settings.paper_participation,
            "execution_model": "later_snapshot_visible_depth_adverse_slippage"}

    def snapshot(self, timestamp: int | None = None) -> dict:
        timestamp = now_ms() if timestamp is None else timestamp
        positions = []
        market_value = 0.0
        marks_complete = True
        for key, position in self.positions.items():
            mark = self.marks.get(key)
            value = position["quantity"] * mark["bid"] if mark else None
            if value is None:
                marks_complete = False
            else:
                market_value += value
            positions.append({**deepcopy(position), "mark_bid": mark["bid"] if mark else None,
                "mark_ts_ms": mark["received_ts_ms"] if mark else None,
                "mark_stale": mark is None or timestamp - mark["received_ts_ms"] > self.settings.stale_after_ms,
                "market_value": value, "unrealized_pnl": None if value is None else value - position["entry_cost"]})
        return {"mode": "paper", "quote_currency": "USDT", "initial_cash": self.settings.paper_initial_cash,
            "cash": self.cash, "realized_pnl": self.realized_pnl, "fees_paid": self.fees_paid,
            "market_value": market_value if marks_complete else None,
            "equity": self.cash + market_value if marks_complete else None,
            "equity_is_stale": any(p["mark_stale"] for p in positions),
            "unrealized_pnl": sum(p["unrealized_pnl"] or 0 for p in positions) if marks_complete else None,
            "positions": positions, "pending": deepcopy(list(self.pending.values())), "fills_count": self.fills_count,
            "rejections": deepcopy(self.rejections),
            "limitations": ["Synthetic fills are not exchange executions.",
                "Queue priority, market impact and latency are simplified; profits do not establish a tradeable edge.",
                "Carried marks may be stale; marked equity is separate from realized P&L."]}

    def dump_state(self) -> dict:
        return deepcopy({"version": 1, "cash": self.cash, "realized_pnl": self.realized_pnl,
            "fees_paid": self.fees_paid, "positions": self.positions, "marks": self.marks,
            "pending": self.pending, "fills_count": self.fills_count, "seen_signal_ids": self._seen_signal_ids,
            "rejections": self.rejections})

    def load_state(self, state: dict) -> None:
        if state.get("version") != 1:
            raise ValueError("Unsupported paper state version")
        cash = finite_number(state["cash"])
        realized = finite_number(state["realized_pnl"])
        fees = finite_number(state["fees_paid"])
        if cash < -1e-8 or fees < 0:
            raise ValueError("Invalid paper account balance")
        positions = deepcopy(state.get("positions", {}))
        if not isinstance(positions, dict) or len(positions) > self.settings.paper_max_positions:
            raise ValueError("Invalid paper position state")
        for key, position in positions.items():
            if key != self._key(position["venue"], position["symbol"]) or not position["symbol"].endswith("/USDT") or ":" in position["symbol"]:
                raise ValueError("Unsupported persisted paper instrument")
            for field in ("quantity", "entry_price", "entry_cost", "invalidation_price", "entry_ts_ms", "entry_event_ts_ms"):
                finite_number(position[field], positive=True)
        self.cash, self.realized_pnl, self.fees_paid = cash, realized, fees
        self.positions = positions
        self.marks = {}  # Fresh observations must establish marks after a restart.
        self.pending = {}  # Never replay stale entry intentions.
        self.fills_count = int(state.get("fills_count", 0))
        self._seen_signal_ids = [str(x) for x in state.get("seen_signal_ids", [])][-10_000:]
        self.rejections = deepcopy(state.get("rejections", []))[-100:]
        self.last_book_sequence.clear()
        self.last_book_received.clear()
        self.last_book_event.clear()
        self.last_book_levels.clear()
        self._seen_books.clear()
        self._seen_book_order.clear()
