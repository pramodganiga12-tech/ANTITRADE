"""Independent closed-bar technical context for eight UTC timeframes.

Native historical bars are current display evidence, not historical knowledge.
Only complete, consecutive live minute groups are aggregated into larger bars.
There is no empty-bar interpolation, centered pivot, probability or order action.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from .indicators import DEFAULT_REGISTRY, IndicatorRegistry, normalize_bars
from .models import MarketEvent


TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d", "1w", "1M")
FIXED_INTERVALS_MS = {"1m": 60_000, "5m": 300_000, "15m": 900_000,
                      "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000,
                      "1w": 604_800_000}
UTC = timezone.utc


def timeframe_bounds(timestamp_ms: int, interval: str) -> tuple[int, int]:
    """Return [open, exclusive end) with Monday weeks and calendar months."""
    if isinstance(timestamp_ms, bool) or not isinstance(timestamp_ms, int) or timestamp_ms < 0:
        raise ValueError("Timestamp must be nonnegative UTC milliseconds")
    if interval not in TIMEFRAMES:
        raise ValueError(f"Unsupported timeframe: {interval}")
    if interval in FIXED_INTERVALS_MS and interval != "1w":
        duration = FIXED_INTERVALS_MS[interval]
        start = timestamp_ms // duration * duration
        return start, start + duration
    instant = datetime.fromtimestamp(timestamp_ms / 1000, tz=UTC)
    if interval == "1w":
        start = instant.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=instant.weekday())
        end = start + timedelta(days=7)
    else:
        start = instant.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        end = start.replace(year=start.year + 1, month=1) if start.month == 12 else start.replace(month=start.month + 1)
    return int(start.timestamp() * 1000), int(end.timestamp() * 1000)


def _int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be nonnegative integer UTC milliseconds")
    return value


def event_bar(event: MarketEvent) -> tuple[str, dict[str, Any]]:
    """Validate a normalized live or display-only historical candle."""
    if event.kind not in {"candle", "history_candle"}:
        raise ValueError("Expected a closed candle event")
    if event.kind == "history_candle" and event.source != "import":
        raise ValueError("Historical display candles must retain import provenance")
    if event.kind == "candle" and event.source == "import":
        raise ValueError("Imported display history must use the dedicated history_candle kind")
    payload = event.payload
    if payload.get("closed") is not True:
        raise ValueError("Only explicitly closed candles are eligible")
    interval = payload.get("interval")
    if interval is None:
        duration = payload.get("interval_ms")
        if isinstance(duration, bool):
            raise ValueError("Invalid interval")
        interval = next((name for name, value in FIXED_INTERVALS_MS.items() if value == duration), None)
    if interval not in TIMEFRAMES:
        raise ValueError("Missing or unsupported native interval")
    start = _int(payload.get("open_ts_ms"), "open_ts_ms")
    close = _int(payload.get("close_ts_ms"), "close_ts_ms")
    expected_start, end = timeframe_bounds(start, interval)
    if start != expected_start or close not in {end - 1, end}:
        raise ValueError("Candle timestamps do not match complete UTC interval boundaries")
    if payload.get("interval_ms") is not None and payload["interval_ms"] != end - start:
        raise ValueError("Declared duration does not match its calendar interval")
    if event.event_ts_ms < end - 1 or event.received_ts_ms < end - 1:
        raise ValueError("A closed bar cannot be published or received before its close")
    if event.event_ts_ms > event.received_ts_ms + 2_000:
        raise ValueError("Candle publication exceeds the allowed receive-clock skew")
    item = {key: payload.get(key) for key in ("open", "high", "low", "close", "volume")}
    item.update(open_ts_ms=start, end_ts_ms=end, closed=True,
                quote_volume=payload.get("quote_volume"), received_ts_ms=event.received_ts_ms)
    parsed = normalize_bars([item])[0]
    result = {key: getattr(parsed, key) for key in ("open", "high", "low", "close", "volume", "quote_volume")}
    result.update(open_ts_ms=start, end_ts_ms=end, close_ts_ms=end - 1, closed=True, interval=interval,
                  received_ts_ms=event.received_ts_ms, event_ts_ms=event.event_ts_ms,
                  event_id=event.event_id, source=event.source, native=payload.get("native_bar", True) is not False,
                  origin="historical_display" if event.kind == "history_candle" else "observed_closed_bar",
                  component_bars=payload.get("component_bars", 1),
                  component_event_ids=payload.get("component_event_ids", []),
                  derived_from_interval=payload.get("derived_from_interval"),
                  quantity_verified=payload.get("quantity_verified"),
                  volume_unit=payload.get("volume_unit", "base" if payload.get("quantity_verified") is True else "unknown"),
                  volume_unit_note=payload.get("volume_unit_note"))
    return interval, result


@dataclass(slots=True)
class _Frame:
    bars: list[dict[str, Any]] = field(default_factory=list)
    conflicts: set[int] = field(default_factory=set)
    revision: int = 0
    rejected_bars: int = 0
    incomplete_groups: int = 0
    last_error: str | None = None
    cache_key: tuple | None = None
    cache: dict[str, Any] | None = None


@dataclass(slots=True)
class _Partial:
    start: int
    end: int
    next_open: int
    valid: bool
    bar: dict[str, Any]
    count: int = 0


@dataclass(slots=True)
class _Market:
    frames: dict[str, _Frame] = field(default_factory=lambda: {interval: _Frame() for interval in TIMEFRAMES})
    partials: dict[str, _Partial] = field(default_factory=dict)
    last_minute_open: int | None = None
    invalid_events: int = 0
    last_error: str | None = None


class MultiTimeframeEngine:
    def __init__(self, settings: Any, registry: IndicatorRegistry | None = None):
        self.settings = settings
        self.registry = registry if registry is not None else DEFAULT_REGISTRY
        self.bar_budget = getattr(settings, "indicator_bars", 240)
        if isinstance(self.bar_budget, bool) or not isinstance(self.bar_budget, int) or self.bar_budget < 1:
            raise ValueError("indicator_bars must be a positive rolling resource budget")
        self.market_budget = getattr(settings, "max_symbols", 8)
        if isinstance(self.market_budget, bool) or not isinstance(self.market_budget, int) or self.market_budget < 1:
            raise ValueError("max_symbols must be a positive active-market resource budget")
        self._markets: dict[tuple[str, str], _Market] = {}
        self._capacity_rejections = 0
        self._last_capacity_rejection: dict[str, Any] | None = None

    def forget(self, venue: str, symbol: str) -> None:
        self._markets.pop((venue, symbol), None)

    def status(self) -> dict[str, Any]:
        return {"active_markets": len(self._markets), "market_budget": self.market_budget,
                "bars_per_series": self.bar_budget, "registered_indicators": len(self.registry.list_specs()),
                "capacity_rejections": self._capacity_rejections,
                "last_capacity_rejection": dict(self._last_capacity_rejection) if self._last_capacity_rejection else None,
                "budget_scope": "Active display state only; no limit on market catalogue or registered indicators"}

    def on_event(self, event: MarketEvent) -> None:
        if event.symbol == "*" or event.kind not in {"trade", "book", "ticker", "candle", "history_candle"}:
            return
        identity = (event.venue, event.symbol)
        market = self._markets.get(identity)
        if market is None:
            if len(self._markets) >= self.market_budget:
                self._capacity_rejections += 1
                self._last_capacity_rejection = {"venue": event.venue, "symbol": event.symbol,
                                                 "received_ts_ms": event.received_ts_ms,
                                                 "reason": "Active technical display budget reached; rotation must forget a market first"}
                return
            market = _Market()
            self._markets[identity] = market
        if event.kind not in {"candle", "history_candle"}:
            return
        try:
            interval, bar = event_bar(event)
        except (ValueError, TypeError, OverflowError) as exc:
            market.invalid_events += 1
            market.last_error = str(exc)
            return
        disposition = self._store(market.frames[interval], bar)
        if interval == "1m" and (event.kind == "candle" or disposition == "conflict") and disposition in {"inserted", "conflict"}:
            self._aggregate(market, bar, valid=disposition != "conflict")

    @staticmethod
    def _same(left: dict[str, Any], right: dict[str, Any]) -> bool:
        if left["end_ts_ms"] != right["end_ts_ms"]:
            return False
        for key in ("open", "high", "low", "close", "volume"):
            if not math.isclose(left[key], right[key], rel_tol=1e-10, abs_tol=1e-12):
                return False
        if left.get("quote_volume") is not None and right.get("quote_volume") is not None:
            return math.isclose(left["quote_volume"], right["quote_volume"], rel_tol=1e-10, abs_tol=1e-12)
        return True

    def _store(self, frame: _Frame, bar: dict[str, Any]) -> str:
        start = bar["open_ts_ms"]
        if start in frame.conflicts:
            frame.rejected_bars += 1
            return "conflict"
        for index, existing in enumerate(frame.bars):
            if existing["open_ts_ms"] == start:
                if self._same(existing, bar):
                    # Keep the first genuine availability time. A duplicate
                    # import must not turn historical data into live evidence.
                    return "duplicate"
                frame.bars.pop(index)
                frame.conflicts.add(start)
                frame.rejected_bars += 1
                frame.last_error = "Conflicting observations for the same closed interval; bar excluded"
                frame.revision += 1
                return "conflict"
        if len(frame.bars) >= self.bar_budget and start < frame.bars[0]["open_ts_ms"]:
            return "outside_budget"
        frame.bars.append(bar)
        frame.bars.sort(key=lambda item: item["open_ts_ms"])
        if len(frame.bars) > self.bar_budget:
            del frame.bars[:len(frame.bars) - self.bar_budget]
        # A permanent conflict catalogue would defeat the rolling memory bound.
        oldest = frame.bars[0]["open_ts_ms"] if frame.bars else start
        frame.conflicts = {value for value in frame.conflicts if value >= oldest}
        if len(frame.conflicts) > self.bar_budget:
            frame.conflicts = set(sorted(frame.conflicts)[-self.bar_budget:])
        frame.revision += 1
        return "inserted"

    def _aggregate(self, market: _Market, bar: dict[str, Any], *, valid: bool) -> None:
        start = bar["open_ts_ms"]
        if market.last_minute_open is not None and start <= market.last_minute_open:
            # Late observations may fill the minute display, but cannot revise
            # an already emitted higher-timeframe bar using future arrivals.
            for interval, partial in market.partials.items():
                if partial.start <= start < partial.end and not valid:
                    partial.valid = False
                    market.frames[interval].last_error = "A component minute has conflicting observations"
                # If a duplicate conflict is discovered after a group closed,
                # remove that aggregate too rather than leaving invalid evidence.
                if not valid:
                    frame = market.frames[interval]
                    bucket, _ = timeframe_bounds(start, interval)
                    for existing in list(frame.bars):
                        if not existing["native"] and existing["open_ts_ms"] == bucket:
                            frame.bars.remove(existing)
                            frame.conflicts.add(bucket)
                            frame.revision += 1
                            frame.last_error = "Aggregate removed after a component conflict"
            return
        market.last_minute_open = start
        for interval in TIMEFRAMES[1:]:
            bucket, end = timeframe_bounds(start, interval)
            frame, partial = market.frames[interval], market.partials.get(interval)
            if partial is None or bucket != partial.start:
                if partial is not None and (partial.next_open != partial.end or not partial.valid):
                    frame.incomplete_groups += 1
                merged = dict(bar)
                merged.update(open_ts_ms=bucket, end_ts_ms=end, close_ts_ms=end - 1, interval=interval,
                              native=False, origin="complete_live_minute_aggregation", component_bars=0)
                partial = _Partial(bucket, end, start, valid and start == bucket, merged)
                market.partials[interval] = partial
            elif start != partial.next_open:
                partial.valid = False
                frame.last_error = "Missing minute bars; incomplete interval was not synthesized"
            partial.valid = partial.valid and valid
            if partial.count:
                partial.bar["high"] = max(partial.bar["high"], bar["high"])
                partial.bar["low"] = min(partial.bar["low"], bar["low"])
                partial.bar["close"] = bar["close"]
                partial.bar["volume"] += bar["volume"]
                old_quote, new_quote = partial.bar.get("quote_volume"), bar.get("quote_volume")
                partial.bar["quote_volume"] = old_quote + new_quote if old_quote is not None and new_quote is not None else None
            partial.bar["received_ts_ms"] = max(partial.bar["received_ts_ms"], bar["received_ts_ms"])
            partial.bar["event_ts_ms"] = max(partial.bar["event_ts_ms"], bar["event_ts_ms"])
            if bar.get("quantity_verified") is False:
                partial.bar["quantity_verified"] = False
            if partial.bar.get("volume_unit") != bar.get("volume_unit"):
                partial.bar["volume_unit"] = "mixed_unverified"
                partial.bar["quantity_verified"] = False
            if partial.bar["source"] != bar["source"]:
                partial.bar["source"] = "mixed"
            partial.count += 1
            partial.next_open = bar["end_ts_ms"]
            partial.bar["component_bars"] = partial.count
            partial.bar["event_id"] = f"aggregate:{interval}:{bucket}:{bar['event_id']}"
            if partial.next_open == partial.end:
                expected = (partial.end - partial.start) // FIXED_INTERVALS_MS["1m"]
                if partial.valid and partial.count == expected:
                    self._store(frame, dict(partial.bar))
                else:
                    frame.last_error = "Incomplete minute group excluded; no empty bars were filled"

    @staticmethod
    def _contiguous(bars: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
        start = 0
        gaps = 0
        for index in range(1, len(bars)):
            if bars[index - 1]["end_ts_ms"] != bars[index]["open_ts_ms"]:
                start = index
                gaps += 1
        return bars[start:], gaps

    def _analyze(self, bars: list[dict[str, Any]]) -> dict[str, Any]:
        indicators = {spec["name"]: self.registry.compute(spec["name"], bars)
                      for spec in self.registry.list_specs()}
        if any(bar.get("quantity_verified") is False for bar in bars):
            for spec in self.registry.list_specs():
                if spec["category"] == "volume":
                    indicators[spec["name"]].update(status="unavailable", values={},
                        reason="Historical volume units are not verified; price-only analysis remains available")
        # These are explicit parameter variants, not extra registry identities.
        indicators["ema_20"] = self.registry.compute("ema", bars, period=20)
        indicators["ema_50"] = self.registry.compute("ema", bars, period=50)
        evidence: list[dict[str, Any]] = []

        def value(name: str, key: str = "value") -> Any:
            result = indicators.get(name, {})
            return result.get("values", {}).get(key) if result.get("status") == "ready" else None

        def number(name: str, key: str = "value") -> float | None:
            candidate = value(name, key)
            if isinstance(candidate, bool) or not isinstance(candidate, (int, float)) or not math.isfinite(candidate):
                return None
            return candidate

        last = bars[-1] if bars else None
        close = last["close"] if last else None
        fast, slow, rsi = number("ema_20"), number("ema_50"), number("rsi")
        direction = "unavailable"
        reason = "Direction requires 50 contiguous closed bars for EMA20/EMA50 and a ready RSI14"
        if close is not None and fast is not None and slow is not None and rsi is not None:
            direction = "bullish" if close > fast > slow and rsi > 50 else (
                "bearish" if close < fast < slow and rsi < 50 else "neutral")
            reason = "EMA20/EMA50 ordering and RSI14 agree" if direction in {"bullish", "bearish"} else "Directional conditions do not all agree"
            evidence.extend([
                {"feature": "ema_20", "value": fast, "interpretation": "close above EMA20" if close > fast else "close below or equal to EMA20"},
                {"feature": "ema_50", "value": slow, "interpretation": "EMA20 above EMA50" if fast > slow else "EMA20 below or equal to EMA50"},
                {"feature": "rsi", "value": rsi, "interpretation": "positive momentum" if rsi > 50 else "negative momentum" if rsi < 50 else "neutral momentum"},
            ])
        adx = number("adx")
        regime = "unavailable" if adx is None else "trend" if adx >= 25 else "range" if adx <= 20 else "transition"
        if adx is not None:
            evidence.append({"feature": "adx", "value": adx, "interpretation": f"{regime}; heuristic thresholds are 20 and 25"})
        levels = {"support": number("structure", "support"), "resistance": number("structure", "resistance")}
        breakout = value("structure", "breakout")
        if breakout is not None:
            evidence.append({"feature": "structure", "value": breakout, "interpretation": "Latest close versus the preceding 20-bar range"})
        invalidation = None
        if direction == "bullish" and levels["support"] is not None:
            invalidation = {"condition": "closed_price_below", "level": levels["support"],
                            "reason": "A close below the preceding 20-bar support contradicts this bullish scenario"}
        elif direction == "bearish" and levels["resistance"] is not None:
            invalidation = {"condition": "closed_price_above", "level": levels["resistance"],
                            "reason": "A close above the preceding 20-bar resistance contradicts this bearish scenario"}
        return {"status": "ready" if direction != "unavailable" else "unavailable", "direction": direction,
                "regime": regime, "reason": reason, "indicators": indicators, "evidence": evidence,
                "levels": levels, "invalidation": invalidation, "probability": None,
                "direction_rule": "Bullish: close > EMA20 > EMA50 and RSI14 > 50. Bearish: close < EMA20 < EMA50 and RSI14 < 50. Otherwise neutral."}

    def snapshot(self, now_ms: int) -> list[dict[str, Any]]:
        _int(now_ms, "now_ms")
        result = []
        for (venue, symbol), market in sorted(self._markets.items()):
            frames: dict[str, Any] = {}
            for interval in TIMEFRAMES:
                frame = market.frames[interval]
                visible = [bar for bar in frame.bars if bar["received_ts_ms"] <= now_ms and bar["end_ts_ms"] - 1 <= now_ms]
                bars, gaps = self._contiguous(visible)
                key = (frame.revision, self.registry.version, len(visible),
                       visible[-1]["open_ts_ms"] if visible else None)
                if key != frame.cache_key:
                    frame.cache_key, frame.cache = key, self._analyze(bars)
                analysis = dict(frame.cache)
                last = bars[-1] if bars else None
                expected_end, _ = timeframe_bounds(now_ms, interval)
                stale = last is not None and last["end_ts_ms"] < expected_end
                if stale:
                    analysis.update(status="stale", direction_as_of_last_bar=analysis["direction"],
                                    direction="unavailable", reason="Latest complete interval is missing; last available indicators are historical context")
                partial = market.partials.get(interval)
                public_bar = None if last is None else {key: last.get(key) for key in
                    ("open_ts_ms", "close_ts_ms", "open", "high", "low", "close", "volume", "source", "native", "origin",
                     "quantity_verified", "volume_unit", "volume_unit_note", "component_bars", "derived_from_interval", "component_event_ids")}
                analysis.update(interval=interval, bars_stored=len(visible), contiguous_bars=len(bars),
                                retained_bar_budget=self.bar_budget, bar=public_bar,
                                last_close_ts_ms=last["close_ts_ms"] if last else None,
                                available_at_ms=max((bar["received_ts_ms"] for bar in bars), default=None),
                                historical_context=any(bar["origin"] == "historical_display" for bar in bars),
                                quality={"gaps_in_retained_history": gaps, "conflicting_intervals": len(frame.conflicts),
                                         "rejected_bars": frame.rejected_bars, "incomplete_groups": frame.incomplete_groups,
                                         "partial_group_complete_so_far": partial.valid if partial else None,
                                         "volume_units_verified": bool(bars) and all(bar.get("quantity_verified") is True for bar in bars),
                                         "stale": stale, "last_error": frame.last_error},
                                evidence_range={"first_event_id": bars[0]["event_id"] if bars else None,
                                                "last_event_id": last["event_id"] if last else None,
                                                "first_open_ts_ms": bars[0]["open_ts_ms"] if bars else None,
                                                "last_close_ts_ms": last["close_ts_ms"] if last else None,
                                                "bars": len(bars)})
                frames[interval] = analysis
            directions = {direction: [interval for interval, frame in frames.items()
                                      if frame["status"] == "ready" and frame["direction"] == direction]
                          for direction in ("bullish", "bearish", "neutral")}
            opposing = bool(directions["bullish"] and directions["bearish"])
            summary = "conflicting" if opposing else "bullish" if directions["bullish"] else (
                "bearish" if directions["bearish"] else "neutral" if directions["neutral"] else "unavailable")
            result.append({"venue": venue, "symbol": symbol, "timeframes": frames,
                           "conflict": {"present": opposing, "summary": summary, **directions,
                                        "unavailable": [interval for interval, frame in frames.items() if frame["status"] != "ready"],
                                        "note": "Each horizon is assessed independently; disagreements are retained, not averaged into a score."},
                           "quality": {"invalid_events": market.invalid_events, "last_error": market.last_error},
                           "display_only": True, "probability": None, "as_of_ms": now_ms})
        return result

    def bars(self, venue: str, symbol: str, interval: str) -> list[dict[str, Any]]:
        """Return copies of retained bars for chart adapters and diagnostics."""
        if interval not in TIMEFRAMES:
            raise ValueError("Unsupported timeframe")
        market = self._markets.get((venue, symbol))
        return [dict(bar) for bar in market.frames[interval].bars] if market else []
