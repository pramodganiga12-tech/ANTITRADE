"""Causal, dependency-free indicators over explicitly closed OHLCV bars.

The registry is an extension point for trusted Python callables. It never loads
code named by a request. Every output is calculated only from the supplied
prefix; warm-up and mathematically undefined results are explicitly unavailable.
Conventions, including the finite-window seeds, are in docs/INDICATORS.md.
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any


class IndicatorUnavailable(ValueError):
    """A valid series cannot currently support the requested measurement."""


@dataclass(frozen=True, slots=True)
class ClosedBar:
    open: float
    high: float
    low: float
    close: float
    volume: float
    open_ts_ms: int | None = None
    end_ts_ms: int | None = None
    quote_volume: float | None = None
    received_ts_ms: int | None = None


def _number(value: Any, field: str, *, positive: bool = False) -> float:
    if isinstance(value, bool):
        raise ValueError(f"{field} must be a finite number")
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{field} must be a finite number") from exc
    if not math.isfinite(result) or (positive and result <= 0):
        raise ValueError(f"{field} must be finite" + (" and positive" if positive else ""))
    return result


def _integer(value: Any, field: str, *, minimum: int = 1) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{field} must be an integer >= {minimum}")
    return value


def _period(value: Any, field: str = "period") -> int:
    return _integer(value, field)


def normalize_bars(bars: Sequence[Any]) -> tuple[ClosedBar, ...]:
    """Accept closed-bar mappings and validated Candle-like objects.

    Mappings with a ``closed`` field must explicitly contain True. An omitted
    field is allowed for mathematical fixtures or prevalidated Candle objects;
    live ingestion always checks this flag independently. Timestamped inputs
    must be ordered, non-overlapping and consistently timestamped. If exclusive
    ends are supplied, gaps are rejected; calendar engines can pass only the
    contiguous suffix after the most recent missing interval.
    """
    output: list[ClosedBar] = []
    timed: bool | None = None
    for item in bars:
        def read(name: str, default: Any = None) -> Any:
            return item.get(name, default) if isinstance(item, Mapping) else getattr(item, name, default)

        if read("closed", True) is not True:
            raise ValueError("Only closed bars may be used")
        prices = {key: _number(read(key), key, positive=True) for key in ("open", "high", "low", "close")}
        volume = _number(read("volume"), "volume")
        if volume < 0:
            raise ValueError("volume cannot be negative")
        if not prices["low"] <= min(prices["open"], prices["close"]) <= max(prices["open"], prices["close"]) <= prices["high"]:
            raise ValueError("OHLC bounds are inconsistent")
        start, end = read("open_ts_ms"), read("end_ts_ms")
        if end is None and read("close_ts_ms") is not None:
            # Public normalized payloads use the exchange's inclusive close.
            end = _integer(read("close_ts_ms"), "close_ts_ms", minimum=0) + 1
        if start is not None:
            start = _integer(start, "open_ts_ms", minimum=0)
        if end is not None:
            end = _integer(end, "end_ts_ms")
            if start is None or end <= start:
                raise ValueError("Bar end must follow its open")
        if timed is not None and timed != (start is not None):
            raise ValueError("Timestamped and untimestamped bars cannot be mixed")
        timed = start is not None
        if output and start is not None:
            previous = output[-1]
            if start <= previous.open_ts_ms or (previous.end_ts_ms is not None and start < previous.end_ts_ms):
                raise ValueError("Bars must have unique, increasing, non-overlapping timestamps")
            if previous.end_ts_ms is not None and start != previous.end_ts_ms:
                raise ValueError("Bars contain a gap; supply a contiguous closed-bar suffix")
        quote_volume = read("quote_volume")
        if quote_volume is not None:
            quote_volume = _number(quote_volume, "quote_volume")
            if quote_volume < 0 or (volume == 0 and quote_volume != 0):
                raise ValueError("Quote volume is inconsistent with base volume")
        received = read("received_ts_ms")
        if received is not None:
            received = _integer(received, "received_ts_ms", minimum=0)
            if end is not None and received < end - 1:
                raise ValueError("A closed bar cannot be known before its close")
        output.append(ClosedBar(**prices, volume=volume, open_ts_ms=start, end_ts_ms=end,
                                quote_volume=quote_volume, received_ts_ms=received))
    return tuple(output)


def _series_values(values: Sequence[float]) -> list[float]:
    return [_number(value, "series value") for value in values]


def sma(values: Sequence[float], period: int) -> list[float | None]:
    """Aligned simple moving average; None until a whole window exists."""
    period, values = _period(period), _series_values(values)
    return [None if index + 1 < period else math.fsum(values[index + 1 - period:index + 1]) / period
            for index in range(len(values))]


def ema(values: Sequence[float], period: int) -> list[float | None]:
    """SMA-seeded EMA, alpha=2/(period+1), with aligned warm-up."""
    period, values = _period(period), _series_values(values)
    result: list[float | None] = [None] * len(values)
    if len(values) < period:
        return result
    current = math.fsum(values[:period]) / period
    result[period - 1] = current
    alpha = 2.0 / (period + 1)
    for index in range(period, len(values)):
        current += alpha * (values[index] - current)
        result[index] = current
    return result


def wma(values: Sequence[float], period: int) -> list[float | None]:
    """Linearly weighted average, oldest weight 1 and newest weight period."""
    period, values = _period(period), _series_values(values)
    denominator = period * (period + 1) / 2
    return [None if index + 1 < period else math.fsum((weight + 1) * value
            for weight, value in enumerate(values[index + 1 - period:index + 1])) / denominator
            for index in range(len(values))]


def wilder(values: Sequence[float], period: int) -> list[float | None]:
    """SMA-seeded Wilder average, alpha=1/period."""
    period, values = _period(period), _series_values(values)
    result: list[float | None] = [None] * len(values)
    if len(values) < period:
        return result
    current = math.fsum(values[:period]) / period
    result[period - 1] = current
    for index in range(period, len(values)):
        current += (values[index] - current) / period
        result[index] = current
    return result


def _close(bars: Sequence[ClosedBar]) -> list[float]:
    return [bar.close for bar in bars]


def _typical(bar: ClosedBar) -> float:
    return (bar.high + bar.low + bar.close) / 3


def _true_ranges(bars: Sequence[ClosedBar]) -> list[float]:
    # The first supplied bar has no known previous close, so it is not a TR.
    return [max(bar.high - bar.low, abs(bar.high - previous.close), abs(bar.low - previous.close))
            for previous, bar in zip(bars, bars[1:])]


def _atr_series(bars: Sequence[ClosedBar], period: int) -> list[float | None]:
    return [None] + wilder(_true_ranges(bars), period) if bars else []


def _mean_std(values: Sequence[float]) -> tuple[float, float]:
    mean = math.fsum(values) / len(values)
    variance = math.fsum((value - mean) ** 2 for value in values) / len(values)
    return mean, math.sqrt(variance)


def _ma(bars: Sequence[ClosedBar], *, period: int, method: str) -> dict[str, Any]:
    function = {"sma": sma, "ema": ema, "wma": wma}[method]
    return {"value": function(_close(bars), period)[-1]}


def _rsi(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    changes = [right.close - left.close for left, right in zip(bars, bars[1:])]
    gain = wilder([max(change, 0.0) for change in changes], period)[-1]
    loss = wilder([max(-change, 0.0) for change in changes], period)[-1]
    value = 50.0 if gain == loss == 0 else (100.0 if loss == 0 else 100 - 100 / (1 + gain / loss))
    return {"value": value, "average_gain": gain, "average_loss": loss}


def _macd(bars: Sequence[ClosedBar], *, fast: int, slow: int, signal: int) -> dict[str, Any]:
    fast_line, slow_line = ema(_close(bars), fast), ema(_close(bars), slow)
    line = [left - right for left, right in zip(fast_line, slow_line) if left is not None and right is not None]
    signal_value = ema(line, signal)[-1]
    return {"value": line[-1], "macd": line[-1], "signal": signal_value, "histogram": line[-1] - signal_value}


def _atr(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    value = _atr_series(bars, period)[-1]
    return {"value": value, "fraction_of_close": value / bars[-1].close}


def _adx(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    plus, minus = [], []
    for previous, bar in zip(bars, bars[1:]):
        up, down = bar.high - previous.high, previous.low - bar.low
        plus.append(up if up > down and up > 0 else 0.0)
        minus.append(down if down > up and down > 0 else 0.0)
    atrs, ups, downs = wilder(_true_ranges(bars), period), wilder(plus, period), wilder(minus, period)
    directional = [(100 * up / tr, 100 * down / tr) if tr else (0.0, 0.0)
                   for tr, up, down in zip(atrs, ups, downs) if tr is not None]
    dxs = [100 * abs(up - down) / (up + down) if up + down else 0.0 for up, down in directional]
    return {"value": wilder(dxs, period)[-1], "plus_di": directional[-1][0],
            "minus_di": directional[-1][1], "dx": dxs[-1]}


def _bollinger(bars: Sequence[ClosedBar], *, period: int, deviations: float) -> dict[str, Any]:
    deviations = _number(deviations, "deviations", positive=True)
    middle, deviation = _mean_std(_close(bars[-period:]))
    upper, lower = middle + deviations * deviation, middle - deviations * deviation
    return {"value": middle, "middle": middle, "upper": upper, "lower": lower,
            "stddev": deviation, "bandwidth_fraction": (upper - lower) / middle,
            "percent_b": (bars[-1].close - lower) / (upper - lower) if upper > lower else None}


def _keltner(bars: Sequence[ClosedBar], *, period: int, atr_period: int, multiplier: float) -> dict[str, Any]:
    multiplier = _number(multiplier, "multiplier", positive=True)
    middle, atr = ema(_close(bars), period)[-1], _atr_series(bars, atr_period)[-1]
    return {"value": middle, "middle": middle, "upper": middle + multiplier * atr,
            "lower": middle - multiplier * atr, "atr": atr}


def _supertrend(bars: Sequence[ClosedBar], *, period: int, multiplier: float) -> dict[str, Any]:
    multiplier = _number(multiplier, "multiplier", positive=True)
    atrs = _atr_series(bars, period)
    upper = lower = previous_close = None
    direction = 0
    for bar, atr in zip(bars, atrs):
        if atr is None:
            continue
        middle = (bar.high + bar.low) / 2
        basic_upper, basic_lower = middle + multiplier * atr, middle - multiplier * atr
        if upper is None:
            upper, lower = basic_upper, basic_lower
            direction = 1 if bar.close >= middle else -1
        else:
            upper = basic_upper if basic_upper < upper or previous_close > upper else upper
            lower = basic_lower if basic_lower > lower or previous_close < lower else lower
            if direction < 0 and bar.close > upper:
                direction = 1
            elif direction > 0 and bar.close < lower:
                direction = -1
        previous_close = bar.close
    return {"value": lower if direction > 0 else upper, "direction": "bullish" if direction > 0 else "bearish",
            "upper": upper, "lower": lower, "atr": atrs[-1]}


def _midrange(bars: Sequence[ClosedBar]) -> float:
    return (max(bar.high for bar in bars) + min(bar.low for bar in bars)) / 2


def _ichimoku(bars: Sequence[ClosedBar], *, conversion: int, base: int, span_b: int, displacement: int) -> dict[str, Any]:
    conversion_now, base_now = _midrange(bars[-conversion:]), _midrange(bars[-base:])
    historical_end = len(bars) - displacement
    cloud_a = (_midrange(bars[historical_end - conversion:historical_end]) +
               _midrange(bars[historical_end - base:historical_end])) / 2
    cloud_b = _midrange(bars[historical_end - span_b:historical_end])
    return {"value": base_now, "conversion": conversion_now, "base": base_now,
            "cloud_a": cloud_a, "cloud_b": cloud_b, "cloud_top": max(cloud_a, cloud_b),
            "cloud_bottom": min(cloud_a, cloud_b), "span_a_projection": (conversion_now + base_now) / 2,
            "span_b_projection": _midrange(bars[-span_b:]), "projection_displacement_bars": displacement}


def _stochastic(bars: Sequence[ClosedBar], *, period: int, smooth_k: int, smooth_d: int) -> dict[str, Any]:
    raw = []
    for end in range(period, len(bars) + 1):
        window = bars[end - period:end]
        high, low = max(bar.high for bar in window), min(bar.low for bar in window)
        raw.append(100 * (window[-1].close - low) / (high - low) if high > low else 50.0)
    k = [value for value in sma(raw, smooth_k) if value is not None]
    d = sma(k, smooth_d)[-1]
    return {"value": k[-1], "k": k[-1], "d": d, "raw_k": raw[-1]}


def _obv(bars: Sequence[ClosedBar]) -> dict[str, Any]:
    value = math.fsum(bar.volume if bar.close > previous.close else -bar.volume if bar.close < previous.close else 0.0
                      for previous, bar in zip(bars, bars[1:]))
    return {"value": value, "anchor_open_ts_ms": bars[0].open_ts_ms}


def _mfi(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    positive, negative = [], []
    for previous, bar in zip(bars[-period - 1:], bars[-period:]):
        old, current = _typical(previous), _typical(bar)
        positive.append(current * bar.volume if current > old else 0.0)
        negative.append(current * bar.volume if current < old else 0.0)
    up, down = math.fsum(positive), math.fsum(negative)
    if up + down == 0:
        raise IndicatorUnavailable("No directional money flow exists in this window")
    return {"value": 100 * up / (up + down), "positive_flow": up, "negative_flow": down}


def _weighted_price(bars: Sequence[ClosedBar]) -> dict[str, Any]:
    volume = math.fsum(bar.volume for bar in bars)
    if volume <= 0:
        raise IndicatorUnavailable("VWAP needs nonzero traded volume")
    exact = all(bar.quote_volume is not None for bar in bars)
    numerator = math.fsum(bar.quote_volume for bar in bars) if exact else math.fsum(_typical(bar) * bar.volume for bar in bars)
    return {"value": numerator / volume, "volume": volume,
            "method": "quote_volume/base_volume" if exact else "OHLC typical-price approximation",
            "anchor_open_ts_ms": bars[0].open_ts_ms, "bars": len(bars)}


def _vwap(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    return _weighted_price(bars[-period:])


def _anchored_vwap(bars: Sequence[ClosedBar], *, anchor_ts_ms: int | None) -> dict[str, Any]:
    if anchor_ts_ms is None:
        raise IndicatorUnavailable("Choose an explicit anchor present in retained closed-bar history")
    _integer(anchor_ts_ms, "anchor_ts_ms", minimum=0)
    starts = [bar.open_ts_ms for bar in bars]
    if anchor_ts_ms not in starts:
        raise IndicatorUnavailable("The exact anchor is absent from retained history; no truncated substitute is used")
    return _weighted_price(bars[starts.index(anchor_ts_ms):])


def _realized_volatility(bars: Sequence[ClosedBar], *, period: int, bars_per_year: float | None) -> dict[str, Any]:
    prices = _close(bars[-period - 1:])
    returns = [math.log(current / previous) for previous, current in zip(prices, prices[1:])]
    mean, deviation = _mean_std(returns)
    annualized = None if bars_per_year is None else deviation * math.sqrt(_number(bars_per_year, "bars_per_year", positive=True))
    return {"value": deviation, "mean_log_return": mean, "return_count": period,
            "realized_variation": math.sqrt(math.fsum(value * value for value in returns)), "annualized": annualized}


def _zscore(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    mean, deviation = _mean_std(_close(bars[-period:]))
    if deviation == 0:
        raise IndicatorUnavailable("A flat window has zero variance; its z-score is undefined")
    return {"value": (bars[-1].close - mean) / deviation, "mean": mean, "stddev": deviation}


def _roc(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    return {"value": (bars[-1].close / bars[-period - 1].close - 1) * 100, "unit": "percent"}


def _volume_profile(bars: Sequence[ClosedBar], *, period: int, bins: int, value_area: float) -> dict[str, Any]:
    bins = _integer(bins, "bins")
    if bins > period:
        raise ValueError("bins cannot exceed the lookback bar budget")
    value_area = _number(value_area, "value_area", positive=True)
    if value_area > 1:
        raise ValueError("value_area must be <= 1")
    window = bars[-period:]
    prices = [_typical(bar) for bar in window]
    low, high = min(prices), max(prices)
    total = math.fsum(bar.volume for bar in window)
    if total == 0:
        raise IndicatorUnavailable("Volume profile needs nonzero volume")
    if high == low:
        return {"value": low, "point_of_control": low, "value_area_low": low, "value_area_high": high,
                "value_area_fraction": 1.0, "volume": total, "bins": [{"low": low, "high": high, "volume": total}],
                "method": "OHLC typical-price volume histogram approximation"}
    width = (high - low) / bins
    volumes = [0.0] * bins
    for price, bar in zip(prices, window):
        index = min(bins - 1, int((price - low) / width))
        volumes[index] += bar.volume
    poc = max(range(bins), key=lambda index: volumes[index])
    left = right = poc
    included = volumes[poc]
    while included < total * value_area and (left > 0 or right < bins - 1):
        if right == bins - 1 or (left > 0 and volumes[left - 1] >= volumes[right + 1]):
            left -= 1
            included += volumes[left]
        else:
            right += 1
            included += volumes[right]
    profile = [{"low": low + index * width, "high": low + (index + 1) * width, "volume": volume}
               for index, volume in enumerate(volumes)]
    return {"value": low + (poc + 0.5) * width, "point_of_control": low + (poc + 0.5) * width,
            "value_area_low": low + left * width, "value_area_high": low + (right + 1) * width,
            "value_area_fraction": included / total, "volume": total, "bins": profile,
            "method": "OHLC typical-price volume histogram approximation"}


def _structure(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    previous, latest = bars[-period - 1:-1], bars[-1]
    support, resistance = min(bar.low for bar in previous), max(bar.high for bar in previous)
    breakout = "bullish" if latest.close > resistance else "bearish" if latest.close < support else "none"
    gap = None
    if len(bars) >= 3:
        if latest.low > bars[-3].high:
            gap = {"direction": "bullish", "low": bars[-3].high, "high": latest.low}
        elif latest.high < bars[-3].low:
            gap = {"direction": "bearish", "low": latest.high, "high": bars[-3].low}
    spread = latest.high - latest.low
    return {"value": latest.close, "support": support, "resistance": resistance, "breakout": breakout,
            "fair_value_gap": gap, "body_fraction": abs(latest.close - latest.open) / spread if spread else 0.0,
            "upper_wick_fraction": (latest.high - max(latest.open, latest.close)) / spread if spread else 0.0,
            "lower_wick_fraction": (min(latest.open, latest.close) - latest.low) / spread if spread else 0.0}


def _volume_ratio(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    baseline = math.fsum(bar.volume for bar in bars[-period - 1:-1]) / period
    if baseline == 0:
        raise IndicatorUnavailable("Previous-window volume baseline is zero")
    return {"value": bars[-1].volume / baseline, "baseline_volume": baseline, "current_volume": bars[-1].volume}


def _donchian(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    high, low = max(bar.high for bar in bars[-period:]), min(bar.low for bar in bars[-period:])
    return {"value": (high + low) / 2, "upper": high, "lower": low}


def _cmf(bars: Sequence[ClosedBar], *, period: int) -> dict[str, Any]:
    window = bars[-period:]
    total = math.fsum(bar.volume for bar in window)
    if total == 0:
        raise IndicatorUnavailable("Chaikin money flow needs nonzero volume")
    flow = math.fsum(((2 * bar.close - bar.high - bar.low) / (bar.high - bar.low) if bar.high > bar.low else 0.0)
                     * bar.volume for bar in window)
    return {"value": flow / total, "volume": total}


@dataclass(frozen=True, slots=True)
class IndicatorSpec:
    name: str
    function: Callable[..., Mapping[str, Any]]
    defaults: Mapping[str, Any]
    min_bars: int | Callable[[Mapping[str, Any]], int]
    category: str
    description: str
    limitations: tuple[str, ...]


def _finite_output(value: Any) -> bool:
    if value is None or isinstance(value, (str, bool, int)):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, Mapping):
        return all(isinstance(key, str) and _finite_output(child) for key, child in value.items())
    if isinstance(value, (tuple, list)):
        return all(_finite_output(child) for child in value)
    return False


class IndicatorRegistry:
    """No catalogue-size limit; executable extensions must be trusted callables."""

    def __init__(self) -> None:
        self._specs: dict[str, IndicatorSpec] = {}
        self.version = 0

    def register(self, name: str, function: Callable[..., Mapping[str, Any]], *,
                 defaults: Mapping[str, Any] | None = None,
                 min_bars: int | Callable[[Mapping[str, Any]], int] = 1,
                 category: str = "custom", description: str = "", limitations: Sequence[str] = (),
                 replace: bool = False) -> None:
        if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", name):
            raise ValueError("Indicator name must be a lowercase identifier")
        if not callable(function) or (not callable(min_bars) and (isinstance(min_bars, bool) or not isinstance(min_bars, int) or min_bars < 1)):
            raise ValueError("Registration requires a callable and a positive warm-up")
        if name in self._specs and not replace:
            raise ValueError(f"Indicator already registered: {name}")
        parameters = dict(defaults or {})
        if not _finite_output(parameters):
            raise ValueError("Default parameters must be finite JSON-compatible values")
        _integer(min_bars(parameters) if callable(min_bars) else min_bars, "required_bars")
        self._specs[name] = IndicatorSpec(name, function, parameters, min_bars,
                                         category, description, tuple(limitations))
        self.version += 1

    def list_specs(self) -> list[dict[str, Any]]:
        result = []
        for name, spec in sorted(self._specs.items()):
            minimum = spec.min_bars(spec.defaults) if callable(spec.min_bars) else spec.min_bars
            result.append({"name": name, "category": spec.category, "description": spec.description,
                           "parameters": dict(spec.defaults), "required_bars": minimum,
                           "limitations": list(spec.limitations)})
        return result

    def compute(self, name: str, closed_bars: Sequence[Any], **params: Any) -> dict[str, Any]:
        result: dict[str, Any] = {"name": name, "status": "invalid", "values": {}, "required_bars": None,
                                  "available_bars": len(closed_bars), "parameters": dict(params), "limitations": []}
        spec = self._specs.get(name)
        if spec is None:
            result["reason"] = "Indicator is not registered"
            return result
        result["limitations"] = list(spec.limitations)
        try:
            unknown = set(params) - set(spec.defaults)
            if unknown:
                raise ValueError("Unknown parameter(s): " + ", ".join(sorted(unknown)))
            parameters = dict(spec.defaults) | params
            result["parameters"] = parameters
            minimum = spec.min_bars(parameters) if callable(spec.min_bars) else spec.min_bars
            result["required_bars"] = _integer(minimum, "required_bars")
            bars = normalize_bars(closed_bars)
            if len(bars) < minimum:
                raise IndicatorUnavailable(f"Need {minimum} contiguous closed bars; have {len(bars)}")
            values = dict(spec.function(bars, **parameters))
            if not _finite_output(values):
                raise ValueError("Indicator output must contain only finite JSON-compatible values")
            result.update(status="ready", values=values,
                          as_of_close_ts_ms=bars[-1].end_ts_ms - 1 if bars[-1].end_ts_ms is not None else None,
                          available_at_ms=max((bar.received_ts_ms for bar in bars if bar.received_ts_ms is not None), default=None))
        except IndicatorUnavailable as exc:
            result.update(status="unavailable", reason=str(exc))
        except Exception as exc:
            # A faulty trusted plugin must not take down every market snapshot.
            result.update(status="invalid", reason=f"{type(exc).__name__}: {exc}")
        return result


def _macd_min(parameters: Mapping[str, Any]) -> int:
    fast, slow, signal = (_period(parameters[name], name) for name in ("fast", "slow", "signal"))
    if fast >= slow:
        raise ValueError("MACD fast must be less than slow")
    return slow + signal - 1


def _register_defaults() -> IndicatorRegistry:
    registry = IndicatorRegistry()
    for name, description in (("sma", "Simple moving average"), ("ema", "SMA-seeded exponential moving average"),
                              ("wma", "Linearly weighted moving average")):
        registry.register(name, lambda bars, period, method=name: _ma(bars, period=period, method=method),
                          defaults={"period": 20}, min_bars=lambda p: _period(p["period"]),
                          category="trend", description=description)
    registry.register("rsi", _rsi, defaults={"period": 14}, min_bars=lambda p: _period(p["period"]) + 1,
                      category="momentum", description="Wilder RSI; flat windows are neutral 50")
    registry.register("macd", _macd, defaults={"fast": 12, "slow": 26, "signal": 9}, min_bars=_macd_min,
                      category="momentum", description="SMA-seeded EMA difference and signal")
    registry.register("atr", _atr, defaults={"period": 14}, min_bars=lambda p: _period(p["period"]) + 1,
                      category="volatility", description="Wilder average of true range; first bar requires a previous close")
    registry.register("adx", _adx, defaults={"period": 14}, min_bars=lambda p: 2 * _period(p["period"]),
                      category="trend", description="Wilder ADX and directional indicators")
    registry.register("bollinger", _bollinger, defaults={"period": 20, "deviations": 2.0},
                      min_bars=lambda p: _period(p["period"]), category="volatility", description="SMA and population deviation bands")
    registry.register("keltner", _keltner, defaults={"period": 20, "atr_period": 10, "multiplier": 2.0},
                      min_bars=lambda p: max(_period(p["period"]), _period(p["atr_period"], "atr_period") + 1),
                      category="volatility", description="Close EMA with Wilder ATR envelopes")
    registry.register("supertrend", _supertrend, defaults={"period": 10, "multiplier": 3.0},
                      min_bars=lambda p: _period(p["period"]) + 1, category="trend", description="Causal trailing ATR bands",
                      limitations=("Initial direction is seeded from the first eligible close versus its HL2 midpoint.",))
    registry.register("ichimoku", _ichimoku, defaults={"conversion": 9, "base": 26, "span_b": 52, "displacement": 26},
                      min_bars=lambda p: max(_period(p[key], key) for key in ("conversion", "base", "span_b")) +
                      _integer(p["displacement"], "displacement", minimum=0), category="trend",
                      description="Causal Ichimoku conversion/base, current cloud and separately labelled projected lines",
                      limitations=("Projected cloud lines use current data and are not forecasts. No backward-written Chikou feature is exposed.",))
    registry.register("stochastic", _stochastic, defaults={"period": 14, "smooth_k": 3, "smooth_d": 3},
                      min_bars=lambda p: sum(_period(p[key], key) for key in ("period", "smooth_k", "smooth_d")) - 2,
                      category="momentum", description="Smoothed stochastic %K/%D; flat windows are neutral 50")
    registry.register("obv", _obv, min_bars=2, category="volume", description="Zero-anchored on-balance volume",
                      limitations=("Absolute OBV depends on the first retained bar; compare within the same anchor.",))
    registry.register("mfi", _mfi, defaults={"period": 14}, min_bars=lambda p: _period(p["period"]) + 1,
                      category="volume", description="Typical-price directional money-flow ratio")
    registry.register("vwap", _vwap, defaults={"period": 20}, min_bars=lambda p: _period(p["period"]),
                      category="volume", description="Rolling-window VWAP, exact when quote and base volume are available",
                      limitations=("Without quote volume this uses OHLC typical prices and is an approximation, not trade-level VWAP.",))
    registry.register("anchored_vwap", _anchored_vwap, defaults={"anchor_ts_ms": None}, min_bars=1, category="volume",
                      description="VWAP from an explicitly supplied, retained bar-open anchor",
                      limitations=("The exact anchor must be retained. Without quote volume, bar typical prices approximate VWAP.",))
    registry.register("realized_volatility", _realized_volatility, defaults={"period": 20, "bars_per_year": None},
                      min_bars=lambda p: _period(p["period"]) + 1, category="volatility",
                      description="Population log-return deviation and square-root realized variation; optional explicit annualization")
    registry.register("zscore", _zscore, defaults={"period": 20}, min_bars=lambda p: _period(p["period"]),
                      category="momentum", description="Close versus its population window mean and deviation")
    registry.register("roc", _roc, defaults={"period": 12}, min_bars=lambda p: _period(p["period"]) + 1,
                      category="momentum", description="Percentage rate of change")
    registry.register("volume_profile", _volume_profile, defaults={"period": 100, "bins": 24, "value_area": 0.7},
                      min_bars=lambda p: _period(p["period"]), category="volume",
                      description="Approximate typical-price volume histogram, point of control and contiguous value area",
                      limitations=("OHLCV bars cannot recover exchange trade-at-price volume, footprint, hidden liquidity or order flow.",))
    registry.register("structure", _structure, defaults={"period": 20}, min_bars=lambda p: max(3, _period(p["period"]) + 1),
                      category="structure", description="Prior-range breakout, trailing levels, three-bar price gaps and candle geometry",
                      limitations=("A three-bar fair-value gap is a price-pattern description, not proof of institutional orders or an obligation to fill.",))
    registry.register("volume_ratio", _volume_ratio, defaults={"period": 20}, min_bars=lambda p: _period(p["period"]) + 1,
                      category="volume", description="Latest volume relative to the previous complete window")
    registry.register("donchian", _donchian, defaults={"period": 20}, min_bars=lambda p: _period(p["period"]),
                      category="structure", description="Trailing high-low price channel")
    registry.register("chaikin_money_flow", _cmf, defaults={"period": 20}, min_bars=lambda p: _period(p["period"]),
                      category="volume", description="Volume-weighted close location; zero-range bars contribute zero")
    return registry


DEFAULT_REGISTRY = _register_defaults()
