"""Causal event reconstruction and validation, without a strategy search runner.

The pure labeling/split functions are testable with explicit fixtures. Production
reconstruction additionally requires the real-data gate. Candle archives cannot
manufacture historical L2, trade aggressor flags, or historical knowledge times.
"""
from __future__ import annotations

from collections import defaultdict
import csv
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from typing import Any, Iterable, Sequence
from urllib.parse import urlparse

from .models import MarketEvent, finite_number, now_ms
from .storage import EventStore


MINUTE_MS = 60_000
HOUR_MS = 60 * MINUTE_MS
DAY_MS = 24 * HOUR_MS
HORIZONS_MS = {"1h": HOUR_MS, "4h": 4 * HOUR_MS, "24h": DAY_MS, "7d": 7 * DAY_MS}
MIN_RESEARCH_COVERAGE_MS = 7 * DAY_MS
MAX_RESEARCH_CANDLES = 100_000
LABEL_VERSION = "ohlcv-fixed-window-v1"


class DataQualityError(ValueError):
    """A dataset or future observation window does not meet its declared contract."""


class ResearchGateError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class Candle:
    event_id: str
    venue: str
    symbol: str
    open_ts_ms: int
    end_ts_ms: int  # Exclusive end, normalized from exchange inclusive/exclusive close.
    interval_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    received_ts_ms: int
    source: str


def _integer(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise DataQualityError(f"{field} must be a positive integer")
    if isinstance(value, int):
        result = value
    elif isinstance(value, str) and value.strip().isdigit():
        result = int(value)
    else:
        raise DataQualityError(f"{field} must be a positive integer")
    if result <= 0:
        raise DataQualityError(f"{field} must be positive")
    return result


def validate_candle(event: MarketEvent) -> Candle:
    if event.kind != "candle":
        raise DataQualityError("Expected a candle event")
    p = event.payload
    if p.get("closed") is not True:
        raise DataQualityError("Only explicitly closed candles may label future outcomes")
    try:
        start = _integer(p["open_ts_ms"], "open_ts_ms")
        close_time = _integer(p["close_ts_ms"], "close_ts_ms")
        interval = _integer(p["interval_ms"], "interval_ms")
        prices = {name: finite_number(p[name], positive=True) for name in ("open", "high", "low", "close")}
        volume = finite_number(p["volume"])
    except (ValueError, TypeError, KeyError) as exc:
        raise DataQualityError(f"Invalid candle: {exc}") from exc
    end = start + interval
    if start < 1_000_000_000_000:
        raise DataQualityError("Crypto candle timestamps must be UTC milliseconds, not seconds")
    if close_time not in {end - 1, end}:
        raise DataQualityError("Candle close time does not agree with its declared interval")
    if volume < 0:
        raise DataQualityError("Volume cannot be negative")
    if not prices["low"] <= min(prices["open"], prices["close"]) <= max(prices["open"], prices["close"]) <= prices["high"]:
        raise DataQualityError("OHLC bounds are inconsistent")
    if event.event_ts_ms < end - 1:
        raise DataQualityError("A closed candle was timestamped before its close")
    if event.received_ts_ms < end - 2_000:
        raise DataQualityError("A closed candle appears known before its close")
    if event.event_ts_ms > event.received_ts_ms + 2_000 or event.received_ts_ms > now_ms() + 2_000:
        raise DataQualityError("A candle timestamp exceeds the allowed clock-skew budget")
    return Candle(event.event_id, event.venue, event.symbol, start, end, interval,
                  prices["open"], prices["high"], prices["low"], prices["close"],
                  volume, event.received_ts_ms, event.source)


def classify_expansion(mfe_return: float | Decimal) -> str | None:
    """Return E1..E5 for fractional MFE; boundaries are lower-inclusive."""
    value = Decimal(str(mfe_return))
    if not value.is_finite():
        raise ValueError("MFE must be finite")
    for threshold, category in (("5", "E5"), ("2", "E4"), ("1", "E3"), ("0.5", "E2"), ("0.2", "E1")):
        if value >= Decimal(threshold):
            return category
    return None


def label_event(anchor: Candle, future: Sequence[Candle], horizon_ms: int,
                *, breakout_return: float = 0.02, reversal_fraction: float = 0.5) -> dict[str, Any]:
    """Describe one observation window; incomplete windows are censored.

    Entry reference is the known anchor close. Future highs/lows are labels only.
    Candle highs do not reveal exact intrabar ordering or executable liquidity.
    """
    if horizon_ms <= 0 or horizon_ms % anchor.interval_ms:
        raise ValueError("Horizon must be a positive whole number of candle intervals")
    if not 0 < breakout_return < 1 or not 0 < reversal_fraction <= 1:
        raise ValueError("Invalid breakout/reversal labeling thresholds")
    needed = horizon_ms // anchor.interval_ms
    identity = f"{LABEL_VERSION}:{anchor.venue}:{anchor.symbol}:{anchor.event_id}:{horizon_ms}:{breakout_return}:{reversal_fraction}"
    result: dict[str, Any] = {
        "id": hashlib.sha256(identity.encode()).hexdigest(), "label_version": LABEL_VERSION,
        "created_ts_ms": now_ms(), "venue": anchor.venue, "symbol": anchor.symbol,
        "anchor_event_id": anchor.event_id, "anchor_ts_ms": anchor.end_ts_ms,
        "anchor_available_ts_ms": anchor.received_ts_ms,
        "label_end_ts_ms": anchor.end_ts_ms + horizon_ms, "horizon_ms": horizon_ms,
        "entry_reference_price": anchor.close, "entry_reference_type": "anchor_candle_close",
        "reference_is_executable": False,
        "complete": False, "censored_reason": None, "expansion_class": None,
        "outcome_type": "censored", "mfe_return": None, "mae_return": None,
        "close_return": None, "failed_breakout": None, "pump_reversal": None,
        "breakout_return_threshold": breakout_return, "reversal_fraction_threshold": reversal_fraction,
        "source": anchor.source, "probability": None,
    }
    path = list(future[:needed])
    if len(path) != needed:
        result["censored_reason"] = "incomplete_horizon"
        return result
    expected = anchor.end_ts_ms
    for bar in path:
        if (bar.venue, bar.symbol, bar.interval_ms) != (anchor.venue, anchor.symbol, anchor.interval_ms):
            result["censored_reason"] = "mixed_instrument_or_interval"
            return result
        if bar.open_ts_ms != expected:
            result["censored_reason"] = "missing_or_duplicate_interval"
            return result
        expected = bar.end_ts_ms
    entry = Decimal(str(anchor.close))
    peak = max(path, key=lambda b: b.high)
    trough = min(path, key=lambda b: b.low)
    mfe = max(Decimal(0), Decimal(str(peak.high)) / entry - 1)
    mae = min(Decimal(0), Decimal(str(trough.low)) / entry - 1)
    close_return = Decimal(str(path[-1].close)) / entry - 1
    expansion_class = classify_expansion(mfe)
    failed_breakout = mfe >= Decimal(str(breakout_return)) and close_return <= 0
    retracement = (mfe - close_return) / mfe if mfe > 0 else Decimal(0)
    pump_reversal = expansion_class is not None and retracement >= Decimal(str(reversal_fraction))
    threshold_bar = next((bar for bar in path if Decimal(str(bar.high)) / entry - 1 >= Decimal("0.2")), None)
    result.update({
        "complete": True, "expansion_class": expansion_class,
        "outcome_type": "expansion" if expansion_class else "failed_breakout" if failed_breakout else "control",
        "mfe_return": float(mfe), "mae_return": float(mae), "close_return": float(close_return),
        "failed_breakout": failed_breakout, "pump_reversal": pump_reversal,
        "retracement_fraction_of_peak_gain": float(retracement),
        "peak_bar_open_ts_ms": peak.open_ts_ms,
        "first_expansion_bar_open_ts_ms": threshold_bar.open_ts_ms if threshold_bar else None,
        "first_expansion_bar_end_ts_ms": threshold_bar.end_ts_ms if threshold_bar else None,
        "outcome_available_ts_ms": max(anchor.received_ts_ms, max(bar.received_ts_ms for bar in path)),
        "evidence_event_ids": [anchor.event_id, *[bar.event_id for bar in path]],
    })
    return result


def purged_walk_forward(samples: Sequence[dict[str, Any]], *, train_size: int,
                        test_size: int, step_size: int | None = None,
                        embargo_ms: int = 0, expanding: bool = True) -> list[dict[str, Any]]:
    """Chronological folds with label-overlap purge and a pre-test embargo.

    Samples carry id, feature_ts_ms, label_end_ts_ms. Actual outcome receipt uses
    outcome_available_ts_ms and/or label_available_ts_ms when supplied. Without
    them label availability is an explicit unverified end-time assumption.
    """
    step = test_size if step_size is None else step_size
    if train_size < 1 or test_size < 1 or step < test_size or embargo_ms < 0:
        raise ValueError("Positive train/test sizes, non-overlapping test steps and nonnegative embargo required")
    ordered = sorted(samples, key=lambda row: (row["feature_ts_ms"], str(row["id"])))
    ids = [str(row["id"]) for row in ordered]
    if len(ids) != len(set(ids)):
        raise DataQualityError("Sample identities must be unique")
    label_ready: dict[str, int] = {}
    for row in ordered:
        start = _integer(row["feature_ts_ms"], "feature_ts_ms")
        end = _integer(row["label_end_ts_ms"], "label_end_ts_ms")
        if end < start:
            raise DataQualityError("A sample label ends before its features")
        if row.get("available_ts_ms", start) > start:
            raise DataQualityError("Sample features were not available at the decision time")
        availability = [_integer(row[key], key) for key in ("label_available_ts_ms", "outcome_available_ts_ms") if key in row]
        if any(value < end for value in availability):
            raise DataQualityError("A label cannot be available before its outcome horizon ends")
        label_ready[str(row["id"])] = max([end, *availability])
    folds: list[dict[str, Any]] = []
    for boundary in range(train_size, len(ordered) - test_size + 1, step):
        test = ordered[boundary:boundary + test_size]
        cutoff = test[0]["feature_ts_ms"] - embargo_ms
        candidates = ordered[0 if expanding else boundary - train_size:boundary]
        train = [row for row in candidates if label_ready[str(row["id"]) ] < cutoff]
        purged = [row for row in candidates if label_ready[str(row["id"]) ] >= cutoff]
        if not train:
            continue
        folds.append({"fold": len(folds), "train_ids": [str(x["id"]) for x in train],
                      "test_ids": [str(x["id"]) for x in test],
                      "purged_ids": [str(x["id"]) for x in purged],
                      "test_start_ts_ms": test[0]["feature_ts_ms"],
                      "test_end_ts_ms": max(x["label_end_ts_ms"] for x in test),
                      "embargo_ms": embargo_ms,
                      "outcome_availability_verified": all(
                          "label_available_ts_ms" in row or "outcome_available_ts_ms" in row for row in candidates),
                      "missing_availability_assumption": "Label end time is used when actual outcome receipt is absent; causal availability is then unverified."})
    return folds


def alert_forensics(alerts: Sequence[dict[str, Any]], labels: Sequence[dict[str, Any]],
                    *, horizon_ms: int, anchor_tolerance_ms: int = MINUTE_MS) -> dict[str, Any]:
    """Match alert decisions to fixed observation windows of the same instrument.

    An alert must precede the anchor by at most anchor_tolerance_ms. This does not
    retrospectively assign a later alert to an earlier expansion. Unmatched or
    censored observations are never counted as false alerts. Lack of an alert
    is reported as unalerted, because monitoring eligibility is unverified.
    """
    if horizon_ms <= 0 or anchor_tolerance_ms < 0:
        raise ValueError("Invalid evaluation horizon or anchor tolerance")
    eligible = [label for label in labels if label.get("horizon_ms") == horizon_ms]
    complete = [label for label in eligible if label.get("complete")]
    signals = [alert for alert in alerts if alert.get("state") in {"PRE_BREAKOUT", "BREAKOUT_CONFIRMED"}]
    matches: dict[str, list[dict[str, Any]]] = defaultdict(list)
    alert_results: list[dict[str, Any]] = []
    for alert in signals:
        possible = [label for label in eligible
                    if (label["venue"], label["symbol"]) == (alert["venue"], alert["symbol"])
                    and 0 <= label["anchor_ts_ms"] - alert["created_ts_ms"] <= anchor_tolerance_ms]
        if not possible:
            alert_results.append({"alert_id": alert["id"], "outcome": "unmatched", "label_id": None})
            continue
        label = min(possible, key=lambda row: row["anchor_ts_ms"])
        if not label.get("complete"):
            alert_results.append({"alert_id": alert["id"], "outcome": "censored", "label_id": label["id"]})
            continue
        matches[label["id"]].append(alert)
        outcome = "expansion_observed" if label.get("expansion_class") else "false_alert"
        lead = label.get("first_expansion_bar_open_ts_ms")
        end = label.get("first_expansion_bar_end_ts_ms")
        alert_results.append({"alert_id": alert["id"], "label_id": label["id"], "outcome": outcome,
                              "lead_time_lower_ms": max(0, lead - alert["created_ts_ms"]) if lead is not None else None,
                              "lead_time_upper_ms": end - alert["created_ts_ms"] if end is not None else None})
    unalerted = [label["id"] for label in complete if label.get("expansion_class") and not matches[label["id"]]]
    evaluated = sum(row["outcome"] in {"expansion_observed", "false_alert"} for row in alert_results)
    false_alerts = sum(row["outcome"] == "false_alert" for row in alert_results)
    return {"horizon_ms": horizon_ms, "anchor_tolerance_ms": anchor_tolerance_ms,
            "complete_observation_windows": len(complete),
            "censored_windows": len(eligible) - len(complete), "evaluated_alerts": evaluated,
            "false_alert_count": false_alerts,
            "false_alert_fraction": false_alerts / evaluated if evaluated else None,
            "unalerted_expansion_window_ids": unalerted, "unalerted_expansion_window_count": len(unalerted),
            "monitoring_eligibility_verified": False,
            "monitoring_eligibility_status": "UNVERIFIED",
            "validated_missed_opportunity_count": None,
            "alert_results": alert_results,
            "scope": "Descriptive candle-boundary outcomes. Monitoring eligibility is unverified; unalerted windows are not validated missed opportunities. Anchor-close reference prices are not executable signal returns.",
            "probability": None}


def import_candles_csv(store: EventStore, path: str | Path, *, venue: str,
                       symbol: str, interval_ms: int, source_url: str) -> dict[str, Any]:
    """Atomically import a local OHLCV archive without backdating knowledge time.

    Required columns: open_ts_ms,open,high,low,close,volume. No inferred timezone,
    epoch units, missing candles, or historical order-book values are accepted.
    A declared HTTPS provenance URL is recorded, not treated as authenticated.
    """
    source = Path(path)
    if not source.is_file() or source.stat().st_size > 64 * 1024 * 1024:
        raise ValueError("Import requires a local CSV file of at most 64 MiB")
    if not venue or not symbol or interval_ms <= 0:
        raise ValueError("Venue, canonical symbol and positive interval are required")
    parsed = urlparse(source_url)
    if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
        raise ValueError("Provide an HTTPS archive provenance URL without credentials")
    received = now_ms()
    required = {"open_ts_ms", "open", "high", "low", "close", "volume"}
    rows_seen = 0
    previous_start: int | None = None

    def events() -> Iterable[MarketEvent]:
        nonlocal rows_seen, previous_start
        with source.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            if reader.fieldnames is None or not required.issubset(reader.fieldnames):
                raise DataQualityError("CSV requires open_ts_ms,open,high,low,close,volume columns")
            if len(reader.fieldnames) != len(set(reader.fieldnames)):
                raise DataQualityError("CSV has duplicate column names")
            if "received_ts_ms" in reader.fieldnames:
                raise DataQualityError("Archive imports cannot supply historical receive timestamps")
            for line_number, row in enumerate(reader, 2):
                try:
                    start = _integer(row["open_ts_ms"], "open_ts_ms")
                    if previous_start is not None and start <= previous_start:
                        raise DataQualityError("CSV rows must be strictly chronological and unique")
                    if start + interval_ms > received:
                        raise DataQualityError("CSV contains an unclosed or future candle")
                    payload: dict[str, Any] = {key: finite_number(row[key]) for key in required if key != "open_ts_ms"}
                    payload.update({"open_ts_ms": start, "close_ts_ms": start + interval_ms - 1,
                                    "interval_ms": interval_ms, "closed": True,
                                    "archive_source_url": source_url, "source_verified": False})
                    event = MarketEvent(
                        event_id=f"archive:{venue}:{symbol}:{interval_ms}:{start}",
                        venue=venue, symbol=symbol, kind="candle", event_ts_ms=start + interval_ms - 1,
                        received_ts_ms=received, payload=payload, source="import",
                    )
                    validate_candle(event)
                    previous_start = start
                    rows_seen += 1
                    yield event
                except (ValueError, TypeError, KeyError) as exc:
                    raise DataQualityError(f"CSV line {line_number}: {exc}") from exc
            if rows_seen == 0:
                raise DataQualityError("CSV contains no candle rows")

    counts = store.append_many(events())
    return {**counts, "rows": rows_seen, "venue": venue, "symbol": symbol,
            "interval_ms": interval_ms, "received_ts_ms": received, "source": "import",
            "source_url": source_url, "source_verified": False,
            "research_allowed": False,
            "note": "Archive prices are stored; historical receipt times and microstructure have not been reconstructed."}


class ResearchLab:
    def __init__(self, store: EventStore, *, max_candles: int = MAX_RESEARCH_CANDLES):
        if type(max_candles) is not int or max_candles < 1:
            raise ValueError("Research validation budget must be a positive integer")
        self.store = store
        self.max_candles = max_candles

    def _candles(self, *, venue: str | None = None, symbol: str | None = None,
                 max_candles: int = MAX_RESEARCH_CANDLES) -> tuple[dict[tuple[str, str, int], list[Candle]], list[dict[str, str]], bool]:
        groups: dict[tuple[str, str, int], list[Candle]] = defaultdict(list)
        invalid: list[dict[str, str]] = []
        count = 0
        for event in self.store.replay(kind="candle", venue=venue, symbol=symbol, limit=max_candles + 1):
            count += 1
            if count > max_candles:
                break
            try:
                candle = validate_candle(event)
                groups[(candle.venue, candle.symbol, candle.interval_ms)].append(candle)
            except DataQualityError as exc:
                if len(invalid) < 100:
                    invalid.append({"event_id": event.event_id, "reason": str(exc)})
        for key, bars in groups.items():
            by_open: dict[int, list[Candle]] = defaultdict(list)
            for bar in bars:
                by_open[bar.open_ts_ms].append(bar)
            canonical: list[Candle] = []
            for observations in by_open.values():
                observations.sort(key=lambda bar: ({"live": 0, "import": 1, "fixture": 2}[bar.source], bar.received_ts_ms, bar.event_id))
                chosen = observations[0]
                values = (chosen.end_ts_ms, chosen.open, chosen.high, chosen.low, chosen.close, chosen.volume)
                for observation in observations[1:]:
                    candidate = (observation.end_ts_ms, observation.open, observation.high, observation.low, observation.close, observation.volume)
                    if candidate != values and len(invalid) < 100:
                        invalid.append({"event_id": observation.event_id,
                                        "reason": f"Conflicting OHLCV observations for the interval of {chosen.event_id}"})
                canonical.append(chosen)
            groups[key] = sorted(canonical, key=lambda bar: (bar.open_ts_ms, bar.received_ts_ms, bar.event_id))
        return groups, invalid, count > max_candles

    def quality_report(self, min_coverage_ms: int = MIN_RESEARCH_COVERAGE_MS) -> dict[str, Any]:
        if min_coverage_ms < 1:
            raise ValueError("Minimum coverage must be positive")
        groups, invalid, truncated = self._candles(max_candles=self.max_candles)
        streams: list[dict[str, Any]] = []
        for (venue, symbol, interval), bars in groups.items():
            gaps = duplicates = missing = 0
            max_gap = 0
            for previous, current in zip(bars, bars[1:]):
                delta = current.open_ts_ms - previous.end_ts_ms
                if delta < 0:
                    duplicates += 1
                elif delta > 0:
                    gaps += 1
                    missing += (delta + interval - 1) // interval
                    max_gap = max(max_gap, delta)
            coverage = bars[-1].end_ts_ms - bars[0].open_ts_ms
            sources = sorted({bar.source for bar in bars})
            reasons: list[str] = []
            if sources != ["live"]:
                reasons.append("Archive/fixture provenance cannot verify prospective live collection")
            if coverage < min_coverage_ms:
                reasons.append("Insufficient observation coverage")
            if gaps or duplicates:
                reasons.append("Missing, overlapping or duplicate candle intervals")
            if truncated:
                reasons.append("Coverage scan reached its bounded limit")
            streams.append({"venue": venue, "symbol": symbol, "interval_ms": interval,
                            "closed_candles": len(bars), "coverage_ms": coverage,
                            "start_ts_ms": bars[0].open_ts_ms, "end_ts_ms": bars[-1].end_ts_ms,
                            "gap_count": gaps, "missing_interval_count": missing,
                            "maximum_gap_ms": max_gap, "duplicate_or_overlap_count": duplicates,
                            "sources": sources, "status": "VERIFIED" if not reasons else "PARTIAL",
                            "blockers": reasons})
        stats = self.store.stats()
        scope: dict[str, Any] = {}
        for kind in ("trade", "book", "universe"):
            sample = list(self.store.replay(kind=kind, limit=10_001))
            capped = len(sample) > 10_000
            visible = sample[:10_000]
            scope[kind] = {
                "status": "PARTIAL" if visible else "UNAVAILABLE",
                "observed_records": stats["by_kind"].get(kind, 0),
                "sample_capped": capped,
                "original_receipt_timestamps_present": bool(visible),
                "continuous_coverage_verified": False,
            }
        blockers = []
        if not streams:
            blockers.append("No valid closed-candle streams")
        if invalid:
            blockers.append("Invalid candle records exist")
        if stats["by_source"].get("fixture", 0):
            blockers.append("Fixture records are present; isolate synthetic tests from real research data")
        if truncated:
            blockers.append("The bounded scan is incomplete; reduce dataset scope before validation")
        if any(stream["status"] != "VERIFIED" for stream in streams):
            blockers.append("One or more streams lack complete real-data coverage")
        allowed = bool(streams) and not blockers
        return {"evaluated_at_ms": now_ms(), "status": "GO" if allowed else "NO_GO",
                "research_allowed": allowed, "event_reconstruction_allowed": allowed,
                "historical_strategy_search_allowed": False,
                "predictive_training_allowed": False,
                "strategy_search_status": "AVAILABLE_VIA_SEPARATE_GATED_STRATEGY_LAB",
                "minimum_coverage_ms": min_coverage_ms,
                "streams": streams, "invalid_candles": invalid,
                "scan_limit": self.max_candles, "scan_truncated": truncated,
                "blockers": blockers, "point_in_time_microstructure": scope,
                "event_count": stats["event_count"], "catalog": self.catalog_stats(),
                "raw_candle_records": stats["by_kind"].get("candle", 0),
                "canonical_candle_records": sum(len(bars) for bars in groups.values()),
                "duplicate_observation_policy": "Equal OHLCV for the same interval prefer the earliest received live observation; conflicting observations close the gate. Raw records remain unchanged.",
                "scope": "Structural validation of observed closed candles. Microstructure continuity, point-in-time universe completeness and source authenticity are separate unverified requirements.",
                "retention_note": "Default seven-day operational retention is too short for robust seven-day-horizon research; increase retention and disk budget first."}

    def require_ready(self) -> dict[str, Any]:
        report = self.quality_report(MIN_RESEARCH_COVERAGE_MS)
        if not report["event_reconstruction_allowed"]:
            raise ResearchGateError("Real-data reconstruction gate is closed: " + "; ".join(report["blockers"]))
        return report

    def catalog_stats(self) -> dict[str, Any]:
        return {**self.store.research_counts(), "horizons_ms": dict(HORIZONS_MS),
                "expansion_categories": {"E1": "20% to <50%", "E2": "50% to <100%",
                                         "E3": "100% to <200%", "E4": "200% to <500%", "E5": ">=500%"}}

    def point_in_time(self, cutoff_ms: int, *, venue: str | None = None,
                      symbol: str | None = None, kind: str | None = None,
                      window_ms: int | None = None, limit: int = 10_000) -> list[MarketEvent]:
        if cutoff_ms <= 0 or (window_ms is not None and window_ms <= 0) or not 1 <= limit <= 100_000:
            raise ValueError("Invalid as-of query bounds")
        result = list(self.store.replay(venue=venue, symbol=symbol, kind=kind,
                      start_ms=max(1, cutoff_ms - window_ms) if window_ms else None,
                      as_of_ms=cutoff_ms, limit=limit + 1))
        if len(result) > limit:
            raise DataQualityError("Point-in-time query exceeded its explicit limit; narrow the time window")
        return result

    def reconstruct(self, horizon_ms: int, *, venue: str | None = None,
                    symbol: str | None = None, persist: bool = False) -> list[dict[str, Any]]:
        """Explicit gated reconstruction on a non-overlapping anchor grid.

        No discovery, optimization, training, or simulated execution occurs.
        Incomplete windows are retained as censored records, never controls.
        """
        if horizon_ms not in HORIZONS_MS.values():
            raise ValueError("Supported horizons are 1h, 4h, 24h and 7d")
        self.require_ready()
        groups, invalid, truncated = self._candles(venue=venue, symbol=symbol, max_candles=self.max_candles)
        if invalid or truncated:
            raise DataQualityError("Candle reconstruction requires a complete valid scan")
        labels: list[dict[str, Any]] = []
        for bars in groups.values():
            interval = bars[0].interval_ms
            if horizon_ms % interval:
                raise DataQualityError("Horizon does not align with candle interval")
            stride = horizon_ms // interval
            for index in range(0, len(bars), stride):
                labels.append(label_event(bars[index], bars[index + 1:index + 1 + stride], horizon_ms))
        if persist:
            self.store.save_research_events(labels)
        return labels

    def forensics(self, horizon_ms: int, *, anchor_tolerance_ms: int = MINUTE_MS) -> dict[str, Any]:
        self.require_ready()
        labels = self.reconstruct(horizon_ms)
        if self.store.stats()["signal_count"] > 10_000:
            raise DataQualityError("Alert evaluation requires a narrower dataset; do not silently truncate alerts")
        return alert_forensics(self.store.list_signals(10_000), labels,
                               horizon_ms=horizon_ms, anchor_tolerance_ms=anchor_tolerance_ms)
