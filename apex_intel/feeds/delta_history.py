"""Closed Delta traded-price history for present display, never live evidence.

The public history API documents seven requested fixed intervals and no native
calendar month. Monthly bars are built only from complete UTC daily groups.
Historical publication time and historical universe membership are unknown.
"""
from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

import httpx

from ..models import MarketEvent, Settings, now_ms
from ..timeframes import FIXED_INTERVALS_MS, TIMEFRAMES, event_bar, timeframe_bounds
from .common import Emit, PublicHTTP, fingerprint, integer, nonnegative, quality
from .delta import REST_ORIGIN, normalize_product

NATIVE_INTERVALS = tuple(interval for interval in TIMEFRAMES if interval != "1M")
ENDPOINT = "/v2/history/candles"


def parse_delta_history_rows(rows: Any, native_symbol: str, canonical_symbol: str,
                             interval: str, received_ts_ms: int) -> list[MarketEvent]:
    """Validate native OHLC, accepting either provider order but no duplicates."""
    if interval not in NATIVE_INTERVALS or not isinstance(rows, list) or len(rows) > 2000:
        raise ValueError("Expected a supported Delta native interval and at most 2000 rows")
    if not isinstance(native_symbol, str) or not native_symbol.isalnum() or not canonical_symbol.endswith(":PERP"):
        raise ValueError("History must use verified native traded-price perpetual identities")
    received_ts_ms = integer(received_ts_ms, minimum=1)
    parsed = []
    seen: set[int] = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Malformed Delta historical candle")
        opened = integer(row.get("time"), minimum=1) * 1000
        if opened in seen:
            raise ValueError("Duplicate historical candle opens")
        seen.add(opened)
        boundary, end = timeframe_bounds(opened, interval)
        if opened != boundary:
            raise ValueError("Delta native candle is not aligned with the requested UTC interval")
        if end > received_ts_ms:
            continue
        payload = {"open_ts_ms": opened, "close_ts_ms": end - 1, "interval_ms": end - opened,
            "interval": interval, "open": row.get("open"), "high": row.get("high"),
            "low": row.get("low"), "close": row.get("close"), "volume": nonnegative(row.get("volume")),
            "quote_volume": None, "closed": True, "native_symbol": native_symbol,
            "quantity_verified": False, "volume_unit": "provider_native_unverified",
            "volume_unit_note": "Delta history documentation does not specify candle volume units",
            "event_time_verified": False, "timestamp_source": "derived_interval_close; historical publication time unknown",
            "historical_availability_unknown": True, "historical_universe": False,
            "display_only": True, "live_gate_eligible": False, "native_bar": True,
            "price_basis": "traded_price", "source": "Delta India public REST", "origin": REST_ORIGIN,
            "endpoint": ENDPOINT, "raw": dict(row)}
        identity = f"delta:history:{native_symbol}:{interval}:{opened}:{received_ts_ms}:{fingerprint(payload)}"
        event = MarketEvent(identity, "delta", canonical_symbol, "history_candle", end - 1,
                            received_ts_ms, payload, source="import")
        _, validated = event_bar(event)
        for field in ("open", "high", "low", "close", "volume"):
            payload[field] = validated[field]
        parsed.append(event)
    return sorted(parsed, key=lambda event: event.payload["open_ts_ms"])


def aggregate_delta_months(daily_events: Sequence[MarketEvent], *,
                            bars_per_interval: int | None = None) -> tuple[list[MarketEvent], list[dict]]:
    """Return complete calendar months plus explicit missing-component reports."""
    groups: dict[int, list[MarketEvent]] = {}
    identity = None
    for event in daily_events:
        if event.venue != "delta" or event.kind != "history_candle" or event.source != "import":
            raise ValueError("Monthly aggregation requires Delta historical display events")
        interval, bar = event_bar(event)
        if interval != "1d":
            raise ValueError("Monthly aggregation requires native daily components")
        current = (event.symbol, event.payload.get("native_symbol"))
        if identity is None:
            identity = current
        elif current != identity:
            raise ValueError("Cannot combine instruments in a monthly candle")
        month, _ = timeframe_bounds(bar["open_ts_ms"], "1M")
        groups.setdefault(month, []).append(event)
    complete, missing = [], []
    for opened, events in sorted(groups.items()):
        _, end = timeframe_bounds(opened, "1M")
        expected = list(range(opened, end, FIXED_INTERVALS_MS["1d"]))
        events.sort(key=lambda event: event.payload["open_ts_ms"])
        actual = [event.payload["open_ts_ms"] for event in events]
        if len(actual) != len(set(actual)):
            raise ValueError("Duplicate daily components in monthly history")
        received = max(event.received_ts_ms for event in events)
        if actual != expected or end > received:
            missing.append({"open_ts_ms": opened, "expected_days": len(expected), "available_days": len(actual),
                            "status": "incomplete", "missing_days": len(set(expected) - set(actual))})
            continue
        first, last = events[0].payload, events[-1].payload
        payload = {key: value for key, value in first.items() if key not in {"raw", "open", "high", "low", "close", "volume"}}
        payload.update(open_ts_ms=opened, close_ts_ms=end - 1, interval_ms=end - opened, interval="1M",
            open=first["open"], high=max(event.payload["high"] for event in events),
            low=min(event.payload["low"] for event in events), close=last["close"],
            volume=sum(event.payload["volume"] for event in events), native_bar=False,
            derived_from_interval="1d", component_bars=len(events),
            component_event_ids=[event.event_id for event in events],
            raw={"aggregation": "complete_UTC_calendar_month", "daily_open_timestamps": actual})
        event = MarketEvent(f"delta:history:{identity[1]}:1M:{opened}:{received}:{fingerprint(payload)}",
                            "delta", identity[0], "history_candle", end - 1, received, payload, source="import")
        event_bar(event)
        complete.append(event)
    if bars_per_interval is not None:
        budget = integer(bars_per_interval, minimum=1)
        complete = complete[-budget:]
    return complete, missing


def _diagnostic(code: str, detail: str, *, symbol: str = "*", interval: str | None = None) -> MarketEvent:
    event = quality("delta", code, detail, symbol=symbol, severity="warning")
    payload = dict(event.payload, channel="history", display_only=True, interval=interval)
    return MarketEvent(event.event_id + ":history", event.venue, event.symbol, event.kind,
                       event.event_ts_ms, event.received_ts_ms, payload)


async def seed_delta_timeframes(settings: Settings, emit: Emit, stop: asyncio.Event, *,
                                client: httpx.AsyncClient | None = None,
                                intervals: Sequence[str] | None = None,
                                bars_per_interval: int | None = None) -> dict[str, Any]:
    """Paced closed native imports; monthly daily components share the bar budget.

Funding/OI prefixes exist, but units are unspecified in the current public
history schema. They are explicitly unavailable here rather than mislabeled
as traded-price candles, percentages, or base-currency open interest.
"""
    report: dict[str, Any] = {"status": "disabled", "events": 0, "component_events": 0, "requests": 0, "intervals": [], "errors": [],
        "volume_unit": "provider_native_unverified", "context_history": {
            "funding": {"status": "unavailable", "reason": "Historical funding units are not verified by the public schema"},
            "open_interest": {"status": "unavailable", "reason": "Historical OI units are not verified by the public schema"}}}
    if not (getattr(settings, "enable_history_seed", True) and getattr(settings, "enable_advanced_intelligence", True)
            and settings.enable_delta):
        return report
    if stop.is_set():
        raise asyncio.CancelledError
    native_symbols = list(dict.fromkeys(settings.delta_symbols))
    if not native_symbols:
        return report
    if any(not isinstance(native, str) or not native.isalnum() or len(native) > 80 for native in native_symbols):
        raise ValueError("Explicit Delta traded-price symbols are required")
    retained = integer(getattr(settings, "indicator_bars", 240), minimum=1)
    budget = retained if bars_per_interval is None else integer(bars_per_interval, minimum=1)
    if budget > retained:
        raise ValueError("bars_per_interval exceeds the rolling indicator budget")
    if isinstance(intervals, (str, bytes)):
        raise ValueError("intervals must be a sequence of timeframe names")
    requested = TIMEFRAMES if intervals is None else tuple(dict.fromkeys(intervals))
    if any(interval not in TIMEFRAMES for interval in requested):
        raise ValueError("Unsupported requested timeframe")
    if not requested:
        return report
    api = PublicHTTP(REST_ORIGIN, client=client, stop=stop)

    async def request(path, params):
        if stop.is_set():
            raise asyncio.CancelledError
        report["requests"] += 1
        return await api.get_json(path, params)

    async def failure(code, detail, *, symbol="*", interval=None):
        report["errors"].append({"code": code, "symbol": symbol, "interval": interval, "detail": str(detail)[:300]})
        await emit(_diagnostic(code, str(detail), symbol=symbol, interval=interval))

    metadata: dict[str, dict] = {}
    try:
        cursor, seen_cursors = None, set()
        while True:
            params = {"contract_types": "perpetual_futures", "states": "live", "page_size": 100}
            if cursor:
                params["after"] = cursor
            response = await request("/v2/products", params)
            if response.get("success") is not True or not isinstance(response.get("result"), list):
                raise ValueError("Delta public metadata request failed")
            for product in response["result"]:
                if not isinstance(product, dict):
                    raise ValueError("Malformed Delta product")
                normalized = normalize_product(product)
                metadata[normalized["native_symbol"]] = normalized
            cursor = (response.get("meta") or {}).get("after")
            if not cursor:
                break
            if not isinstance(cursor, str) or cursor in seen_cursors:
                raise ValueError("Delta metadata pagination did not progress")
            seen_cursors.add(cursor)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        await failure("HISTORY_METADATA_UNAVAILABLE", f"{type(exc).__name__}: {exc}")
        report["status"] = "error"
        return report

    async def fetch_native(native: str, canonical: str, interval: str) -> list[MarketEvent]:
        cursor = timeframe_bounds(now_ms(), interval)[0] - 1
        collected: list[MarketEvent] = []
        duration = FIXED_INTERVALS_MS[interval]
        while len(collected) < budget:
            page_size = min(2000, budget - len(collected))
            start = cursor + 1 - page_size * duration
            if start <= 0:
                break
            response = await request(ENDPOINT, {"resolution": interval, "symbol": native,
                    "start": start // 1000, "end": cursor // 1000})
            received = now_ms()
            if response.get("success") is not True or not isinstance(response.get("result"), list):
                raise ValueError("Delta historical candle request failed")
            page = parse_delta_history_rows(response["result"], native, canonical, interval, received)
            if len(page) > page_size or any(event.payload["open_ts_ms"] < start or event.payload["close_ts_ms"] > cursor for event in page):
                raise ValueError("Delta response exceeds the requested closed historical window")
            if not page:
                break
            collected.extend(page)
            new_cursor = page[0].payload["open_ts_ms"] - 1
            if new_cursor >= cursor:
                raise ValueError("Delta history cursor did not move backwards")
            cursor = new_cursor
            if len(page) < page_size:
                break
        collected.sort(key=lambda event: event.payload["open_ts_ms"])
        if len({event.payload["open_ts_ms"] for event in collected}) != len(collected):
            raise ValueError("Historical Delta pages overlap")
        return collected

    emitted_ids: set[str] = set()
    for native in native_symbols:
        if stop.is_set():
            raise asyncio.CancelledError
        product = metadata.get(native)
        if not product or not product["eligible"]:
            await failure("HISTORY_MARKET_UNVERIFIED", f"{native} is not verified by current Delta perpetual metadata", symbol=native)
            continue
        canonical, daily = product["symbol"], None
        for interval in requested:
            if stop.is_set():
                raise asyncio.CancelledError
            try:
                incomplete = []
                if interval == "1M":
                    if daily is None:
                        daily = await fetch_native(native, canonical, "1d")
                    collected, incomplete = aggregate_delta_months(daily, bars_per_interval=budget)
                else:
                    if interval == "1d" and daily is not None:
                        collected = daily
                    else:
                        collected = await fetch_native(native, canonical, interval)
                    if interval == "1d":
                        daily = collected
                # A monthly-only refresh still journals the exact daily inputs
                # before their aggregate. Component IDs must resolve to real
                # imported records, not merely names of transient objects.
                components = daily if interval == "1M" else []
                for event in [*(components or []), *collected]:
                    if stop.is_set():
                        raise asyncio.CancelledError
                    if event.event_id in emitted_ids:
                        continue
                    await emit(event)
                    emitted_ids.add(event.event_id)
                    report["events"] += 1
                    if interval == "1M" and event.payload["interval"] == "1d":
                        report["component_events"] += 1
                detail = {"native_symbol": native, "symbol": canonical, "interval": interval,
                    "bars": len(collected), "requested_bars": budget,
                    "status": "seeded" if collected else "unavailable", "native": interval != "1M"}
                if interval == "1M":
                    detail.update(daily_component_budget=budget, incomplete_months=incomplete,
                                  note="Only complete calendar months within the retained daily budget are available")
                report["intervals"].append(detail)
                if not collected:
                    await failure("HISTORY_INTERVAL_UNAVAILABLE", "No complete closed bars within the requested rolling window",
                                  symbol=canonical, interval=interval)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await failure("HISTORY_INTERVAL_FAILED", f"{type(exc).__name__}: {exc}", symbol=canonical, interval=interval)
    report["status"] = "partial" if report["errors"] and report["events"] else "error" if report["errors"] else "complete"
    return report
