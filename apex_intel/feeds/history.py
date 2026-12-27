"""Paced, public Binance native-interval history for present technical display.

These imports deliberately use a separate event kind. Actual fetch receipt time
is preserved; historical close time never masquerades as historical availability.
There is no strategy search, performance calculation, paper order or live order.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

import httpx

from ..models import MarketEvent, Settings, now_ms
from ..timeframes import TIMEFRAMES, event_bar, timeframe_bounds
from .binance import REST_ORIGIN, parse_exchange_info
from .common import Emit, PublicHTTP, fingerprint, integer, nonnegative, quality


def parse_binance_history_rows(rows: Any, native_symbol: str, canonical_symbol: str,
                              interval: str, received_ts_ms: int) -> list[MarketEvent]:
    """Parse closed native klines. Unclosed rows are omitted, malformed rows fail.

    Binance documents a unique bar-open timestamp and an inclusive close
    timestamp. Weekly and monthly boundaries are checked on the UTC calendar.
    """
    if interval not in TIMEFRAMES or not isinstance(rows, list):
        raise ValueError("Expected native interval and a list of Binance klines")
    if not isinstance(native_symbol, str) or not native_symbol.isalnum() or "/" not in canonical_symbol:
        raise ValueError("Symbols must come from verified Binance spot metadata")
    received_ts_ms = integer(received_ts_ms, minimum=1)
    events: list[MarketEvent] = []
    previous_open: int | None = None
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 12:
            raise ValueError("Binance kline row must contain all documented fields")
        opened = integer(row[0], minimum=1)
        closed = integer(row[6], minimum=1)
        boundary, end = timeframe_bounds(opened, interval)
        if opened != boundary or closed != end - 1:
            raise ValueError("Native kline violates UTC interval or calendar boundaries")
        if previous_open is not None and opened <= previous_open:
            raise ValueError("Native klines must have unique, increasing open timestamps")
        previous_open = opened
        if closed >= received_ts_ms:
            continue
        try:
            quote_volume = nonnegative(row[7])
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("Binance quote volume must be a finite nonnegative number") from exc
        payload = {
            "open_ts_ms": opened, "close_ts_ms": closed, "interval_ms": end - opened,
            "interval": interval, "open": row[1], "high": row[2], "low": row[3],
            "close": row[4], "volume": row[5], "quote_volume": quote_volume,
            "trade_count": integer(row[8]), "closed": True, "native_symbol": native_symbol,
            "quantity_verified": True, "event_time_verified": False,
            "timestamp_source": "exchange_inclusive_close; historical publication time unknown",
            "historical_availability_unknown": True, "display_only": True,
            "source": "Binance Spot public REST", "origin": REST_ORIGIN, "endpoint": "/api/v3/klines",
            "raw": list(row),
        }
        # Receipt is included in identity: a fresh import is a new observation,
        # not a fabricated claim that these bars were available in the past.
        identity = f"binance:history:{native_symbol}:{interval}:{opened}:{received_ts_ms}:{fingerprint(payload)}"
        event = MarketEvent(identity, "binance", canonical_symbol, "history_candle",
                            closed, received_ts_ms, payload, source="import")
        _, validated = event_bar(event)
        for name in ("open", "high", "low", "close", "volume", "quote_volume"):
            payload[name] = validated[name]
        events.append(event)
    return events


def _diagnostic(code: str, detail: str, *, symbol: str = "*", interval: str | None = None) -> MarketEvent:
    event = quality("binance", code, detail, symbol=symbol, severity="warning")
    payload = dict(event.payload, channel="history", display_only=True, interval=interval)
    return MarketEvent(event.event_id + ":history", event.venue, event.symbol, event.kind,
                       event.event_ts_ms, event.received_ts_ms, payload)


async def seed_binance_timeframes(settings: Settings, emit: Emit, stop: asyncio.Event, *,
                                 client: httpx.AsyncClient | None = None,
                                 intervals: Sequence[str] | None = None,
                                 bars_per_interval: int | None = None) -> dict[str, Any]:
    """Load a rolling native-bar budget for each configured spot market.

    One PublicHTTP instance paces metadata and all pages sequentially. Binance's
    per-request maximum is 1000 rows; larger configured rolling budgets paginate
    backwards. Failed intervals are diagnosed independently. Cancellation is
    propagated rather than recorded as a feed error.
    """
    report: dict[str, Any] = {"status": "disabled", "events": 0, "requests": 0, "intervals": [], "errors": []}
    if not (getattr(settings, "enable_history_seed", True) and getattr(settings, "enable_advanced_intelligence", True)
            and settings.enable_binance):
        return report
    if stop.is_set():
        raise asyncio.CancelledError
    symbols = list(dict.fromkeys(settings.binance_symbols))
    if not symbols:
        return report
    if any(not isinstance(symbol, str) or not symbol.isalnum() or len(symbol) > 80 for symbol in symbols):
        raise ValueError("Invalid configured Binance native symbol")
    retained_budget = getattr(settings, "indicator_bars", 240)
    if isinstance(retained_budget, bool) or not isinstance(retained_budget, int) or retained_budget < 1:
        raise ValueError("indicator_bars must be a positive rolling resource budget")
    budget = retained_budget if bars_per_interval is None else bars_per_interval
    if isinstance(budget, bool) or not isinstance(budget, int) or not 1 <= budget <= retained_budget:
        raise ValueError("bars_per_interval must be positive and no greater than indicator_bars")
    if isinstance(intervals, (str, bytes)):
        raise ValueError("intervals must be a sequence of native timeframe names")
    requested_intervals = TIMEFRAMES if intervals is None else tuple(dict.fromkeys(intervals))
    if any(interval not in TIMEFRAMES for interval in requested_intervals):
        raise ValueError("Requested timeframe is unsupported")
    if not requested_intervals:
        return report
    http = PublicHTTP(REST_ORIGIN, client=client, stop=stop)

    async def request(path: str, params: dict[str, Any]) -> Any:
        if stop.is_set():
            raise asyncio.CancelledError
        report["requests"] += 1
        return await http.get_json(path, params)

    async def failure(code: str, detail: str, *, symbol: str = "*", interval: str | None = None) -> None:
        report["errors"].append({"code": code, "symbol": symbol, "interval": interval, "detail": detail[:300]})
        await emit(_diagnostic(code, detail, symbol=symbol, interval=interval))

    try:
        metadata = await request("/api/v3/exchangeInfo", {
            "showPermissionSets": "false", "permissions": "SPOT", "symbolStatus": "TRADING"})
        by_native = {row["native_symbol"]: row for row in parse_exchange_info(metadata, quote_assets=None)}
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        await failure("HISTORY_METADATA_UNAVAILABLE", f"Historical display metadata failed: {type(exc).__name__}: {str(exc)[:220]}")
        report["status"] = "error"
        return report

    for native in symbols:
        if stop.is_set():
            raise asyncio.CancelledError
        if native not in by_native:
            await failure("HISTORY_MARKET_UNVERIFIED", f"Configured market {native} is not verified as active Binance spot metadata", symbol=native)
            continue
        canonical = by_native[native]["symbol"]
        for interval in requested_intervals:
            if stop.is_set():
                raise asyncio.CancelledError
            # Freeze this interval's newest eligible close. Rows that close
            # during subsequent requests do not shift a multi-page window.
            cursor = timeframe_bounds(now_ms(), interval)[0] - 1
            collected: list[MarketEvent] = []
            try:
                while len(collected) < budget:
                    remaining = budget - len(collected)
                    page_size = min(1000, remaining)
                    rows = await request("/api/v3/klines", {"symbol": native, "interval": interval,
                                         "limit": page_size, "endTime": cursor, "timeZone": "0"})
                    received = now_ms()
                    page = parse_binance_history_rows(rows, native, canonical, interval, received)
                    if len(page) > page_size:
                        raise ValueError("Provider exceeded the requested rolling page budget")
                    if any(event.payload["close_ts_ms"] > cursor for event in page):
                        raise ValueError("Provider returned bars beyond the requested closed-bar cursor")
                    if not page:
                        break
                    collected.extend(page)
                    oldest = page[0].payload["open_ts_ms"]
                    if oldest - 1 >= cursor:
                        raise ValueError("Historical pagination made no chronological progress")
                    cursor = oldest - 1
                    if len(rows) < page_size:
                        break
                collected.sort(key=lambda event: event.payload["open_ts_ms"])
                if len({event.payload["open_ts_ms"] for event in collected}) != len(collected):
                    raise ValueError("Historical pages overlap")
                for event in collected:
                    if stop.is_set():
                        raise asyncio.CancelledError
                    await emit(event)
                    report["events"] += 1
                report["intervals"].append({"native_symbol": native, "symbol": canonical, "interval": interval,
                                             "bars": len(collected), "requested_bars": budget,
                                             "status": "seeded" if collected else "unavailable"})
                if not collected:
                    await failure("HISTORY_INTERVAL_UNAVAILABLE", "No closed native bars were available for historical display",
                                  symbol=canonical, interval=interval)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await failure("HISTORY_INTERVAL_FAILED", f"{interval} historical display seed failed: {type(exc).__name__}: {str(exc)[:220]}",
                              symbol=canonical, interval=interval)
    report["status"] = "partial" if report["errors"] and report["events"] else "error" if report["errors"] else "complete"
    return report
