"""Transport and validation helpers for public, read-only exchange adapters."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
import logging
import random
import re
import time
from typing import Any
from urllib.parse import urlsplit

import httpx
import websockets

from ..models import MarketEvent, finite_number, now_ms

Emit = Callable[[MarketEvent], Awaitable[None]]
LOG = logging.getLogger(__name__)


def integer(value: Any, *, minimum: int = 0) -> int:
    """Reject booleans, fractional values and float-rounded exchange identities."""
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ValueError("Expected an integer or exact decimal integer string")
    if isinstance(value, str) and not re.fullmatch(r"[0-9]+", value):
        raise ValueError("Expected a non-negative decimal integer")
    result = int(value)
    if result < minimum:
        raise ValueError("Integer is out of range")
    return result


def microseconds_to_ms(value: Any) -> int:
    result = integer(value, minimum=1) // 1_000
    if result <= 0:
        raise ValueError("Invalid microsecond timestamp")
    return result


def nonnegative(value: Any) -> float:
    value = finite_number(value)
    if value < 0:
        raise ValueError("Negative market size")
    return value


def fingerprint(payload: dict) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode()).hexdigest()[:32]


def validate_levels(levels: Any, *, descending: bool, multiplier: float = 1.0,
                    limit: int = 20) -> list[list[float]]:
    if not isinstance(levels, list) or not levels or len(levels) > limit:
        raise ValueError("Invalid snapshot depth")
    output = []
    for item in levels:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise ValueError("Invalid depth level")
        price = finite_number(item[0], positive=True)
        quantity = finite_number(finite_number(item[1], positive=True) * multiplier, positive=True)
        output.append([price, quantity])
    prices = [row[0] for row in output]
    if len(set(prices)) != len(prices) or prices != sorted(prices, reverse=descending):
        raise ValueError("Snapshot levels must be unique and correctly sorted")
    return output


def quality(venue: str, code: str, detail: str, *, symbol: str = "*",
            timestamp: int | None = None, severity: str = "error") -> MarketEvent:
    timestamp = timestamp or now_ms()
    payload = {"code": code, "reason": code, "detail": detail[:500],
               "message": detail[:500], "severity": severity}
    return MarketEvent(f"{venue}:quality:{timestamp}:{fingerprint(payload)}", venue, symbol,
                       "quality", timestamp, timestamp, payload)


async def pause(seconds: float, stop: asyncio.Event | None = None) -> None:
    """Backoff is cancellable and stop-aware, including long exchange cooldowns."""
    if stop is None:
        await asyncio.sleep(max(0.0, seconds))
        return
    if stop.is_set():
        raise asyncio.CancelledError
    try:
        await asyncio.wait_for(stop.wait(), timeout=max(0.001, seconds))
        raise asyncio.CancelledError
    except asyncio.TimeoutError:
        pass


def retry_after(value: str | None, default: float = 60.0) -> float:
    if value:
        try:
            seconds = float(value)
            if 0 <= seconds < float("inf"):
                return max(1.0, seconds)
        except ValueError:
            try:
                when = parsedate_to_datetime(value)
                if when.tzinfo is None:
                    when = when.replace(tzinfo=timezone.utc)
                return max(1.0, (when - datetime.now(timezone.utc)).total_seconds())
            except (ValueError, TypeError, OverflowError):
                pass
    return default


@asynccontextmanager
async def public_websocket(uri: str, **options):
    """Finish a bounded opening handshake before closing a cancelled collector.

    Cancelling an HTTP-proxy CONNECT while it is opening can leave its transport
    receiving into a cancelled response future. Shield only the opening phase;
    on shutdown, await its existing open_timeout and close any opened socket.
    This preserves configured proxies, TLS verification and normal cancellation
    once the connection is in use. No connection continues after cleanup.
    """
    connection = websockets.connect(uri, **options)
    opening = asyncio.create_task(connection.__aenter__())
    try:
        websocket = await asyncio.shield(opening)
    except asyncio.CancelledError:
        try:
            await opening
        except Exception:
            pass  # The bounded handshake failed; consume its terminal result.
        else:
            await connection.__aexit__(None, None, None)
        raise
    try:
        yield websocket
    finally:
        await connection.__aexit__(None, None, None)


class PublicHTTP:
    """Restricted public GET client with per-instance pacing and server cooldowns."""

    PATHS = {
        "https://data-api.binance.vision": {"/api/v3/exchangeInfo", "/api/v3/klines", "/api/v3/time", "/api/v3/depth"},
        "https://api.india.delta.exchange": {"/v2/products", "/v2/history/candles"},
        "https://www.okx.com": {"/api/v5/public/instruments"},
        "https://api.bybit.com": {"/v5/market/instruments-info"},
        "https://api.exchange.coinbase.com": {"/products"},
        "https://www.deribit.com": {"/api/v2/public/get_instruments"},
        "https://api.geckoterminal.com": {"/api/v2/networks/new_pools", "/api/v2/networks/trending_pools"},
    }

    def __init__(self, origin: str, *, client: httpx.AsyncClient | None = None,
                 stop: asyncio.Event | None = None):
        if origin not in self.PATHS:
            raise ValueError("Only configured public market-data origins are permitted")
        self.origin, self.client, self.stop = origin, client, stop
        self._last_request = 0.0
        self._lock = asyncio.Lock()

    async def get_json(self, path: str, params: dict | None = None) -> Any:
        if path not in self.PATHS[self.origin] or urlsplit(path).netloc:
            raise ValueError("Endpoint is not in the public read-only allowlist")
        if self.client is None:
            async with httpx.AsyncClient(timeout=12.0, follow_redirects=False,
                                         headers={"User-Agent": "Apex-Free-Intelligence/0.3"}) as client:
                self.client = client
                try:
                    return await self.get_json(path, params)
                finally:
                    self.client = None
        async with self._lock:
            for attempt in range(3):
                interval = 13.0 if self.origin == "https://api.geckoterminal.com" else 0.5
                await pause(max(0.0, interval - (time.monotonic() - self._last_request)), self.stop)
                self._last_request = time.monotonic()
                headers = {"Accept": "application/json;version=20230203"} if self.origin == "https://api.geckoterminal.com" else {}
                response = await self.client.get(self.origin + path, params=params, headers=headers, follow_redirects=False)
                if response.status_code in (418, 429):
                    cooldown = retry_after(response.headers.get("Retry-After"),
                                           600.0 if response.status_code == 418 else 60.0)
                    LOG.warning("Public market API rate-limited; waiting %.1fs", cooldown)
                    await pause(cooldown, self.stop)
                    if attempt < 2:
                        continue
                if response.status_code >= 500 and attempt < 2:
                    await pause(2 ** attempt, self.stop)
                    continue
                response.raise_for_status()
                if len(response.content) > 12_000_000:
                    raise ValueError("Public metadata response exceeds the bounded size limit")
                return response.json()
        raise RuntimeError("Public request retry exhausted")


class StreamingCollector:
    venue = ""

    def __init__(self):
        self.status = {"state": "not_started", "last_message_ts_ms": None,
                       "last_error": None, "reconnects": 0, "symbols": []}

    async def prepare(self, emit: Emit, stop: asyncio.Event) -> None:
        raise NotImplementedError

    def websocket_url(self) -> str:
        raise NotImplementedError

    async def subscribe(self, websocket) -> None:
        return None

    def parse_message(self, message: dict, received_ts_ms: int) -> list[MarketEvent]:
        raise NotImplementedError

    async def run(self, emit: Emit, stop: asyncio.Event) -> None:
        attempt = 0
        while not stop.is_set():
            connected_at = time.monotonic()
            session_started = connected_at
            try:
                self.status["state"] = "connecting"
                await self.prepare(emit, stop)
                if not self.status["symbols"]:
                    self.status["state"] = "disabled"
                    return
                async with public_websocket(self.websocket_url(), open_timeout=12,
                                               close_timeout=3, ping_interval=20,
                                               ping_timeout=5, max_size=2_000_000,
                                               max_queue=64) as websocket:
                    await self.subscribe(websocket)
                    self.status["state"] = "connected"
                    self.status["last_error"] = None
                    await emit(quality(self.venue, "CONNECTED", "Public market stream connected; warming up",
                                       severity="info"))
                    while not stop.is_set():
                        try:
                            raw = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                        except asyncio.TimeoutError:
                            if time.monotonic() - connected_at > 60:
                                raise TimeoutError("No public stream messages for 60 seconds")
                            continue
                        connected_at = time.monotonic()
                        received = now_ms()
                        self.status["last_message_ts_ms"] = received
                        try:
                            message = json.loads(raw)
                            if not isinstance(message, dict):
                                raise ValueError("Expected a JSON object")
                            for event in self.parse_message(message, received):
                                await emit(event)
                        except (KeyError, ValueError, TypeError, IndexError, OverflowError) as exc:
                            self.status["last_error"] = f"Malformed data: {type(exc).__name__}: {exc}"
                            await emit(quality(self.venue, "MALFORMED_MESSAGE", self.status["last_error"],
                                               timestamp=received))
            except asyncio.CancelledError:
                self.status["state"] = "stopped"
                raise
            except Exception as exc:
                # Expected transport/API failures are observable, never silently replaced by fixtures.
                self.status["state"] = "disconnected"
                self.status["last_error"] = f"{type(exc).__name__}: {str(exc)[:350]}"
                self.status["reconnects"] += 1
                LOG.warning("%s public feed disconnected: %s", self.venue, self.status["last_error"])
                await emit(quality(self.venue, "DISCONNECTED", self.status["last_error"]))
                if time.monotonic() - session_started > 60:
                    attempt = 0
                attempt = min(attempt + 1, 7)
                delay = min(60.0, 2 ** attempt) + random.uniform(0, 1)
                response = getattr(exc, "response", None)
                status = getattr(response, "status_code", None)
                if status in (403, 418, 429, 451):
                    delay = max(delay, retry_after(response.headers.get("Retry-After"), 600.0))
                if stop.is_set():
                    break
                await pause(delay, stop)
        self.status["state"] = "stopped"
