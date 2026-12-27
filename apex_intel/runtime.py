"""Single-writer event pipeline and read-only dashboard state."""
from __future__ import annotations

import asyncio
from collections import defaultdict, deque
import contextlib
import json
import logging
import math
from pathlib import Path
import shutil
import time
from typing import Any
import uuid

from .config import validate_settings
from .intelligence import IntelligenceEngine
from .models import MarketEvent, Settings, now_ms
from .paper import PaperEngine
from .research import ResearchLab
from .storage import EventStore

log = logging.getLogger("apex.runtime")


class Runtime:
    def __init__(self, settings: Settings):
        self.settings = validate_settings(settings)
        self.store: EventStore | None = None
        self.intelligence = IntelligenceEngine(settings)
        self.paper = PaperEngine(settings)
        self.queue: asyncio.Queue[MarketEvent] = asyncio.Queue(settings.queue_capacity)
        self.stop = asyncio.Event()
        self.tasks: list[asyncio.Task] = []
        self.listeners: set[asyncio.Queue] = set()
        self.started_ms: int | None = None
        self.fatal_error: str | None = None
        self.processed = self.duplicates = self.backpressure_count = 0
        self.feed_status = {name: {"venue": name, "enabled": getattr(settings, f"enable_{name}"),
            "status": "connecting" if getattr(settings, f"enable_{name}") else "disabled",
            "last_received_ts_ms": None, "last_event_ts_ms": None,
            "transport_lag_ms": None, "events": 0, "last_error": None,
            "metadata_verified": False, "last_metadata_ts_ms": None}
            for name in ("binance", "delta")}
        self.prices: dict[str, deque] = defaultdict(lambda: deque(maxlen=90))
        self._price_seconds: dict[str, int] = {}
        self.db_stats: dict = {}
        self.research_report: dict = {"status": "not_checked", "historical_strategy_search_allowed": False}
        self.resource_status: dict = {}
        self._last_paper_state: str | None = None
        self._last_checkpoint_ms = 0

    async def start(self, *, collectors: bool = True) -> None:
        if self.started_ms is not None:
            raise RuntimeError("Runtime instances may be started once; create a new instance to restart")
        self.started_ms = now_ms()
        try:
            self.store = EventStore(self.settings.database_path)
            saved = self.store.load_state("paper_account")
            if saved:
                self.paper.load_state(saved)
            self.db_stats = self.store.stats()
            self.research_report = ResearchLab(self.store).quality_report()
            self._check_resources()
            self.tasks.append(asyncio.create_task(self._consume(), name="event-consumer"))
            self.tasks.append(asyncio.create_task(self._publish(), name="dashboard-publisher"))
            if collectors and not self.fatal_error:
                from .feeds import BinanceCollector, DeltaCollector
                for name, cls in (("binance", BinanceCollector), ("delta", DeltaCollector)):
                    if getattr(self.settings, f"enable_{name}"):
                        self.tasks.append(asyncio.create_task(self._run_collector(name, cls), name=f"{name}-collector"))
            elif not collectors:
                for state in self.feed_status.values():
                    if state["enabled"]:
                        state["status"] = "not_started"
        except BaseException as exc:
            self.halt(f"Startup failed: {type(exc).__name__}: {str(exc)[:160]}")
            await self.close()
            raise

    async def _run_collector(self, name: str, cls: type) -> None:
        try:
            await cls(self.settings).run(self.emit, self.stop)
            if not self.stop.is_set():
                raise RuntimeError("Collector stopped unexpectedly")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            message = f"{type(exc).__name__}: {str(exc)[:200]}"
            log.error("%s collector failed: %s", name, message)
            await self.emit(self.quality_event(name, "collector_failure", message))

    @staticmethod
    def quality_event(venue: str, reason: str, message: str = "", *, timestamp: int | None = None) -> MarketEvent:
        stamp = now_ms() if timestamp is None else timestamp
        return MarketEvent(f"runtime:{uuid.uuid4().hex}", venue, "*", "quality", stamp, stamp,
                           {"severity": "error", "reason": reason, "message": message})

    async def emit(self, event: MarketEvent) -> None:
        if self.stop.is_set():
            return
        if self.queue.full():
            self.backpressure_count += 1
        # Backpressure preserves ingestion ordering. Processing-age checks below
        # invalidate delayed evidence rather than interpreting a backlog as live.
        await self.queue.put(event)

    async def _consume(self) -> None:
        while (not self.stop.is_set() or not self.queue.empty()) and not self.fatal_error:
            try:
                event = await asyncio.wait_for(self.queue.get(), timeout=1)
            except TimeoutError:
                continue
            try:
                self.process(event)
            except Exception as exc:
                self.halt(f"Event pipeline stopped: {type(exc).__name__}: {str(exc)[:200]}")
                log.exception("Event pipeline stopped safely")
            finally:
                self.queue.task_done()

    def process(self, event: MarketEvent, *, processing_ts_ms: int | None = None) -> bool:
        """Persist and process one event. Tests may supply an explicit test clock."""
        if self.store is None:
            raise RuntimeError("Runtime has not started")
        if self.fatal_error:
            return False
        if not self.store.append(event):
            self.duplicates += 1
            return False
        self.processed += 1
        # Imports and fixture records are journal inputs, never live feed evidence.
        # Historical replay/reconstruction is explicitly performed by ResearchLab.
        if event.source != "live":
            return True
        current = now_ms() if processing_ts_ms is None else processing_ts_ms
        if isinstance(current, bool) or not isinstance(current, int) or current <= 0:
            raise ValueError("Processing clock must be positive integer UTC milliseconds")
        state = self.feed_status.get(event.venue)
        market_event = event.kind in {"trade", "book", "ticker", "candle"}
        verified = event.payload.get("exchange_timestamp_available", event.payload.get("event_time_verified", True))
        failure = None
        if market_event:
            if current - event.received_ts_ms > self.settings.max_event_lag_ms:
                failure = ("processing_backlog", "Processing lag exceeded the configured limit")
            elif event.received_ts_ms - current > self.settings.max_clock_skew_ms:
                failure = ("receive_clock_ahead", "Receipt timestamp is ahead of the processing clock")
            elif verified and event.received_ts_ms - event.event_ts_ms > self.settings.max_event_lag_ms:
                failure = ("delayed_event", "Exchange event arrived later than the configured limit")
            elif verified and event.event_ts_ms - event.received_ts_ms > self.settings.max_clock_skew_ms:
                failure = ("exchange_clock_ahead", "Exchange timestamp is ahead of the receipt clock")
        if state is not None:
            if event.kind == "quality":
                if event.payload.get("severity") != "info":
                    state["status"] = "error"
                    state["last_error"] = event.payload.get("message") or event.payload.get("reason") or "Feed quality failure"
                elif (event.payload.get("code") or event.payload.get("reason")) == "CONNECTED":
                    state["status"] = "connected"
                    state["last_error"] = None
            elif event.kind == "universe":
                state["metadata_verified"] = True
                state["last_metadata_ts_ms"] = event.received_ts_ms
            elif market_event:
                state.update(status="live", last_received_ts_ms=event.received_ts_ms,
                    last_event_ts_ms=event.event_ts_ms, events=state["events"] + 1, last_error=None)
                state["transport_lag_ms"] = event.received_ts_ms - event.event_ts_ms if verified else None
        analyzed = event
        if failure:
            analyzed = self.quality_event(event.venue, *failure, timestamp=current)
            analyzed.payload["rejected_event_id"] = event.event_id
            self.store.append(analyzed)
            if state is not None:
                state.update(status="error", last_error=failure[1] + "; signals suppressed")
        signals = self.intelligence.on_event(analyzed)
        for signal in signals:
            self.paper.on_signal(signal, analyzed)
        fills = self.paper.on_event(analyzed)
        account = self.paper.dump_state()
        serialized = json.dumps(account, sort_keys=True, separators=(",", ":"), allow_nan=False)
        # Fills, transitions and state commit together. Marks alone checkpoint at
        # most once per second to avoid forcing two disk syncs for every tick.
        checkpoint = bool(signals or fills or current - self._last_checkpoint_ms >= 1000)
        changed = serialized != self._last_paper_state
        if signals or fills or (changed and checkpoint):
            self.store.commit_outputs(signals=signals, paper_trades=fills,
                states={"paper_account": account} if changed or fills else None)
            self._last_paper_state = serialized
            self._last_checkpoint_ms = current
        if analyzed.kind == "trade":
            key = event.venue + "|" + event.symbol
            second = event.received_ts_ms // 1000
            price = event.payload.get("price")
            if (self._price_seconds.get(key) != second and isinstance(price, (float, int))
                    and not isinstance(price, bool) and math.isfinite(price) and price > 0):
                self.prices[key].append([event.received_ts_ms, price])
                self._price_seconds[key] = second
        return True

    def halt(self, reason: str) -> None:
        self.fatal_error = reason
        self.stop.set()
        for state in self.feed_status.values():
            if state["enabled"]:
                state.update(status="halted", last_error=reason)

    def _check_resources(self) -> None:
        if self.settings.database_path == ":memory:":
            return
        path = Path(self.settings.database_path).resolve()
        sizes = [p.stat().st_size for p in (path, Path(str(path) + "-wal"), Path(str(path) + "-shm")) if p.exists()]
        free = shutil.disk_usage(path.parent).free
        self.resource_status = {"database_bytes": sum(sizes), "disk_free_bytes": free,
            "database_limit_bytes": self.settings.database_max_mb * 1024 * 1024,
            "disk_floor_bytes": self.settings.disk_stop_mb * 1024 * 1024,
            "retention_target_days": self.settings.retention_days,
            "automatic_deletion": False}
        if free < self.settings.disk_stop_mb * 1024 * 1024:
            self.halt("Disk free space is below the configured floor; collection stopped")
        elif sum(sizes) >= self.settings.database_max_mb * 1024 * 1024:
            self.halt("Database size limit reached; archive retained data before restarting")

    def snapshot(self) -> dict[str, Any]:
        timestamp = now_ms()
        feeds = []
        for original in self.feed_status.values():
            state = dict(original)
            received = state.get("last_received_ts_ms")
            state["age_ms"] = max(0, timestamp - received) if received else None
            if state["status"] == "live" and state["age_ms"] > self.settings.stale_after_ms:
                state["status"] = "stale"
            feeds.append(state)
        candidates = self.intelligence.snapshot(timestamp)
        for item in candidates:
            item["price_history"] = list(self.prices.get(item["venue"] + "|" + item["symbol"], ()))
        paper = self.paper.snapshot()
        return {"app": "Apex Free Intelligence", "version": "0.1.0", "mode": "shadow",
            "server_ts_ms": timestamp, "started_ts_ms": self.started_ms,
            "status": "halted" if self.fatal_error else ("offline" if not any(s["enabled"] for s in feeds) else "running"),
            "fatal_error": self.fatal_error, "feeds": feeds, "candidates": candidates,
            "alerts": self.store.list_signals(50) if self.store else [],
            "paper": paper, "paper_trades": self.store.list_paper_trades(30) if self.store else [],
            "database": self.db_stats, "research": self.research_report,
            "resources": self.resource_status,
            "pipeline": {"processed": self.processed, "duplicates": self.duplicates,
                "queue_depth": self.queue.qsize(), "queue_capacity": self.settings.queue_capacity,
                "backpressure_events": self.backpressure_count},
            "coverage": {"monitored_limit": self.settings.max_symbols,
                "binance_symbols": self.settings.binance_symbols if self.settings.enable_binance else [],
                "delta_symbols": self.settings.delta_symbols if self.settings.enable_delta else [],
                "probabilities_calibrated": False, "historical_search_enabled": False}}

    async def _publish(self) -> None:
        tick = 0
        while True:
            try:
                if tick % 5 == 0 and self.store:
                    self.db_stats = self.store.stats()
                    self._check_resources()
                # Dataset gates are evaluated by the explicit CLI, not repeatedly
                # scanning an expanding journal on the ingestion event loop.
                snapshot = self.snapshot()
                for listener in tuple(self.listeners):
                    if listener.full():
                        with contextlib.suppress(asyncio.QueueEmpty):
                            listener.get_nowait()
                    listener.put_nowait(snapshot)
                tick += 1
                await asyncio.sleep(2)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.halt(f"Dashboard state failure: {type(exc).__name__}: {str(exc)[:160]}")
                log.exception("Dashboard state failure")
                await asyncio.sleep(2)

    async def close(self) -> None:
        self.stop.set()
        consumers = [task for task in self.tasks if task.get_name() == "event-consumer"]
        other_tasks = [task for task in self.tasks if task not in consumers]
        for task in other_tasks:
            task.cancel()
        if other_tasks:
            await asyncio.gather(*other_tasks, return_exceptions=True)
        if not self.fatal_error and consumers:
            try:
                # Preserve events already accepted from producers before saving
                # the final paper state. A stuck drain is explicit and bounded.
                await asyncio.wait_for(self.queue.join(), timeout=5.0)
            except TimeoutError:
                self.halt(f"Shutdown drain incomplete: {self.queue.qsize()} queued events were not processed")
                log.error(self.fatal_error)
        for task in consumers:
            task.cancel()
        if consumers:
            await asyncio.gather(*consumers, return_exceptions=True)
        self.tasks.clear()
        if self.store:
            if not self.fatal_error:
                self.store.save_state("paper_account", self.paper.dump_state())
            self.store.close()
            self.store = None

