"""Single-writer event pipeline and read-only dashboard state."""
from __future__ import annotations

import asyncio
from collections import defaultdict, deque
import contextlib
from dataclasses import replace
import json
import logging
import math
from pathlib import Path
import shutil
import time
from typing import Any
import uuid

from .config import validate_settings
from .discovery import DiscoveryStore, sidecar_path
from .intelligence import IntelligenceEngine
from .liquidity import LiquidityEngine
from .models import MarketEvent, Settings, VENUES, now_ms
from .orderbook import OrderBookEngine
from .price_discovery import PriceDiscoveryEngine
from .microstructure import MicrostructureEngine
from .paper import PaperEngine
from .research import ResearchLab
from .storage import EventStore
from .timeframes import MultiTimeframeEngine
from .experiment_store import ExperimentStore
from .strategy_lab import StrategyLab

log = logging.getLogger("apex.runtime")


class Runtime:
    def __init__(self, settings: Settings):
        self.settings = validate_settings(settings)
        self.store: EventStore | None = None
        self.intelligence = IntelligenceEngine(settings)
        self.paper = PaperEngine(settings)
        self.technical = MultiTimeframeEngine(settings)
        self.liquidity = LiquidityEngine(settings)
        self.orderbooks = OrderBookEngine(settings)
        self.price_discovery = PriceDiscoveryEngine(settings)
        self.microstructure = MicrostructureEngine(settings)
        self.opportunities = None
        self.discovery: DiscoveryStore | None = None
        self.experiments: ExperimentStore | None = None
        self.strategy_lab: StrategyLab | None = None
        self.history_status: dict = {"enabled": settings.enable_history_seed, "status": "not_started", "errors": []}
        self.autonomy_status: dict = {"enabled": settings.enable_autonomous_research, "status": "disabled" if not settings.enable_autonomous_research else "waiting_for_gate", "last_cycle": None}
        self.active_symbols = {name: list(getattr(settings, name + "_symbols")) if getattr(settings, "enable_" + name) else [] for name in VENUES}
        self._collectors: dict[str, asyncio.Task] = {}
        self._collector_instances: dict[str, Any] = {}
        self._history_task: asyncio.Task | None = None
        self._history_tasks: dict[str, asyncio.Task] = {}
        self._last_rotation_ms = 0
        self._network_started = False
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
            for name in VENUES}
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
            self.discovery = DiscoveryStore(sidecar_path(self.settings.database_path, "discovery"))
            self.experiments = ExperimentStore(sidecar_path(self.settings.database_path, "research"))
            from .opportunity_memory import OpportunityMemory
            self.opportunities = OpportunityMemory(sidecar_path(self.settings.database_path, "opportunities"))
            self.strategy_lab = StrategyLab(self.store, self.experiments, self.settings)
            self.db_stats = self.store.stats()
            self.research_report = ResearchLab(self.store, max_candles=self.settings.research_validation_bar_budget).quality_report()
            self._check_resources()
            self.tasks.append(asyncio.create_task(self._consume(), name="event-consumer"))
            self.tasks.append(asyncio.create_task(self._publish(), name="dashboard-publisher"))
            if collectors and not self.fatal_error:
                self._network_started = True
                from .feeds import collector_classes
                for name, cls in collector_classes().items():
                    if getattr(self.settings, f"enable_{name}"):
                        task = asyncio.create_task(self._run_collector(name, cls), name=f"{name}-collector")
                        self.tasks.append(task)
                        self._collectors[name] = task
                self._start_history()
                if self.settings.enable_discovery:
                    from .discovery_service import DiscoveryService
                    service = DiscoveryService(self.settings, self.discovery, self.emit, self.stop)
                    self.tasks.append(asyncio.create_task(service.run(self._maybe_rotate), name="market-discovery"))
                if self.settings.enable_autonomous_research:
                    self.tasks.append(asyncio.create_task(self._autonomy(), name="strategy-autonomy"))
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
            collector = cls(replace(self.settings, **{v + "_symbols": list(self.active_symbols.get(v, [])) for v in VENUES}))
            self._collector_instances[name] = collector
            await collector.run(self.emit, self.stop)
            if not self.stop.is_set():
                raise RuntimeError("Collector stopped unexpectedly")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            message = f"{type(exc).__name__}: {str(exc)[:200]}"
            log.error("%s collector failed: %s", name, message)
            await self.emit(self.quality_event(name, "collector_failure", message))
        finally:
            self._collector_instances.pop(name, None)

    def _start_history(self, venues: list[str] | None = None) -> None:
        if not (self.settings.enable_history_seed and self.settings.enable_advanced_intelligence and
                (self.settings.enable_binance or self.settings.enable_delta)):
            self.history_status["status"] = "disabled"
            return
        self.history_status.setdefault("reports", {})
        for venue in venues or ["binance", "delta"]:
            if venue not in {"binance", "delta"} or not getattr(self.settings, "enable_" + venue):
                continue
            previous = self._history_tasks.get(venue) or (self._history_task if venue == "binance" else None)
            if previous and not previous.done():
                continue
            task = asyncio.create_task(self._seed_history(venue), name=f"{venue}-historical-display-seed")
            self._history_tasks[venue] = task
            if venue == "binance":
                self._history_task = task
            self.tasks.append(task)

    async def _seed_history(self, venue: str) -> None:
        from .feeds.history import seed_binance_timeframes
        from .feeds.delta_history import seed_delta_timeframes
        from .feeds.common import pause
        from .timeframes import TIMEFRAMES
        seeder = {"binance": seed_binance_timeframes, "delta": seed_delta_timeframes}[venue]
        self.history_status.update(status="loading", started_ts_ms=now_ms())
        self.history_status.setdefault("reports", {})[venue] = {"status": "loading"}
        last_missing_retry_ms = now_ms()

        def report_status(report: dict) -> None:
            self.history_status["reports"][venue] = report
            statuses = [r["status"] for r in self.history_status["reports"].values()]
            status = "loading" if "loading" in statuses else "partial" if any(s in {"error", "partial"} for s in statuses) else "ready"
            self.history_status.update(status=status, completed_ts_ms=now_ms())
        try:
            report = await seeder(replace(self.settings,
                **{venue + "_symbols": list(self.active_symbols.get(venue, []))}), self.emit, self.stop)
            # Wait until the consumer has applied both display bars and diagnostics.
            await self.queue.join()
            report_status(report)
            while not self.stop.is_set():
                await pause(60, self.stop)
                timestamp = now_ms()
                snapshots = {(row["venue"], row["symbol"]): row for row in self.technical.snapshot(timestamp)}
                for native in list(self.active_symbols.get(venue, [])):
                    canonical = self.discovery.canonical_for(venue, native) if self.discovery else None
                    frames = snapshots.get((venue, canonical), {}).get("timeframes", {})
                    stale = [name for name, frame in frames.items() if frame.get("quality", {}).get("stale")]
                    missing = [name for name in TIMEFRAMES if not frames.get(name, {}).get("bar")]
                    if timestamp - last_missing_retry_ms >= 600_000:
                        stale = list(dict.fromkeys(stale + missing))
                    if not stale:
                        continue
                    self.history_status["status"] = "refreshing"
                    budget = self.settings.indicator_bars if missing or (venue == "delta" and "1M" in stale) else 2
                    refresh = await seeder(replace(self.settings, **{venue + "_symbols": [native]}),
                        self.emit, self.stop, intervals=stale, bars_per_interval=budget)
                    await self.queue.join()
                    report_status(refresh)
                if timestamp - last_missing_retry_ms >= 600_000:
                    last_missing_retry_ms = timestamp
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            report_status({"status": "error", "error": f"{type(exc).__name__}: {str(exc)[:200]}"})

    def rotation_proposal(self) -> dict:
        if not self.discovery:
            return {"status": "not_started", "symbols": self.active_symbols}
        enabled = [name for name in VENUES if getattr(self.settings, "enable_" + name)]
        pins = {name: list(getattr(self.settings, name + "_symbols")) for name in enabled}
        protected = [*self.paper.positions.values(), *self.paper.pending.values()]
        for position in protected:
            venue, symbol = position.get("venue"), position.get("symbol")
            if venue not in pins:
                return {"status": "blocked", "reason": "A protected paper position has no enabled venue", "symbols": self.active_symbols}
            native = self.discovery.native_for(venue, symbol)
            if not native:
                return {"status": "blocked", "reason": "A protected paper position lacks verified market metadata", "symbols": self.active_symbols}
            if native not in pins[venue]:
                pins[venue].append(native)
        plan = self.discovery.schedule(self.settings.max_symbols, pins, enabled,
                                       freshness_ms=max(3_600_000, self.settings.discovery_interval_seconds * 3000))
        plan["protected_symbols"] = pins
        return plan

    async def _maybe_rotate(self) -> None:
        if not self.discovery or not self._network_started or self.stop.is_set():
            return
        stamp = now_ms()
        proposal = self.rotation_proposal()
        proposal["enabled"] = self.settings.auto_rotate_symbols
        proposal["current_symbols"] = self.active_symbols
        if not self.settings.auto_rotate_symbols or proposal["status"] != "ready":
            self.discovery.save_state("rotation", proposal)
            return
        if stamp - self._last_rotation_ms < self.settings.rotation_interval_seconds * 1000:
            return
        proposed = {name: proposal["symbols"].get(name, []) for name in self.active_symbols}
        changed = [name for name in proposed if set(proposed[name]) != set(self.active_symbols[name])]
        if changed:
            for venue in set(changed) & {"binance", "delta"}:
                history = self._history_tasks.get(venue) or (self._history_task if venue == "binance" else None)
                if history and not history.done():
                    history.cancel()
                    await asyncio.gather(history, return_exceptions=True)
            for name in changed:
                if task := self._collectors.get(name):
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            try:
                await asyncio.wait_for(self.queue.join(), timeout=5)
            except TimeoutError:
                self.halt("Subscription rotation could not drain the accepted event queue")
                return
            # Drained events may have created a fresh entry intent or position.
            # Keep the current allocation if the proposed removal now conflicts
            # with a protected symbol. Canceled collectors are still restarted.
            rechecked = self.rotation_proposal()
            if rechecked["status"] != "ready" or any(
                    not set(natives) <= set(proposed.get(venue, []))
                    for venue, natives in rechecked.get("protected_symbols", {}).items()):
                proposed = {name: list(natives) for name, natives in self.active_symbols.items()}
                proposal["allocation_change_aborted"] = "Protected market set changed while draining; current subscriptions retained"
            for name in changed:
                # A new socket has a new sequence tracker. Reset every retained
                # instrument as well, so a reconnect gap cannot retain warm flow.
                self.process(self.quality_event(name, "subscription_rotation", "Collector restarted; all retained evidence requires a fresh warm-up", timestamp=now_ms()))
                for native in set(self.active_symbols[name]) - set(proposed[name]):
                    symbol = self.discovery.canonical_for(name, native)
                    if symbol:
                        self.intelligence.forget(name, symbol)
                        self.liquidity.forget(name, symbol)
                        self.technical.forget(name, symbol)
                        self.orderbooks.forget(name, symbol)
                        self.price_discovery.forget(name, symbol)
                        self.microstructure.forget(name, symbol)
                        key = name + "|" + symbol
                        self.prices.pop(key, None); self._price_seconds.pop(key, None)
            self.active_symbols = proposed
            from .feeds import collector_classes
            for name in changed:
                cls = collector_classes()[name]
                task = asyncio.create_task(self._run_collector(name, cls), name=f"{name}-collector")
                self._collectors[name] = task
                self.tasks.append(task)
            self.tasks[:] = [task for task in self.tasks if not task.done()]
            if set(changed) & {"binance", "delta"}:
                self._start_history([v for v in changed if v in {"binance", "delta"}])
        self._last_rotation_ms = stamp
        self.discovery.mark_served(proposed, stamp)
        self.discovery.save_state("rotation", {**proposal, "applied_ts_ms": stamp,
                                               "current_symbols": self.active_symbols, "changed_venues": changed})

    def _research_cycle(self) -> dict:
        # SQLite connections are owned by the worker that uses them. Main-loop
        # ingestion remains responsive while validated, budgeted research runs.
        with EventStore(self.settings.database_path) as journal:
            experiments = ExperimentStore(sidecar_path(self.settings.database_path, "research"))
            try:
                return StrategyLab(journal, experiments, self.settings).cycle()
            finally:
                experiments.close()

    async def _autonomy(self) -> None:
        from .feeds.common import pause
        if self.settings.database_path == ":memory:":
            self.autonomy_status.update(status="blocked", error="Autonomy requires a durable real event database")
            return
        while not self.stop.is_set():
            self.autonomy_status.update(status="checking_gate", last_started_ts_ms=now_ms())
            work = asyncio.create_task(asyncio.to_thread(self._research_cycle))
            try:
                result = await asyncio.shield(work)
                self.autonomy_status.update(status="waiting", last_cycle=result, last_completed_ts_ms=now_ms(), error=None)
            except asyncio.CancelledError:
                # Finish the bounded in-flight transaction before closing the app.
                await work
                raise
            except Exception as exc:
                self.autonomy_status.update(status="blocked", error=f"{type(exc).__name__}: {str(exc)[:300]}")
            await pause(self.settings.research_interval_seconds, self.stop)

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
        if event.source == "live" and event.kind in {"book_snapshot", "book_delta"}:
            incoming_epoch = event.payload.get("epoch_id")
            previous = next((row for row in self.orderbooks.snapshot(event.received_ts_ms)
                             if row["venue"] == event.venue and row["symbol"] == event.symbol), None)
            if (previous and isinstance(incoming_epoch, str) and incoming_epoch
                    and previous["epoch_id"] != incoming_epoch):
                # A retransmitted older epoch must not reset a newer book.
                # The indexed identity check is only needed at epoch changes;
                # append still validates any conflicting duplicate payload.
                if self.store._conn.execute("SELECT 1 FROM events WHERE event_id=?", (event.event_id,)).fetchone():
                    self.store.append(event)
                    self.duplicates += 1
                    return False
                evidence = list(dict.fromkeys(identity for identity in
                    (previous.get("snapshot_event_id"), previous.get("current_event_id"), event.event_id) if identity))
                boundary = MarketEvent(event.event_id + ":epoch_reset", event.venue, event.symbol, "quality",
                    event.event_ts_ms, event.received_ts_ms,
                    {"code": "BOOK_EPOCH_RESET", "reason": "BOOK_EPOCH_RESET", "severity": "warning",
                     "channel": "book", "message": "Fresh book epoch resets legacy evidence and paper sequence state",
                     "previous_epoch_id": previous["epoch_id"], "new_epoch_id": incoming_epoch,
                     "source_event_ids": evidence, "resync_required": False,
                     "timestamp_source": "triggering raw packet receipt"})
                # This derived boundary shares the packet's actual receipt and
                # is journaled before it, preserving replay tie order. A fresh
                # provider snapshot is already arriving; no reconnect is needed.
                self.process(boundary, processing_ts_ms=processing_ts_ms)
        if not self.store.append(event):
            self.duplicates += 1
            return False
        self.processed += 1
        if event.kind == "history_candle":
            # Historical display context cannot start a paper trade, change live
            # feed status, or satisfy the genuinely observed research-data gate.
            if self.settings.enable_advanced_intelligence and event.source == "import":
                self.technical.on_event(event)
            return True
        if event.kind == "quality" and event.payload.get("channel") == "history":
            self.history_status["errors"].append(event.payload)
            del self.history_status["errors"][:-20]
            return True
        # Imports and fixture records are journal inputs, never live feed evidence.
        # Historical replay/reconstruction is explicitly performed by ResearchLab.
        if event.source != "live":
            return True
        if event.kind == "universe" and self.discovery:
            self.discovery.on_event(event)
            active = set(self.active_symbols.get(event.venue, []))
            self.price_discovery.set_markets(event.venue, [row for row in event.payload.get("markets", [])
                                                         if row.get("native_symbol") in active])
        current = now_ms() if processing_ts_ms is None else processing_ts_ms
        if isinstance(current, bool) or not isinstance(current, int) or current <= 0:
            raise ValueError("Processing clock must be positive integer UTC milliseconds")
        state = self.feed_status.get(event.venue)
        market_event = event.kind in {"trade", "book", "book_snapshot", "book_delta", "ticker", "candle"}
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
            elif market_event and event.payload.get("reconstruction") is not True:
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
        if analyzed.kind in {"book_snapshot", "book_delta"}:
            # Raw events were committed above. A derived view is committed as a
            # separate traceable event before any existing engine can use it.
            for derived in self.orderbooks.on_event(analyzed):
                self.process(derived, processing_ts_ms=current)
            return True
        if analyzed.kind == "quality":
            self.orderbooks.on_event(analyzed)
            code = analyzed.payload.get("code", analyzed.payload.get("reason"))
            if (analyzed.payload.get("severity") != "info"
                    and analyzed.payload.get("resync_required") is not False
                    and code not in {"DISCONNECTED", "collector_failure"}):
                collector = self._collector_instances.get(analyzed.venue)
                if collector and hasattr(collector, "request_resync"):
                    collector.request_resync(analyzed.symbol)
        signals = self.intelligence.on_event(analyzed)
        for signal in signals:
            self.paper.on_signal(signal, analyzed)
        if self.settings.enable_advanced_intelligence:
            self.technical.on_event(analyzed)
            # Liquidity hypotheses share the journal, never the legacy paper
            # entry callback. Evidence overlays do not become trade commands.
            signals.extend(self.liquidity.on_event(analyzed))
            self.price_discovery.on_event(analyzed)
            self.microstructure.on_event(analyzed, self.orderbooks.measurement_depth)
        if analyzed.kind == "candle" and self.strategy_lab:
            self.strategy_lab.on_event(analyzed)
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
        paths = [path, *(Path(sidecar_path(str(path), name)) for name in ("discovery", "research", "opportunities"))]
        sizes = [p.stat().st_size for base in paths for p in (base, Path(str(base) + "-wal"), Path(str(base) + "-shm")) if p.exists()]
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
        return {"app": "ANTITRADE — Apex Free Intelligence", "version": "0.3.0", "mode": "shadow",
            "server_ts_ms": timestamp, "started_ts_ms": self.started_ms,
            "status": "halted" if self.fatal_error else ("offline" if not any(s["enabled"] for s in feeds) else "running"),
            "fatal_error": self.fatal_error, "feeds": feeds, "candidates": candidates,
            "alerts": self.store.list_signals(50) if self.store else [],
            "paper": paper, "paper_trades": self.store.list_paper_trades(30) if self.store else [],
            "database": self.db_stats, "research": self.research_report,
            "technical": self.technical.snapshot(timestamp) if self.settings.enable_advanced_intelligence else [],
            "liquidity": self.liquidity.snapshot(timestamp) if self.settings.enable_advanced_intelligence else [],
            "orderbooks": self.orderbooks.snapshot(timestamp),
            "microstructure": self.microstructure.snapshot(timestamp) if self.settings.enable_advanced_intelligence else [],
            "price_discovery": self.price_discovery.snapshot(timestamp) if self.settings.enable_advanced_intelligence else {},
            "opportunity_memory": self.opportunities.summary() if self.opportunities else {},
            "history": self.history_status,
            "technical_status": self.technical.status(),
            "discovery": self.discovery.summary() if self.discovery else {"total": 0, "venues": []},
            "strategy_lab": self.strategy_lab.status() if self.strategy_lab else {},
            "autonomy": self.autonomy_status,
            "resources": self.resource_status,
            "pipeline": {"processed": self.processed, "duplicates": self.duplicates,
                "queue_depth": self.queue.qsize(), "queue_capacity": self.settings.queue_capacity,
                "backpressure_events": self.backpressure_count},
            "coverage": {"monitored_limit": self.settings.max_symbols,
                "binance_symbols": self.active_symbols["binance"],
                "delta_symbols": self.active_symbols["delta"],
                "active_symbols": self.active_symbols,
                "auto_rotation": self.settings.auto_rotate_symbols,
                "probabilities_calibrated": False,
                "historical_search_enabled": self.settings.enable_autonomous_research and self.research_report.get("event_reconstruction_allowed", False)}}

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
        if self.opportunities:
            self.opportunities.close()
            self.opportunities = None
        if self.experiments:
            self.experiments.close()
            self.experiments = None
            self.strategy_lab = None
        if self.discovery:
            self.discovery.close()
            self.discovery = None
        if self.store:
            if not self.fatal_error:
                self.store.save_state("paper_account", self.paper.dump_state())
            self.store.close()
            self.store = None

