"""Cancellable public discovery cycles with persistent provider cursors."""
from __future__ import annotations

import asyncio
from typing import Awaitable, Callable

from .discovery import DiscoveryStore
from .feeds import discover_binance_symbols, discover_delta_products, discovery_functions
from .feeds.common import Emit, pause
from .feeds.gecko import GeckoDiscovery
from .models import MarketEvent, Settings, VENUES, now_ms


class DiscoveryService:
    def __init__(self, settings: Settings, store: DiscoveryStore, emit: Emit, stop: asyncio.Event):
        self.settings, self.store, self.emit, self.stop = settings, store, emit, stop
        self.gecko = GeckoDiscovery(stop=stop)

    def provider_status(self, name: str, **values) -> None:
        providers = self.store.state("providers", {})
        providers[name] = {**providers.get(name, {}), **values}
        self.store.save_state("providers", providers)

    async def _cex(self, venue: str) -> None:
        self.provider_status(venue, status="refreshing")
        try:
            if venue == "binance":
                rows = await discover_binance_symbols(quote_assets=None, stop=self.stop)
            elif venue == "delta":
                rows = await discover_delta_products(stop=self.stop)
            else:
                rows = await discovery_functions()[venue](stop=self.stop)
            stamp = now_ms()
            await self.emit(MarketEvent(f"{venue}:discovery:{stamp}", venue, "*", "universe", stamp, stamp,
                {"markets": rows, "subscribed": [], "complete_scope": True,
                 "scope": venue + ":current_listings", "historical_universe": False}))
            self.provider_status(venue, status="observed", observed_ts_ms=stamp, rows=len(rows), error=None)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.provider_status(venue, status="error", error=f"{type(exc).__name__}: {str(exc)[:240]}")

    async def cycle(self) -> dict:
        venues = [name for name in VENUES if getattr(self.settings, "enable_" + name)]
        await asyncio.gather(*(self._cex(venue) for venue in venues))
        if not self.settings.enable_dex_discovery:
            self.provider_status("geckoterminal", status="disabled")
            return self.store.summary()
        cursor = self.store.state("gecko_cursor", {"new": 1, "trending": 1, "next_scope": "new"})
        self.provider_status("geckoterminal", status="refreshing", request_budget=self.settings.discovery_request_budget,
                             minimum_request_interval_seconds=13, exhaustive_global_coverage=False)
        try:
            observed = 0
            for _ in range(self.settings.discovery_request_budget):
                if self.stop.is_set():
                    raise asyncio.CancelledError
                scope = cursor["next_scope"]
                report = await self.gecko.page(scope, cursor[scope])
                self.store.ingest("geckoterminal", report["items"], report["observed_ts_ms"],
                                  scope="geckoterminal:" + scope, complete_scope=False)
                observed += len(report["items"])
                cursor[scope] = report["next_page"] or 1
                cursor["next_scope"] = "trending" if scope == "new" else "new"
                self.store.save_state("gecko_cursor", cursor)
                self.provider_status("geckoterminal", status="observed", observed_ts_ms=report["observed_ts_ms"],
                    last_scope=scope, last_page=report["page"], provider_page_limit=report["provider_page_limit"],
                    rows_in_cycle=observed, rejected_rows=report["rejected_rows"], error=None)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.provider_status("geckoterminal", status="error", error=f"{type(exc).__name__}: {str(exc)[:240]}")
        return self.store.summary()

    async def run(self, after_cycle: Callable[[], Awaitable[None]] | None = None) -> None:
        while not self.stop.is_set():
            await self.cycle()
            if after_cycle:
                await after_cycle()
            await pause(self.settings.discovery_interval_seconds, self.stop)
