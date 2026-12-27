"""Read-only local API. No account credentials, mutation endpoints, or order routes."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.trustedhost import TrustedHostMiddleware

from .config import load_settings
from .models import EVENT_KINDS, Settings, now_ms
from .runtime import Runtime
from .indicators import DEFAULT_REGISTRY

STATIC = Path(__file__).with_name("static")


def create_app(settings: Settings | None = None, *, collectors: bool = True) -> FastAPI:
    runtime = Runtime(settings or load_settings())

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        try:
            await runtime.start(collectors=collectors)
            yield
        finally:
            await runtime.close()

    app = FastAPI(title="ANTITRADE — Apex Free Intelligence", version="0.3.0", lifespan=lifespan,
                  docs_url=None, redoc_url=None)
    app.state.runtime = runtime
    replay_slots = asyncio.Semaphore(2)

    async def replay_query(method: str, **arguments):
        from .replay import MarketReplay
        from .storage import EventStore
        if replay_slots.locked():
            raise HTTPException(429, "Two reconstruction queries are already running; try again after they finish")
        async with replay_slots:
            try:
                if runtime.settings.database_path == ":memory:":
                    return getattr(MarketReplay(runtime.store, runtime.settings), method)(**arguments)
                def read():
                    # Keep the consistent SQL reader and replay engine separate
                    # from live state. CPU contention remains bounded by replay's
                    # work/deadline limits; this is not a separate CPU process.
                    with EventStore(runtime.settings.database_path) as journal:
                        with journal._read_snapshot():
                            return getattr(MarketReplay(journal, runtime.settings), method)(**arguments)
                work = asyncio.create_task(asyncio.to_thread(read))
                try:
                    return await asyncio.shield(work)
                except asyncio.CancelledError:
                    await work
                    raise
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1", "[::1]", "testserver"])

    @app.middleware("http")
    async def local_headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Cache-Control"] = "no-store"
        response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'self'"
        return response

    app.mount("/static", StaticFiles(directory=STATIC), name="static")

    @app.get("/", include_in_schema=False)
    async def index():
        return FileResponse(STATIC / "index.html")

    @app.get("/api/status")
    async def status():
        snap = runtime.snapshot()
        return {key: snap[key] for key in ("app", "version", "mode", "status", "fatal_error", "server_ts_ms", "feeds", "pipeline", "resources")}

    @app.get("/api/snapshot")
    async def snapshot():
        return runtime.snapshot()

    @app.get("/api/alerts")
    async def alerts(limit: int = Query(100, ge=1, le=1000)):
        return {"items": runtime.store.list_signals(limit)}

    @app.get("/api/paper")
    async def paper():
        return {"account": runtime.paper.snapshot(), "trades": runtime.store.list_paper_trades(100)}

    @app.get("/api/research")
    async def research():
        return {"quality": runtime.research_report, "catalog": runtime.store.list_research_events(100),
                "evaluation": "Gate last evaluated at application startup. Run research-quality after collecting a dataset.",
                "historical_strategy_search_enabled": False}

    @app.get("/api/technical")
    async def technical():
        from .models import now_ms
        return {"items": runtime.technical.snapshot(now_ms()), "history": runtime.history_status,
                "resources": runtime.technical.status(),
                "timeframes": ["1m", "5m", "15m", "1h", "4h", "1d", "1w", "1M"]}

    @app.get("/api/indicators")
    async def indicators():
        return {"items": DEFAULT_REGISTRY.list_specs(), "registry_extensible": True,
                "calibration": "Indicator values and regimes are descriptive, not outcome probabilities"}

    @app.get("/api/liquidity")
    async def liquidity():
        from .models import now_ms
        return {"items": runtime.liquidity.snapshot(now_ms()), "probabilities_calibrated": False}

    @app.get("/api/orderbooks")
    async def orderbooks():
        return {"items": runtime.orderbooks.snapshot(now_ms()),
                "incremental_core_feeds": runtime.settings.enable_incremental_books,
                "history": "Locally recorded snapshots and deltas; unavailable history is never reconstructed from candles"}

    @app.get("/api/depth")
    async def depth(venue: str = Query(..., max_length=40), symbol: str = Query(..., max_length=80),
                    limit: int = Query(100, ge=1, le=1000)):
        result = runtime.orderbooks.levels(venue, symbol, limit)
        result["view_limit_per_side"] = limit
        result["view_truncated"] = max(result.get("bid_levels", 0), result.get("ask_levels", 0)) > limit
        result["fresh"] = result.get("last_received_ts_ms") is not None and 0 <= now_ms()-result["last_received_ts_ms"] <= runtime.settings.stale_after_ms
        return result

    @app.get("/api/microstructure")
    async def microstructure():
        return {"items": runtime.microstructure.snapshot(now_ms()), "probabilities_calibrated": False}

    @app.get("/api/price-discovery")
    async def price_discovery():
        return runtime.price_discovery.snapshot(now_ms())

    @app.get("/api/impact")
    async def impact(venue: str = Query(..., max_length=40), symbol: str = Query(..., max_length=80),
                     side: str = Query("buy", pattern="^(buy|sell)$"),
                     quantity_base: str = Query("1", max_length=96),
                     participation: str = Query("1", max_length=96)):
        from .microstructure import displayed_impact
        try:
            return displayed_impact(runtime.orderbooks.levels(venue, symbol), side=side,
                quantity_base=quantity_base, participation=participation, timestamp=now_ms(),
                stale_after_ms=runtime.settings.stale_after_ms, fee_bps=runtime.settings.paper_fee_bps)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.get("/api/replay")
    async def replay(venue: str = Query(..., max_length=40), symbol: str = Query(..., max_length=80),
                     start_ms: int = Query(..., ge=1), end_ms: int = Query(..., ge=1),
                     as_of_ms: int | None = Query(None, ge=1), limit: int = Query(100, ge=1, le=1000),
                     cursor: str | None = Query(None, max_length=160),
                     source: str = Query("live", pattern="^(live|import|fixture)$")):
        return await replay_query("timeline", venue=venue, symbol=symbol, start_ms=start_ms, end_ms=end_ms,
                                  as_of_ms=as_of_ms, limit=limit, cursor=cursor, source=source)

    @app.get("/api/heatmap")
    async def heatmap(venue: str = Query(..., max_length=40), symbol: str = Query(..., max_length=80),
                      start_ms: int = Query(..., ge=1), end_ms: int = Query(..., ge=1),
                      as_of_ms: int | None = Query(None, ge=1), columns: int = Query(60, ge=2, le=240),
                      levels: int = Query(30, ge=1, le=100),
                      source: str = Query("live", pattern="^(live|import|fixture)$")):
        return await replay_query("heatmap", venue=venue, symbol=symbol, start_ms=start_ms, end_ms=end_ms,
                                  as_of_ms=as_of_ms, columns=columns, levels=levels, source=source)

    @app.get("/api/opportunities")
    async def opportunities(venue: str | None = Query(None, max_length=40),
                            symbol: str | None = Query(None, max_length=80),
                            event_family: str | None = Query(None, max_length=80),
                            outcome: str | None = Query(None, max_length=80),
                            regime: str | None = Query(None, max_length=80),
                            limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0)):
        return {**runtime.opportunities.page(venue=venue, symbol=symbol, event_family=event_family,
                                             outcome=outcome, regime=regime, limit=limit, offset=offset),
                "summary": runtime.opportunities.summary()}

    @app.get("/api/opportunities/{opportunity_id}")
    async def opportunity(opportunity_id: str):
        try:
            return runtime.opportunities.detail(opportunity_id)
        except KeyError as exc:
            raise HTTPException(404, "Opportunity record is not present") from exc

    @app.get("/api/opportunity-queue")
    async def opportunity_queue(limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0),
                                status: str | None = Query(None, max_length=30)):
        try:
            return runtime.opportunities.queue(limit=limit, offset=offset, status=status)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.get("/api/scanner")
    async def scanner(venue: str | None = Query(None, max_length=40),
                      q: str = Query("", max_length=120), limit: int | None = Query(None, ge=1, le=1000),
                      offset: int = Query(0, ge=0), eligible_only: bool = False):
        return runtime.discovery.page(venue=venue, query=q, limit=limit or runtime.settings.discovery_page_size, offset=offset, eligible_only=eligible_only)

    @app.get("/api/discovery")
    async def discovery():
        return {"catalogue": runtime.discovery.summary(), "rotation_proposal": runtime.rotation_proposal(),
                "active_symbols": runtime.active_symbols, "automatic_rotation": runtime.settings.auto_rotate_symbols}

    @app.get("/api/strategies")
    async def strategies(limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)):
        return {"status": runtime.strategy_lab.status(), "catalog": runtime.strategy_lab.catalog(limit=limit, offset=offset),
                "autonomy": runtime.autonomy_status}

    @app.get("/api/experiments")
    async def experiments(limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0)):
        return {"items": runtime.strategy_lab.list_experiments(limit=limit, offset=offset),
                "versions": runtime.experiments.list_versions(limit=limit, offset=offset),
                "audit": runtime.experiments.list_audit(limit=limit, offset=offset)}

    @app.get("/api/events")
    async def events(venue: str | None = Query(None, max_length=40),
                     symbol: str | None = Query(None, max_length=80),
                     kind: str | None = Query(None, max_length=20),
                     start_ms: int | None = Query(None, ge=1),
                     as_of_ms: int | None = Query(None, ge=1),
                     limit: int = Query(100, ge=1, le=1000)):
        allowed = EVENT_KINDS
        if kind is not None and kind not in allowed:
            raise HTTPException(422, "Unknown event kind")
        result = list(runtime.store.replay(venue=venue, symbol=symbol, kind=kind,
            start_ms=start_ms, as_of_ms=as_of_ms, limit=limit + 1))
        return {"items": [e.as_dict() for e in result[:limit]], "has_more": len(result) > limit,
                "order": "received_ts_ms, insertion_id", "as_of_ms": as_of_ms}

    @app.get("/events", include_in_schema=False)
    async def stream(request: Request):
        if len(runtime.listeners) >= 10:
            raise HTTPException(429, "Too many dashboard streams")
        listener: asyncio.Queue = asyncio.Queue(maxsize=2)
        runtime.listeners.add(listener)

        async def generate():
            try:
                yield "retry: 3000\n\n"
                yield "event: snapshot\ndata: " + json.dumps(runtime.snapshot(), allow_nan=False) + "\n\n"
                while not await request.is_disconnected():
                    try:
                        value = await asyncio.wait_for(listener.get(), timeout=15)
                        yield "event: snapshot\ndata: " + json.dumps(value, allow_nan=False) + "\n\n"
                    except TimeoutError:
                        yield ": heartbeat\n\n"
            finally:
                runtime.listeners.discard(listener)
        return StreamingResponse(generate(), media_type="text/event-stream",
            headers={"X-Accel-Buffering": "no"})

    return app
