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
from .models import Settings
from .runtime import Runtime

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

    app = FastAPI(title="Apex Free Intelligence", version="0.1.0", lifespan=lifespan,
                  docs_url=None, redoc_url=None)
    app.state.runtime = runtime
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

    @app.get("/api/events")
    async def events(venue: str | None = Query(None, max_length=40),
                     symbol: str | None = Query(None, max_length=80),
                     kind: str | None = Query(None, max_length=20),
                     start_ms: int | None = Query(None, ge=1),
                     as_of_ms: int | None = Query(None, ge=1),
                     limit: int = Query(100, ge=1, le=1000)):
        allowed = {"trade", "book", "ticker", "candle", "quality", "universe"}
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
