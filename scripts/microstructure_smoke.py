"""Explicit bounded public-protocol integration check, never a strategy search.

One BTC instrument on each enabled venue; a temporary event journal is removed
on exit. Only diagnostic counts, coverage and operating measurements are saved.
Use --multivenue to exercise the optional six-venue profile, including visible
provider access failures. No account credentials or real orders are involved.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
import json
from pathlib import Path
import resource
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import httpx

from apex_intel.api import create_app
from apex_intel.models import Settings, now_ms


async def _check(seconds: int, multivenue: bool) -> dict:
    started = now_ms()
    wall = time.perf_counter()
    cpu = time.process_time()
    with tempfile.TemporaryDirectory(prefix="antitrade-v03-public-") as directory:
        settings = Settings(database_path=str(Path(directory) / "events.sqlite3"),
            binance_symbols=["BTCUSDT"], delta_symbols=["BTCUSD"], okx_symbols=["BTC-USDT"],
            bybit_symbols=["BTCUSDT"], coinbase_symbols=["BTC-USD"], deribit_symbols=["BTC-PERPETUAL"],
            enable_okx=multivenue, enable_bybit=multivenue, enable_coinbase=multivenue, enable_deribit=multivenue,
            orderbook_max_levels_per_side=50_000 if multivenue else 10_000,
            enable_dex_discovery=False, enable_autonomous_research=False, auto_rotate_symbols=False)
        app = create_app(settings)
        queue_peak = 0
        async with app.router.lifespan_context(app):
            collection_started = time.perf_counter()
            deadline = collection_started + seconds
            loop_lag = 0.0
            while time.perf_counter() < deadline:
                wake = min(deadline, time.perf_counter() + 1)
                await asyncio.sleep(max(0, wake - time.perf_counter()))
                loop_lag = max(loop_lag, time.perf_counter() - wake)
                queue_peak = max(queue_peak, app.state.runtime.queue.qsize())
            collection_elapsed = time.perf_counter() - collection_started
            runtime = app.state.runtime
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://localhost", trust_env=False,
                                         timeout=60) as client:
                statuses, latencies = {}, {}

                async def read(endpoint, **kwargs):
                    request_started = time.perf_counter()
                    response = await client.get("/api/" + endpoint, **kwargs)
                    latencies[endpoint] = round((time.perf_counter() - request_started) * 1000, 3)
                    statuses[endpoint] = response.status_code
                    return response

                for endpoint in ("status", "snapshot", "technical", "liquidity", "scanner", "discovery", "strategies",
                                 "experiments", "orderbooks", "microstructure", "price-discovery", "opportunities", "opportunity-queue"):
                    response = await read(endpoint)
                    response.raise_for_status()
                end = now_ms()
                parameters = {"venue": "binance", "symbol": "BTC/USDT", "start_ms": started,
                              "end_ms": end, "as_of_ms": end}
                heat = await read("heatmap", params={**parameters, "columns": 30, "levels": 30})
                timeline = await read("replay", params={**parameters, "limit": 10})
                impact = await read("impact", params={"venue": "binance", "symbol": "BTC/USDT",
                                          "side": "buy", "quantity_base": ".001", "participation": ".01"})
                for response in (heat, timeline):
                    response.raise_for_status()
                post = await client.post("/api/opportunities", json={"run": True})
                statuses["forensic_mutation_rejected"] = post.status_code
                snap = (await client.get("/api/snapshot")).json()
                replay_report = heat.json()
            kinds = runtime.store.stats().get("by_kind", {})
            faults = Counter()
            for event in runtime.store.replay(kind="quality"):
                if event.payload.get("severity") != "info":
                    faults[event.venue + ":" + str(event.payload.get("code", event.payload.get("reason")))] += 1
            technical = [{"venue": market["venue"], "symbol": market["symbol"],
                "timeframes": {name: {"status": frame["status"], "bars": frame["contiguous_bars"],
                    "volume_units_verified": frame["quality"].get("volume_units_verified"),
                    "native": frame.get("bar", {}).get("native") if frame.get("bar") else None}
                    for name, frame in market["timeframes"].items()}} for market in snap["technical"]]
            elapsed = time.perf_counter() - wall
            cpu_seconds = time.process_time() - cpu
            result = {"validation": "ANTITRADE v0.3 real public end-to-end smoke", "started_ts_ms": started,
                "completed_ts_ms": now_ms(), "requested_seconds": seconds, "multivenue": multivenue,
                "active_symbols": runtime.active_symbols, "api_statuses": statuses, "api_latency_ms": latencies,
                "fatal_error": snap["fatal_error"], "feeds": snap["feeds"], "orderbooks": snap["orderbooks"],
                "pipeline": snap["pipeline"], "queue_peak_sampled_each_second": queue_peak,
                "events_by_kind": kinds, "quality_diagnostics": dict(faults), "resources": snap["resources"],
                "wall_seconds": elapsed, "process_cpu_seconds": cpu_seconds,
                "actual_collection_seconds": collection_elapsed, "maximum_sampled_event_loop_lag_ms": round(loop_lag * 1000, 3),
                "average_process_cpu_cores": cpu_seconds / elapsed,
                "max_rss_kib_linux": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "microstructure_markets": len(snap["microstructure"]),
                "comparison_groups": [{"base": g["base_asset"], "quote": g["quote_asset"], "type": g["market_type"],
                    "status": g["status"], "venues": [v["venue"] for v in g["venues"]],
                    "flow_eligible_venues": g["flow_eligible_venues"]} for g in snap["price_discovery"]["groups"]],
                "spot_perpetual_basis_count": len(snap["price_discovery"]["spot_perpetual_basis"]),
                "heatmap": {key: replay_report[key] for key in ("coverage", "complete", "exhausted", "processed_event_count")},
                "replay_page_event_count": len(timeline.json()["events"]),
                "impact_status": impact.json().get("status", impact.json().get("detail")),
                "technical": technical, "history": snap["history"], "opportunity_memory": snap["opportunity_memory"],
                "research_trial_count": snap["strategy_lab"]["trial_count"],
                "temporary_market_database_deleted_after_check": True,
                "historical_strategy_search_executed": False, "predictive_training_executed": False,
                "real_orders_submitted": False, "long_duration_reliability_proven": False}
        result["clean_shutdown"] = runtime.store is None and not runtime.tasks and not runtime.fatal_error
    return result


async def check(seconds: int, multivenue: bool) -> dict:
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    callback_errors = []

    def capture(current_loop, context):
        exc = context.get("exception")
        callback_errors.append({"message": str(context.get("message", ""))[:250],
                                "exception": f"{type(exc).__name__}: {exc}"[:350] if exc else None})
        if previous:
            previous(current_loop, context)
        else:
            current_loop.default_exception_handler(context)

    loop.set_exception_handler(capture)
    try:
        result = await _check(seconds, multivenue)
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous)
    result["asyncio_callback_errors"] = callback_errors
    result["clean_shutdown"] = result["clean_shutdown"] and not callback_errors
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=75)
    parser.add_argument("--multivenue", action="store_true")
    parser.add_argument("--output", type=Path, default=Path("docs/v03_runtime_smoke_validation.json"))
    args = parser.parse_args()
    if not 10 <= args.seconds <= 120:
        parser.error("Choose a 10..120 second bounded smoke")
    result = asyncio.run(check(args.seconds, args.multivenue))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(json.dumps({"output": str(args.output), "fatal_error": result["fatal_error"],
        "clean_shutdown": result["clean_shutdown"], "api_statuses": result["api_statuses"],
        "events_by_kind": result["events_by_kind"], "queue_peak": result["queue_peak_sampled_each_second"],
        "trial_count": result["research_trial_count"]}))


if __name__ == "__main__":
    main()
