"""Opt-in real public-feed smoke; temporary journal, no strategy search or training.

Run from the project root with ``python scripts/advanced_smoke.py --seconds 75``.
Only aggregate diagnostics are retained. This is connectivity/correctness evidence,
not a sustained reliability test or a performance study.
"""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import httpx
from apex_intel.api import create_app
from apex_intel.models import Settings, now_ms


async def check(seconds: int) -> dict:
    started = now_ms()
    with tempfile.TemporaryDirectory(prefix="antitrade-public-smoke-") as directory:
        settings = Settings(database_path=str(Path(directory)/"events.sqlite3"), discovery_request_budget=1,
                            enable_autonomous_research=False, auto_rotate_symbols=False)
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            await asyncio.sleep(seconds)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://localhost", trust_env=False) as client:
                statuses = {}
                for endpoint in ("status", "snapshot", "technical", "indicators", "liquidity", "scanner", "discovery", "strategies", "experiments"):
                    response = await client.get("/api/"+endpoint)
                    statuses[endpoint] = response.status_code
                    response.raise_for_status()
                snap = (await client.get("/api/snapshot")).json()
                scanner = (await client.get("/api/scanner?limit=1")).json()
            frames = [{"venue": row["venue"], "symbol": row["symbol"], "conflict": row["conflict"],
                       "timeframes": {name: {"status": frame["status"], "bars": frame["contiguous_bars"],
                           "historical_context": frame["historical_context"],
                           "ready_indicators": sum(value["status"] == "ready" for value in frame["indicators"].values())}
                                      for name, frame in row["timeframes"].items()}} for row in snap["technical"]]
            return {"validation": "Real public API and advanced runtime smoke", "started_ts_ms": started,
                "completed_ts_ms": now_ms(), "requested_seconds": seconds, "api_statuses": statuses,
                "fatal_error": snap["fatal_error"], "feeds": snap["feeds"], "pipeline": snap["pipeline"],
                "events_by_kind": snap["database"].get("by_kind", {}),
                "technical": frames, "technical_resources": snap["technical_status"], "history": snap["history"],
                "discovery": snap["discovery"], "catalogue_total": scanner["total"],
                "liquidity_markets": len(snap["liquidity"]), "lab": snap["strategy_lab"],
                "temporary_market_database_deleted_after_check": True,
                "historical_strategy_search_executed": False, "predictive_training_executed": False,
                "no_live_order_api": True, "long_duration_reliability_proven": False}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=75)
    parser.add_argument("--output", type=Path, default=Path("docs/advanced_smoke_validation.json"))
    args = parser.parse_args()
    if not 10 <= args.seconds <= 180:
        parser.error("Use a 10..180 second bounded smoke window")
    result = asyncio.run(check(args.seconds))
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False)+"\n")
    print(json.dumps({"output": str(args.output), "fatal_error": result["fatal_error"],
                      "api_statuses": result["api_statuses"], "catalogue_total": result["catalogue_total"],
                      "trials_executed": result["lab"]["trial_count"]}))


if __name__ == "__main__":
    main()
