"""Local commands. Research execution is explicit and protected by its data gate."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from dataclasses import asdict
import importlib.metadata
import json
import logging
from pathlib import Path
import platform
import sys

from . import __version__
from .config import load_settings
from .models import Settings


def output(value: object) -> None:
    print(json.dumps(value, indent=2, sort_keys=True, allow_nan=False))


def existing_database(path: str) -> str:
    if not Path(path).is_file():
        raise ValueError("Database does not exist. Start collection or explicitly import a dataset first.")
    return path


async def feed_check(settings: Settings, seconds: int) -> dict:
    from .feeds import BinanceCollector, DeltaCollector
    stop = asyncio.Event()
    counts: dict[str, Counter] = {"binance": Counter(), "delta": Counter()}
    errors: dict[str, list] = {"binance": [], "delta": []}
    async def emit(event):
        counts[event.venue][event.kind] += 1
        if event.kind == "quality" and event.payload.get("severity") != "info":
            errors[event.venue].append(event.payload)
            del errors[event.venue][:-10]
    collectors = [(name, cls(settings)) for name, cls in (("binance", BinanceCollector), ("delta", DeltaCollector)) if getattr(settings, f"enable_{name}")]
    tasks = [asyncio.create_task(c.run(emit,stop)) for _,c in collectors]
    try:
        await asyncio.sleep(seconds)
    finally:
        stop.set()
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
    for (name,_), result in zip(collectors,results):
        if isinstance(result,Exception):
            errors[name].append({"reason":type(result).__name__,"message":str(result)[:300]})
    return {"duration_seconds":seconds,"stored_market_data":False,"venues":{
        name:{"observed_counts":dict(counts[name]), "errors":errors[name],"collector":c.status,
              "live_market_frames_observed":sum(counts[name][k] for k in ("trade","book","ticker","candle")) > 0}
        for name,c in collectors}}


async def discover(venue: str) -> dict:
    from .feeds import discover_binance_symbols, discover_delta_products
    functions = {"binance":discover_binance_symbols,"delta":discover_delta_products}
    selected = list(functions) if venue == "all" else [venue]
    results = await asyncio.gather(*(functions[name]() for name in selected),return_exceptions=True)
    return {"scope":"Current listings only; no historical universe reconstruction", "venues":{
        name: ({"error":f"{type(value).__name__}: {str(value)[:300]}"} if isinstance(value,BaseException) else {"items":value})
        for name,value in zip(selected,results)}}


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(prog="apex-intel", description="Free local market intelligence and shadow research. No live order execution.")
    cli.add_argument("--version", action="version", version=__version__)
    sub = cli.add_subparsers(dest="command",required=True)
    serve = sub.add_parser("serve", help="Run the local dashboard and public collectors")
    serve.add_argument("--config",type=Path)
    serve.add_argument("--offline",action="store_true",help="Run dashboard and journal with no external feed connection")
    serve.add_argument("--log-level",choices=["debug","info","warning","error"],default="info")
    init = sub.add_parser("init-config",help="Write the default JSON configuration")
    init.add_argument("--output",type=Path,default=Path("config.json"))
    doctor = sub.add_parser("doctor",help="Check runtime versions and configuration without network requests")
    doctor.add_argument("--config",type=Path)
    check = sub.add_parser("feed-check",help="Check real public feeds without saving data")
    check.add_argument("--config",type=Path)
    check.add_argument("--seconds",type=int,choices=range(1,61),metavar="1..60",default=12)
    universe = sub.add_parser("discover",help="Read current exchange instrument listings")
    universe.add_argument("--venue",choices=["binance","delta","all"],default="all")
    status = sub.add_parser("database-status",help="Inspect counts and coverage in an existing database")
    status.add_argument("--database",default="data/apex.sqlite3")
    quality = sub.add_parser("research-quality",help="Validate a real dataset; never train or search strategies")
    quality.add_argument("--database",default="data/apex.sqlite3")
    imp = sub.add_parser("import-candles",help="Atomically import observed closed candles from a CSV")
    imp.add_argument("csv",type=Path)
    imp.add_argument("--database",default="data/apex.sqlite3")
    imp.add_argument("--venue",required=True)
    imp.add_argument("--symbol",required=True)
    imp.add_argument("--interval-ms",type=int,default=60000)
    imp.add_argument("--source-url",required=True,help="Actual HTTPS market-data provenance URL")
    for name, help_text in (("reconstruct","Label completed event horizons after the real-data gate passes"),("forensics","Evaluate alert outcomes after the real-data gate passes")):
        p = sub.add_parser(name,help=help_text)
        p.add_argument("--database",default="data/apex.sqlite3")
        p.add_argument("--horizon",choices=["1h","4h","24h","7d"],default="24h")
        if name == "reconstruct":
            p.add_argument("--venue")
            p.add_argument("--symbol")
            p.add_argument("--persist",action="store_true",help="Persist the reconstructed label catalog")
    replay = sub.add_parser("replay",help="Export original receipt-ordered events as JSONL; does not run trading or discovery")
    replay.add_argument("--database",default="data/apex.sqlite3")
    replay.add_argument("--venue")
    replay.add_argument("--symbol")
    replay.add_argument("--kind",choices=["trade","book","candle","ticker","quality","universe"])
    replay.add_argument("--as-of-ms",type=int)
    replay.add_argument("--start-ms",type=int)
    replay.add_argument("--limit",type=int,default=1000)
    prune = sub.add_parser("prune",help="Explicitly delete an old raw-event batch while retaining referenced audit evidence; archive first")
    prune.add_argument("--database",default="data/apex.sqlite3")
    prune.add_argument("--before-received-ms",type=int,required=True)
    prune.add_argument("--limit",type=int,default=10000)
    return cli


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    logging.basicConfig(level=getattr(logging,getattr(args,"log_level","warning").upper()),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        if args.command == "init-config":
            if args.output.exists():
                raise ValueError("Configuration already exists; edit it explicitly instead of overwriting")
            args.output.parent.mkdir(parents=True,exist_ok=True)
            args.output.write_text(json.dumps(asdict(Settings()),indent=2)+"\n",encoding="utf-8")
            output({"created":str(args.output),"mode":"shadow"})
        elif args.command == "serve":
            import uvicorn
            from .api import create_app
            settings = load_settings(args.config,offline=args.offline)
            logging.getLogger("apex").info("Dashboard http://%s:%s ; shadow mode only",settings.host,settings.port)
            uvicorn.run(create_app(settings),host=settings.host,port=settings.port,log_level=args.log_level,workers=1)
        elif args.command == "doctor":
            settings = load_settings(args.config)
            versions = {}
            for name in ("fastapi","uvicorn","httpx","websockets","pydantic"):
                try: versions[name] = importlib.metadata.version(name)
                except importlib.metadata.PackageNotFoundError: versions[name] = "NOT_INSTALLED"
            output({"version":__version__,"python":platform.python_version(),"dependencies":versions,
                "mode":settings.mode,"bind":f"{settings.host}:{settings.port}",
                "configured_markets":len(settings.binance_symbols if settings.enable_binance else [])+len(settings.delta_symbols if settings.enable_delta else []),
                "paid_services_required":False,"api_key_required":False,"network_checked":False})
            if "NOT_INSTALLED" in versions.values(): return 1
        elif args.command == "feed-check":
            report = asyncio.run(feed_check(load_settings(args.config),args.seconds))
            output(report)
            if not report["venues"] or any(not v["live_market_frames_observed"] for v in report["venues"].values()): return 2
        elif args.command == "discover":
            result = asyncio.run(discover(args.venue))
            output(result)
            if any("error" in value for value in result["venues"].values()): return 2
        else:
            from .research import HORIZONS_MS, ResearchLab, import_candles_csv
            from .storage import EventStore
            path = args.database if args.command == "import-candles" else existing_database(args.database)
            with EventStore(path) as store:
                if args.command == "database-status": output(store.stats())
                elif args.command == "research-quality":
                    result = ResearchLab(store).quality_report(); output(result)
                    if not result["event_reconstruction_allowed"]: return 2
                elif args.command == "import-candles":
                    output(import_candles_csv(store,args.csv,venue=args.venue,symbol=args.symbol,interval_ms=args.interval_ms,source_url=args.source_url))
                elif args.command == "reconstruct":
                    output(ResearchLab(store).reconstruct(HORIZONS_MS[args.horizon],venue=args.venue,symbol=args.symbol,persist=args.persist))
                elif args.command == "forensics": output(ResearchLab(store).forensics(HORIZONS_MS[args.horizon]))
                elif args.command == "replay":
                    if not 1 <= args.limit <= 100000: raise ValueError("Replay limit must be between 1 and 100000")
                    if (args.start_ms is not None and args.start_ms <= 0) or (args.as_of_ms is not None and args.as_of_ms <= 0): raise ValueError("Replay timestamps must be positive UTC milliseconds")
                    for event in store.replay(venue=args.venue,symbol=args.symbol,kind=args.kind,start_ms=args.start_ms,as_of_ms=args.as_of_ms,limit=args.limit):
                        print(json.dumps(event.as_dict(),allow_nan=False))
                elif args.command == "prune":
                    removed = store.prune(args.before_received_ms,args.limit)
                    store.checkpoint()
                    output({"removed_raw_events":removed,"automatic_deletion":False,"note":"Referenced evidence retained; archive remaining data before further pruning"})
        return 0
    except (ValueError,FileNotFoundError,RuntimeError,ImportError) as exc:
        print(json.dumps({"error":type(exc).__name__,"message":str(exc)}),file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
