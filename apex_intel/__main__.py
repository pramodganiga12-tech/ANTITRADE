"""Local commands. Research execution is explicit and protected by its data gate."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from contextlib import ExitStack
from dataclasses import asdict, replace
import importlib.metadata
import json
import logging
from pathlib import Path
import platform
import sys

from . import __version__
from .config import load_settings
from .models import EVENT_KINDS, Settings, VENUES, now_ms


def output(value: object) -> None:
    print(json.dumps(value, indent=2, sort_keys=True, allow_nan=False))


def existing_database(path: str) -> str:
    if not Path(path).is_file():
        raise ValueError("Database does not exist. Start collection or explicitly import a dataset first.")
    return path


async def feed_check(settings: Settings, seconds: int) -> dict:
    from .feeds import collector_classes
    from .orderbook import OrderBookEngine
    stop = asyncio.Event()
    books = OrderBookEngine(settings)
    counts: dict[str, Counter] = {v: Counter() for v in VENUES}
    errors: dict[str, list] = {v: [] for v in VENUES}
    collectors = [(name, cls(settings)) for name, cls in collector_classes().items() if getattr(settings, f"enable_{name}")]
    instances = dict(collectors)
    async def emit(event):
        counts[event.venue][event.kind] += 1
        if event.kind == "quality" and event.payload.get("severity") != "info":
            errors[event.venue].append(event.payload)
            del errors[event.venue][:-10]
        for derived in books.on_event(event):
            counts[event.venue]["reconstructed_book" if derived.kind == "book" else "reconstruction_fault"] += 1
            if derived.kind == "quality":
                errors[event.venue].append(derived.payload)
                del errors[event.venue][:-10]
                collector = instances.get(event.venue)
                if collector and hasattr(collector, "request_resync"):
                    collector.request_resync(event.symbol)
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
    return {"duration_seconds":seconds,"stored_market_data":False,"orderbooks":books.snapshot(now_ms()),"venues":{
        name:{"observed_counts":dict(counts[name]), "errors":errors[name],"collector":c.status,
              "live_market_frames_observed":sum(counts[name][k] for k in ("trade","book","ticker","candle","book_snapshot","book_delta")) > 0}
        for name,c in collectors}}


async def discover(venue: str) -> dict:
    from .feeds import discovery_functions
    functions = discovery_functions()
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
    universe.add_argument("--venue",choices=[*VENUES,"all"],default="all")
    for name, help_text in (("scanner", "Read the persistent CEX/DEX discovery catalogue"),
                            ("scan-markets", "Collect one bounded public discovery cycle"),
                            ("market-schedule", "Preview a fair active-stream allocation")):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--config", type=Path)
        p.add_argument("--database", default=None)
        if name == "scanner":
            p.add_argument("--venue")
            p.add_argument("--query", default="")
            p.add_argument("--limit", type=int, default=None)
            p.add_argument("--offset", type=int, default=0)
    for name, help_text in (("strategies", "List extensible strategy families and registered hypotheses"),
                            ("hypothesize", "Persist budgeted hypotheses without evaluating history"),
                            ("strategy-status", "Read research governance and lifecycle counts"),
                            ("experiments", "Read experiment history, versions and audit records"),
                            ("research-cycle", "Run an opted-in research cycle only after the real-data gate passes"),
                            ("promote", "Review prospective evidence and request shadow-champion promotion"),
                            ("retire", "Retire a shadow model version with an audit reason"),
                            ("rollback", "Restore an eligible previously validated shadow champion")):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--config", type=Path)
        p.add_argument("--database", default=None)
        if name in {"strategies", "experiments"}:
            p.add_argument("--limit", type=int, default=100)
            p.add_argument("--offset", type=int, default=0)
        if name == "hypothesize":
            p.add_argument("--count", type=int, default=4)
        if name in {"promote", "retire", "rollback"}:
            p.add_argument("version_id")
        if name in {"retire", "rollback"}:
            p.add_argument("--reason", required=True)
    status = sub.add_parser("database-status",help="Inspect counts and coverage in an existing database")
    status.add_argument("--database",default="data/apex.sqlite3")
    quality = sub.add_parser("research-quality",help="Validate a real dataset; never train or search strategies")
    quality.add_argument("--database",default="data/apex.sqlite3")
    quality.add_argument("--scan-budget",type=int,default=100000,help="Positive candle-validation work budget; partial scans always fail closed")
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
    replay.add_argument("--kind",choices=sorted(EVENT_KINDS))
    replay.add_argument("--as-of-ms",type=int)
    replay.add_argument("--start-ms",type=int)
    replay.add_argument("--limit",type=int,default=1000)
    for name in ("liquidity-replay", "liquidity-heatmap"):
        p = sub.add_parser(name, help="Read recorded L2/trade evidence with an isolated, bounded reconstruction engine")
        p.add_argument("--config", type=Path)
        p.add_argument("--database", default=None)
        p.add_argument("--venue", required=True)
        p.add_argument("--symbol", required=True)
        p.add_argument("--start-ms", type=int, required=True, help="Original receipt window start in UTC milliseconds")
        p.add_argument("--end-ms", type=int, required=True)
        p.add_argument("--as-of-ms", type=int)
        p.add_argument("--source", choices=["live", "import", "fixture"], default="live")
        p.add_argument("--time-budget-seconds", type=float, default=5.0,
                       help="Cooperative reconstruction deadline (0..3600 seconds, exclusive of zero); dashboard stays at 5")
        p.add_argument("--work-budget", type=int, default=50_000_000,
                       help="Positive depth-weighted replay work budget, at most 1e12 units")
        p.add_argument("--byte-budget", type=int, default=33_554_432,
                       help="Cumulative raw payload bytes to read; positive and at most 1 GiB")
        if name == "liquidity-replay":
            p.add_argument("--limit", type=int, default=100)
            p.add_argument("--cursor")
        else:
            p.add_argument("--columns", type=int, default=60)
            p.add_argument("--levels", type=int, default=30)
    for name, help_text in (("memory", "Read permanent opportunity records; does not run research"),
                           ("memory-queue", "Read explicit forensic work queue"),
                           ("opportunity-catalogue", "Validate real candle data, label actual outcomes and enqueue bounded forensic work"),
                           ("opportunity-enqueue", "Queue a previously persisted real outcome label"),
                           ("opportunity-reconstruct", "Reconstruct an observed outcome and append its forensic evidence"),
                           ("opportunity-process", "Process a bounded number of queued forensic jobs after validating real data"),
                           ("opportunity-recover", "Explicitly recover a crashed forensic job with an audit reason")):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--config", type=Path)
        p.add_argument("--database", default=None)
        if name in {"memory", "memory-queue", "opportunity-catalogue", "opportunity-process"}:
            p.add_argument("--limit", type=int, default=1 if name == "opportunity-process" else 50)
        if name in {"memory", "memory-queue"}:
            p.add_argument("--offset", type=int, default=0)
        if name in {"memory", "opportunity-catalogue"}:
            p.add_argument("--venue")
            p.add_argument("--symbol")
        if name == "memory":
            p.add_argument("--event-family")
            p.add_argument("--outcome")
            p.add_argument("--regime")
            p.add_argument("--id", help="Read one full opportunity report")
        if name == "memory-queue":
            p.add_argument("--status", choices=["queued", "running", "completed", "blocked", "failed"])
        if name == "opportunity-catalogue":
            p.add_argument("--horizon", choices=["1h", "4h", "24h", "7d"], default="24h")
        if name in {"opportunity-enqueue", "opportunity-reconstruct", "opportunity-recover"}:
            p.add_argument("label_id")
        if name == "opportunity-reconstruct":
            p.add_argument("--as-of-ms", type=int)
        if name == "opportunity-recover":
            p.add_argument("--reason", required=True)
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
                "configured_markets":sum(len(getattr(settings, v + "_symbols")) for v in VENUES if getattr(settings, "enable_" + v)),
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
        elif args.command in {"scanner", "scan-markets", "market-schedule"}:
            from .discovery import DiscoveryStore, sidecar_path
            from .storage import EventStore
            settings = load_settings(args.config)
            if args.database:
                settings = replace(settings, database_path=args.database)
            with DiscoveryStore(sidecar_path(settings.database_path, "discovery")) as catalogue:
                if args.command == "scanner":
                    output(catalogue.page(venue=args.venue, query=args.query, limit=args.limit if args.limit is not None else settings.discovery_page_size, offset=args.offset))
                elif args.command == "market-schedule":
                    enabled = [v for v in VENUES if getattr(settings, "enable_" + v)]
                    output(catalogue.schedule(settings.max_symbols, {v: getattr(settings, v + "_symbols") for v in enabled}, enabled))
                else:
                    from .discovery_service import DiscoveryService
                    with EventStore(settings.database_path) as journal:
                        async def record(event):
                            if journal.append(event):
                                catalogue.on_event(event)
                        async def scan():
                            return await DiscoveryService(settings, catalogue, record, asyncio.Event()).cycle()
                        output(asyncio.run(scan()))
        elif args.command in {"strategies", "hypothesize", "strategy-status", "experiments", "research-cycle", "promote", "retire", "rollback"}:
            from .discovery import sidecar_path
            from .experiment_store import ExperimentStore
            from .strategy_lab import StrategyLab
            from .storage import EventStore
            settings = load_settings(args.config)
            if args.database:
                settings = replace(settings, database_path=args.database)
            # Listing/proposing can initialize an empty lab. Historical execution
            # cannot: the real observed database and gate must already exist.
            if args.command == "research-cycle":
                existing_database(settings.database_path)
            with EventStore(settings.database_path) as journal:
                experiments = ExperimentStore(sidecar_path(settings.database_path, "research"))
                try:
                    lab = StrategyLab(journal, experiments, settings)
                    if args.command == "strategies": output(lab.catalog(limit=args.limit, offset=args.offset))
                    elif args.command == "hypothesize": output({"items": lab.propose(limit=args.count), "historical_search_executed": False})
                    elif args.command == "strategy-status": output(lab.status())
                    elif args.command == "experiments": output({"items": lab.list_experiments(limit=args.limit, offset=args.offset), "versions": experiments.list_versions(limit=args.limit, offset=args.offset), "audit": experiments.list_audit(limit=args.limit, offset=args.offset)})
                    elif args.command == "research-cycle": output(lab.cycle())
                    elif args.command == "promote": output(lab.promote(args.version_id))
                    elif args.command == "retire": output(lab.retire(args.version_id, args.reason))
                    elif args.command == "rollback": output(lab.rollback(args.version_id, args.reason))
                finally:
                    experiments.close()
        elif args.command in {"liquidity-replay", "liquidity-heatmap", "memory", "memory-queue",
                              "opportunity-catalogue", "opportunity-enqueue", "opportunity-reconstruct",
                              "opportunity-process", "opportunity-recover"}:
            from .discovery import sidecar_path
            from .opportunity_memory import OpportunityMemory
            from .opportunity_forensics import OpportunityForensics
            from .replay import MarketReplay
            from .research import HORIZONS_MS
            from .storage import EventStore
            settings = load_settings(args.config)
            if args.database:
                settings = replace(settings, database_path=args.database)
            with EventStore(existing_database(settings.database_path)) as journal:
                if args.command.startswith("liquidity-"):
                    reader = MarketReplay(journal, settings, work_budget=args.work_budget,
                                          time_budget_seconds=args.time_budget_seconds, byte_budget=args.byte_budget)
                    arguments = dict(venue=args.venue, symbol=args.symbol, start_ms=args.start_ms,
                                     end_ms=args.end_ms, as_of_ms=args.as_of_ms, source=args.source)
                    with journal._read_snapshot():
                        result = reader.timeline(**arguments, limit=args.limit, cursor=args.cursor) if args.command == "liquidity-replay" else reader.heatmap(**arguments, columns=args.columns, levels=args.levels)
                    output(result)
                else:
                    with OpportunityMemory(sidecar_path(settings.database_path, "opportunities")) as memory:
                        if args.command == "memory":
                            output(memory.detail(args.id) if args.id else memory.page(limit=args.limit, offset=args.offset,
                                venue=args.venue, symbol=args.symbol, event_family=args.event_family, outcome=args.outcome, regime=args.regime))
                        elif args.command == "memory-queue":
                            output(memory.queue(limit=args.limit, offset=args.offset, status=args.status))
                        elif args.command == "opportunity-recover":
                            output(memory.recover_job(args.label_id, reason=args.reason))
                        else:
                            from .experiment_store import ExperimentStore
                            with ExperimentStore(sidecar_path(settings.database_path, "research")) as experiments:
                                forensic = OpportunityForensics(journal, memory, settings, experiments=experiments)
                                if args.command == "opportunity-catalogue":
                                    output(forensic.catalogue(HORIZONS_MS[args.horizon], venue=args.venue, symbol=args.symbol, limit=args.limit))
                                elif args.command == "opportunity-enqueue":
                                    output(forensic.enqueue(args.label_id))
                                elif args.command == "opportunity-reconstruct":
                                    output(forensic.reconstruct(args.label_id, as_of_ms=args.as_of_ms))
                                elif args.command == "opportunity-process":
                                    output(forensic.process_queue(limit=args.limit))
        else:
            from .research import HORIZONS_MS, ResearchLab, import_candles_csv
            from .storage import EventStore
            path = args.database if args.command == "import-candles" else existing_database(args.database)
            with EventStore(path) as store:
                if args.command == "database-status": output(store.stats())
                elif args.command == "research-quality":
                    result = ResearchLab(store,max_candles=args.scan_budget).quality_report(); output(result)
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
                    from .discovery import sidecar_path
                    research_path = sidecar_path(args.database, "research")
                    memory_path = sidecar_path(args.database, "opportunities")
                    with ExitStack() as guards:
                        protected = set()
                        if Path(research_path).is_file():
                            from .experiment_store import ExperimentStore
                            experiments = guards.enter_context(ExperimentStore(research_path))
                            protected.update(guards.enter_context(experiments.retention_guard()))
                        if Path(memory_path).is_file():
                            from .opportunity_memory import OpportunityMemory
                            memory = guards.enter_context(OpportunityMemory(memory_path))
                            protected.update(guards.enter_context(memory.retention_guard()))
                        removed = store.prune(args.before_received_ms,args.limit,extra_protected_ids=protected)
                    store.checkpoint()
                    output({"removed_raw_events":removed,"automatic_deletion":False,"note":"Referenced evidence retained; archive remaining data before further pruning"})
        return 0
    except (ValueError,FileNotFoundError,RuntimeError,ImportError,KeyError) as exc:
        print(json.dumps({"error":type(exc).__name__,"message":str(exc)}),file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
