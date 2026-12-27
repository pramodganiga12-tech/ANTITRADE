# Version 0.2 integration contract

Existing normalized MarketEvent, EventStore and seven-stage lifecycle remain
compatible. New intelligence is an evidence overlay; no real order API exists.

The runtime integrates the technical and liquidity engines with the existing
single-writer event pipeline. Discovery and experiments use independent SQLite
sidecars. Public HTTP routes are read-only; mutations are local CLI operations.

## Configuration defaults

enable_advanced_intelligence=True; enable_history_seed=True;
indicator_bars=240; enable_discovery=True; enable_dex_discovery=True;
discovery_interval_seconds=300; discovery_request_budget=6;
discovery_page_size=100; auto_rotate_symbols=False;
rotation_interval_seconds=900;
enable_autonomous_research=False; research_interval_seconds=900;
research_trials_per_cycle=4; research_bar_budget=20000;
research_validation_bar_budget=100000;
research_min_trades=30; research_min_paper_observations=100;
liquidity_window_seconds=60; liquidity_alert_cooldown_seconds=120.

These are compute/rate/evidence budgets, not permanent catalogue limits.
Configured native symbols and current paper positions/entry intents are pinned.
Registries, hypotheses, universe records and experiments are paginated without
fixed lifetime count ceilings. Provider limitations must remain visible.

## Interfaces

IndicatorRegistry: register(...) trusted in-process callable, list_specs(),
compute(name, closed_bars, **params) returns structured ready/unavailable result,
no arbitrary eval/import of untrusted code. Export DEFAULT_REGISTRY.

MultiTimeframeEngine(settings, registry=None).on_event(MarketEvent)->None;
.snapshot(now_ms)->list[dict] with venue,symbol,timeframes, conflict summary.
Independent intervals: 1m,5m,15m,1h,4h,1d,1w,1M. Calendar-aware UTC weekly/monthly
boundaries. Closed bars only; no fabricated empty bars or silently partial groups.
Unknown horizons are unavailable. Bounded rolling bars per market, and explicit
forget(venue,symbol) for subscription rotation. Snapshot is display/research only.

Historical market bars used for current technical display have kind
`history_candle`, source=`import`, actual receipt time and source provenance.
They are journaled but NEVER sent to live signal/paper engines or used to pretend
historical real-time availability. Existing ResearchLab uses kind=`candle` only.
feeds/history.py exposes async seed_binance_timeframes(settings,emit,stop), using
existing PublicHTTP and documented public /api/v3/klines. Fetch only configured
Binance symbols and closed native intervals, respecting pacing. No backtest here.

LiquidityEngine(settings).on_event(event)->list[dict] alert transitions;
.snapshot(now_ms)->list[dict]; .forget(venue,symbol).
Alerts follow existing id,created_ts_ms,venue,symbol,state,previous_state,evidence,
evidence_event_ids,metrics,quality,probability=None fields and add
channel=`liquidity`, hypothesis=True, expires_ts_ms. Preserve the existing
seven-state engine. Unknown cancellation/iceberg/holder facts remain unknown;
bounded snapshots support qualified inference only. Use observed trades/books;
no paid API, false whale identities or fabricated on-chain measurements.

StrategyRegistry and lazy hypothesis combinations are pure, deterministic,
trusted-data structures with serializable lineage. No hard-coded lifetime limit.
ExperimentStore(path) uses a separate SQLite database adjacent to the event DB,
with its own schema/version namespace and atomic immutable audit/history.
`ExperimentStore(':memory:')` supports isolated tests. Runtime calls stay on their
owning thread; opted-in background research opens its own connections. Offline
mode starts no autonomous worker.
StrategyLab(event_store, experiment_store, settings).status()->dict;
.cycle()->dict (bounded work; require validated real data before any historical
search); .catalog(limit,offset)->paginated dict; .list_experiments(limit,offset).
Pure backtest and evaluation functions can be
tested on clearly marked synthetic fixtures. Production entry never overrides
the real-data gate. No historical search is run during development. Hypothesis
generation with no dataset is allowed and never counts as a successful trial.

Promotion concerns approved shadow research only. It requires documented unseen
chronological evidence and prospective paper observations, not a high backtest
score. Missing evidence blocks promotion. Retain failures, lineage, champion/
challenger, retirement and rollback audits. Model probabilities remain null unless
a specific calibration procedure has actual out-of-sample support.
