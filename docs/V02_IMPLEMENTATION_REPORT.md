# ANTITRADE Free v0.2.0 — implementation and verification report

**Prepared: 27 December 2026 (India time).**

Version 0.2 extends the working free ANTITRADE application with real indicator
calculations, independent multi-timeframe context, expiring liquidity hypotheses,
persistent CEX/DEX discovery and a governed strategy laboratory. It preserves
the original event journal, seven-stage lifecycle, public collectors and spot
paper portfolio. No paid API, model subscription, cloud database or API key was
added. No real historical strategy search or predictive training was run.

Repository: https://github.com/pramodganiga12-tech/ANTITRADE

Review: https://github.com/pramodganiga12-tech/ANTITRADE/pull/1

The release continues the existing `codex/free-intelligence-v0.1` development
branch and draft PR. The branch name is retained for continuity; the application
and package version are 0.2.0. Main remains a separate review/merge decision.

## 1. Delivered features

| Addition | Working behavior | Practical qualification |
| --- | --- | --- |
| Indicator registry | 24 implemented families, trusted callable registration, parameter validation, explicit warm-up and finite outputs | Registration is extensible; no fabricated values when data is insufficient |
| Eight-timeframe desk | 1m, 5m, 15m, 1h, 4h, daily, weekly and monthly closed-bar context | Horizons remain independent and conflicting directions are visible |
| Native history for display | Public Binance native-interval seed, actual receipt time, UTC calendar checks and targeted stale-horizon refresh | Display imports cannot become live research or paper evidence |
| Liquidity radar | Eight expiring hypotheses with facts, inference, missing fields and source IDs | Snapshot-based hypotheses are uncalibrated and cannot identify hidden orders or owners |
| Persistent market scanner | Binance/Delta listings plus GeckoTerminal new/trending pool observations, searchable pages and provider cursors | Observed provider coverage is explicit; it is not every token on every chain |
| Fair stream allocation | Configured/paper-position pins, eligible fresh metadata, least recently allocated rotation and reconnect warm-up | Optional rotation is off by default; allocation does not prove successful delivery |
| Strategy registry | 18 family definitions, deterministic combinations/mutation, lineage and durable pending hypotheses | Nine OHLCV families are available; eight condition adapters need missing causal data; ML is catalogue-only |
| Strategy evaluation | Real-data gate, chronological splits, receipt-aware entries, modeled costs, capacity proxy, trial memory and single-use holdout | Execution is a long-only candle-reference simulation; no real dataset was searched |
| Shadow governance | Frozen validation artifacts, prospective intents/outcomes, champion/challenger checks, monitoring/retirement and rollback | A historical score alone cannot promote a strategy; approval is shadow-only |
| Expanded dashboard | Scanner, timeframe matrix, liquidity radar, laboratory tabs, indicator registry, experiment/version/audit views | Existing market watch, feeds, evidence journal, paper account and quality gate remain |
| Audit retention | Research sidecar references join legacy protected evidence during CLI pruning | Active/unrecovered research runs block pruning; explicit backups and stopped collection remain required |
| Resource controls | Shared disk ceiling for all databases, bounded active markets/bar windows, configurable scan/work/page budgets | No arbitrary lifetime catalogue or trial-count ceiling; host capacity remains finite |

### Indicator families

SMA, EMA, WMA, RSI, MACD, ATR, ADX, Bollinger bands, Keltner channels, Supertrend,
Ichimoku, Stochastic, OBV, MFI, rolling VWAP, anchored VWAP, realized volatility,
z-score, rate of change, approximate volume profile, causal structure/gaps,
relative volume, Donchian channels and Chaikin money flow.

Formula conventions and limitations are documented in `docs/INDICATORS.md`.
Volume profile from OHLCV is explicitly an approximation; it is not exchange
volume-at-price. Anchored VWAP requires an explicit valid anchor. Wilder/EMA
seeds and displaced Ichimoku interpretation are documented. Missing warm-up,
invalid inputs or faulty extension output produce unavailable/invalid results.

### Independent timeframes and historical availability

The technical engine accepts only closed observations, uses Monday-based UTC
weeks and actual calendar months, and rejects incomplete or contradictory
intervals. Missing minute groups are never interpolated. Late receipts cannot
retroactively manufacture a complete aggregate. Stale horizons retain labeled
historical measurements while current direction becomes unavailable.

Initial public history is stored as `history_candle` with `source=import` and its
actual collection time. It provides present technical context; it does not assert
that a historical observer possessed those values at the original close. The
live research gate scans normal `candle` events. The runtime routes display
imports only to the technical engine, so they cannot create legacy lifecycle
signals, paper entries, live feed health or prospective research credit.

Binance spot has the implemented native history adapter. Delta's current stream
provides trade/book/derivative observations but no native candle history in this
release; its technical horizons correctly remain unavailable.

### Liquidity hypotheses

The independent overlay supports pre-accumulation watch, absorption-like
persistence, same-price bid replenishment, liquidity deterioration, bounded
liquidity redistribution, relatively large executed prints, supply-pressure
watch and verified same-instrument OI/price divergence.

Replenishment requires selling, observed depletion and later recovery at the same
price. Unchanged snapshots, wrong-side trades and disappearance outside the
visible book boundary cannot establish that inference. Funding keeps its native
unverified unit status. Deltas are not mixed across venues or quote currencies.

Hypotheses expire, age and invalidate. Exact contributing IDs are retained in
alerts; snapshot ID previews disclose truncation. Displayed probabilities remain
null. Overlay alerts share the evidence journal but never call the original
paper-entry callback. The original seven lifecycle states remain unchanged.

### Discovery and token risk facts

The catalogue retains first/last observations and source records independently
of the active stream budget. Complete authoritative CEX refreshes can retire
missing listings within their scope. Partial responses cannot retire unrelated
markets, reparent authoritative membership or resurrect removed listings. Old
responses cannot overwrite newer metadata.

GeckoTerminal observations include pool/network/DEX identity, addresses when
supplied, reported reserves/volume, transaction counts and pool creation time.
Identity contradictions are rejected. First seen is not listing time; pool
creation is not token creation. Transaction counts are not unique wallet counts.
Thin liquidity, high turnover and new-pool flags are transparent research filters,
not proof of safety or manipulation. Holder concentration, unique buyers,
mint/freeze authority, LP locks and honeypot status remain null.

The free provider's ten-page new/trending limits are explicit. The adapter keeps
cursors and all observed records while conservatively pacing requests and
respecting cooldowns. This is bounded provider coverage, not exhaustive global
or historical universe reconstruction. See `docs/DISCOVERY.md`.

## 2. Research execution and promotion

The production cycle requires an explicit configuration opt-in and a fresh
validation of the real event database before loading a dataset or evaluating
candidates. The base gate requires at least seven continuous days of valid live
closed candles and complete scanning. Archive-only data, synthetic contamination,
invalid/conflicting candles and missing intervals cannot pass. Downloaded display
history cannot qualify. The scan work budget is configurable and fails closed
when exhausted; it never silently truncates and passes.

Hypothesis generation can run without data, but only writes experimental
definitions and queue entries. It does not produce scores or count as a trial.
All started actual trials, including failed or interrupted attempts, contribute
to selection accounting. Dataset identity includes exact OHLCV, instrument,
source, event IDs, market timestamps and receipt timestamps.

The evaluator freezes chronological 60/20/20 development, validation and final
holdout partitions. Features use closed prefixes. A delayed signal cannot execute
at an already-past opening price. Purging uses actual outcome availability plus
embargo. Only the validation-selected candidate opens the final holdout; an
atomic reservation prevents overlapping holdout reuse after failure or restart.

Costs include fees and adverse slippage on both sides. Capacity uses previously
observed candle volume, not future entry volume. Wealth and order allocation
compound consistently. Maximum drawdown includes observed candle-close liquidation
marks within held positions, not only final trade outcomes. These remain candle
references, not verified exchange fills, intrabar path reconstruction or L2 capacity.

The implemented statistical screen uses an exact one-sided sign test with the
independent-sign assumption disclosed, lifetime Bonferroni correction, summable
trial-ordinal alpha spending and additional spending across prospective looks.
It is not DSR or a calibrated forecast. Nonoverlapping trades do not establish
independent signs in financial data; robustness still needs real study.

A computed artifact is bound to its trial, data manifest, policies and costs.
Prospective intents are registered before the planned entry open, and later
live receipts supply the whole observed path. Model sizing, participation and
costs stay frozen after configuration changes. Observation and account updates
commit atomically, including duplicate/interrupted-checkpoint recovery.

Promotion requires sufficient prospective observations and frozen risk checks.
Replacing an existing champion also requires a significant paired improvement
on identical prospective windows. Re-reading an unchanged sample does not create
a new statistical look. Deteriorating models retire and their descendants return
to experimental validation; rollback keeps an immutable audit.

The default research pipeline supplies OHLCV only. Order-flow, liquidity,
derivative, wallet, social, cross-market and special-event histories remain
capability requirements, not invented inputs. No fitted ML model or calibrated
prediction exists. See `docs/STRATEGY_LAB.md` for exact rules and limitations.

## 3. Verified results

### Software and interface checks

| Check | Observed result |
| --- | --- |
| Original v0.1 baseline before changes | 143 Python tests passed |
| Final complete Python suite | **313 tests passed**, 6.450 seconds in this environment |
| Dashboard interaction checks | **19 passed, 0 failed** |
| Real local HTTP snapshot rendered by dashboard test | Passed |
| JavaScript syntax / Python compilation | Passed |
| Whitespace/error diff check | Passed |
| Configuration/dependency doctor | v0.2.0, localhost, four default markets, no API key or paid service required |

The Python suite covers actual arithmetic, calendar boundaries, receipt-time
causality, import isolation, catalogue persistence, rotation races, missing-risk
semantics, research gates, cost/path accounting, holdout reuse, frozen assumptions,
statistical-look correction, retention protection and original functionality.
Artificial fixtures stay in isolated tests and temporary databases.

The DOM checks cover existing controls plus eight-horizon conflicts, evidence
inspection, radar expiry, scanner pagination, explicit unknown token risk,
laboratory views and escaped hostile strings. They use jsdom and a dialog shim.
**No native-browser screenshot, layout inspection or native focus/top-layer
validation was completed.** The interaction checks do not imply that visual gate.

Detailed evidence: `docs/test_results.txt`, `docs/ui_validation.json`.

### Actual public-service smoke

A 75-second live runtime smoke used public endpoints, a temporary local database,
a single DEX request budget and no automatic rotation or autonomous research.

| Observation | Result |
| --- | --- |
| Runtime health | No fatal pipeline error |
| Binance | Live, 437 market events at the snapshot |
| Delta India | Live, 374 market events at the snapshot |
| Accepted pipeline events | 4,402 |
| Queue / backpressure at snapshot | 0 queued; 0 backpressure events |
| Tested API views | All nine returned HTTP 200 |
| Persistent discovery records | 1,659 total: 1,389 Binance, 250 Delta, 20 DEX pools |
| BTC/USDT technical context | All eight horizons ready |
| ETH/USDT technical context | All eight horizons ready |
| Historical native seed | Completed with no reported error |
| Delta technical horizons | Unavailable, correctly reflecting absent native candle support |
| Strategy trials / training | 0 trials; no predictive training |

The tested views were status, snapshot, technical, indicators, liquidity, scanner,
discovery, strategies and experiments. The live journal was deleted after the
check; only aggregate diagnostics remain in the release. These counts describe
a short connectivity/correctness observation, not sustained uptime, total market
coverage, accuracy, profitability or future behavior. Evidence is saved in
`docs/advanced_smoke_validation.json`.

An additional small indicator transport check fetched sixteen actual closed
BTCUSDT candles across the eight native intervals with nine public requests and
zero errors. The forming December monthly candle was excluded. It wrote no
database and ran no strategy search.

### Independent review corrections

Independent review found and closed concrete issues before release:

- Reconnects now reset retained markets as well as removed ones, preventing stale
  warmed evidence from surviving a fresh socket sequence tracker.
- Rotation rechecks paper protection after draining, so a newly created position
  cannot be dropped by an earlier proposal.
- Delta-only rotation preserves Binance historical display work.
- Partial discovery no longer overwrites authoritative scope membership.
- Contradictory pool identities and fractional transaction counts are rejected
  or retained as unavailable.
- Prospective promotion now includes drawdown inside a held position.
- Prospective sizing, participation and costs use frozen trial assumptions and
  the same compounded allocation policy.
- Sequential own/paired prospective reviews spend additional alpha; duplicate
  reads and callbacks do not duplicate evidence or compound account value.
- Explicit pruning protects source IDs in the research sidecar under a writer
  guard and blocks active/unrecovered research runs.

## 4. Defaults and operating controls

The default application still monitors BTC/ETH spot on Binance and BTC/ETH
perpetuals on Delta. Active capacity is eight instruments across enabled venues.
Advanced intelligence, native display history and public discovery are enabled.
Automatic subscription rotation and autonomous historical research are disabled.

| Control | Default |
| --- | --- |
| Retained technical bars per series | 240 |
| Discovery cycle pause | 300 seconds |
| DEX requests per cycle | 6, with thirteen-second minimum pacing |
| Rotation dwell | 900 seconds, if enabled |
| Research cycle interval | 900 seconds, if enabled |
| Trial work per research cycle | 4 |
| Evaluation bar work budget | 20,000 |
| Candle-validation work budget | 100,000 |
| Minimum historical trades per validation segment | 30 |
| Minimum prospective observations | 100 |
| Combined database ceiling | 2,048 MiB |
| Minimum free disk | 512 MiB |

Budgets limit work and active state, not lifetime catalogue/history counts.
Collection halts visibly at resource limits. The event journal, discovery and
research databases plus WAL/SHM all count toward the combined ceiling. There is
no silent deletion. Tick data can fill the default budget before seven days;
capacity and archival planning remain necessary for a real study.

## 5. Start and inspect the release

From the extracted project directory:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m apex_intel init-config
python -m apex_intel serve --config config.json
```

Open http://127.0.0.1:8765. On Windows PowerShell, use
`.venv\Scripts\Activate.ps1` instead of the `source` command. Existing
configurations do not need to be overwritten; new settings have defaults.
`init-config` deliberately refuses an existing output file.

Useful commands:

```bash
python -m apex_intel doctor --config config.json
python -m apex_intel scanner --config config.json --venue geckoterminal
python -m apex_intel market-schedule --config config.json
python -m apex_intel strategies --config config.json
python -m apex_intel hypothesize --config config.json --count 4
python -m apex_intel experiments --config config.json
python -m apex_intel research-quality --database data/apex.sqlite3
```

`hypothesize` registers definitions only. Do not run `research-cycle` on a real
history until that real database is available and validated. Its production gate
and explicit opt-in remain mandatory. Server `--offline` disables all external
feeds, history/discovery requests, rotation and autonomous research.

No Node, Docker, database service, GPU or model download is required for the app.
The 19 DOM checks use a development-only jsdom installation. No new runtime
Python dependency was added. Host electricity, internet, hardware and disk remain
ordinary user costs; no continuous host was deployed by this task.

## 6. Explicit unfinished scope

This release does not claim exhaustive all-exchange/all-chain coverage, native
Delta candle history, incremental full-depth order books, historical depth
heatmaps, verified cancellations/hidden orders, attributed whale wallets,
contract safety verification or reliable unique-wallet counts.

It does not provide DSR, fitted ML, autonomous ML retraining, calibrated forecasts,
a production trading edge, real orders, leverage, short-sale/funding simulation,
queue-position fills or measured intrabar execution. The production cycle uses
one purged development/validation split plus a holdout. A general existing
walk-forward utility remains available, but repeated walk-forward training and
cross-asset/regime challenges are not automatically executed.

Native-browser layout validation, multi-day live reliability, target-host
throughput, crash-recovery drills and a real historical research study remain
future work. These omissions are visible in the code, registry, UI and roadmap.
The free infrastructure and data-integrity boundaries remain intact.

## 7. Primary implementation references

- Binance official public market-data APIs: https://github.com/binance/binance-spot-api-docs
- Binance public-only endpoints: https://github.com/binance/binance-spot-api-docs/blob/master/faqs/market_data_only.md
- Delta India official API documentation: https://docs.delta.exchange/
- GeckoTerminal public API: https://api.geckoterminal.com/docs/index.html
- GeckoTerminal OpenAPI: https://api.geckoterminal.com/docs/v2/swagger.json

Source, tests, configuration and documentation are included in the release ZIP.
No API keys, real account credentials, local virtual environment, test-only npm
installation or retained market database are included.
