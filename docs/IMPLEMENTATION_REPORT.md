# Apex Free Intelligence — v0.1 implementation report

**Prepared: 27 December 2026, Asia/Kolkata**

## Outcome

A working first release has been built for ANTITRADE. It connects to free public
Binance Spot and Delta India feeds, stores normalized observations, applies an
auditable evidence lifecycle, simulates conservative spot execution, and exposes
a local dashboard. Its research laboratory implements event reconstruction and
causal validation primitives with a real-data gate.

This is an implemented and tested baseline. The complete institutional roadmap,
predictive accuracy and sustained unattended reliability are not established.
The application requires no paid market-data subscription, model API, cloud
database or trading API key. Existing computer, electricity, internet and storage
costs remain. All execution in this release is simulated.

## Repository audit

The supplied repository was `https://github.com/pramodganiga12-tech/ANTITRADE.git`.
Git successfully cloned it using the environment's trusted CA bundle. Git reported
an empty repository; there were no commits, branches with source, tests, database
or frontend to inspect. The earlier reported 79-test baseline could therefore not
be independently verified or retained as an existing implementation.

The release is prepared on the local branch `codex/free-intelligence-v0.1`.
No existing source files were overwritten. The seven lifecycle names are retained
from the supplied specification, but compatibility with an earlier local engine
cannot be certified until that code is provided. This report does not assert that
the branch has been published; delivery status is reported separately.

## Implemented capabilities

| Area | Delivered behavior |
| --- | --- |
| Public ingestion | Binance aggregate trades, top-20 depth snapshots and closed one-minute candles; Delta compact trades, top-15 depth, tickers/OI, native funding and status messages |
| Discovery | Current eligible instrument metadata from both exchanges; explicit configured subscriptions rather than automatic all-market streaming |
| Normalization | Separate venue/instrument identities, UTC market and receive times, aggressor-side classification, verified Delta contract-to-base conversion |
| Reliability | Cancellable reconnects, public-only HTTP paths, request pacing, retry cooldowns, metadata validation, duplicate checks and observable quality faults |
| Evidence | CVD, aggressive quote flow, preceding-window volume-rate comparisons, compression, spread, displayed-depth imbalance and relative trade size |
| Lifecycle | RADAR, ACCUMULATION_WATCH, PRE_BREAKOUT, BREAKOUT_CONFIRMED, MOMENTUM_EXPANSION, DISTRIBUTION_WARNING, INVALIDATED |
| Audit | Persisted transitions with exact source IDs, prior/current state, measurements, invalidation and threshold version |
| Paper account | Long spot USDT entries on a later eligible book, fees, adverse slippage, depth participation, cash/position limits, partial exits and gap stops |
| Local UI | Market filters, evidence inspector, feed health, alerts, paper balances/fills, research readiness and SSE updates |
| Research | Strict CSV import, point-in-time queries, E1–E5 labels, complete-horizon MFE/MAE, censored controls, descriptive forensics and purged chronological folds |
| Persistence | SQLite WAL schema 2, transactional counters, indexed bounds, migration from schema 1, atomic generated-output/account checkpoints and explicit evidence-preserving retention |

The default subscriptions are BTCUSDT and ETHUSDT on Binance Spot, and BTCUSD and
ETHUSD perpetuals on Delta India. Eight venue/instrument subscriptions are allowed
by default. Depth snapshots are bounded observations, not continuously rebuilt
full L2 books. Derivative observations cannot open leveraged paper positions.

## Verification evidence

### Correctness suite

**143 Python tests passed in 1.911 seconds.** The complete output is retained in
`docs/test_results.txt`. These are synthetic correctness fixtures and temporary
databases, not evidence of trading profitability.

Coverage includes protocol normalization, timestamps, duplicate/conflicting
identities, malformed quantities, sequence/gap handling, lifecycle transitions,
paper accounting, later-event fills, partial exits, restart state, data gates,
causal queries, censoring, delayed outcome availability, migration, retention,
configuration, CLI and API behavior. Python compilation and JavaScript syntax
checks also passed.

### Dashboard interactions

**14 DOM interaction checks passed; none failed.** The tests executed the actual
HTML and JavaScript in jsdom and also rendered a response from a temporary local
API. They cover empty and populated states, combined filters, keyboard inspection,
alert details, paper amounts, stale/unknown equity, pause/resume, bad SSE messages,
research gate display, text escaping and navigation. Details and reproduction
commands are in `docs/ui_validation.json` and `scripts/ui_smoke.cjs`.

Visual browser rendering, responsive layout and native dialog focus were not
verified. The installed browser launcher lacked its executable, and the browser
download was blocked. DOM checks are explicitly distinguished from browser
layout or comprehensive security testing.

### Real public-feed check

A 25-second concurrent connectivity check observed the following real messages:

| Venue | Trades | Book snapshots | Tickers | Errors | Reconnects |
| --- | ---: | ---: | ---: | ---: | ---: |
| Binance Spot | 245 | 36 | 0 | 0 | 0 |
| Delta India | 31 | 39 | 4 | 0 | 0 |

Both venues covered BTC and ETH and produced current-universe metadata. Exact
results are in `docs/feed_smoke_validation.json`. An optional SOCKS dependency
was installed normally for this environment; TLS and network controls remained
enabled.

A separate check received and validated closed one-minute BTC/USDT and ETH/USDT
candles in 18.017 seconds with no reported errors. Its results are in
`docs/candle_smoke_validation.json`.

### Full live pipeline check

A separate **30.184-second** run exercised real collectors through the journal,
evidence engine and FastAPI response. It persisted **499 events**, including
**372 trades, 114 books, 8 tickers, 3 quality/status events and 2 universe records**.
Both feeds were live at the final observation. No fatal error or backpressure
event occurred; sampled queue depth remained zero. Four markets were correctly
shown as warming up. No alerts or paper fills were manufactured.

Peak process RSS during that short cloud run was **64.82 MiB**. The temporary
database occupied approximately **1.08 MiB**. These figures describe that run,
exclude a browser, and do not predict sustained disk growth or performance on the
user's i3 machine. The temporary raw-data database was removed after verification.
Only the verification summary is included in `docs/runtime_smoke_validation.json`.

Short connectivity checks establish actual ingestion and integration; they do
not establish long-duration reliability, lead-time quality or trading outcomes.

## Material issues found and fixed

- Binance's current metadata response exceeded the initial response cap. Official
  filters now request active spot instruments without verbose permission sets.
- Real Delta books showed small cross-field timestamp skew. Original timestamps
  are preserved, measured skew is recorded and bounded by configuration.
- An unchanged snapshot sequence now refreshes observation freshness without
  consuming the same displayed liquidity twice in the paper model.
- Late received outcomes and late received anchors cannot leak into earlier
  chronological training folds.
- Retention preserves events supporting signals, paper fills and research labels.
- Overlapping archive/live candles retain their original receipts; agreeing
  intervals coalesce for research while conflicting observations block the gate.
- Runtime imports and fixtures cannot become live-looking signals or paper fills.
- Metadata alone no longer marks a feed live; delayed processing creates a
  persisted quality fault; accepted queued observations drain on clean shutdown.
- Database counts now use transactional counters and indexed boundaries, avoiding
  repeated whole-journal aggregation on the live event loop.

## Research and data availability

| Data/capability | Current status |
| --- | --- |
| Short real Binance/Delta public connectivity | VERIFIED within the checks described above |
| Real closed Binance one-minute candles | VERIFIED for the observed BTC/ETH samples |
| Long continuous prospective database | UNAVAILABLE in this delivery; must be collected |
| Historical full order books | UNAVAILABLE; never reconstructed from present books |
| Historical point-in-time universe | UNAVAILABLE; current listings are not historical membership |
| Native Delta funding percentage/fraction interpretation | UNVERIFIED; retained raw and excluded from normalized funding evidence |
| Candle event reconstruction code | TESTED; production use remains data-gated |
| Strategy discovery, training and calibrated probabilities | DISABLED / NOT IMPLEMENTED |

Production reconstruction requires at least seven days of continuous valid live
closed candles and a complete validation scan. Archive-only imports cannot
pretend to have been observed historically by this application. Queries restrict
both market time and original receipt time. Incomplete horizons are censored.
Unalerted expansion windows are descriptive; they are not validated missed
opportunities without evidence that the system was eligible to monitor them.

No historical strategy search, predictive training, DSR approval or market return
assessment was run. These restrictions are reflected in both API and dashboard.

## Operation and cost

The application uses Python, SQLite, FastAPI, Uvicorn, HTTPX, websockets and static
HTML/CSS/JavaScript. Runtime requires no Node build, database server, Docker, GPU,
model subscription or cloud service. A localhost-only bind is enforced. No live
order endpoint, credential requirement or live-mode configuration exists.

Use the README's installation commands, then open `http://127.0.0.1:8765`.
The computer and process must remain running for continuous collection. Start
with four default markets and measure actual resource use before adding more.

The default database ceiling is 2,048 MiB and free-disk floor is 512 MiB. Collection
stops visibly when a limit is reached. The retention setting is an operational
target, not automatic deletion. Sustained collection may reach the default disk
limit before the research window is complete; archive and resize the budget
explicitly based on measurements.

Paper defaults—10,000 USDT starting balance, 100 USDT entry budget, 10 bps fee,
5 bps adverse slippage and 1% displayed-depth participation—are simulation
assumptions. They are not exchange fee quotations or validated execution costs.

## Remaining roadmap

The remaining work includes broader CEX/DEX coverage, continuous full-depth
reconstruction, evidence for replenishment/absorption, multi-timeframe BTC context,
point-in-time universe archives, validated historical studies, calibrated models,
selection-bias controls and prolonged prospective shadow evaluation. Detailed
dependencies are in `docs/ROADMAP.md`.

**Readiness:** GO for local collection, inspection and controlled paper observation
of this first release. NO-GO for live trading, historical strategy discovery,
predictive-performance claims or declaring the full institutional roadmap complete.

## Primary interface documentation

- Binance public market-data endpoints: https://github.com/binance/binance-spot-api-docs/blob/master/faqs/market_data_only.md
- Binance stream protocols: https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md
- Binance REST specifications: https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md
- Delta India API specifications: https://docs.delta.exchange/

Exchange documentation describes the interfaces. The local test logs and JSON
verification files provide evidence for this implementation's observed behavior.
