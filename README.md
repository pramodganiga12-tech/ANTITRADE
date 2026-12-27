# Apex Free Intelligence

A local, public-data market intelligence and paper-research application for the
Apex Predator X / ANTITRADE project. Version **0.2.0** extends the working v0.1
baseline with 24 indicator families, eight independent timeframes, an expiring
liquidity radar, persistent CEX/DEX discovery and a governed strategy laboratory.
The existing seven-stage lifecycle, paper account and event journal are preserved.
There is no exchange-order API and no claimed calibrated predictor.

## What “free” means

The application requires no paid market-data API, cloud database, model API,
subscription infrastructure or API key. Python, SQLite and its application
libraries are open source. The application code is available under the MIT
license; that license does not relicense exchange market data.

Run it on your existing computer. Electricity, internet access, disk space and any
hardware you choose to add remain your costs. Public endpoints have their own
availability, rate limits and data-use terms. ChatGPT does not host this process
24 hours a day; your computer must remain on and the application must remain
running to keep collecting observations.

## Start locally

Requirements: Python 3.11 or newer, a modern browser and an internet connection
for live collection. Run these commands from the project root:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m apex_intel init-config
python -m apex_intel serve --config config.json
```

On Windows PowerShell, activate the environment with
`.venv\Scripts\Activate.ps1` in place of the `source` command. If your Python 3
interpreter is named `python3`, use that command to create the environment.

Open [http://127.0.0.1:8765](http://127.0.0.1:8765). Keep the terminal open while
collecting data. Stop the application with `Ctrl+C`. No Node installation, npm
build, database server, Docker, GPU or model download is required.

`init-config` refuses to overwrite an existing configuration. Edit the generated
file explicitly. Settings are validated before the application starts; only
`shadow` mode and a localhost bind are accepted. No secret keys belong in it.

To inspect the dashboard without contacting exchanges:

```bash
python -m apex_intel serve --config config.json --offline
```

Offline mode does not inject demonstration prices, signals or performance. An
empty journal produces an empty dashboard. Existing paper positions are restored,
but their current marked equity remains unavailable until fresh observations
arrive. The default database is `data/apex.sqlite3`.

If your machine uses a SOCKS proxy, install HTTPX's optional transport normally:

```bash
python -m pip install 'httpx[socks]==0.28.1'
```

This extra is unnecessary for ordinary direct or HTTP-proxy connections. Keep TLS
verification and your network controls enabled.

## Included in this build

| Capability | Implemented behavior | Scope |
| --- | --- | --- |
| Binance Spot feed | Public aggregate trades, bounded depth snapshots and closed one-minute candles | Configured symbols only |
| Delta India feed | Public trades, bounded depth snapshots, ticker/OI, native funding and status | Eligible vanilla base-denominated perpetuals |
| Market discovery | Persistent, searchable Binance/Delta catalogue plus GeckoTerminal new/trending DEX pools | Explicit provider coverage; cursors persist; no lifetime catalogue cap |
| Subscription scheduler | Configured/paper-position pins, fair rotation, fresh metadata and reconnect warm-up | Eight active markets by default; automatic rotation is opt-in |
| Indicator registry | 24 standard-library indicator families and trusted callable extensions | Real formulas; per-indicator warm-up and approximation disclosures |
| Timeframe desk | Independent 1m, 5m, 15m, 1h, 4h, daily, weekly and monthly direction/regime | Native Binance closed history for display; UTC calendar aggregation; conflicts retained |
| Liquidity radar | Pre-accumulation, absorption-like persistence, qualified replenishment, depth deterioration/migration, large prints, supply pressure and OI divergence | Facts, inference, missing data and expiry are separate; no ownership/spoofing claims |
| Event journal | SQLite WAL, stable event identity, source provenance, market/receipt timestamps | Local storage; explicit resource ceiling |
| Quality controls | Staleness, gaps where observable, duplicates, malformed units, sequence and clock checks | Unreliable evidence suppresses normal signals |
| Evidence features | CVD, aggressive flow, volume-rate changes, range compression, spread and depth imbalance | Separate venue/instrument windows |
| Seven-stage lifecycle | Explicit transitions from RADAR through confirmation, expansion and invalidation | Uncalibrated rules, not a fitted predictor |
| Traceable alerts | Persistent transitions with measurements and contributing event IDs | Dashboard and historical alert log |
| Paper execution | Later-book fills, cash limits, fees, adverse slippage, depth participation and stop gaps | Long spot positions quoted in USDT |
| Dashboard/API | Scanner, timeframe matrix, radar, laboratory, indicator catalogue, experiment/model/audit views, plus original panels | Read-only HTTP endpoints; streamed updates |
| Phase 4.5 foundation | Event labels, censored horizons, controls, descriptive alert forensics, causal queries and purged splits | Real-data gate applies to reconstruction |
| Strategy laboratory | 18 family definitions, nine OHLCV families available to the gated evaluator, lazy parameter grids/combinations/mutation and durable failure memory | Eight other condition adapters require missing causal inputs; fitted ML remains unavailable |
| Governed research | Receipt-aware chronological evaluation, explicit costs, lifetime trial accounting, single-use holdout, prospective shadow observations, promotion/retirement/rollback | Disabled by default; real validated live database mandatory; no real search run during development |

The complete institutional platform remains a roadmap. Exhaustive global scanning,
continuous full-depth reconstruction, verified wallet/contract safety intelligence,
cross-asset validation, DSR and calibrated machine learning remain incomplete.
See [docs/ROADMAP.md](docs/ROADMAP.md) for the dependency order.

## Default configuration and coverage

The generated configuration monitors four venue/instrument combinations:

| Venue | Native subscriptions | Canonical instruments |
| --- | --- | --- |
| Binance Spot | `BTCUSDT`, `ETHUSDT` | `BTC/USDT`, `ETH/USDT` |
| Delta India | `BTCUSD`, `ETHUSD` | `BTC/USD:PERP`, `ETH/USD:PERP` |

The default active subscription budget is eight instruments across enabled venues.
It is a configurable operating budget, separate from the persistent catalogue.
There is no permanent 50-symbol or catalogue-size ceiling. Start small and measure
CPU, memory, processing lag and database growth before expanding live coverage.

The current Binance depth observation covers 20 levels per side; Delta covers
15. These are bounded snapshots, not a continuously reconstructed full order book.
Binance partial-depth messages have no exchange timestamp, so exact transport
latency for that depth is unavailable and disclosed. Fresh receive time alone is
not represented as exchange-level latency.

Delta contract quantities are converted only when product metadata establishes
the unit. Derivative and spot quantities remain separate. Native funding is
retained with unverified percentage/fraction units and is excluded from normalized
funding signals. Delta observations do not create leveraged paper positions.

Discovery can help you choose additional symbols:

```bash
python -m apex_intel discover --venue all
```

Configured symbols remain pinned. Set `auto_rotate_symbols` to `true` to allocate
free slots to eligible, least recently allocated markets. The default rotation
interval is 900 seconds and must permit a full evidence warm-up. Open paper
positions and pending entries are protected; all reconnected market windows reset.
Allocation time is not proof that a provider actually delivered observations.

Discovery runs every 300 seconds by default. Its DEX work budget is six requests
per cycle, with conservative 13-second request pacing. The public provider limits
new/trending pool pagination to ten pages per endpoint; the app records that
coverage boundary and keeps every observed record. It does not claim every token
on every chain. Missing holder, authority, LP-lock and honeypot checks remain null.
See [docs/DISCOVERY.md](docs/DISCOVERY.md).

## Reading the dashboard

Candidates begin without sufficient history. Under continuous default conditions,
they need approximately three minutes to establish the current feature window and
a preceding baseline. Gaps, sparse trading or unreliable books can extend that
wait. “Warming up” and “blocked” are legitimate results.

The lifecycle is:

`RADAR → ACCUMULATION_WATCH → PRE_BREAKOUT → BREAKOUT_CONFIRMED → MOMENTUM_EXPANSION → DISTRIBUTION_WARNING → INVALIDATED`

Transitions require documented observations; invalidation can occur earlier when
a setup or its data fails. Conditions, evidence and frozen invalidation levels are
shown rather than invented confidence percentages. A large print is a size
measurement, not a claim to identify its owner. Displayed bids are not proof of
executed institutional demand.

The paper account starts with an illustrative 10,000 USDT, a 100 USDT order budget
and a three-position limit. Default fees are 10 bps per side, adverse slippage is
5 bps, and participation is capped at 1% of each displayed level. These values are
simulation assumptions, not an assertion of your exchange's actual fees.

A signal cannot fill against its own triggering observation. Entries need a later
valid book and expire after the stale timeout. Partial exits use subsequent valid
liquidity. Realized P&L is separate from marked equity; carried marks disclose
staleness. No paper result establishes live executability or predictive accuracy.
The exact rules are in [docs/INTELLIGENCE.md](docs/INTELLIGENCE.md).

The new liquidity radar is an independent research overlay. Its alerts cannot
enter the original paper simulator. Historical technical imports use
`kind="history_candle", source="import"` and actual fetch timestamps. They can
populate long-horizon display context but cannot become live health evidence,
trigger paper fills or unlock research. Stale horizons refresh with recent native
bars; missing groups are never interpolated. See [docs/INDICATORS.md](docs/INDICATORS.md)
and [docs/LIQUIDITY.md](docs/LIQUIDITY.md).

## Operational commands

```bash
python -m apex_intel --help
python -m apex_intel doctor --config config.json
python -m apex_intel feed-check --config config.json --seconds 15
python -m apex_intel database-status --database data/apex.sqlite3
python -m apex_intel research-quality --database data/apex.sqlite3
python -m apex_intel scanner --config config.json --venue geckoterminal
python -m apex_intel market-schedule --config config.json
python -m apex_intel strategies --config config.json
python -m apex_intel hypothesize --config config.json --count 4
python -m apex_intel experiments --config config.json
```

`doctor` checks configuration and installed versions without network requests.
`feed-check` makes a short real subscription check, reports observed frame counts
and errors, and does not store market data. It does not establish long-duration
reliability. A gate that has not passed returns a nonzero status with its reasons;
that is expected for a new or incomplete database.

To inspect bounded evidence in original receipt order:

```bash
python -m apex_intel replay --database data/apex.sqlite3 --kind trade --limit 100
```

`replay --as-of-ms` restricts both market time and original receive time to the
specified UTC-millisecond cutoff. This command exports JSONL; it does not run a
strategy, simulate trades or optimize a model.

## Historical data and Phase 4.5

The CSV importer requires this exact set of columns:

```csv
open_ts_ms,open,high,low,close,volume
```

Supply actual closed candles, in strictly increasing UTC-millisecond order, with
finite positive OHLC values and nonnegative volume. The declared interval defines
the close. The entire batch is rolled back if a row fails validation. An example
command, using your own real file and its actual archive URL, is:

```bash
python -m apex_intel import-candles my_verified_candles.csv \
  --database data/archive.sqlite3 \
  --venue binance \
  --symbol BTC/USDT \
  --interval-ms 60000 \
  --source-url https://data.binance.vision/
```

The source URL records declared provenance; the importer does not authenticate it.
Imported records keep their actual import time. They are never made retroactively
visible to historical decisions. Archive-only data cannot open the prospective
reconstruction gate, and candle archives cannot supply missing historical books.

Production reconstruction requires at least seven days of continuous valid live
closed candles, acceptable provenance and a complete bounded validation scan.
Every observed candle stream must pass. Once the relevant gate passes, these
commands describe fixed future observation windows:

```bash
python -m apex_intel reconstruct --database data/apex.sqlite3 --horizon 24h --persist
python -m apex_intel forensics --database data/apex.sqlite3 --horizon 24h
```

Horizons are 1h, 4h, 24h and 7d. Expansion classes are 20–<50%, 50–<100%,
100–<200%, 200–<500% and ≥500%. Missing future intervals remain censored instead
of becoming non-events. Labels use a candle-close reference, not an executable
entry. Unalerted windows are not validated missed opportunities without proven
monitoring eligibility. Purged chronological splits also account for delayed
outcome availability. See [docs/RESEARCH.md](docs/RESEARCH.md) for definitions.

Passing the candle gate does **not** automatically run a search. The separate
strategy laboratory additionally requires `enable_autonomous_research: true`.
Keep it off until your real database is ready. `research-cycle --config config.json`
revalidates the database before touching candidates; the same gate applies to
background cycles. `hypothesize` only writes definitions and does not search history.

The laboratory records every attempted trial, uses chronological train/validation
windows with outcome-aware purge, opens a final holdout only for the chosen
candidate, and refuses reuse of overlapping holdouts. Its selection control uses
an exact sign test, lifetime Bonferroni correction and explicit alpha spending;
this is **not DSR**, a fitted model or a calibrated forecast. Shadow promotion
also requires genuinely prospective observations and frozen cost/risk checks.
Retirement and rollback are audited. No real historical strategy search was run
during development. See [docs/STRATEGY_LAB.md](docs/STRATEGY_LAB.md).

## Storage and unattended operation

The default combined database ceiling is 2,048 MiB and the free-disk floor is 512 MiB.
The event journal, discovery sidecar, research sidecar and their WAL/SHM files all
count toward the ceiling. The validation scan budget is separately configurable
with `research_validation_bar_budget` (default 100,000 candles); partial scans
fail closed. The CLI accepts `research-quality --scan-budget N`.
Crossing a limit stops new collection and exposes the reason. Tick data and frequent
book snapshots can grow quickly; the default ceiling may be reached before seven
days. Measure actual growth before choosing a sustained collection budget.

The seven-day retention setting is an operational target, **not automatic
removal**. Nothing silently deletes old observations to stay under the ceiling.
A seven-day forward study needs more than seven days of data once feature warmup,
anchors and completed future horizons are included.

Before retention maintenance, stop collection and make a complete database backup.
Use the explicit `prune --help` command to inspect the bounded deletion operation.
Referenced signal, paper-fill and research evidence is preserved; retained evidence
can still occupy substantial space. SQLite may reuse freed pages without shrinking
the file. Do not increase the ceiling beyond your available storage.

For continuous operation, keep the host awake and run one application process.
An operating-system service manager can supervise it on your own machine; this
release does not install a background service automatically. Reconnect logic
handles transient feed failures, and prolonged problems remain visible in the
quality status.

## API and testing

The server binds only to localhost. Available read-only routes include
`/api/status`, `/api/snapshot`, `/api/alerts`, `/api/paper`, `/api/research` and
`/api/events`, `/api/scanner`, `/api/discovery`, `/api/technical`, `/api/indicators`,
`/api/liquidity`, `/api/strategies` and `/api/experiments`; `/events` streams dashboard updates. The machine-readable endpoint schema
is at `/openapi.json`. There are no real-order or account-credential routes.

Run the complete software correctness suite:

```bash
python -m unittest discover -s tests -v
```

Tests cover protocol parsing, persistence, temporal causality, lifecycle rules,
execution invariants and independent audit regressions. Artificial fixtures are
confined to tests. Test success is not evidence of profitability. Consult the
build's final verification report for observed counts, live smoke results and any
remaining limitations; earlier reported results are not reused as a baseline.

## Project guide and primary references

- [Feed behavior and limitations](docs/FEEDS.md)
- [Evidence and paper-execution rules](docs/INTELLIGENCE.md)
- [Event storage and research methodology](docs/RESEARCH.md)
- [Indicator formulas and timeframe semantics](docs/INDICATORS.md)
- [Expiring liquidity hypotheses](docs/LIQUIDITY.md)
- [Persistent discovery and rotation](docs/DISCOVERY.md)
- [Strategy laboratory and promotion gates](docs/STRATEGY_LAB.md)
- [Implementation roadmap](docs/ROADMAP.md)
- [Shared module contract](docs/CONTRACT.md)
- [Binance official public WebSocket specification](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md)
- [Binance market-data-only endpoints](https://github.com/binance/binance-spot-api-docs/blob/master/faqs/market_data_only.md)
- [Delta India official API documentation](https://docs.delta.exchange/)
- [GeckoTerminal official public API specification](https://api.geckoterminal.com/docs/index.html)
