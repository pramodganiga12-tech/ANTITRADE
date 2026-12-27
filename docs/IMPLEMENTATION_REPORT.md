# ANTITRADE Free v0.3.0 — liquidity reconstruction and research intelligence

**Prepared: 27 December 2026, India time.**

Version 0.3 implements the next evidence layer requested for ANTITRADE: continuous public L2 reconstruction, historical book and trade replay, four additional exchange adapters, cross-venue observations, Delta historical context, Opportunity Forensics and permanent Opportunity Memory. The indicator registry remains at 24 families. Existing lifecycle, paper, discovery and strategy-laboratory behavior is preserved behind the new raw-data layer.

This is the v0.3 research infrastructure milestone. The later on-chain, fitted-ML, options/gamma and autonomous-learning phases remain on the roadmap. This release does not establish profitable predictions or institutional ownership of orders.

- Repository: https://github.com/pramodganiga12-tech/ANTITRADE
- Review: https://github.com/pramodganiga12-tech/ANTITRADE/pull/1
- Development branch: `codex/free-intelligence-v0.1`, retained for continuity.
- Previous implementation report: `docs/V02_IMPLEMENTATION_REPORT.md`.

The software uses Python, SQLite and the existing open-source application dependencies. No paid data subscription, model API, API key, database server, GPU or new runtime dependency is required. The MIT license covers application code, not exchange data. Electricity, internet, hardware and disk remain the operator's costs; public services retain their own access and usage limits.

## 1. Delivered capabilities

| Capability | Implemented behavior | Evidence boundary |
| --- | --- | --- |
| Incremental L2 | Native snapshots and absolute-size deltas, exact decimal prices, connection epochs, sequence rules, checksums where provided, resynchronization | Public aggregate liquidity; provider and local depth limits remain explicit |
| Historical market reconstruction | Original receipt-ordered trade/book/quality pages, independent state replay, heatmaps, frame scrubbing and source inspection | Recorded history only; unknown intervals and out-of-range prices remain unknown |
| Additional venues | OKX spot, Bybit spot, Coinbase Exchange spot and Deribit inverse perpetual adapters and metadata discovery | Optional subscriptions; observed provider access and protocol limits are shown |
| Cross-venue discovery | Same-quote price divergence, descriptive relative anomalies, lead/lag, flow agreement, volume-share migration and spot/perpetual basis | No stablecoin equivalence, causal inference or executable-arbitrage claim |
| Depth research | 10/25/50/100 bps bands, depth loss and centroid migration, visible additions/reductions, executed-flow totals | Exact cancellation attribution and ownership remain unavailable |
| Displayed cost scenario | Decimal buy/sell sweep with participation, VWAP, fees, worst level and unfilled remainder | Static published-book scenario; no refill, queue priority or future-impact model |
| Delta historical context | Seven native candle intervals and complete UTC-calendar months from retained daily components | Imported display history; native volume units remain unverified |
| Opportunity Forensics | 24h, 12h, 4h, 1h and immediate five-minute precursor windows, actual alert/intention/outcome joins, missing evidence | Gated descriptive reconstruction; no retrospective strategy scoring |
| Opportunity Memory | Permanent SQLite outcomes, immutable report revisions, evidence references, queue leases, recovery and searchable pages | No lifetime row cap; finite storage and point-in-time covariate availability still apply |
| Dashboard and API | L2 states, heatmap/replay controls, impact form, comparison cards, paginated memory and report inspection | Read-only HTTP; page views never start a historical strategy search |

The existing absorption-like persistence and qualified replenishment hypotheses now receive the reconstruction's journaled compact compatibility view. They remain explicit inferences requiring observed trades and price-level behavior. A visual pattern does not prove an iceberg, an institution, manipulation or a beneficial owner. Deep-band research uses the retained reconstructed state separately.

## 2. Collection, units and depth coverage

The runtime persists raw events before reconstructing a book. It then persists each derived compatibility projection before the legacy intelligence or paper engine can consume it. Raw snapshots, deltas, original payloads, native sequences, exchange times and actual receipt times remain available for replay.

| Venue | Implemented public feed | Coverage and continuity |
| --- | --- | --- |
| Binance Spot | Diff-depth stream, REST bootstrap, aggregate trades, closed one-minute candles | Default 5,000 levels per side at bootstrap; buffered update-ID ranges must bridge the snapshot. Unchanged deeper levels remain unknown |
| Delta India | `ob_updates`, trades and existing derivative context | Full published snapshot within the local cap; exact-next sequence and native-string CRC32; verified vanilla contract multiplier |
| OKX Spot | Public `books` and trades | 400 levels per side; previous/current sequence linkage, including valid native sequence resets; deprecated checksum is not treated as verified |
| Bybit Spot | Public 1,000-level orderbook and trades | Increasing IDs and explicit snapshot resets; skipped IDs alone do not establish loss; RPI orders are outside the channel |
| Coinbase Exchange | Free `level2_batch` and matches | Published full aggregate snapshot, 50 ms batching, transport-only book continuity; maker side is converted to aggressor side |
| Deribit | Public 100 ms book and trades | Previous/current change-ID linkage; inverse native sizes are already quote notional and convert to base by dividing by price |

The default local cap is 10,000 levels per side. An oversized book is rejected, never silently trimmed into an apparently complete state. The optional `config.multivenue.json` selects one BTC instrument on each of the six venues and raises that explicit cap to 50,000 for Coinbase's large snapshot. Default core configuration continues to use Binance and Delta BTC/ETH only.

An unknown initial boundary cannot be filled by a later isolated changed level. If the executable projection crosses outside verified coverage, the engine invalidates it and requests a fresh snapshot. Duplicate prices, invalid quantities, crossed/locked books, checksum failures, wrong epochs, receipt regressions and resource exhaustion also fail closed. Retired epochs cannot silently return.

Native exchange sequence and the local `analysis_sequence` remain separate. The latter lets legacy consumers accept a valid linked sequence reset without mistaking it for loss. An empty same-sequence keepalive cannot refill the paper account's participation allowance against the same displayed book.

### Trade gaps and publication delays

A missing trade sequence resets trade-flow evidence and pending paper entries. It does not force reconnection of an independently verified L2 chain. Only a narrow allowlist of explicitly trade-scoped diagnostics has that behavior; transport, book and unscoped quality faults still invalidate books.

Gap records retain missing sequence ranges, original/current identities and connection epochs. Deribit delayed Block RFQ prints are retained as audit context with their original execution time, provider publication time and actual receipt. They do not enter current flow or become evidence supposedly known earlier. Previously unseen regressive prints are audited instead of silently discarded.

Deribit's [10 November 2026 release notice](https://support.deribit.com/hc/en-us/articles/40275495462301-10-November-2026) documents delayed public trade publication and an eight-hour delay in public OI. This adapter subscribes to books and trades; it claims no real-time Deribit OI.

Primary protocol sources and per-venue qualifications are recorded in `docs/ORDERBOOK.md` and `docs/MULTIVENUE.md`.

## 3. Historical reconstruction and liquidity measurements

Replay uses original `(received_ts_ms, insertion_id)` ordering. Both receipt and market timestamps constrain an as-of view. A fresh standalone engine reconstructs each heatmap without mutating the live collector, paper account or strategy lab. It includes the required epoch prefix, including Binance diffs received before the REST snapshot that they eventually bridge.

The heatmap represents observed price levels. Missing checkpoints, stale frames, gaps, reconnects, unsupported continuity and exhausted budgets are explicit. A gap between two valid sampled columns remains in the coverage report. Future-timestamped receipts form an ordering barrier; later updates cannot bypass them to create a falsely complete book. A zero-looking unknown column does not mean zero liquidity.

Raw timeline pages retain events between sampled columns. The dashboard exposes original times, sequences and source IDs. A saved canonical venue/symbol can be entered manually to inspect history while live collectors are offline.

Reconstruction is limited by event count, depth-weighted work, raw bytes and a cooperative deadline. The dashboard permits two concurrent reconstruction requests and uses the default five-second deadline. Exhaustion produces empty unknown remaining frames with the limiting reason. CLI time/work overrides support deliberate longer offline reconstruction. No partially processed stream is presented as complete; an atomic validation is never interrupted midway. Exact defaults and work-unit definitions are in `docs/OPPORTUNITY_MEMORY.md`.

A short requested window can require a long preceding snapshot/delta epoch. This release does not compact long epochs into periodic local replay checkpoints. Long uninterrupted sessions can therefore exhaust dashboard reconstruction budgets; raw event pages remain available, and deliberate offline replay can use larger explicit limits. Periodic checkpoint acceleration is a further operational improvement.

Depth bands report quantities, level counts, weighted distance centroids and whether each band lies fully within known coverage. Adjacent comparable samples describe depth loss and liquidity movement. Executed buys/sells and visible size reductions remain separate: a reduction can reflect trading, cancellation or other book changes. `cancelled_base` and `executed_to_cancelled_ratio` stay null.

The impact form sweeps known fresh levels with the requested participation fraction. Any unfilled remainder stays unpriced. Fees and adverse price cost are explicit scenarios. The displayed-capacity panel is a fraction of observed 50 bps depth; sustainable strategy capacity remains unestimated.

### Same-instrument comparison

Price discovery groups identical base, quote and market type. USD, USDT and USDC are not substituted for one another. Spot/perpetual basis requires matching base and quote and sufficiently aligned receipts. Stale or skewed observations are excluded instead of creating a misleading spread.

Lead/lag uses actual adjacent receipt-second log returns over lags from minus three to plus three seconds, with at least 30 paired observations per lag and no interpolation. Network paths and provider batching can affect the result; it is descriptive correlation, not proof of where a move causally originated. Relative anomalies use prior aligned premiums, median and MAD. Flow and volume migration require complete eligible observation windows and verified quantity/aggressor units. Warm-up and missingness remain visible. See `docs/PRICE_DISCOVERY.md`.

## 4. Opportunity Forensics and Market Opportunity Memory

The separate sidecar stores observed expansion, failed-breakout, pump-reversal, censored and control outcomes, their overlapping event families and immutable report revisions. It has no arbitrary lifetime opportunity count limit. Page budgets limit each request, while all retained rows remain addressable.

The catalogue reuses the existing fixed nonoverlapping outcome-label grid. Expansion classes begin at 20%, 50%, 100%, 200% and 500% observed maximum favorable excursion. These are hindsight outcome labels, not claimed executable entries. Missing future intervals remain censored; a censored record can later mature without deleting earlier reports or evidence.

Forensics selects the conservative start of the first threshold-crossing candle. Exact intrabar crossing time is unknown. It reconstructs cumulative 24h/12h/4h/1h/5-minute windows ending strictly before that boundary. Each window lists observations, verified trade volumes, quality faults, source references and missing evidence types. Late receipts and imported historical context remain separate from information actually available before the event.

The engine joins actual persisted alerts and prospectively registered model intents/outcomes. It does not rescore an old strategy against an already known winner. Source receipts are checked against the original decision or outcome clock. Unsupported sources remain unverified recorded context. An absent alert does not prove that an eligible strategy missed the event. Validated miss counts, earlier-detection claims and calibrated probabilities remain unavailable until their required monitoring evidence exists.

Descriptive reconstruction requires the existing real-data structural gate, including at least seven continuous days of valid observed live closed candles, complete validation scanning and no fixture contamination. This gate does not prove predictive validity, complete L2, historical universe membership or freedom from survivorship bias. Imported display candles cannot open it.

Jobs have explicit queue leases, blocked/failed status and audited crash recovery. Dashboard reads never run jobs. After real collection satisfies the gate, the operator can explicitly catalogue and process a bounded batch:

```bash
python -m apex_intel research-quality --database data/apex.sqlite3
python -m apex_intel opportunity-catalogue --database data/apex.sqlite3 --horizon 24h --limit 10
python -m apex_intel opportunity-process --database data/apex.sqlite3 --limit 1
python -m apex_intel memory --database data/apex.sqlite3 --limit 50
```

These commands were implemented and tested with isolated fixtures. No real historical strategy search or predictive training was run during development. The default autonomous-research opt-in remains false.

## 5. Storage, history and operating limits

The journal migration adds schema-3 indexes for instrument/receipt queries, snapshot checkpoints and raw epochs. Existing events, account state and research sidecars are retained. The opportunity database joins the shared disk ceiling.

Explicit pruning preserves transitive evidence, daily component IDs, raw book epochs and quality boundaries needed to reproduce invalidation. All report revisions retain their referenced sources. Queued/running forensic work blocks pruning while its full source set is being established. No automatic deletion silently extends collection capacity.

The default shared database ceiling is 2,048 MiB, with a 512 MiB free-disk floor. Deep raw collection may reach that ceiling before the seven-day research gate. Measure actual growth and plan stopped backups/archiving and a deliberate larger budget. Permanent memory is not a promise of unlimited disk.

Delta display seeding now covers 1m, 5m, 15m, 1h, 4h, 1d and 1w independently of Binance. Monthly bars require complete UTC-calendar daily components; partial months stay unavailable. Unknown native candle-volume units disable volume-based indicator outputs while valid price-only context remains usable. Funding/OI historical units are not asserted. All imports preserve actual receipt time and stay out of live paper/research evidence.

Large-book sampling was optimized after an integration diagnostic exposed ingestion lag. Cached sorted decimal indexes, a verified decimal measurement view and one-pass band aggregation preserve the full retained book and checks. On the same synthetic 39,100-level case, profiled sampling was 0.859 seconds before optimization and 0.103 seconds in the final single-run check, with identical measurements. Shared-host load was uncontrolled, so this synthetic observation is not a general speedup or sustained host-throughput guarantee. See `docs/orderbook_performance_validation.json`.

Opening WebSocket handshakes retain ownership during collector cancellation, finish within their existing timeout and close the resulting socket. This addresses the observed proxy-handshake shutdown race without disabling TLS or proxy rules.

## 6. Verification

The complete test log is `docs/test_results.txt`; dashboard results are in `docs/ui_validation.json`. Public adapter and end-to-end diagnostics are in `docs/orderbook_smoke_validation.json`, `docs/multivenue_smoke_validation.json` and `docs/v03_runtime_smoke_validation.json`.

### Final software checks

| Check | Observed result |
| --- | --- |
| Complete Python suite | **536 tests passed**, 7.143 seconds |
| Dashboard interaction suite | **27 passed, 0 failed** |
| Actual local HTTP snapshot rendered by DOM test | Passed |
| Python compilation and JavaScript syntax | Passed |
| Diff whitespace check and configuration doctor | Passed; v0.3.0, localhost, six-market optional profile |
| New production dependencies | None |

### Final public integration run

The smoke collected for **75.003 seconds**, then exercised the APIs and shut down; total measured runtime was **80.588 seconds**. It used one BTC instrument per configured venue and a temporary journal. The journal was deleted afterward; aggregate diagnostics are retained. No other test suite or benchmark ran concurrently with this final public check.

| Venue | Retained bid / ask levels at snapshot | Book state | Validation available |
| --- | ---: | --- | --- |
| Binance | 5,009 / 5,004 | Fresh, valid | Provider sequence chain verified |
| Coinbase | 13,398 / 25,563 | Fresh, valid | Transport continuity only; no exchange book sequence |
| Delta | 3,007 / 2,073 | Fresh, valid | Native CRC32 and sequence verified |
| Deribit | 761 / 751 | Fresh, valid | Provider sequence chain verified |
| Okx | 400 / 400 | Fresh, valid | Provider sequence chain verified |
| Bybit | No live book | HTTP 403 from this environment | Adapter fixtures passed; live access not established |

Binance's later observed changed levels can extend past its initial 5,000-level snapshot; that does not make unchanged deeper prices known. Coinbase's published full snapshot does not establish exchange-sequenced continuity.

| Runtime observation | Result |
| --- | --- |
| Processed pipeline events at captured snapshot | 10,362 (includes imports and derived records) |
| Raw L2 deltas / snapshots in journal | 2,929 / 5 |
| Recorded public trades | 1,110 |
| Final queue / backpressure | 1 queued; 0 backpressure events |
| Read-only API requests | All 16 returned HTTP 200 |
| Attempted forensic HTTP mutation | HTTP 405 |
| Fresh deep-liquidity views | 5 |
| Comparable multi-venue groups | BTC/USDT spot; BTC/USD perpetual |
| Same-quote spot/perpetual basis observations | 2 |
| Displayed-impact request | covered_by_displayed_depth |
| Historical heatmap | 24/30 valid sampled frames; startup included; incomplete coverage explicitly retained |
| Replay event page | 10 original events |
| Binance / Delta display imports | 1,792 / 1,603; both seeds completed without reported errors |
| Quality failures | Bybit access failure only; no freshness/reconstruction fault reported on the five accessible feeds |
| Database-family footprint during check | 45.1 MiB, including SQLite sidecars/WAL as measured |
| Process CPU / peak RSS | 37.53 CPU seconds; average 0.466 of one core; 124.6 MiB peak RSS |
| Maximum sampled event-loop scheduling delay | 528.1 ms |
| Shutdown | Clean; no captured asyncio callback errors |
| Real strategy trials / predictive training / real orders | 0 / none / none |

The default flow-comparison window is 120 seconds. This short smoke left flow agreement and volume-migration eligibility warming up; their calculations are covered by synthetic tests, not claimed as a completed live 120-second study. The heatmap included time before bootstrap and correctly did not label the whole requested interval complete. CPU, memory and disk values describe this single host/run, not a capacity or uptime guarantee.


The initial integration diagnostic is retained as `docs/v03_runtime_smoke_before_fixes.json`. It exposed large-book receiver load, trade-gap reconnect amplification and callback errors during proxy-handshake shutdown. It is explicitly marked as pre-fix evidence, not a passing smoke.

Unit and protocol fixtures cover exact-decimal identity, atomic updates, sequence/checksum/epoch failures, depth coverage, receipt-time causality, source isolation, partial fills, trade-gap recovery, original lifecycle behavior, immutable memory, queue recovery, report evidence retention and budget exhaustion. Artificial data remain in temporary test databases.

Dashboard verification uses jsdom, controlled event-stream fixtures, a dialog shim and a real local HTTP snapshot. It checks interaction and escaped structure. No native-browser screenshot, responsive-layout inspection or native focus/top-layer validation was completed. Public smokes establish only the observed short run, not multi-day uptime, universal exchange access or profitability.

## 7. Run and continue research

From the extracted project or the development branch:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m apex_intel init-config
python -m apex_intel doctor --config config.json
python -m apex_intel serve --config config.json
```

Open http://127.0.0.1:8765. On Windows PowerShell, activate with `.venv/Scripts/Activate.ps1` instead of `source`. Existing users should retain their configuration and back up stopped databases; `init-config` refuses to overwrite a file. New settings have validated defaults. For the optional six-venue profile, use `--config config.multivenue.json` and inspect provider availability and measured CPU/disk growth on the intended host.

Offline inspection is available with `serve --config config.json --offline`. It injects no demonstration prices. Historical replay can use retained records without starting collectors. Leaving ChatGPT does not keep the application collecting; it must continue running on the operator's computer.

## 8. Remaining roadmap

| Phase | Required next evidence/capability |
| --- | --- |
| v0.4 | Solana/EVM wallet cohorts, holder changes, deployer/contract history, token authorities and LP-removal monitoring with chain-specific provenance |
| v0.5 | Reviewed DSR, repeated walk-forward validation, simple fitted baselines, probability calibration and incremental feature evaluation on identical chronological datasets |
| v0.6 | BTC/ETH options, strike/expiry OI with publication delays, IV/skew and transparent gamma assumptions |
| v0.7 | Controlled strategy evolution, experiments, prospective champion/challenger evidence and drift management |
| v0.8 | Validated multi-timeframe, multi-venue and regime-aware predictive integration |
| v1.0 | Sustained prospective validation, multi-day operational reliability, recovery, auditability, realistic execution and a visually validated dashboard |

Hawkes arrivals, VPIN-style toxicity, hidden-state learners, causal feature studies, temporal neural models, extreme-value methods, contagion, portfolio correlations and adaptive execution remain future research modules. LightGBM, XGBoost, HMMs, Isolation Forest and neural packages were not installed merely to increase the model count. Meaningful comparison requires identical real chronological datasets, costs, selection accounting and prospective evidence.

The immediate operating step is continuous real collection on the intended host, followed by database validation. ANTITRADE now retains the liquidity and event evidence needed for that work without claiming that unseen history or an untrained model already exists.
