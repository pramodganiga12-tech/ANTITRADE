# Opportunity Forensics, permanent memory, and receipt replay

ANTITRADE v0.3 adds a local evidence record for realized expansion windows, failed breakouts, pump reversals, censored windows, and controls. Its purpose is to explain what was observed and when it became available. It does not rerun strategies on a known winner, invent a historical prediction, or infer a missed strategy from the absence of an alert.

The implementation uses Python's standard library and SQLite. There are no new model packages, paid research APIs, or exchange order operations in these services.

## Services and storage

| Component | Responsibility | Persistent state |
| --- | --- | --- |
| `MarketReplay` in `apex_intel/replay.py` | Raw trade timeline and isolated incremental L2 replay | Reads the original journal; writes nothing |
| `OpportunityForensics` in `apex_intel/opportunity_forensics.py` | Validate existing outcome labels, reconstruct causal precursor windows, join original decisions and outcomes | Writes reports through `OpportunityMemory` |
| `OpportunityMemory` in `apex_intel/opportunity_memory.py` | Permanent outcome records, immutable report revisions, source references, work queue, audit | Separate `apex.opportunities.sqlite3` sidecar by default |

The sidecar has no lifetime record cap. Pagination, replay event budgets, display cell limits, and queue batch limits bound individual operations. They do not discard old opportunities. The operational journal and each sidecar still consume local disk; configured disk stops remain operational requirements.

Completed labels cannot be revised or downgraded. A previously censored label may mature when the separate event-labeling procedure observes its full future path. Each forensic reconstruction appends a report revision; earlier reports and their source references remain retained. `detail()` returns the current report, while `history()` and `report()` expose earlier revisions.

## Receipt-ordered replay

The timeline uses `(received_ts_ms, insertion_id)` ordering, including insertion order when timestamps tie. Its `start_ms` and `end_ms` are inclusive **receipt-time** bounds. Both original exchange/event time and receipt time must be at or before `as_of_ms`; if omitted, as-of defaults to the requested end.

`timeline()` returns raw `trade`, `book_snapshot`, `book_delta`, and `quality` events. Venue-wide quality messages are included for an individual instrument. Its continuation cursor is tied to the full query scope, including provenance and as-of. A page with more records has `has_more=true`, `complete=false`, and a `next_cursor`. Reaching the configured work budget is additionally reported as `exhausted=true`.

`heatmap()` constructs a new `OrderBookEngine` for each request. It cannot mutate the production book, generate a strategy decision, create a paper fill, or submit an exchange order. It locates the most recent snapshot available at the requested start and replays the retained epoch from its beginning. This matters for Binance: websocket deltas buffered **before** a REST snapshot may be necessary to bridge its sequence. Starting only at the snapshot would omit those receipts.

Every intervening raw book event and relevant quality boundary is processed in original receipt order. A snapshot received later cannot fill earlier frames. A sequence gap, unbridged snapshot, reconnect, checksum/validation failure, stale state, or missing checkpoint remains visible as a coverage limitation. A gap followed by a successful resync is still a gap, even if both displayed sample columns happen to be synchronized.

A raw book receipt whose exchange timestamp is still in the future remains a barrier in the receipt stream. Later updates cannot bypass it, including on feeds without sequence numbers. Affected frames are explicitly `unknown_future_market_timestamp`; the prior book is not presented as current. If the timestamp later becomes available, the original ordering is restored and the intervening uncertainty remains in coverage. The timeline's time-eligible listing omits such future records, so it is not itself a substitute for state replay.

Each heatmap frame contains string-decimal price and base quantity levels together with sequence, epoch, snapshot identity, last receipt, validity, freshness, and provider depth metadata. `view_truncated` means that the display is showing fewer levels than the locally reconstructed state. It is separate from a provider's initial snapshot limit. Unchanged deeper levels outside a limited snapshot are unknown; they are not zero liquidity.

The visual samples are evenly spaced states, not an exhaustive rendering of every update. Brief intermediate states remain available in the raw timeline. `continuity_verified` requires sequence-verified coverage; transport-only or monotonic-only protocols cannot earn the same claim.

If processing would exceed `replay_event_budget`, remaining frames are explicitly `unknown_budget_exhausted` with empty levels and `known_zero_liquidity=false`. They are not extrapolated from a partially processed receipt. The result identifies the exhaustion time. The budget includes the checkpoint's bootstrap epoch: narrowing a late interval does not necessarily remove a long required prefix. A suitable newer recorded checkpoint or an explicit budget increase may be needed. One extra row is read to detect exhaustion; `work_count` includes that probe.

### Work, time and payload bounds

`MarketReplay(store, settings, *, work_budget=50_000_000, time_budget_seconds=5.0, byte_budget=33_554_432)` also limits the cost of large full-depth histories. Candidate and checkpoint queries return metadata without raw payloads. The service fetches each required payload by immutable row identity under a consistent read snapshot, checks its byte allowance, and decodes only that record. It does not allocate every full snapshot merely to enumerate a query.

| Limit | Default | Exhaustion behavior |
| --- | ---: | --- |
| Raw events | `settings.replay_event_budget` (100,000) | Remaining heatmap frames are unknown; timeline reports continuation |
| Depth-weighted work | 50,000,000 units | No partially processed update is published |
| Cumulative raw payload reads | 32 MiB | A record that cannot fit is not loaded or skipped |
| Cooperative elapsed time | 5 seconds | Checks between queries, decoding, complete engine operations and frame construction |

A reconstruction record reserves `500 + current reconstructed bid/ask depth + incoming bid/ask row count` work units. A snapshot additionally reserves `buffered_delta_count × (snapshot row count + buffered row count)` for deferred Binance bootstrap work. Timeline pages reserve 500 plus incoming rows per record because they do not reconstruct a book. Work units are an explicit conservative accounting rule, not CPU instructions.

Results include `exhaustion_reason` (`event_budget`, `work_budget`, `time_budget`, `byte_budget`, or null), `work_units_used`, `raw_bytes_read`, `decoded_event_count`, `elapsed_seconds`, and the configured limits. `raw_bytes_read` counts serialized UTF-8 payload bytes fetched for decoding, not SQLite index I/O or total process memory. The deadline is cooperative, not hard preemption: one complete atomic validation may finish after it.

The dashboard permits two concurrent historical queries with these defaults. CLI callers can deliberately adjust `--time-budget-seconds` (positive, at most 3,600), `--work-budget` (positive integer, at most 10¹²), and `--byte-budget` (positive integer, at most 1 GiB). The event budget remains a validated configuration setting. A timeline whose first record cannot fit returns no skipping cursor: increase the relevant limit or use an explicitly different query window.

There are no periodic compact local checkpoints in this release. A long uninterrupted exchange epoch can therefore require more work than a short requested display window suggests. Exhaustion is a coverage limitation, never permission to jump over earlier deltas and label a later book complete.

Replay uses exactly one source provenance per request. The default is `live`; `fixture` is for isolated correctness tests, and `import` remains imported context. Switching provenance does not backdate an import's actual receipt.

## The reconstruction gate

Descriptive forensic reconstruction requires `ResearchLab.require_ready()`. The existing gate requires at least seven days of structurally valid, contiguous, observed closed-candle coverage, rejects fixture contamination and conflicting candles, and fails closed on an exhausted validation scan. Archive-only prices cannot open this gate.

The gate is structural. It does not authenticate a provider, prove complete historical universe membership, establish continuous L2 coverage, or validate predictive performance. Those distinctions are retained in the report.

`catalogue()` explicitly runs the existing fixed, nonoverlapping candle-label grid for a selected supported horizon: `1h`, `4h`, `24h`, or `7d`. It persists every resulting label from the bounded validated dataset and queues at most the requested number of jobs. `remaining_to_queue` and `exhausted` state any remaining scheduling work. Repeating the command advances past already queued or completed unchanged labels. Reads of memory, the queue, and the dashboard do not run this process.

`enqueue(label_id)` only schedules an already persisted label. `process_queue()` and `reconstruct(label_id)` perform the gated forensic work. Each job claims a durable lease before reading source evidence. The gate and journal reconstruction use a consistent SQLite read snapshot. Before accepting a completed outcome, the service reproduces the existing OHLCV label from its exact declared candle IDs and compares it with the persisted label. This is outcome-label verification, not strategy evaluation.

The outcome categories retain the v0.2 definitions: E1 begins at 20% maximum favorable excursion, E2 at 50%, E3 at 100%, E4 at 200%, and E5 at 500%. A failed breakout reaches the declared breakout threshold and finishes at or below the anchor close. A pump reversal can also be an expansion. The anchor close is a labeling reference, not an executable entry price. Missing future intervals stay censored.

## Causal precursor windows

For an expansion, the event reference is the start of the first candle whose observed high crosses the expansion threshold. For a failed breakout, it is the first breakout-threshold candle. The end of that candle provides the upper onset bound. Exact intrabar crossing time is unknown.

This event reference is selected after observing the outcome and is clearly marked as descriptive hindsight anchoring. It is never treated as a previously known signal.

The report contains cumulative lookbacks ending **strictly before the conservative onset bound**:

| Window | Lookback length |
| --- | --- |
| `24h` | 24 hours |
| `12h` | 12 hours |
| `4h` | 4 hours |
| `1h` | 1 hour |
| `immediate` | 5 minutes |

Each window states its exact bounds, source IDs, event counts by kind, first/last receipts, quality messages, missing evidence types, and descriptive trade prices/verified volumes. Buy/sell quote volume uses only verified quantities and aggressor-side flags; unclassified volume stays separate. Native quote currencies and spot/perpetual instruments are not pooled.

An event enters a causal precursor only if its event timestamp is within the window, its source is live, and its original receipt precedes the onset bound. A market event received later appears in `late_context`. Imported records appear in `imported_context`, even when their historical market timestamp falls inside the same window. Records received after the report's analysis as-of are absent entirely.

Record counts alone do not establish continuous trade or L2 coverage. Window coverage remains partial or unavailable, and the independent raw L2 replay exposes the continuity of recorded epochs. No assumption fills missing candles, missing depth, a disconnected interval, unobserved wallets, or unrecorded contract metadata.

## What actually detected an event

Forensics joins original persisted alerts from the same venue and instrument before the onset bound. It checks that each declared supporting event was a live observation available at the alert's decision time. An alert with missing or later evidence remains an actual recorded alert with `UNVERIFIED` evidence; it receives no verified detection credit. The legacy boundary-evaluation summary includes only alerts with verified original receipts.

When an experiment sidecar is supplied, the report joins prospectively registered model intents and their persisted paper observations. It does not call model evaluation, generate historical model signals, or recompute a hypothetical prediction. Current model state is labeled as state at reconstruction; it does not establish historical activation coverage. An intent without a recorded outcome is `UNAVAILABLE_OR_PENDING`, never a loss or a failed prediction by default.

An absent alert or intent is `UNKNOWN_MONITORING_ELIGIBILITY`. `validated_missed_strategy_count` and `missed_strategy_ids` stay null because the current engines do not persist a complete historical eligibility log for every strategy decision opportunity. “Could this have been detected earlier?” stays `UNTESTED`. No calibrated probability is created.

Recorded paper fills and model outcomes are linked separately from precursor inputs. Their later outcome evidence cannot enter an earlier precursor window. The result reports recorded behavior without claiming that an alert caused the move or that a detected pattern is profitable.

Outcome links also verify their source receipts at the original recorded outcome/creation clock, bounded by the report's as-of. A missing source, imported source, or source unavailable at that clock produces `UNVERIFIED_RECORDED_OUTCOME`. The original record is retained as context, but it cannot make a model intent's outcome known. Report availability distinguishes causal precursor bounds from outcome-evidence verification.

## Querying permanent memory

Memory pages support venue, canonical instrument, event family, outcome, and regime filters. Family membership includes overlapping expansion, failed-breakout, and pump-reversal tags where the actual label supports them. Regime currently remains `UNAVAILABLE`; querying `unknown` or `unavailable` selects unknown assignments, while a named regime returns no fabricated matches.

Wallet cohorts, holder concentration, contract/deployer history, beneficial owner identity, historical strategy eligibility, and calibrated probabilities are declared unavailable covariates. A present-day regime classification or token snapshot cannot be attached retrospectively as though it was known before the event.

Example read-only commands:

```bash
python -m apex_intel memory --database data/apex.sqlite3 --event-family expansion --limit 50
python -m apex_intel memory --database data/apex.sqlite3 --regime unknown --limit 50
python -m apex_intel memory-queue --database data/apex.sqlite3 --status blocked
```

Explicit reconstruction workflow, to be used only after real collection satisfies the gate:

```bash
python -m apex_intel opportunity-catalogue --database data/apex.sqlite3 --horizon 24h --limit 10
python -m apex_intel opportunity-process --database data/apex.sqlite3 --limit 1
python -m apex_intel memory --database data/apex.sqlite3 --limit 50
```

An existing label can instead be selected with `opportunity-enqueue LABEL_ID` or `opportunity-reconstruct LABEL_ID`. Read-only endpoints are `/api/replay`, `/api/heatmap`, `/api/opportunities`, `/api/opportunities/{opportunity_id}`, and `/api/opportunity-queue`.

## Retention and interrupted work

`protected_event_ids()` includes every source ID from every report revision, plus queued outcome anchors/evidence. It covers precursor, late and imported context, alerts, and model/paper outcomes. `retention_guard()` holds an immediate sidecar transaction while the journal's explicit prune command consumes that protection set. Queued or running jobs block pruning so that their not-yet-enumerated precursor evidence cannot disappear while reconstruction is pending.

Completed label evidence and reconstructed L2 epoch dependencies are also protected by the owning journal's pruning rules. The runtime does not silently prune memory records.

A process interrupted during a claimed job leaves `running` status and continues to block pruning. After verifying that the worker is no longer active, an operator can use:

```bash
python -m apex_intel opportunity-recover LABEL_ID --database data/apex.sqlite3 --reason "Worker stopped; original evidence is retained"
python -m apex_intel opportunity-enqueue LABEL_ID --database data/apex.sqlite3
```

Recovery is audited. The system does not steal another live worker's lease automatically. Gate failures and evidence-budget failures become explicit blocked jobs, with no partially complete forensic report saved.

## Verification scope

The new tests use temporary or in-memory synthetic data. They cover immutable outcomes, censored maturation, persistence beyond a page budget, retention protection, queue leases/recovery, actual receipt cutoffs, imported/late evidence isolation, actual decision joins, unknown missed-strategy eligibility, before-snapshot Binance buffering, sequence gaps/restarts, stale frames, provenance separation, exact receipt pagination, and explicit budget exhaustion.

No real historical strategy search, model fitting, profitability study, or retrospective strategy approval was run while implementing these services.
