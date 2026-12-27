# Event database and research laboratory

This module implements deterministic observation-window labels, a causal event
query, alert forensics and chronological split construction. It does **not** run
strategy discovery, fit a prediction model, calculate an accuracy claim, or place
an exchange order. No real historical strategy search was performed during this
development. Automated tests use synthetic fixtures in temporary databases.
Version 0.2 adds a separate [governed strategy laboratory](STRATEGY_LAB.md); this
document describes the unchanged event-reconstruction module and its base gate.

## What is persisted

The local SQLite database uses WAL and `synchronous=FULL`, schema version 2.
Raw normalized events retain their unique source identity, exchange timestamp,
first collection timestamp, venue, canonical instrument, provenance and payload.
The unique event identity prevents retransmissions from being counted twice. A
retransmission does not move the original receive timestamp. A conflicting
payload with the same identity raises an error instead of corrupting the record.
Raw event updates are prohibited by a database trigger.

Version 2 migrates existing version-1 databases in place and backfills counters
once at startup. Thereafter SQLite insert/delete triggers maintain counts in the
same transaction as the underlying records. `stats()` reads a small counter table
and uses indexed first/last timestamp lookups; it does not repeatedly scan days of
raw events during dashboard updates. Counter updates roll back with failed writes
and remain correct for commits through another database connection. The event
processing runtime still owns one connection on one thread; stop the application
before archive imports or maintenance. A migration can take time on a large
existing database and completes before collectors start.

Signals, simulated fills, restart state and event labels have separate tables.
`commit_outputs(signals=(), paper_trades=(), states=None)` persists generated
outputs and paper-account state in one transaction. Ingestion is a separate
durable transaction. A process crash after ingestion but before processing can
leave a received event without outputs; automatic exactly-once processing is
**not** claimed. Runtime checkpoints determine whether an explicit recovery or
replay is appropriate. Replay itself never executes orders.

`replay()` orders records by `(received_ts_ms, insertion id)`. This captures the
original knowledge order, including late arrivals and ties. It does not reorder
the world to make a historical signal look earlier.

Operational retention is a target, not an automatic deletion policy. The explicit
`prune(before_received_ts_ms, limit=10000)` method removes a bounded batch of raw
events while preserving events referenced by signals, simulated fills and research
labels, including research anchors. The deletion limit applies after excluding
protected evidence, so old protected rows cannot prevent later eligible rows from
being removed. Scanning a large audit history can still take time. Signals,
simulated fills and account state are not removed. SQLite freed pages are reused; pruning
does not automatically shrink the file. Do not manually delete a database needed
for reproducible research. The runtime's disk ceiling stops new collection.

Version 0.2's CLI prune also opens the research sidecar under a retention guard.
It preserves all source IDs referenced by registered datasets, attempted trials,
sealed models, prospective intents/outcomes and unfinished shadow positions.
Pruning fails closed while a research run is active or awaiting recovery. The
guard prevents a new research writer racing the protection snapshot. Direct
`EventStore.prune` callers must supply the guard's IDs through `extra_protected_ids`;
the CLI performs that integration. Stop collection before maintenance and back
up all three databases together.

## Point-in-time evidence

`ResearchLab.point_in_time(cutoff_ms, venue=..., symbol=..., kind=...,
window_ms=..., limit=10000)` includes an event only if:

1. Its exchange event timestamp is at or before the decision cutoff.
2. Its original receive timestamp is also at or before that cutoff.

The returned `MarketEvent` records are suitable for explicit deterministic
feature replay. A late-arriving trade is not retroactively visible. A newly
downloaded historical candle cannot masquerade as a historically received
observation. A result exceeding the requested bound raises an error; it does not
silently provide an incomplete feature sample.

The two timestamp conditions are necessary, but they do not prove completeness
of the feed, authentic source contents, point-in-time universe membership, or
absence of survivorship bias. The quality report exposes those limits.

## Historical CSV import

Use the local CLI or this Python function:

```python
from apex_intel.storage import EventStore
from apex_intel.research import import_candles_csv

with EventStore("data/apex.sqlite3") as store:
    receipt = import_candles_csv(
        store,
        "my_verified_candles.csv",
        venue="binance_spot",
        symbol="BTC/USDT",
        interval_ms=60_000,
        source_url="https://data.binance.vision/",
    )
```

The exact required header is:

```csv
open_ts_ms,open,high,low,close,volume
```

No sample market rows are included in this document. Supply real archive values.
Times are integer UTC milliseconds. Rows must be strictly chronological and
unique. OHLC prices must be positive and finite; the high/low bounds must contain
the open/close; volume is nonnegative. The declared interval determines the close
time. Unclosed or future candles, duplicate column names, invalid timestamps,
nonfinite values and backdated `received_ts_ms` columns are rejected. Files are
bounded to 64 MiB. One invalid row rolls back the entire batch.

Imports keep the **actual import time** as their receive time and are marked
`source="import"`. An HTTPS source URL is recorded as declared provenance; the
importer does not authenticate that claim or contact the URL. The schema never
invents missing L2, OI, funding, aggressor side, on-chain data or whale identity.
Archive-only or fixture histories cannot open the prospective reconstruction
gate. This limitation is explicit even if archive prices themselves are useful.

## Validation gate

`ResearchLab.quality_report()` is read-only. Production `require_ready()` always
uses at least seven days of continuous valid closed candles. It checks provenance,
OHLC structure, timestamp plausibility, interval continuity, overlapping/duplicate
bars and bounded-scan completeness. Every observed candle stream must pass.
Repeated live/archive observations of the same candle interval are coalesced only
when their OHLCV values agree exactly. The earliest received live observation is
preferred; the full raw journal and its individual receipt times are preserved.
Conflicting OHLCV records close the gate. Fixture contamination closes the gate
even when a matching live observation exists. It returns separate fields for:

| Field | Meaning |
|---|---|
| `event_reconstruction_allowed` | Closed-candle structural gate passes for observed streams |
| `historical_strategy_search_allowed` | False in this reconstruction module; the separate StrategyLab has an explicit opt-in and reuses the strict live-data gate |
| `predictive_training_allowed` | Always false; no training pipeline exists in this release |
| `point_in_time_microstructure` | Separate availability and continuity status for trades, books and universe events |

A structurally verified candle stream is not a claim of authenticated source
contents, complete depth history, calibrated probability, executable liquidity or
universe-wide validation. Microstructure continuity remains unverified in this
version even when snapshots are available. The UI's gate report is a snapshot;
run the validation command again after collecting more data.

The default validation work budget is 100,000 candles. It is configurable through
`ResearchLab(store, max_candles=...)`, `research_validation_bar_budget`, or the
quality CLI's `--scan-budget`. Hitting it closes the gate; increase the measured
work budget or explicitly partition a dataset before treating coverage as validated. Nothing
silently truncates and passes. At one-minute resolution, one instrument needs
10,080 intervals for seven days; multiple instruments share the scan budget.

The default operational retention target of seven days cannot support robust
seven-day forward labels plus feature warmup and subsequent evaluation. Increase
retention and the disk budget before a prospective study. The application does
not make that decision by deleting old evidence automatically.

## Expansion events and controls

`label_event(anchor, future, horizon_ms)` uses a closed anchor candle's close as
the entry **reference** price. It is not a simulated fill. Labels describe future
outcomes and must never become pre-event features. Supported production horizons
are 1 hour, 4 hours, 24 hours and 7 days.

| Class | Maximum favorable excursion from the anchor close |
|---|---|
| E1 | 20% inclusive to less than 50% |
| E2 | 50% inclusive to less than 100% |
| E3 | 100% inclusive to less than 200% |
| E4 | 200% inclusive to less than 500% |
| E5 | 500% or greater |

Every future interval must exist, be consecutive and belong to the same venue,
canonical instrument and interval. Missing or incomplete horizons are **censored**,
not counted as controls. The labels include MFE, MAE, final close return, the
peak candle's time, first threshold candle interval, source event identities and
the time at which the complete outcome became available. That availability is
the maximum receipt time of **both the anchor and every future candle**; a late
anchor cannot make its reference price appear known earlier. The separate
`anchor_available_ts_ms` field preserves when that price actually became known.

A failed breakout is defined here as MFE of at least 2% followed by a horizon-end
close at or below the anchor close. A pump reversal requires E1 or larger and a
retracement of at least half the peak gain by the horizon-end close. These are
explicit, adjustable research definitions, not established profitable rules.
Non-expansion windows without that failed-breakout condition are controls. All
controls are selected on the same observation grid as expansion windows.

`ResearchLab.reconstruct(horizon_ms, venue=None, symbol=None, persist=False)` uses
non-overlapping fixed observation windows, avoiding an exaggerated count of many
overlapping versions of one move. It does not claim to discover every market
event. Censored catalog entries can mature once their horizons become complete;
completed labels cannot be silently changed. A changed labeling methodology
requires a new version/identity.

Candle extrema do not identify exact intrabar timing or prove that a quoted high
could have been traded. Do not interpret MFE as earned profit. Costs and simulated
execution are tracked by the separate paper engine.

## Descriptive alert-outcome forensics

`ResearchLab.forensics(horizon_ms, anchor_tolerance_ms=60000)` is explicitly gated.
It examines PRE_BREAKOUT and BREAKOUT_CONFIRMED alerts. A match must use the same
venue and canonical symbol and precede an observation anchor by no more than the
declared tolerance. A later alert cannot be credited with predicting an earlier
window. Censored and unmatched observations are excluded from false-alert
denominators. Lead time is an interval because threshold crossing is known only
within its candle. An expansion window without a matched alert is reported as an
**unalerted expansion window**. It is not counted as a validated missed opportunity:
the engine might not have been monitoring, or required data might have failed its
quality gate. The output explicitly reports monitoring eligibility as unverified
and leaves validated missed-opportunity count unset.

Alert matching uses a subsequent candle-boundary reference within the declared
tolerance. That reference close is not necessarily known when the alert fires,
and it is not an executable entry price. These are descriptive candle-boundary
outcomes; the false-alert fraction is defined only against the stated expansion
threshold and sampled anchors. It is not a trading-performance or recall claim.

## Walk-forward split construction

`purged_walk_forward(samples, train_size=..., test_size=..., step_size=None,
embargo_ms=0, expanding=True)` accepts samples with `id`, `feature_ts_ms` and
`label_end_ts_ms`; an optional `available_ts_ms` must not exceed feature time.
Actual outcome receipt should be supplied as `outcome_available_ts_ms` and/or
`label_available_ts_ms`. If both are present, the later one governs availability.
It sorts chronologically, rejects duplicate identities, uses non-overlapping
out-of-sample windows and removes training samples until the maximum of their
label horizon end and actual label receipt, plus embargo, strictly precedes the
next test period. Earlier test observations can join later training only after
those conditions are satisfied. When outcome receipt is absent, the helper uses
label-end time as an explicit assumption and reports outcome availability as
unverified; it does not certify that those labels were historically knowable.

This function constructs folds. It does not train, optimize, certify a strategy,
compute a Deflated Sharpe Ratio, or report performance. Those research layers
remain future work after the required data, source, universe and validation
controls are in place.

## Verification

Run the full test suite from the project root. Focused commands are:

```bash
python -m unittest discover -s tests -p 'test_storage.py' -v
python -m unittest discover -s tests -p 'test_research.py' -v
```

Tests cover durable restarts, transaction rollback, duplicate conflicts, late
events, causal cutoffs, finite numbers, source gating, incomplete horizons,
category boundaries, censored-label maturation, exact instrument matching,
false alerts and overlapping-label purging. Fixture success is a functional code
check, not evidence of trading performance or live feed reliability.
