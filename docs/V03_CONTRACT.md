# Version 0.3 integration contract

The v0.1/v0.2 interfaces remain compatibility surfaces. The new path is:

1. A collector emits `book_snapshot`/`book_delta` with exact decimal strings, raw
   payload, original receipt, verified event time where available, epoch and policy.
2. The single writer journals the raw event before reconstruction.
3. `OrderBookEngine` checks provenance, units, boundaries, sequence and supplied
   checksum, atomically applies absolute-size changes/deletions, and emits a compact
   compatibility `book` or quality failure. No missing updates are guessed.
4. Runtime journals the derived book before lifecycle, radar or paper use. Deep
   metrics access the same engine's known levels. Epoch/quality boundaries reset
   affected evidence. Original raw sequences remain available for audit.
5. Compact lineage records snapshot/current IDs and epoch/sequence-chain metadata;
   the intervening raw history stays in the durable event journal.

Sources remain `live`, `import` or `fixture`; one book epoch cannot mix them.
Display imports reach the technical engine only. Replay uses an isolated engine
and does not call live signals, paper execution or strategy-search callbacks.

## Added settings

| Setting | Default | Purpose |
| --- | ---: | --- |
| `enable_incremental_books` | true | Core Binance/Delta incremental feeds |
| `orderbook_snapshot_depth` | 5000 | Binance bootstrap request, validated up to 7500 |
| `orderbook_max_levels_per_side` | 10000 | Local reconstruction cap; oversized books fail visibly |
| `orderbook_max_buffered_deltas` | 2000 | Bootstrap-message cap, with an additional entry budget |
| `orderbook_projection_depth` | 20 | Existing-engine projection; Delta at most 15 |
| Four new venue enable flags | false | Explicit OKX/Bybit/Coinbase/Deribit opt-in |
| `replay_event_budget` | 100000 | Bounded receipt-prefix reconstruction work |
| `forensics_event_budget` | 100000 | Bounded source/evidence forensic work |
| `cross_venue_window_seconds` | 120 | Comparison window |
| `cross_venue_max_skew_ms` | 2000 | Maximum receipt alignment difference |
| `microstructure_sample_ms` | 1000 | Deep-depth sampling cadence |
| `microstructure_history_samples` | 300 | In-memory metrics; raw journal remains durable |

All six venues share the global active-symbol budget. The optional profile chooses
one BTC instrument per venue and a 50,000-level cap because the observed Coinbase
snapshot exceeded 10,000 levels per side. This does not guarantee every future
instrument book will fit or that every host can sustain all six feeds.

## Storage and read paths

Event-store schema 3 adds receipt/epoch/checkpoint indexes while preserving rows,
counters and account outputs. Stop collection and back up all databases before
upgrading an existing installation. No new runtime dependency or hosted service
is introduced.

The `.opportunities.sqlite3` sidecar stores permanent outcomes, immutable report
revisions/source references/audit and explicit jobs. Interrupted workers require
audited recovery. CLI pruning holds research and memory guards; pending work
blocks deletion. Protected L2 evidence includes raw epochs and relevant quality
faults, not only the final projection. Automatic deletion/vacuum stays disabled.

The HTTP API remains read-only. Historical reconstruction uses bounded independent
SQLite readers with consistent snapshots and at most two concurrent reconstruction
queries. Page views never start research. Opportunity Forensics describes actual
outcomes; the separate strategy-search cycle remains opt-in and data-gated.

Offline tests exercise synthetic correctness cases. Short public checks support
only their observed protocol/reconstruction scope. Native-browser visual rendering,
multi-day reliability, real historical strategy performance and ML calibration
remain unestablished.
