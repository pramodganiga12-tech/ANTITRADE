# Incremental public order books

ANTITRADE v0.3 reconstructs public level-2 books from journaled exchange snapshots
and absolute-size updates. This is aggregated visible liquidity at each price.
It does not identify institutions, individual orders, hidden size, canceled orders,
or the owners of an order. The journal supplies the evidence for later replay; it
does not provide market history from before collection began.

## Collection and reconstruction

`enable_incremental_books` defaults to `true`. Binance uses its public Spot diff
stream and a bounded public REST snapshot. Delta India uses the public
`ob_updates` snapshot/update channel. Setting the flag to `false` preserves the
v0.2 Binance top-20 and Delta top-15 snapshot adapters.

The runtime first persists each `book_snapshot` or `book_delta`, then calls
`OrderBookEngine.on_event`. The engine returns a verified compatibility `book`
projection or a `quality` diagnostic. The original intelligence and paper engines
receive the projection, never an unprocessed delta. A reconstruction error clears
the executable state and requests a fresh connection/snapshot. Raw evidence is
kept, including the raw frame associated with a detected sequence gap.

Binance REST bootstrap runs concurrently with the stream reader. It waits until
the first real diff has arrived before requesting a snapshot. Stream receipts are
journaled immediately while REST is in progress; they are not relabeled with a
later timestamp. A REST snapshot behind the first received update is refetched.
The engine discards buffered ranges already incorporated by the snapshot and
requires an update range that bridges the snapshot sequence. Until that bridge
exists, the state is `awaiting_bridge`, with no executable projection. The first
projection becomes available no earlier than the REST response and every included
delta. Reconnection cancels old bootstrap tasks and starts a new epoch.

Delta's first `ob_updates` frame is a snapshot. Subsequent sequence IDs must be
exactly the prior sequence plus one. Sizes are native contract counts. The
engine verifies Delta's checksum using native strings, then converts sizes to
base-asset quantities with the exact verified contract multiplier. The checksum
uses the top ten asks, a separator, and the top ten bids; each side retains the
exchange's price and size spellings. Converting `100.00` to `100` before computing
the checksum is incorrect.

## What depth is actually known

| Source | Bootstrap and continuity | Depth boundary |
| --- | --- | --- |
| Binance Spot | REST snapshot plus buffered diff ranges; inclusive update-ID bridge | Default 5,000 levels per side in the initial snapshot. Unchanged levels outside that snapshot are unknown. The current public REST limit is 7,500 per side. |
| Delta India | Public full snapshot, exact next sequence, top-ten unsigned CRC32 | The provider advertises an all-level snapshot. The configured local level cap still applies; oversized snapshots fail instead of being silently truncated. |
| OKX Spot | Public `books`, linked previous/current sequence IDs | Provider channel depth is retained in metadata. Current `books` checksum is deprecated and unavailable; zero is not treated as a valid checksum. |
| Bybit Spot | Provider snapshot plus increasing update IDs, with explicit snapshot resets | Channel depth is retained in metadata. Skipped IDs alone do not prove message loss; `gap_detection` is `monotonic_only`. |
| Coinbase Exchange | Free `level2_batch` snapshots/updates within a connection epoch | No book sequence is supplied. Continuity is transport based, explicitly recorded as `transport_only`. |
| Deribit | Snapshot plus previous/current change-ID chain | Provider snapshot scope is retained. Native quote-notional size is divided by each level's price to obtain base quantity. |

The engine stores decimal prices as keys, retaining the original strings for
checksums. It does not trim state to the top 20 prices after each update. If a side
exceeds `orderbook_max_levels_per_side`, the book fails closed with
`BOOK_RESOURCE_LIMIT`. Public channel limits, unknown deeper levels, and local
resource caps are distinct facts in the state metadata.

For a bounded initial snapshot, the engine records the lowest verified bid and
highest verified ask. A newly observed level outside those boundaries does not
prove that every intervening price is known. If the compatibility projection
would extend into that unknown range, `BOOK_COVERAGE_EXHAUSTED` requests a new
snapshot. `full_depth_known` is true only for an accepted provider all-level
snapshot followed by validated updates. It is never true for Binance's bounded
REST bootstrap.

## Normalized raw event contract

All raw book events include these payload fields:

| Field | Meaning |
| --- | --- |
| `bids`, `asks` | Arrays of exact `[price, absolute_size]` strings. Zero size means deletion in a delta; snapshot sizes must be positive. |
| `action` | `snapshot` or `update`, matching the event kind. |
| `epoch_id` | Collector connection or per-instrument snapshot generation. Old state cannot bootstrap a new epoch. |
| `sequence_policy` | `range`, `next`, `previous`, `monotonic`, or `transport`. |
| `sequence` | Current final sequence/change ID, or null for an unsequenced transport. |
| `first_sequence` | First included update ID for a Binance range. |
| `previous_sequence` | Prior change ID for a linked-update protocol. |
| `quantity_multiplier` | Exact positive multiplier from native units. |
| `quantity_conversion` | `base`, or `quote_to_base_at_level_price` for quote-notional contracts. |
| `quantity_verified` | Whether instrument metadata verifies that conversion. |
| `snapshot_depth_limit`, `snapshot_complete`, `depth_scope` | Declared provider coverage. |
| `checksum`, `checksum_scheme` | Exchange checksum when available. Current Delta uses `delta_crc32`. |
| `event_time_verified`, `timestamp_source` | Whether the exchange supplied a usable event time. Binance REST snapshot time is receive-only. |
| `base_asset`, `quote_asset`, `market_type`, `native_symbol` | Instrument and cross-venue comparison metadata. |
| `raw` | Original exchange payload. |

The engine accepts only finite, bounded exact decimals. Duplicate decimal prices,
invalid units, crossed/locked books, empty executable sides, unsupported checksums,
sequence failures, and resource overflows invalidate the candidate atomically.
No partially updated state is published. Arithmetic stays decimal until the
small float compatibility projection; if that conversion would collapse distinct
prices or produce nonfinite values, the projection is rejected.

## Engine interface and evidence links

```python
engine = OrderBookEngine(settings)
derived_events = engine.on_event(raw_event)  # Raw event must already be journaled.
states = engine.snapshot(now_ms)            # Metadata, including explicit freshness.
depth = engine.levels(venue, symbol, limit=None)
engine.forget(venue, symbol)
```

`levels` returns base-unit decimal-string `bids` and `asks`, plus native string
`native_bids` and `native_asks`. `limit=None` returns all retained levels within
the configured cap. Invalid and unavailable states return empty level arrays.
The returned metadata includes `status`, `valid`, `synchronized`, `resync_required`,
sequence policy, coverage boundaries, checksum status, observed times and source
provenance. Status progresses through `awaiting_snapshot`, `awaiting_bridge`
(Binance), and `synchronized`; a failure changes it to `resync_required`.

`continuity_verified` describes protocols with an enforceable sequence chain.
`sequence_contiguous` is true only for an exact `+1` protocol, preserving the
legacy engine's interpretation of that field. Binance ranges and linked sequence
IDs may jump while their continuity remains valid. Monotonic and transport-only
feeds never claim verified gap detection.

`analysis_sequence` is a separate local counter for compatibility engines. It
starts at zero for a snapshot and advances for accepted updates, allowing a
provider's valid linked-sequence reset without reporting a false legacy gap.
An empty same-native-sequence keepalive repeats that local counter, so the paper
engine does not consume the same displayed snapshot again. Native `sequence`
and the accepted raw update count remain available for audit.

Compatibility projections contain at most two `source_event_ids`: the epoch's
snapshot and the most recently applied raw event. `sequence_chain` identifies the
snapshot sequence, current sequence and number of accepted updates. Replay must
read the intervening journal records; two IDs alone are not the complete evidence.
Each projection also contains a compact `book_change_summary` with added and
reduced visible base quantities by side. These are size changes, **not measured
cancellations or identified executions**. A reduction can have multiple causes.
For a first observation outside the known snapshot range, the previous size is
unknown: the engine increments `unknown_prior_size_level_count` and excludes
that level from added/reduced totals instead of assuming the prior size was zero.
Trade correlation is a separate, explicitly approximate research calculation.

Replay must include pre-snapshot records in the selected Binance epoch because
REST responses can arrive after diffs needed for its bridge. Reading only the
snapshot and later receipts can leave an incomplete bootstrap. Both exchange
event time and actual receipt time constrain an as-of replay. The engine does no
wall-clock rejection internally; live freshness enforcement belongs to runtime,
and `snapshot(now_ms)` reports freshness relative to the caller's clock.

## Resource defaults and validation

| Setting | Default |
| --- | ---: |
| `orderbook_snapshot_depth` | 5,000 |
| `orderbook_max_levels_per_side` | 10,000 |
| `orderbook_max_buffered_deltas` | 2,000 |
| `orderbook_projection_depth` | 20; Delta compatibility projection uses at most 15 |

The bootstrap buffer also limits retained changed-level rows to four times the
per-side state cap. Total tracked books cannot exceed `max_symbols`. A resource
limit is an observable invalidation, not a reason to present truncated state as
complete. Larger configured depth also increases public API request weight,
journal growth, replay cost and local memory requirements.

The tests use synthetic protocol fixtures and mocked transports to verify decimal
identity, deletes/replacements, sequence failures, buffer/snapshot ordering,
checksums, inverse-unit conversion, atomic invalidation, coverage boundaries,
reconnect cancellation and bounded provenance. These tests establish software
correctness for those cases. They do not validate market predictions or strategy
profitability. No real historical strategy search is part of this implementation.

Live band measurement uses `measurement_depth`, an internal Decimal view restricted
to its declared distance from mid plus the best quotes needed for the reference
price. It retains the full book's original known-range metadata and does not
truncate the raw journal or reconstructed state. Cached sorted price indexes are
updated on inserts/deletions and replaced on snapshots; sequence, checksum and
crossed-book validation remain mandatory. Four depth bands are accumulated in one
pass. This avoids repeatedly formatting and reparsing every distant level on the
same event loop that receives live packets. The synthetic before/after measurement
is recorded in `orderbook_performance_validation.json`; real runtime latency must
still be observed separately.
Band membership compares original Decimal prices with shared exact price edges,
independently of ambient arithmetic precision. Rounded descriptive centroid
distances never decide whether a level belongs inside a band.

Explicitly scoped trade-only diagnostics (`channel="trades"`,
`resync_required=false`, and a recognized trade sequence/publication code) reset
flow consumers without discarding an independently verified L2 chain. Unscoped
quality faults, actual book failures and transport failures remain fail-closed.

## Primary protocol references

Checked against the public documentation on 27 December 2026:

- [Binance Spot diff-depth and bootstrap procedure](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly)
- [Binance Spot REST depth limits and request weights](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md#order-book)
- [Delta public ob_updates snapshot, sequence and checksum specification](https://docs.delta.exchange/#ob_updates)
- [OKX public market-data channels](https://my.okx.com/docs-v5/en/?language=python#websocket-api-public-channel-order-book-channel)
- [Bybit public orderbook stream](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook)
- [Coinbase Exchange WebSocket channels](https://docs.cdp.coinbase.com/exchange/websocket-feed/channels)
- [Deribit public book subscription](https://docs.deribit.com/#book-instrument_name-interval)
