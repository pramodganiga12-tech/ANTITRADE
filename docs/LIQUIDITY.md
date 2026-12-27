# Pre-accumulation and liquidity intelligence

`apex_intel/liquidity.py` adds an independent, live observation overlay to
ANTITRADE. It preserves the original seven-state lifecycle. Its alerts are
research hypotheses, have a fixed lifetime, and cannot request paper or real
orders. No external service, model token, RPC subscription or paid dependency is
required.

The implementation observes normalized public trades, bounded depth snapshots
and, when available, verified perpetual open interest. It does not infer trader
identities from print size or turn visible depth changes into supposed order
cancellations.

## Interface and integration

```python
from apex_intel.liquidity import LiquidityEngine, LiquidityParameters

engine = LiquidityEngine(settings)
alerts = engine.on_event(normalized_market_event)
rows = engine.snapshot(now_ms)
engine.forget(venue, canonical_symbol)  # after subscription rotation
```

`LiquidityParameters` is an optional keyword argument to the constructor for
explicit research threshold changes. It is a validated, immutable dataclass.
The active parameters and threshold version are returned in the snapshot and in
activation alerts.

The runtime journals returned alerts in the existing event store. It must not
pass these alerts to the legacy paper entry callback. The overlay also uses
distinct state names: even an accidentally forwarded liquidity alert has none
of the existing paper entry/exit state names.

### Settings

| Setting | Default | Meaning |
| --- | ---: | --- |
| `liquidity_window_seconds` | 60 | Current observation window; the immediately preceding equal-length window supplies the trade baseline |
| `liquidity_alert_cooldown_seconds` | 120 | Minimum interval between activations of the same hypothesis for a market |
| `min_trades` | Existing setting | Required executed-print count in each of the current and baseline windows |
| `stale_after_ms` | Existing setting | Maximum data age and permitted trade/book stream gap |
| `max_event_lag_ms` | Existing setting | Maximum event-to-receipt delay for exchange-timestamped observations |
| `max_clock_skew_ms` | Existing setting | Tolerated exchange clock lead |
| `max_symbols` | Existing setting | Concurrent active compute budget; released by `forget`, not a lifetime catalogue limit |
| `max_spread_bps` | Existing setting | Spread threshold that suppresses pre-accumulation inference and supports a deterioration warning |

Both trade windows must have actually elapsed after startup/reset. With the
default window this is at least 120 seconds; no fabricated baseline is inserted.
Book-only activity cannot produce a healthy pre-accumulation hypothesis. All
overlay activations require fresh, verified trade and book observations, even
when a particular observation concerns depth or open interest.

## Facts, inferences and unavailable information

Every market row separates these categories:

- `facts`: measured counts, ratios, executed flow, price change and observed
  depth changes.
- `inferences`: explanations for currently active hypotheses, expressed with
  qualified language.
- `unavailable`: measurements that cannot be established from the actual input,
  including missing or unverified OI/funding context.
- `limitations`: stable interpretation constraints, including aggregation,
  bounded depth, instrument separation and lack of calibrated probabilities.

The normalized venue and canonical instrument form the state key. For example,
Binance `BTC/USDT` and Delta `BTC/USD:PERP` remain separate. The implementation
does not pool quote volume across USD and USDT, compare spot and perpetual OI,
or fabricate a cross-venue lead/lag result from differently timestamped streams.

Executed-print frequency is the count of normalized observed print events, not
investors or necessarily individual executions. Binance aggregate-trade events
and Delta trade events have different aggregation semantics. Ratios are always
within one instrument and venue.

## Hypotheses and explicit thresholds

The default thresholds are reviewable heuristics. They are not optimized
parameters, evidence of profitability, or calibrated forecast probabilities.

| Hypothesis | Required observations | Interpretation limits |
| --- | --- | --- |
| `PRE_ACCUMULATION_WATCH` | Current quote-volume rate **or** executed-print frequency is at least 1.5 times the previous window; aggressive sells account for at least 0.65 of current quote volume; absolute first/last price change is at most 10 bps; high/low range is at most 30 bps; no qualifying depth deterioration or spread problem | Stable price under selling is absorption-like evidence. Accumulation and future direction remain unproven. |
| `ABSORPTION_PERSISTENCE` | The pre-accumulation conditions hold; each of 3 adjacent non-overlapping subwindows has at least `max(2, ceil(min_trades / 3))` prints, sell share at least 0.65, absolute return at most 10 bps and range at most 30 bps | Persistence is measured across distinct time partitions, not by repeatedly reevaluating the same unchanged snapshot. |
| `BID_REPLENISHMENT_WATCH` | At least 2 separate depletion/recovery cycles at the **same bid price** in one window, paired with actual aggressive selling at that exact price | Observed quantity recovery supports replenishment-like inference. It cannot prove iceberg orders, one participant or causal order-level replenishment. |
| `LIQUIDITY_DETERIORATION` | Comparable displayed bid depth falls at least 0.30; or spread exceeds the configured spread limit; or spread is at least twice the comparable earlier observation | Weaker observed execution conditions are measurable. Actual cancellations and invisible liquidity remain unknown. |
| `LIQUIDITY_MIGRATION_WATCH` | A quantity-weighted displayed-depth centroid changes at least 5 bps on either side, using common visible prices with sufficient overlap | This describes bounded depth redistribution, not tracking particular resting orders across prices. |
| `LARGE_EXECUTED_PRINT` | A current executed print is at least 5 times the **preceding window's** median quote-sized print | Print size cannot identify a whale, wallet, beneficial owner or trading intent. |
| `SUPPLY_PRESSURE_WATCH` | Elevated activity as above and sell share at least 0.65, accompanied by price decline greater than 10 bps or comparable bid-depth decline at least 0.30 | Distribution-like supply pressure does not establish holder distribution or a short entry. |
| `OI_PRICE_DIVERGENCE` | Verified base-denominated OI and the same perpetual's mark price move in opposite directions; absolute OI change at least 0.03 and absolute price change at least 5 bps across at least one window | OI increases/decreases cannot identify which side initiated, whether holders changed, or whether liquidations caused the move. |

Other defaults:

| Parameter | Default |
| --- | ---: |
| Minimum displayed bid depletion in a replenishment cycle | 0.10 of the original quantity |
| Minimum executed sell quantity between the relevant snapshots | 0.05 of the original displayed bid quantity |
| Required displayed recovery | At least 0.80 of the original quantity, and an increase from the depleted observation of at least 0.10 of the original quantity |
| Minimum common-price depth coverage | 0.80 of **both** the older and newer side's visible quote depth |

### Replenishment chronology

A cycle requires an earlier observed bid, aggressive selling at that exact
price, a later observation with lower quantity, then a further observation with
quantity recovered. Each cycle retains the identities of the earlier book,
executed sells, depleted book and recovered book. A recovered cycle is consumed
once. Repeated identical snapshots or repeated sequence numbers cannot count it
again.

An unchanged book after a sell is insufficient. A buy, a sell at a different
price, or an execution timestamped before the earlier exchange-timestamped book
is insufficient. A missing price clears that pending cycle: it may simply have
crossed the bounded snapshot's visible boundary. Depletion and reappearance at
different prices are not treated as replenishment at one price.

For Binance partial depth, only local receive time is available. The overlay
uses receipt order, explicitly reports exchange-to-client book latency and
exact execution/book causality as unavailable, and qualifies the inference.
Where both books have verified exchange timestamps, the execution must also be
within that exchange-time interval.

### Comparable depth and centroid calculations

Depth comparison uses a recorded observation at or just before one window ago.
That observation must be no more than `stale_after_ms` older than the intended
boundary and must have the same scope. The actual comparison duration is
returned as `depth_comparison_seconds`.

For each side, only prices visible in both observations are comparable. Common
price coverage is the smaller of its share of the earlier visible quote depth
and its share of the later visible quote depth. Below the default 0.80 coverage,
depth change and migration are unavailable. The metric
`bid_levels_no_longer_visible` is only a count of prices no longer in the bounded
observation, never a cancellation count.

`common_bid_depth_change` and `common_ask_depth_change` are fractional changes
in quote depth at common prices. The centroids are quantity-weighted means of
those common prices. Their movement in basis points measures the redistribution
of observed quantity within the comparable part of the book.

### Open interest and native funding

OI is accepted only for a canonical `:PERP` instrument when normalized quantity
verification is true and `open_interest_unit` is `base`. Explicitly unverified
units fail closed; contracts are not silently interpreted as base quantity. If
both `open_interest` and `open_interest_base` are present, they must agree. OI
may be zero, but a zero earlier observation cannot provide a change ratio.

OI comparisons require at least one full window between observations and a
fresh latest OI tick. OI stream gaps clear that comparison history. The snapshot
reports the actual `oi_comparison_seconds`, with price change taken from the
same pair of mark-price/OI observations. It does not mix OI ticks with another
venue's price.

Delta's currently unverified native funding number is retained as
`funding_rate_native`, accompanied by its declared unit, verification flag and
age. The overlay does not guess fraction-versus-percent semantics, convert it
to an annual rate or use unverified funding as a directional signal. Stale native
funding remains visibly stale context rather than being silently refreshed.

## Lifecycle, expiry and cooldown

Several independent hypotheses can coexist for one market. This overlay does
not insert a new state into the original seven-state machine.

An activation has a fixed `expires_ts_ms = created_ts_ms + window_ms`. New
snapshots do not extend that time. Each hypothesis view reports age, remaining
milliseconds and qualitative evidence freshness:

- During the first half of its lifetime it is `fresh`.
- In the second half it is `aging`; a previously `corroborated` confidence label
  is reduced to `limited`.
- At the deadline it is `expired`, even when no further event arrives.
- Stale/missing data makes it `unavailable`; observations that no longer meet
  the explicit conditions remove it from the currently active inferences.

No freshness value is a win probability. Every probability field remains null.
`corroborated` means the documented persistent or joint observations are present;
it does not mean statistically validated confidence.

On the next market event, elapsed hypotheses produce a journalable
`HYPOTHESIS_EXPIRED` transition referencing the original alert. Data faults or
conditions that cease to hold produce `HYPOTHESIS_INVALIDATED`. Both transitions
carry `hypothesis_kind` to identify the hypothesis being ended. A fresh activation
requires a new supporting observation, complete current quality gates and the
per-kind cooldown. An old large print or old replenishment recovery cannot
activate repeatedly solely because its event remains in a rolling window.

## Data quality and resource bounds

Only `source="live"` trade/book/ticker events and live quality notifications are
processed. Imports, fixtures and history-display candles are excluded. Unit
tests create synthetic in-memory events using the live contract to test these
rules; production collectors never receive those fixtures.

The overlay rejects nonfinite or nonpositive trade/depth quantities,
inconsistent quote quantity, unverified trade units/side/time, crossed books,
conflicting timestamp provenance, receipt regression, exchange timestamp
regression, excessive event delay and excessive future timestamps. Independent
ticker channels maintain separate exchange-time ordering. Numeric overflow
blocks observations instead of leaking infinity into JSON.

Event identities and available exchange trade IDs are deduplicated. Reobserving
the same atomic book sequence with unchanged content refreshes observation
freshness; changing content under that sequence is rejected. Atomic snapshot
sequence gaps are permitted. Contiguous feeds must preserve sequence order.

Disconnect/error quality events reset the affected market or venue's rolling
evidence and invalidate active hypotheses. Informational connection notices do
not reset evidence. Trade or book gaps beyond the staleness setting require
fresh warmup. One venue's fault cannot reset another venue.

Per active market, storage is bounded to:

- 20,000 executed prints, retained for at most two observation windows.
- 2,400 book observations, at most one retained observation per second.
- 1,200 verified OI observations.
- 256 replenishment cycles.
- 40,000 recent event/trade identity keys.
- At most 100 accepted price levels per book side and one pending replenishment
  record per currently visible bid price.
- One current/history record for each of the eight implemented hypothesis kinds.

Overflow that truncates a relevant statistical window blocks inference until
that affected window passes. These are active memory limits, not lifetime asset
or research-catalogue ceilings. The runtime releases a market's buffers with
`forget(venue, symbol)` during subscription rotation.

Feature evaluation is paced to at most once per second for each event kind and
market; event ingestion, quality checks, chronological pairing and expiry checks
still process every eligible event. Snapshot views recheck present conditions,
staleness and expiry so pacing cannot leave a stale bullish flag visible.

## Alert and snapshot schemas

Activation alerts preserve the existing event-store keys:

```text
id, created_ts_ms, venue, symbol, state, previous_state,
evidence, evidence_event_ids, metrics, quality, probability
```

They add:

```text
channel="liquidity", hypothesis=true, hypothesis_kind, expires_ts_ms,
source_event_id, research_only=true, threshold_version,
facts, inferences, unavailable, confidence, parameters
```

All contributing observations for the persisted alert metrics and its trigger
are included in `evidence_event_ids`, with duplicates removed. No future event
is included. End transitions additionally carry `original_signal_id`.

Snapshots return one row per active venue/instrument. They include `state` as a
display summary, `quality`, `blockers`, `metrics`, the fact/inference/unavailable
lists, `hypotheses`, `active_hypothesis_count`, parameters and data-quality
counters. A market with no active hypothesis displays `OBSERVING`.

Each hypothesis exposes `kind`, `status`, `active`, `created_ts_ms`,
`expires_ts_ms`, `age_ms`, `remaining_ms`, `evidence_freshness`, qualitative
`confidence`, `signal_id` and null `probability`. Snapshot evidence ID previews
are limited to the final 20 IDs and explicitly report `evidence_event_count`
and `evidence_event_ids_truncated`. The persisted alert contains the complete
evidence ID list; a display preview does not claim to be the complete audit.

### Principal dashboard metrics

| Group | Keys |
| --- | --- |
| Windows and executed flow | `window_seconds`, `observation_seconds`, `trade_count`, `baseline_trade_count`, `quote_volume`, `baseline_quote_volume`, `base_cvd`, `flow_imbalance`, `sell_fraction`, `trade_frequency_per_second`, `relative_trade_frequency`, `relative_quote_volume` |
| Price and print size | `price`, `price_change_bps`, `range_bps`, `large_print_median_multiple`, `large_print_count`, `large_print_side`, `large_print_event_id` |
| Persistent absorption and replenishment | `absorption_buckets`, `absorption_bucket_total`, `replenishment_count`, `replenishment_total_count`, `replenishment_price`, `replenishment_event_id` |
| Bounded depth | `book_scope`, `spread_bps`, `spread_ratio`, `bid_depth_quote`, `ask_depth_quote`, `common_bid_depth_change`, `common_ask_depth_change`, `common_bid_depth_fraction`, `common_ask_depth_fraction`, `bid_centroid_move_bps`, `ask_centroid_move_bps`, `bid_levels_no_longer_visible`, `ask_levels_no_longer_visible`, `depth_comparison_seconds` |
| Derivatives context | `open_interest_base`, `open_interest_change_fraction`, `oi_price_change_bps`, `oi_comparison_seconds`, `funding_rate_native`, `funding_rate_unit`, `funding_rate_unit_verified` |
| Freshness | `trade_age_ms`, `book_age_ms`, `book_transport_lag_ms`, `oi_age_ms`, `funding_age_ms` |

Fractional changes and fractions in this API are dimensionless ratios, not
confidence percentages. Null means unavailable and must not be displayed as
zero. `large_print_side` refers to the largest print, while
`large_print_event_id` is the latest print meeting the size threshold and is used
only as the activation support identity.

## Verification

Run:

```bash
python -m unittest tests.test_liquidity tests.test_intelligence tests.test_paper -v
```

The liquidity tests cover two-window warmup; early sell-dominant absorption-like
observations while the legacy state stays at `RADAR`; unchanged legacy states;
fact/inference separation; baseline frequency and volume comparisons; large
prints; audit identities; no paper entries; timer-only expiry and decay;
invalidation and supply pressure; same-price replenishment; repeated snapshots;
wrong-side, wrong-price and chronologically impossible pairs; bounded depth
boundary movement; deterioration and migration; duplicate trade envelopes;
source isolation; clock/order faults; invalid units and numeric values; sequence
semantics; disconnect/staleness reset; per-venue isolation; verified OI and
unverified funding handling; resource overflow; rotation and deterministic replay.

These are synthetic protocol and logic checks. They are not historical strategy
searches, live performance validation, profitability evidence or a reason to
trade real funds.
