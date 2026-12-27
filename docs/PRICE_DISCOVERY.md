# Cross-venue price discovery and displayed-depth research

These descriptive services submit no orders, fit no models and do not change the
legacy paper-entry callback. Values are uncalibrated and retain time/evidence limits.

## Identity and time

`PriceDiscoveryEngine` uses active metadata verifying base, quote, market type and
quantity units. Books must be synchronized, fresh, finite and non-crossed. Imports
and fixtures never become live comparisons. Quality faults, reconnects and receipt
regressions clear affected windows. Both market time and original receipt limit
an as-of view; later samples cannot be pulled into an earlier comparison.

Groups require identical `(base_asset, quote_asset, market_type)`. USD, USDT and
USDC are not interchangeable. Spot and perpetual prices are separate groups;
their basis is available only when base and quote match and receipts align.
Deribit inverse amounts are converted by the adapter before base-unit comparison.
Default windows are 120 seconds with a 2,000 ms cross-venue receipt-skew limit.

| Output | Method | Limitation |
| --- | --- | --- |
| Price divergence | Mid versus the group's median; pair premium `(right/left-1)*10000` bps | No assertion of executable arbitrage |
| Relative anomaly | Current premium versus at least 30 prior aligned samples; median and 1.4826×MAD | Zero variation gives no score; absolute score≥3.5 is exploratory |
| Lead/lag | Log-return correlation from actual adjacent receipt-second samples, lags −3..+3 seconds; both endpoints aligned | At least 30 pairs per lag; seven tested lags disclosed; no interpolation, significance or causal claim |
| Flow agreement | Verified quote-flow imbalance, a ±0.1 deadband and majority share over at least two full eligible venue windows | Silent omissions in a provider trade feed can remain undetectable |
| Volume migration | Each eligible venue's quote-volume share in the early versus late half-window | Like-for-like included venues only; percentage-point share change |
| Spot/perpetual basis | Aligned perpetual mid relative to same-quote spot | No funding forecast or margin/quote equivalence |

Observed seconds remain sparse; flat/missing series produce unavailable
correlations. Trade buffers are bounded and an overflow window is ineligible until
missing observations age out. Receipt clocks reflect provider batching and network
paths, so the apparent leader is not established as the cause of a market move.

## Deep-liquidity measurements

`MicrostructureEngine` samples the reconstructed known depth once per second by
default. Bands at 10/25/50/100 bps around the current midpoint report base/quote
size, level counts, quantity-weighted distance centroids and completeness within
the known published range. A changed level beyond a bounded snapshot cannot prove
that all intervening depth is known.

Comparable adjacent samples show positive depth-loss fractions and changes in
distance centroids. These describe fragility and relative migration, not ownership
or why liquidity moved. Stale gaps, future/mismatched callbacks and receipt
regressions cannot produce a complete fresh window. The existing liquidity radar
retains its separate absorption/replenishment evidence and expiry requirements.

Applied deltas report visible bid/ask additions and reductions in base units.
First-seen levels with unknown prior size are not credited as newly added liquidity.
Executed buys/sells come separately from actual public trades. These quantities can
overlap reductions: their difference does not identify cancellation volume.
`cancelled_base` and `executed_to_cancelled_ratio` therefore remain null.

## Impact and displayed capacity

`displayed_impact` sweeps the known fresh ask side for buys or bid side for sells,
applying the chosen participation fraction at each level. Decimal arithmetic
accumulates filled base, quote notional, VWAP, worst price, remainder and configured
fees. An uncovered remainder never receives an extrapolated execution price.

Price cost is adverse deviation from the midpoint; the fee scenario is added
separately. No future refill, hidden liquidity, queue priority, latency or adverse
selection is modeled. The 50 bps capacity panel multiplies observed band depth by
configured paper participation, retaining completeness flags. Sustainable strategy
capacity is explicitly unestimated.

## Read-only interfaces

- `/api/price-discovery`: groups, pair evidence, same-quote basis and exclusions.
- `/api/microstructure`: depth bands, observed accounting, sampled history and limits.
- `/api/orderbooks`: status, sequence/checksum availability and known boundaries.
- `/api/depth?venue=binance&symbol=BTC%2FUSDT&limit=100`: bounded current depth view.
- `/api/impact?venue=binance&symbol=BTC%2FUSDT&side=buy&quantity_base=0.01&participation=0.01`:
  current displayed-cost scenario; no order operation.

See [ORDERBOOK.md](ORDERBOOK.md) and [MULTIVENUE.md](MULTIVENUE.md) for the protocol
contracts and official provider sources. No external quant/ML service is used.
