# Public market feeds — v0.3

Verified against the official documentation on 27 December 2026. A short live
public-stream check also received real Binance and Delta frames; its exact
scope appears below. Parser tests use explicit offline protocol fixtures and
are separately identified from that live connectivity check.

## Implemented channels

| Venue | Public transport | Data | Explicit limits |
| --- | --- | --- | --- |
| Binance Spot | `wss://data-stream.binance.vision/stream` | Aggregate trades, incremental depth diffs, closed one-minute candles | Bounded REST bootstrap; no inference of untouched deeper levels or exact cancellations |
| Binance Spot | `https://data-api.binance.vision` | Active metadata, `/api/v3/depth` bootstrap and historical candles | Current listings do not establish a historical universe; actual fetch receipts retained |
| Delta India | `wss://public-socket.india.delta.exchange` | `trades`, `ob_updates`, `ticker`, `funding_rate`, product/system status | Published full L2 snapshot/deltas, exact-next sequence and CRC32; verified vanilla perpetual units |
| Delta India | `https://api.india.delta.exchange` | `/v2/products` and `/v2/history/candles` | Unknown history-volume/OI/funding units remain unverified; display imports cannot unlock research |

Optional OKX, Bybit, Coinbase Exchange and Deribit adapters are described in
[MULTIVENUE.md](MULTIVENUE.md), including their current official references.
[ORDERBOOK.md](ORDERBOOK.md) defines reconstruction, provider coverage, native
decimal checksums, connection epochs and resynchronization. All six venues share
the global active subscription budget; optional venues are disabled by default.

Collectors have no API-key configuration, signed requests, balances or order
endpoints. The HTTP adapter allows only public GET routes. It does not follow
redirects. The application uses fixed, configured symbol subscriptions with a
resource cap; discovery does not subscribe the entire exchange automatically.

## Interfaces

```python
collector = BinanceCollector(settings)  # or DeltaCollector(settings)
await collector.run(emit, stop)         # emit(MarketEvent) is async
print(collector.status)                 # state, symbols, error, receipt time, reconnects
```

`discover_binance_symbols(client=None, quote_assets=("USDT", "USDC"), stop=None)`
returns current trading spot rows. `quote_assets=None` includes every quote asset.
`discover_delta_products(client=None, stop=None)` returns current live perpetual
rows including eligibility flags and reasons. A row includes `venue`,
`native_symbol`, canonical `symbol`, `base_asset`, `quote_asset`, `market_type`,
`status`, `eligible`, `quantity_unit` and `quantity_verified`. Delta additionally
includes contract value, contract currency and ineligibility reasons. Metadata
observations are persisted as `universe` events; they are not passed off as a
historical point-in-time listing history.

`fetch_binance_candles(native_symbol, canonical_symbol, start_ms, end_ms, ...)`
is a bounded explicit utility; the application never invokes it automatically.
It imports closed one-minute candles only, preserves real download receipt time,
sets `source="import"`, and does not assert historical system availability.
Importing candles does not execute a historical strategy search.

## Units, time and evidence

The current default core path journals raw snapshots/deltas and then a compact
verified projection. Exchange event times remain distinct from receipt times.
Binance REST snapshots have receive-only availability, while diff frames carry
exchange timestamps. `synchronized` refers to the stated published scope;
`continuity_verified`, `gap_detection`, `full_depth_known` and known price bounds
express separate facts. A snapshot alone never proves historical continuity.

The details below for `top_20_snapshot`/`ob_l2` describe the retained legacy mode
selected with `enable_incremental_books=false`. Its limitations are not promoted
into stronger evidence by v0.3.

Binance's buyer-maker flag and Delta's buyer role determine the aggressor side.
A maker buyer implies an aggressive seller. Unknown Delta roles remain
`side="unknown"` and emit a quality failure. Delta sizes are contract counts;
they are converted to base asset quantity only after product metadata establishes
a vanilla contract with the contract currency equal to its underlying asset.
Spot `BTC/USDT` and perpetual `BTC/USD:PERP` remain separate instruments.

All normalized timestamps are integer UTC milliseconds. Delta microseconds are
divided as integers, while the original timestamp remains in the raw evidence.
Binance top-20 depth does not supply an exchange timestamp: `event_time_verified`
is false, `timestamp_source` is `receive_only` and transport `latency_ms` is null.
Receipt freshness is available; exchange-to-client book latency is not measured.
Delta book event time uses its exchange publish timestamp, retaining the last
book-change timestamp separately. A 49-frame live observation found three
last-update timestamps ahead of the publish timestamp by 5.106–7.426 ms.
`book_clock_skew_ms` records this discrepancy. Skew within the configured
`max_clock_skew_ms` tolerance is retained; larger inconsistencies are rejected.
The original times are never replaced to manufacture clock agreement.

`synchronized=true` means a validated complete snapshot of the stated top-N
scope. It does **not** mean continuously reconstructed all-level L2. Snapshots
reject crossing, missing/negative/non-finite quantities, duplicate price levels,
wrong sorting, and regressive identifiers/timestamps. Book snapshots do not
claim contiguous sequence validation. Binance aggregate-trade ID gaps are logged
and reset rolling evidence. Delta's compact public trade payload has no unique
exchange trade ID; deduplication uses a complete-payload fingerprint. This can
collapse genuinely distinct byte-identical prints sharing both timestamps and
all fields, and cannot prove that no trade was lost. Store these limitations
when interpreting Delta volume and flow.

Delta ticker open interest is retained in both contracts and verified base units.
The compact funding sample does not establish percentage-versus-fraction units,
so funding is retained as `funding_rate_native` with an explicit unverified unit.
It is not used as a normalized or calibrated funding signal.

## Reliability and resource bounds

Public REST calls are spaced by at least 0.5 seconds per client instance and
honor `Retry-After` on throttling. Transient server errors have bounded retries.
WebSocket connections use protocol ping/pong, timeouts, and capped exponential
reconnect with jitter. Regional/policy blocks and throttles receive a longer
cooldown. Stop requests cancel waits; proxy configuration is honored. A stream
failure emits an error quality event; connection notices use `severity="info"`.
Errors never substitute fixtures or invented prices. Exchange and product
maintenance notifications suppress affected Delta data until an operational
notification is received.

Compatibility projections retain up to 20 levels per side, or 15 for Delta. The
deep engine has an explicit 10,000-level default local cap; the optional multi-venue
profile raises it to 50,000 for Coinbase. Exceeding a cap invalidates reconstruction
instead of silently trimming the book. The raw journal retains received depth
events for replay. Delta's in-memory trade fingerprints remain bounded to 20,000.
No current snapshot recovers historical liquidity before collection or proves spoofing.

## Historical v0.1 connectivity evidence

This section describes the earlier bounded-snapshot baseline. Current v0.3
evidence is in `orderbook_smoke_validation.json`, `multivenue_smoke_validation.json`
and `v03_runtime_smoke_validation.json`; earlier results are not reused as new tests.

The initial check exposed a missing optional SOCKS transport. After installing
`socksio` through the normal package setup, public REST and WebSocket requests
worked without changing proxy settings or bypassing TLS verification or network
restrictions. Binance metadata requests now suppress unnecessary permission-set
content and filter to current trading spot symbols; this avoids the oversized
default metadata response while keeping the response-size bound.

A subsequent 25-second concurrent collector check observed:

| Venue | Trades | Book snapshots | Tickers | Universe snapshots | Errors | Reconnects |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Binance Spot | 245 | 36 | 0 | 1 | 0 | 0 |
| Delta India | 31 | 39 | 4 | 1 | 0 | 0 |

Both monitored BTC and ETH. Informational connection/system notices were also
observed. The report is retained in `feed_smoke_validation.json`. No raw market
dataset was stored and no strategy search or performance evaluation was run.
This establishes short-run metadata retrieval, live subscription and parsing
for those instruments. It does **not** establish 24/7 uptime, all-symbol
coverage, historical data quality or predictive performance. No closed candle
was observed during this short window; closed-candle logic has offline protocol
coverage. The subsequent Delta skew tolerance has an explicit regression test
based on the observed discrepancy. Verify local exchange availability and feed
quality when deploying on another computer.

## Primary references

- [Binance official WebSocket stream specification](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md)
- [Binance market-data-only endpoints](https://github.com/binance/binance-spot-api-docs/blob/master/faqs/market_data_only.md)
- [Binance REST specification](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md)
- [Delta India API: public channels, product units and 2026 channel migration](https://docs.delta.exchange/)

The Delta documentation still contains some older examples elsewhere. This
adapter uses the current public endpoint and channel-specific compact schemas,
not the retired `all_trades`, `l2_orderbook` or `v2/ticker` interfaces.
