# Public venue adapters and Delta display history

ANTITRADE v0.3 adds optional OKX, Bybit, Coinbase Exchange and Deribit public data adapters. They are disabled by default, require no API key, and expose no account or order methods. Each subscription is gated by current public instrument metadata. Configured symbols are explicit instruments; a matching ticker string is insufficient to identify the market.

## Coverage and limitations

| Adapter | Instruments supported here | Free public book channel | Delivered coverage | Continuity evidence |
| --- | --- | --- | --- | --- |
| OKX | Spot, for example `BTC-USDT` | `books`, 100 ms | Initial 400 levels per side plus subsequent changes | `prevSeqId` must match the last `seqId`; an empty keepalive is allowed; a documented sequence reset can decrease the current ID while preserving the previous link |
| Bybit | Explicit `spot` category, for example `BTCUSDT` | `orderbook.1000`, 200 ms | Initial 1,000 levels per side plus changes; RPI orders excluded | Monotonic update ID; no fabricated consecutive-ID guarantee for this bounded stream |
| Coinbase Exchange | Spot, for example `BTC-USD` | `level2_batch`, 50 ms | Provider's complete aggregate snapshot plus absolute-size changes | Ordered transport only: this channel has no exchange book sequence number |
| Deribit | Metadata-verified USD inverse perpetuals, for example `BTC-PERPETUAL` | `book.<instrument>.100ms` | Provider's complete aggregate snapshot plus changes | `prev_change_id` must match the last `change_id` |

“Complete” refers to a provider's advertised aggregate L2 snapshot. It does not reveal hidden orders, identify institutions, or recover the individual actions merged inside a public batch. Bounded OKX/Bybit subscriptions do not establish unchanged liquidity beyond their initial depth. Reconstruction also has a configurable local level budget; exceeding it invalidates the book rather than silently truncating a purported complete snapshot.

The current OKX documentation deprecates book checksums and fixes the field to zero. ANTITRADE retains the raw field but does **not** treat it as checksum verification. Coinbase's ordinary `level2` channel requires authentication; the adapter deliberately subscribes to public `level2_batch`. Deribit's `raw` interval requires authentication; this adapter uses public `100ms` instead. Bybit also documents a separate full-depth service; this implementation makes no claim to support it.

Official protocol references:

- [OKX market-data channels and sequence rules](https://my.okx.com/docs-v5/en/)
- [OKX port migration announcement](https://www.okx.com/en-eu/help/okx-websocket-port-8443-discontinuation-announcement): the adapter already uses default TLS port 443; port 8443 is scheduled to stop accepting connections on January 11, 2027.
- [Bybit order books](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook), [public trades](https://bybit-exchange.github.io/docs/v5/websocket/public/trade), and [instrument metadata](https://bybit-exchange.github.io/docs/v5/market/instrument)
- [Coinbase Exchange channels](https://docs.cdp.coinbase.com/exchange/websocket-feed/channels), [authentication requirements](https://docs.cdp.coinbase.com/exchange/websocket-feed/authentication), and [product metadata](https://docs.cdp.coinbase.com/api-reference/exchange-api/rest-api/products/get-all-known-trading-pairs)
- [Deribit notifications and intervals](https://docs.deribit.com/articles/notifications), [instrument metadata](https://docs.deribit.com/api-reference/market-data/public-get_instruments), and [public trade units and direction](https://docs.deribit.com/api-reference/market-data/public-get_last_trades_by_instrument)

## Units, identity and trade direction

Spot quantities are in the metadata's base asset. Canonical identities distinguish `BTC/USDT`, `BTC/USD`, and `BTC/USD:PERP`. An equal numeric price does not establish USD/USDT convertibility. Cross-venue research must retain the quote asset, market type, observation timestamps, freshness and venue fees.

Deribit inverse perpetual `amount` is already USD notional. Its contract size is metadata, not an additional multiplier for that amount. The adapter derives base-equivalent trade size as `amount / execution_price`; reconstruction derives each level's base-equivalent size as `amount / level_price`. Raw native amounts and exact decimal representations remain in the journal. Decimal arithmetic precedes compatibility float projections. These are inverse exposures, not spot inventory.

OKX `side`, Bybit `S`, and Deribit `direction` indicate the taker direction. Coinbase `match.side` is the **maker** side, so the normalized aggressor side is reversed. Coinbase's initial `last_match` is a historical subscription marker and is not emitted as a live trade. Trade IDs prevent duplicates; supported trade-sequence gaps and Coinbase heartbeat mismatches produce explicit quality events. The adapters do not invent missed prints or use a present REST fetch to imply past receipt.

### Public trade completeness and recovery

A missing trade sequence means the local public tape was incomplete at that receipt. It does not establish why an execution was unavailable. Deribit's [November 10, 2026 release](https://support.deribit.com/hc/en-us/articles/40275495462301-10-November-2026) allows qualifying Block RFQ executions to be withheld from public feeds until publication. They then retain their original execution timestamp and `trade_seq` and can arrive behind newer trades. The [current trade API](https://docs.deribit.com/api-reference/market-data/public-get_last_trades_by_instrument) documents the same behavior. These records do not prove a transport failure, and ANTITRADE does not infer that a missing ID was a delayed block trade without the provider's evidence.

Trade high-water marks survive reconnects so missing receipts are not silently forgotten. A `TRADE_SEQUENCE_GAP` record retains the missing sequence interval, preceding/current observed event IDs and connection epochs where available. Coinbase's reconnect `last_match` marker records unobserved offline executions as quality context and establishes the new subscription baseline without fabricating a live execution. A subsequent consecutive print resumes collection on that socket. A heartbeat mismatch remains an explicit, deduplicated trade-quality observation.

These faults have `channel="trades", resync_required=False`. They reset flow windows and pending paper entries while preserving an independently valid L2 chain. Reconnecting the book cannot recover missing executions. Actual book-chain, checksum, malformed-message and transport faults still invalidate the book and require a fresh snapshot. Replaying a trade-only fault therefore preserves valid book depth while the journal retains the trade incompleteness.

Deribit prints carrying `block_delayed` are journaled as informational `TRADE_DELAYED_PUBLICATION` context, including the exact normalized trade, original raw object, original execution time, provider publication time and actual local receipt. They do not move the live trade high-water mark, enter current flow, or imply earlier availability. An unseen regressive trade without that provider marker becomes `TRADE_SEQUENCE_REGRESSION` context and resets flow; it is neither discarded silently nor used to rewrite a newer baseline. Repeated trade IDs remain deduplicated.

The Deribit adapter in this release subscribes only to books and trades. The same November release changed public derivatives open interest to an eight-hour delay. No real-time Deribit OI capability is claimed here; a later derivatives engine must preserve that publication lag explicitly.

## Connection and reconstruction behavior

Raw snapshots and deltas retain the original message, exact price/size strings, actual local receipt time, provider event time where available, sequence policy, channel coverage and a book epoch. A fresh snapshot starts a new epoch for its instrument, including a Bybit service reset with `u=1`. Other instruments sharing the socket retain their own epochs.

Derived projections retain the native sequence and add a separate local `analysis_sequence` for the existing analysis and paper engines. This counter does not establish exchange continuity. It prevents a valid previous-linked OKX sequence reset from being mistaken for regression after reconstruction has verified the native link. An empty same-native-sequence keepalive repeats the local counter, preserving the paper simulator's protection against consuming unchanged displayed liquidity again. A new epoch produces a journaled reset boundary before its first raw event and projection, so legacy warm-up and sequence state restart consistently with replay.

Malformed packets, rejected subscription responses and transport failures produce quality events and reconnect with bounded backoff. The synchronous `request_resync(symbol)` hook sets a flag observed by the receive loop within one second; the socket closes before a new connection and fresh snapshots are requested. No detached close task can close a later session. Application heartbeats supplement WebSocket ping/pong for OKX, Bybit and Deribit. Authentication and regional HTTP errors remain visible and are not bypassed.

Each adapter exposes a metadata discovery function accepting `client=None, *, stop=None`, and a collector class:

| Module | Discovery | Collector |
| --- | --- | --- |
| `feeds.okx` | `discover_okx_symbols` | `OKXCollector` |
| `feeds.bybit` | `discover_bybit_symbols` | `BybitCollector` |
| `feeds.coinbase` | `discover_coinbase_symbols` | `CoinbaseCollector` |
| `feeds.deribit` | `discover_deribit_products` | `DeribitCollector` |

## Configuration

Merge the following choices into a local JSON configuration to select one BTC instrument on each venue. Six subscriptions fit the example eight-instrument global budget. Availability depends on the operator's location and the provider; enabling an inaccessible venue reports its failure.

```json
{
  "enable_binance": true,
  "binance_symbols": ["BTCUSDT"],
  "enable_delta": true,
  "delta_symbols": ["BTCUSD"],
  "enable_okx": true,
  "okx_symbols": ["BTC-USDT"],
  "enable_bybit": true,
  "bybit_symbols": ["BTCUSDT"],
  "enable_coinbase": true,
  "coinbase_symbols": ["BTC-USD"],
  "enable_deribit": true,
  "deribit_symbols": ["BTC-PERPETUAL"],
  "enable_incremental_books": true,
  "orderbook_max_levels_per_side": 50000,
  "max_symbols": 8,
  "mode": "shadow"
}
```

The explicit 50,000-level cap above is based on a bounded BTC-USD observation that contained roughly 13,500 bid levels and 25,600 ask levels. The core default remains 10,000; a larger complete snapshot is rejected at that default. An isolated eight-second Coinbase parsing/reconstruction sample used about 0.39 CPU core and 60 MiB peak resident memory, with delta processing at about 13 ms median and 50 ms at the 95th percentile. This sample excludes database writes, dashboard work, and concurrent venue load. It is capacity guidance for this observation, not a sustained throughput guarantee. The complete measurements, initial cap failure, and endpoint remediation are recorded in [multivenue_smoke_validation.json](multivenue_smoke_validation.json).

The HTTP allowlist contains only these new read-only paths:

| Origin | Path |
| --- | --- |
| `https://www.okx.com` | `/api/v5/public/instruments` |
| `https://api.bybit.com` | `/v5/market/instruments-info` |
| `https://api.exchange.coinbase.com` | `/products` |
| `https://www.deribit.com` | `/api/v2/public/get_instruments` |
| `https://api.india.delta.exchange` | `/v2/history/candles` |

No historical L2 archive is obtained from these metadata endpoints. Useful historical L2 evidence grows by recording the actual live snapshots and deltas over time.

## Delta historical display

`seed_delta_timeframes(settings, emit, stop, *, client=None, intervals=None, bars_per_interval=None)` imports closed traded-price bars using the [public Delta historical-candle API](https://docs.delta.exchange/#get-historical-ohlc-candles). Parameters are Unix seconds. A response is limited to 2,000 candles, and larger rolling budgets paginate backwards without overlapping opens. The importer checks current product identity, requested time boundaries, OHLC consistency, finite volume, duplicate opens, and each returned window.

Native requested intervals are `1m`, `5m`, `15m`, `1h`, `4h`, `1d`, and `1w`. A native weekly series is accepted only when it satisfies the application's UTC Monday boundaries; a different provider anchor is reported unavailable rather than shifted. Delta does not document a native calendar month. `1M` therefore requires every UTC daily bar in that exact month, including all 29 February days in a leap year. Missing days and incomplete first/current months are reported; they are never interpolated. Monthly components share the retained daily budget, so the number of available complete months can be far smaller than `indicator_bars`.

Every imported bar is `kind="history_candle", source="import"`, keeps its actual fetch receipt time and is explicitly `display_only`, `historical_availability_unknown`, and `live_gate_eligible=False`. Current instrument metadata is not evidence of historical universe membership. A calendar aggregate retains its daily component event IDs and is marked `native_bar=False`. Monthly-only refreshes journal their daily components before the aggregate, so those references remain resolvable; the import report counts the additional component events separately.

The public history schema does not specify candle volume units sufficiently to verify a base conversion. The raw numeric volume remains `provider_native_unverified`, `quantity_verified=False`, with no invented quote volume or contract multiplier. Historical `FUNDING:` and `OI:` prefixes are documented, but their historical units are not verified here; the import report marks those capabilities unavailable. They never masquerade as traded-price candles or enter a live evidence gate.

These history imports provide chart context. They do not constitute historical strategy validation, calibrated probabilities, or evidence that a signal could have been known at the historical close.

## Verification

Run the focused offline protocol tests with:

```bash
python -m unittest tests.test_multivenue_feeds tests.test_delta_history -v
```

The tests cover metadata exclusions, spot/perpetual and quote distinctions, exact quantities, inverse conversion, taker-side normalization, trade gaps, reconnect recovery, delayed-publication provenance, regressive-print auditing, deletion semantics, sequence resets, deprecated checksums, transport-only coverage, free subscription selection, closed native history, unknown volume units, real receipt provenance, leap months, incomplete components and cancellation. Runtime integration tests also verify that trade-only faults cancel paper intents and reset flow without reconnecting a valid book, with matching replay behavior. Fixtures are explicitly synthetic correctness examples and are not research results.
