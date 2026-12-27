# Shared implementation contract

This is the preserved v0.1 compatibility contract. For the current incremental
event path, six venues, permanent memory and schema 3, see
[V03_CONTRACT.md](V03_CONTRACT.md). Existing `book` observations may now be derived
projections with compact raw-event lineage; raw deltas are never passed directly
to the legacy engines.

This is the first working baseline for the supplied ANTITRADE repository.
The remote was inspected and cloned; it had no commits or tracked source.
No earlier local lifecycle was inspected or replaced. New code must not claim parity.

`MarketEvent` in `models.py` is authoritative. UTC milliseconds are explicit.
`symbol` is venue-independent for equivalent instruments only: Binance spot
`BTC/USDT`, Delta perpetual `BTC/USD:PERP`. Never sum spot and contract lots.

Trade payload: `price`, `quantity` (base units), `side` (`buy`, `sell`, `unknown`),
`quote_quantity`, `trade_id`, optional raw data. Uncertain quantity conversion or
trade aggressor classification is flagged, not guessed.

Book payload: `bids`, `asks` as [[price, base_quantity], ...], `sequence`,
`synchronized` boolean, `scope` (e.g. top_20_snapshot), optional raw data.
Only synchronized non-crossed, positive, fresh books qualify for evidence.

Candle payload: `open_ts_ms`, `close_ts_ms`, `open`, `high`, `low`, `close`,
`volume`, `interval_ms`, `closed` boolean. Preserve `received_ts_ms` for as-of.

Collector interface: `async run(emit, stop)` where emit(event) is awaitable and
stop is asyncio.Event. Constructors take Settings. Export `BinanceCollector`,
`DeltaCollector`. Collectors never use private APIs or place orders.

Store interface `EventStore(path)`; `append(event)->bool` indicates unique insert;
`replay(...)` returns events in (received_ts_ms, database id) order;
`stats()->dict`; `save_signal(dict)->str`; `list_signals(limit=100)->list[dict]`;
`save_paper_trade(dict)->str`; `list_paper_trades(limit=100)->list[dict]`;
`save_state(key,dict)`, `load_state(key)->dict|None`, `close()`.
Signal and paper dictionaries require `id`, `created_ts_ms`, `venue`, `symbol`.
Store methods synchronous, called on one event-loop thread; WAL; parameter SQL.

Intelligence interface `IntelligenceEngine(settings)`; `on_event(event)->list[dict]`
emits transition signals; `snapshot(now_ms)->list[dict]` includes quality,
metrics, state and evidence. Signals include id, created_ts_ms, venue, symbol,
state, previous_state, evidence, evidence_event_ids, metrics, invalidation_price,
probability=None, quality. Store persists alerts before exposing them.

Paper interface `PaperEngine(settings)`; `on_signal(signal,event_or_none=None)`;
`on_event(event)->list[dict]` completed orders/fills; `snapshot()->dict`;
`dump_state()->dict`; `load_state(dict)`. Spot long-only, later valid book required
for fill; fees/slippage and capped visible-depth participation. No real orders.

The Python correctness suite uses unittest. Exchange adapters live in feeds/,
persistence and research in storage.py/research.py, and lifecycle/execution
logic in intelligence.py/paper.py. Configuration, runtime, API and the local
dashboard use the same explicit interchange contracts.
