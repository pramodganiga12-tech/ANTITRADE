# Indicators and independent timeframe context

Version 0.2 adds 24 working OHLCV indicator families, an extensible callable
registry, eight independent timeframe assessments, and native Binance historical
bars for current display. Everything runs locally using the existing Python
dependencies and public market-data endpoints. No paid indicator service, model
API, order endpoint or new numerical dependency is required.

This module reports measurements and transparent directional conditions. Its
output is not a calibrated forecast. Every probability field remains `null`.
No historical strategy search or performance claim is produced by this module.

## Data and availability contract

`IndicatorRegistry.compute(name, closed_bars, **params)` accepts OHLCV mappings or
validated `Candle`-like objects and returns:

```python
{
    "name": "rsi",
    "status": "ready",  # or unavailable / invalid
    "values": {"value": 56.2, "average_gain": 1.1, "average_loss": 0.8573},
    "required_bars": 15,
    "available_bars": 240,
    "parameters": {"period": 14},
    "limitations": [],
    "as_of_close_ts_ms": 1735689599999,
    "available_at_ms": 1735689700000,
}
```

The numbers above illustrate the schema, not an observed market result.

- `ready` means the specified calculation can be made from the supplied data.
  It does not imply predictive validity.
- `unavailable` means warm-up is incomplete or a valid input has no defined
  measurement, such as a z-score for a constant price window. It includes a
  reason and never substitutes a missing result with zero.
- `invalid` means malformed data, unsupported parameters, an unknown indicator,
  or a faulty plugin. It includes a reason; other indicators remain available.
- Prices must be positive and finite; volume must be nonnegative and finite.
  OHLC bounds, chronological order, duplicate timestamps, overlaps and receipt
  before close are checked. If exclusive ends are present, gaps are rejected.
- A mapping's `closed` field, when supplied, must be `True`. Its omission is
  supported for pure numerical fixtures and existing prevalidated `Candle`
  objects. Live and imported event ingestion independently requires an explicit
  `closed=True`, a complete interval and valid close/receipt times.
- Timed calculations report the final bar close and maximum actual receipt time
  of their inputs. Untimestamped mathematical fixtures return null timestamps.

`sma`, `ema`, `wma` and `wilder` are also available as aligned numeric-series
helpers. Before warm-up, those series contain `None`, never invented values.

## Implemented calculations and conventions

All windows end at the current supplied bar. There are no centered windows,
future-confirmed pivots or backward-written signals. `p` denotes a positive
integer period. The following conventions are implemented and tested in this
repository; libraries that use different seeds or smoothing can differ.

| Registry name | Default parameters | Minimum bars | Calculation and edge behavior |
| --- | --- | --- | --- |
| `sma` | period 20 | p | Arithmetic mean of the last p closes. |
| `ema` | period 20 | p | First p closes seed an SMA; subsequent alpha is 2/(p+1). |
| `wma` | period 20 | p | Linear weights 1 through p, newest bar receiving weight p. |
| `rsi` | period 14 | p+1 | Wilder-smoothed positive and negative close changes, seeded from p changes. Flat is 50; exclusively rising is 100; exclusively falling is 0. |
| `macd` | fast 12, slow 26, signal 9 | slow+signal-1 | Independently SMA-seeded fast/slow EMAs; signal is an SMA-seeded EMA of their available differences. Fast must be less than slow. |
| `atr` | period 14 | p+1 | Wilder average of true range; the first supplied bar has no known previous close and contributes no true range. |
| `adx` | period 14 | 2p | Exclusive +DM/-DM changes, Wilder averages of p changes, DI from smoothed DM/TR, then an SMA seed of p DX values followed by Wilder smoothing. Equal competing DM changes contribute neither direction. Zero directional movement produces zero DX. |
| `bollinger` | period 20, deviations 2 | p | SMA plus/minus population standard deviation. Flat bandwidth is legitimately zero; undefined percent-B is null. |
| `keltner` | EMA period 20, ATR period 10, multiplier 2 | max(period, ATR period+1) | Close EMA plus/minus Wilder ATR envelopes. |
| `supertrend` | ATR period 10, multiplier 3 | p+1 | Trailing HL2/ATR bands. Initial direction uses the first eligible close versus HL2; subsequent state changes require crossing the relevant final band. |
| `ichimoku` | conversion 9, base 26, span-B 52, displacement 26 | max(9,26,52)+26 | Current conversion/base, current cloud calculated from already-known displaced lines, and separately labelled projections calculated today. Projected lines are not forecasts. No backward-written Chikou feature is exposed. |
| `stochastic` | period 14, smooth-K 3, smooth-D 3 | period+smooth-K+smooth-D-2 | High/low percent-K, then simple K/D smoothing. A zero range is explicitly neutral 50. |
| `obv` | none | 2 | Starts at zero at the first retained bar and adds/subtracts the next bar's volume according to its close change; unchanged close adds zero. |
| `mfi` | period 14 | p+1 | Positive/negative typical-price money flow over p changes. No directional money flow is unavailable. |
| `vwap` | period 20 | p | Rolling-window quote-volume/base-volume when every bar supplies quote volume. Otherwise explicitly labelled HLC3-volume approximation. This is a rolling window, not an implicitly reset session VWAP. |
| `anchored_vwap` | anchor timestamp required | 1, plus the retained anchor | Same weighting from an explicitly supplied bar-open anchor. An absent or evicted anchor is unavailable; it never silently moves the anchor. |
| `realized_volatility` | period 20, no annualization | p+1 | Population deviation of p log returns; also reports square-root summed squared returns as realized variation. Annualization requires an explicit positive bars-per-year parameter. |
| `zscore` | period 20 | p | Last close relative to the window's population mean and standard deviation. Zero variance is unavailable. |
| `roc` | period 12 | p+1 | `(last / close_p_bars_earlier - 1) * 100`, in percent. |
| `volume_profile` | period 100, bins 24, value area 0.70 | p | Approximate HLC3-volume histogram, point of control and contiguous value area grown from that point. Ties prefer the lower price bin. Bin count cannot exceed the lookback resource budget. |
| `structure` | prior period 20 | max(3,p+1) | Last close versus the preceding p bars' extrema, prior support/resistance, three-bar price gaps and current candle geometry. No future-confirmed swing labels. |
| `volume_ratio` | prior period 20 | p+1 | Latest volume divided by the mean of the preceding p bars, excluding the current bar from its baseline. Zero baseline is unavailable. |
| `donchian` | period 20 | p | Trailing high/low channel and midpoint. |
| `chaikin_money_flow` | period 20 | p | Volume-weighted close location in the high/low range; a zero-range bar contributes zero. Zero total volume is unavailable. |

EMA, Wilder smoothing, OBV and other recursive or accumulated results depend on
their starting data. The display recalculates from the retained contiguous
window and explicitly reports that window. It does not claim bit-for-bit
equivalence to a chart that has an unlimited history or a different seed.
Changing `indicator_bars` changes that finite-window seed.

The volume profile distributes each entire bar's volume at HLC3. It cannot
recover the true exchange trade-at-price histogram. A three-bar fair-value gap
is a price-pattern description; it is not evidence of hidden orders, institutional
participation or an obligation for price to return there. Historical open
interest, funding, options, social, wallet and order-book features need their
own observed datasets; OHLCV does not supply them.

## Independent timeframe engine

```python
from apex_intel.timeframes import MultiTimeframeEngine

engine = MultiTimeframeEngine(settings)
engine.on_event(normalized_market_event)
current_display = engine.snapshot(actual_now_ms)
retained_chart_bars = engine.bars("binance", "BTC/USDT", "1h")
resource_status = engine.status()
engine.forget("binance", "BTC/USDT")  # called when a subscription rotates away
```

The engine maintains `1m`, `5m`, `15m`, `1h`, `4h`, `1d`, `1w`, and `1M`
independently. The capital `M` is a calendar month. Weeks start Monday at
00:00 UTC; months start on the first day at 00:00 UTC, with real leap-year and
month lengths. Exchange candles use an inclusive close; internal boundaries
use an exclusive end.

Native complete candles can seed each interval directly. Live minute bars
produce a larger bar only when every consecutive minute from that interval's
first boundary through its last boundary has been observed. A mid-interval
startup, missed minute, or out-of-order fill never produces an invented complete
group. The next complete group can be accepted normally. Only compact partial
OHLCV/count state is retained for long groups; a month does not require keeping
every component minute in memory.

Identical observations do not increase bar count or volume. Conflicting
observations exclude the affected interval; a discovered conflict also removes
its derived aggregate. Conflicts are surfaced in quality metadata. Native
history may arrive in a different interval order, but each indicator uses only
the latest contiguous suffix after a missing bar. This restarts its warm-up
instead of bridging a gap silently.

`snapshot(actual_now_ms)` filters bars whose close or actual receipt is still
in the future. The engine is current display state, not a substitute for a
versioned point-in-time research dataset. If the latest completed interval is
missing, the frame is marked `stale`, its current direction becomes unavailable,
and its last observed direction is separately labelled as historical context.

### Direction, levels and disagreements

Each horizon has its own transparent conditions:

- Bullish: `close > EMA20 > EMA50` and `RSI14 > 50`.
- Bearish: `close < EMA20 < EMA50` and `RSI14 < 50`.
- Neutral: all required inputs are ready but those conditions do not agree.
- Unavailable: required warm-up or a fresh closed interval is absent.

ADX labels trend strength as range (at most 20), transition (between 20 and 25)
or trend (at least 25). These are explicit descriptive thresholds, not fitted
probabilities. Support and resistance come from the preceding 20 complete bars.
A bullish scenario names a close below support as its invalidation condition;
a bearish scenario names a close above resistance. These levels describe the
scenario, not a guaranteed execution price.

The result includes each indicator's availability, feature attribution,
support/resistance, invalidation, a source evidence range, actual data receipt,
and quality diagnostics. A market can show a bullish daily frame and a bearish
minute frame. Both are retained in the conflict summary; no majority score
erases the difference. Every probability remains null.

## Rolling resource budgets and extensions

`indicator_bars` defaults to 240 per market/interval. The active display market
count is bounded by `settings.max_symbols`, shared across venues. Extra updates
are rejected visibly through `engine.status()`; a rotation's `forget()` releases
the associated state. These are active resource budgets, not limits on the
discoverable market catalogue or the number of registered indicators.

Extensions are ordinary trusted Python functions, registered in process:

```python
from apex_intel.indicators import IndicatorRegistry

registry = IndicatorRegistry()

def body_ratio(closed_bars):
    last = closed_bars[-1]
    span = last.high - last.low
    return {"value": abs(last.close - last.open) / span if span else 0.0}

registry.register(
    "body_ratio", body_ratio, min_bars=1,
    category="structure", description="Current closed candle body/range",
)
registry.list_specs()
registry.compute("body_ratio", validated_closed_bars)
```

There is no maximum registered count. Duplicate names require explicit
`replace=True`. Defaults, warm-up and limitations are available in the catalogue.
An input name never imports a module or evaluates code. Plugins execute with
the application's permissions and therefore must be trusted local code; the
registry is not a sandbox for untrusted executable uploads. The feature set
contains real implementations rather than registered placeholder names.

## Historical display seed and refresh

`feeds/history.py` uses Binance Spot public `/api/v3/exchangeInfo` to verify
native/canonical market identities, then public `/api/v3/klines` for the eight
native intervals. It requests only configured Binance markets. One existing
`PublicHTTP` instance paces metadata and all candle requests sequentially,
honors provider cooldowns, and propagates cancellation. Larger rolling budgets
paginate backwards at the documented maximum of 1000 rows per request.

```python
from apex_intel.feeds.history import seed_binance_timeframes

# Normal startup: the configured rolling budget for all eight intervals.
await seed_binance_timeframes(settings, emit, stop)

# Targeted refresh at a newly closed daily/monthly boundary.
await seed_binance_timeframes(
    settings, emit, stop, intervals=["1d", "1M"], bars_per_interval=2,
)
```

The interval override allows runtime refresh of stale horizons without repeatedly
importing the entire rolling history. It is useful after a partial startup
interval, when no complete live aggregate could have existed. A refresh limit
must fit within the configured retained bar budget. Closed bars only are
accepted; active candles, invalid calendars, malformed prices, overlapping pages
and non-progressing cursors are rejected. An unavailable or failed interval
does not manufacture candles or stop the other intervals.

Imported events have `kind="history_candle"`, `source="import"`, the actual
fetch receipt time, a historical exchange close timestamp and explicit
provenance. Historical publication/receipt time is marked unknown. A refetch
is a new observed import; it never backdates knowledge. Diagnostic events use
`channel="history"` and `display_only=True`, so runtime can report display
availability separately from active live-feed quality.

Runtime journals these events and sends them to this display engine only.
They do not enter the existing live lifecycle, prospective paper engine or
the original research candle gate. Synthetic fixture tests validate arithmetic
and transport behavior; they are not historical strategy experiments.

## Verification and primary references

Run the component checks from the repository root:

```sh
python -m unittest tests.test_indicators tests.test_timeframes tests.test_history -v
```

The tests cover hand-checkable formulas, seeded smoothing, warm-up, undefined
measurements, numeric validation, malformed plugins, prefix stability, Monday
weeks, leap months, missing/duplicate/conflicting bars, actual receipt-time
visibility, independent opposing directions, resource rotation, read-only
requests, pagination, isolated history failures and cancellation.

Primary references checked during implementation:

- [Binance Spot REST API documentation](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md#klinecandlestick-data):
  native interval names, unique opens, UTC default, inclusive close timestamp,
  query fields and the per-request kline row maximum.
- [Binance public WebSocket documentation](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#klinecandlestick-streams-for-utc):
  closed-kline flag and exchange event/open/close timestamps.
- [TA-Lib EMA reference](https://ta-lib.org/functions/ema.html):
  recursive alpha and SMA-seed convention.
- [TA-Lib RSI reference](https://ta-lib.org/functions/rsi.html):
  Wilder-smoothed gain/loss formulation and flat-series convention.
- [TA-Lib ADX reference](https://ta-lib.org/functions/adx.html):
  directional movement, DX and smoothed trend strength. This implementation's
  initial average is explicitly specified above; equality with another package's
  internal initialization is not assumed.

These references describe transport and formula conventions. They do not
establish predictive performance for this feature set.

### Small live transport check

On 27 December 2026, a read-only smoke check successfully fetched two actual
closed BTCUSDT bars in each of all eight intervals: 16 candles in nine public
requests including metadata, with no errors. The final actual receipt was
03:42:14.669 UTC (09:12:14.669 India time). The newest closed monthly bar opened
on 1 November 2026; the still-forming December bar was excluded. All emitted
events retained import/display-only provenance and actual receipt after close.

That check did not write a database, run a strategy search, calculate a trading
performance result or submit any order. Two bars per interval verify transport
and calendar parsing, not indicator warm-up or predictive usefulness.
