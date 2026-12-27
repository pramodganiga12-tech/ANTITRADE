# Evidence and paper-execution implementation

## Scope and status

This extension implements its own explicit seven-stage state machine. The existing
ANTITRADE source was not accessible during development, so these rules have **not**
been verified against its existing `PRE_BREAKOUT_INTELLIGENCE` implementation. To
integrate, adapt the existing engine to the normalized event contract, review state
semantics and route one authoritative engine to the dashboard. Do not run two engines
as though they were interchangeable.

These are functional research rules, not fitted or validated predictors. No trained
model, success probability, expected price target, whale identity or accuracy claim is
produced. `probability` is always null. Automated tests use artificial fixtures to
verify software behavior; they say nothing about profitability or predictive quality.

## Units, windows and resource limits

Each venue and canonical instrument has separate state. Binance spot `BTC/USDT`
and Delta perpetual `BTC/USD:PERP` are never pooled. Quantities must be normalized
to base units and the aggressor side verified by the collector; unknown side or units
blocks the candidate and clears the affected observation history.

With the default configuration:

- The current feature window spans 120 seconds.
- The combined retained observation window spans 600 seconds.
- The baseline consists only of observations before the current 120-second window.
- A minimum 60 seconds of baseline, a minimum 60 seconds of observations and 30
  current-window trades are required. In normal continuous flow, the baseline gate
  therefore takes approximately 180 seconds to open.
- Trades are ingested per event. Lifecycle feature evaluation is triggered by a new
  trade and capped at once per second per instrument. There is no REST price polling.
- Memory is bounded at 20,000 retained trades per instrument, up to the configured
  instrument limit. If that bound discards observations still needed for a baseline,
  signals are blocked until the retained history again covers the required interval.
  Busy markets may remain blocked on a small configuration; reduce subscriptions or
  implement tested streaming aggregates before raising the memory limit.
- The engine retains a bounded 40,000-event de-duplication cache per instrument as a
  second line of defense. Runtime storage de-duplicates before dispatch.

Measured features are recent quote volume; buy-minus-sell quote flow; base-quantity
CVD; normalized flow imbalance; relative quote-volume rate compared with the
preceding baseline; trade frequency; trade-price range; largest trade divided by the
median trade size; bounded displayed bid/ask depth, spread and depth imbalance.

“Large trade” is a relative print-size measurement. It does not identify an institution,
a wallet, a whale or the real owner of an exchange account. Displayed bid liquidity can
be cancelled; it is used only alongside executed trading evidence.

## State rules, version v0.1-hypotheses

These thresholds are visible engineering defaults for prospective evaluation. They
have **not** been optimized against historical data. A basis point is 0.01%.

| Transition | Required observations |
| --- | --- |
| RADAR → ACCUMULATION_WATCH | Healthy feed/book, executed-flow imbalance at least 0.15 and quote-volume rate at least 1.15× its preceding baseline. Freeze invalidation at the observed range low minus 10 bps. |
| ACCUMULATION_WATCH → PRE_BREAKOUT | Remain in the watch state for at least the configured minimum window; flow imbalance ≥0.20; volume rate ≥1.25×; displayed-depth imbalance ≥0.10; current range ≤35 bps. Freeze breakout level at the observed range high. |
| PRE_BREAKOUT → BREAKOUT_CONFIRMED | A new actual trade is at least 15 bps above the frozen breakout level; flow imbalance ≥0.20 and volume rate ≥1.50×. |
| BREAKOUT_CONFIRMED → MOMENTUM_EXPANSION | A trade is at least 50 bps above the confirmation price, with executed-flow imbalance ≥0.15. |
| BREAKOUT_CONFIRMED or MOMENTUM_EXPANSION → DISTRIBUTION_WARNING | Recent executed-flow imbalance ≤−0.15. |
| Active state → INVALIDATED | An observed price breaks the frozen invalidation level; a setup's executed buying reverses to flow imbalance ≤−0.15; distribution continues at ≤−0.30; or a feed-integrity fault prevents continued observation. |
| INVALIDATED → RADAR | A full configured baseline-duration cooldown has elapsed and the observation and quality gates are again satisfied. Old frozen levels are cleared. |

Data-health gates are evaluated before normal state transitions. Malformed fields,
non-finite or non-positive quantities, crossed/empty books, unverified units, excessive
transport delay, excessive future clock skew, timestamp regression and contiguous
sequence gaps clear the affected histories. Venue-wide quality errors reset all that
venue's observed instruments. Informational connection notices do not.

Atomic bounded snapshots may legitimately skip sequence numbers. An identical new full-snapshot
observation may repeat a sequence ID and refresh freshness; decreasing IDs or
conflicting content under the same sequence fail closed. Contiguous sequence checking
is used only when the collector explicitly declares a contiguous update stream.

Stale or missing trades or books, overly wide spreads, incomplete observation
history and incomplete baselines block normal alerts. An integrity failure can still
emit an `INVALIDATED` alert with quality `blocked` so the failure remains visible.
A stale dashboard state is displayed with blockers rather than represented as a
current healthy signal.

Binance top-20 depth snapshots have no exchange timestamp. Their local receive time
is explicitly identified and exchange-to-client depth transport lag is null. They
are used only alongside fresh timed trades. “Synchronized” means an atomic bounded
snapshot; it does not claim full-order-book reconstruction or continuity between
snapshots. Delta's bounded snapshots also do not establish continuous L2 history.

## Evidence and determinism

Every state transition contains the prior/new state, triggering event, event-derived
creation timestamp, all contributing retained trade IDs, current book ID, metric
values, frozen levels, explicit evidence, quality and threshold version. Signal IDs
are deterministic for the same ordered event stream and settings. The runtime stores
an alert before exposing it to clients.

Candidate listings contain at most 20 recent source IDs for a compact dashboard;
the stored transition contains the full contributing ID set. Event replay must use
received timestamp and stable insertion order. No wall clock is consulted by the
lifecycle evaluator. `snapshot(now_ms)` makes its freshness cutoff explicit.

## Paper fills

Paper trading is a local simulation with a USDT-denominated balance. Only long spot
instruments quoted in USDT are supported. Perpetuals, leveraged instruments and
other quote currencies are rejected for paper execution; they may still be observed
by the evidence engine. No API key or real-order function exists in this module.

A healthy `BREAKOUT_CONFIRMED` signal creates an entry intent with its frozen
invalidation. A fill requires a later valid synchronized order-book snapshot: both
its event timestamp and receipt timestamp must be strictly later than the signal's
creation time. The signal's own event cannot fill it. Entry intents expire after the
configured stale timeout, are cancelled on feed faults and are discarded at restart.

Defaults are an illustrative starting balance of 10,000 USDT, order budget of 100
USDT, three positions, 10 bps fee per side, 5 bps adverse slippage, and a maximum
1% participation in each visible price level. These are **configuration assumptions,
not quoted exchange fees**. A requested amount is walked across the available
levels, bounded by that participation. Entry size also respects cash including fees.
Unused entry quantity is not repeatedly filled from the same displayed liquidity.
A fresh snapshot with an unchanged sequence refreshes marks and preserves an entry
intent, but produces no fill until an updated sequence arrives.

Exits follow a distribution/invalidation signal or an observable bid below the
frozen stop. They consume only the allowed visible bid liquidity. Partial exits keep
an exit intention for the next fresh snapshot. A gap through a stop fills against the
new available bid plus adverse slippage, never against a more favorable stale stop
price. Crossed, stale, malformed or overly wide books do not generate a fabricated
exit; the position remains open until a permitted observation is available.

Open positions, cash, fees and realized P&L persist. Restarts discard marks until a
fresh book arrives and discard pending entries. The dashboard separates realized
P&L from unrealized marked P&L. Carried marks have timestamps and explicit staleness;
if a mark is missing, total equity is unavailable instead of manufactured. Marked
P&L excludes hypothetical future exit costs; actual paper exits include fees and
adverse slippage.

This model does not reproduce exchange queue priority, market impact, fragmented
liquidity, precise network latency, tick-size rounding or venue-specific minimum
orders. Simulated profits would not establish live executability. Fees, slippage and
participation need prospective calibration before drawing research conclusions.

## Verification

Run the core invariant suite with:

```bash
python -m unittest tests.test_intelligence tests.test_paper -v
```

It covers lifecycle evidence and real displacement, absent observations, bounded
snapshot semantics, duplicate trades, future/delayed/regressing timestamps, malformed
book values, sequence gaps, feed resets and deterministic transition IDs. Paper tests
cover later-observation execution, execution costs, visible depth, stop gaps, stale
intent expiration, unsupported instruments, restart behavior, marks, exits and
idempotence. These are correctness tests using explicitly synthetic fixtures.
