# Strategy research and shadow governance

Version 0.2 adds executable strategy hypotheses, a safe combination language,
costed causal evaluation, persistent experiment memory, and prospective shadow
validation. It does **not** provide a trained predictive model, a calibrated
probability, a validated profitable strategy, or a live-order interface.

No historical market strategy search was executed while developing this release.
Tests use generated synthetic observations, temporary databases, and explicit
mocks where a state-machine integration needs to exercise the live protocol.
The normal empty-database and imported-data gates are tested without overrides.

## What is implemented

| Component | Current behavior |
| --- | --- |
| Strategy registry | Runtime registration, serializable family definitions, lazy parameter grids, random access into grids, and pagination without a lifetime catalogue ceiling. |
| Hypotheses | Deterministic content fingerprints, experimental initial state, parameter/holding-period mutation, safe `all`/`any` combinations, parent IDs, and generation lineage. |
| Research memory | Separate SQLite database, persistent deduplication, failed and unfinished attempts retained, durable pending queue, immutable audit history, and exact data manifests. |
| Historical evaluator | Closed-candle prefixes, receipt-aware next-available-open entries, nonoverlapping long positions, fixed holding periods, two-sided fees and adverse slippage, prior-volume capacity check, turnover, wealth and drawdown. |
| Validation | Frozen chronological 60% development / 20% validation / 20% final holdout, actual-outcome-receipt purge and embargo, sample and risk requirements, lifetime multiple-testing controls. |
| Final holdout | A validation-selected candidate may open it once. Every overlapping holdout interval in the same instrument/interval scope is refused, including after an unsuccessful test or interrupted evaluation. |
| Prospective paper evidence | A decision is durably registered before an entry bar opens. Subsequent live journal receipts supply entry, complete holding path and exit evidence. Missing paths are censored. |
| Governance | Immutable computed validation artifact, paper challengers, evidence-based shadow promotion, paired prospective champion comparison, retirement, audited rollback, and queued mutation after observed decay. |
| Monitoring | Recent prospective net performance and candle-close drawdown are checked; a deteriorating version is retired and its child hypothesis returns to the research queue. |

## Strategy families and data requirements

Nine families have working OHLCV conditions in the default research engine:

| Family | Implemented research condition |
| --- | --- |
| Trend | Positive normalized EMA(12)/EMA(26) separation. |
| Momentum | Positive twelve-bar rate of change. |
| Mean reversion / statistical | RSI(14) oversold condition with a twenty-bar price z-score. |
| Volume | Relative volume against the previous twenty bars, with positive short price change. |
| Volatility | Twenty-observation log-return volatility with positive short price change. |
| Compression | Five-bar price range compressed relative to twenty bars, with relative-volume activity. |
| Market structure | A closed price above the previous twenty-bar high. |
| Accumulation | A signed candle-volume proxy with a bounded price decline. |
| Distribution | A selling-pressure avoidance filter requiring positive candle-volume balance and trend. |

Signed candle volume classifies volume by observed price direction. It is not
buyer/seller aggressor volume, CVD, hidden absorption, or evidence of a wallet's
identity. Distribution currently supplies a long-entry avoidance filter; there
is no short-sale engine. The strategy laboratory's small feature set has its own
declared parameters. The separate technical dashboard can display more
indicators; its existence does not silently make every indicator a tested rule.

Eight further families have functioning condition definitions and explicit
capability requirements: order flow, liquidity, derivatives, cross-market,
whale intelligence, meme coins, event-driven observations, and social activity.
Their default status is `blocked_missing_data`. Examples include observed
aggressor imbalance, open-interest expansion with bounded funding, and relative
strength against a time-aligned benchmark. Current snapshots cannot substitute
for their required verified point-in-time histories. The production cycle
currently supplies `closed_ohlcv` only and therefore does not generate trials for
these blocked families.

The machine-learning family is explicitly `catalogue_only`: no model-fitting or
calibration pipeline is hidden behind this catalogue entry. Additional trusted
Python code can register new families. Registration does not assert that the
necessary data, evaluator support, or profitable behavior exists.

## Data-only condition language

Definitions contain finite numbers, named feature references and named parameter
references. Supported comparisons are `gt`, `ge`, `lt`, `le`, `eq` and `ne`.
Boolean composition is `all`, `any` and `not`. There is no `eval`, dynamic import,
arbitrary Python expression, file access or executable code in a definition.

```json
{
  "op": "all",
  "conditions": [
    {
      "op": "gt",
      "left": {"feature": "ema_gap_12_26"},
      "right": {"parameter": "minimum_trend"}
    },
    {
      "op": "gt",
      "left": {"feature": "volume_ratio_20"},
      "right": 1.5
    }
  ]
}
```

Parameters might be `{"minimum_trend": 0.002}`. A missing feature evaluates to
unknown; `not unknown` remains unknown. A feature whose actual availability is
later than the decision cannot vote. OR expressions can still be satisfied by
an independently available true branch. Unknown fields and nonfinite numbers
are rejected. Expression depth and API page sizes are resource controls, not
permanent limits on how many hypotheses may be stored.

Combinations namespace component parameters, preserve parent identities and use
stable component ordering. A mutation changes a numerical threshold and/or
holding period and records its seed, ordinal and parent. An identical definition
has the same fingerprint even if it is reached through another lineage path, so
deduplication works across rediscovery. The registry baseline grid is finite;
the persistent generator continues with combinations and deterministic mutations.
Parameters are frozen before evaluation and do not change after seeing a holdout.

## Production research gate

`StrategyLab.cycle()` first checks `enable_autonomous_research`. Its default is
`false`. If enabled, the cycle calls the existing fixed
`ResearchLab.require_ready()` gate **before loading a research dataset, proposing
candidates for that cycle, or starting any trial**.

The gate needs at least seven continuous days of valid closed candles in the
actual journal, with live provenance and valid receipt chronology. Missing or
invalid intervals, conflicting candle observations, synthetic contamination,
incomplete scans and imported-only coverage close it. Historical display bars
of kind `history_candle` do not satisfy it. Imported archives cannot manufacture
past receipt times. Structural passage of the gate does not establish market
coverage completeness, venue authenticity, or freedom from survivorship bias.

Dataset-free `propose()` is available while the gate is closed. It creates
experimental definitions and pending queue entries; it does not count as a
tested trial or produce a performance score. Each gated cycle processes existing
pending hypotheses first, including definitions proposed from the CLI and
mutations requested after prospective deterioration.

The gate is rechecked on every actual cycle. `status()` uses stored counts and a
cached gate summary rather than launching a quality scan or historical search.
A cached success always includes its evaluation time and cannot bypass the next
cycle's live-data checks.

The gate scan has its own `research_validation_bar_budget`, default 100,000. It
can be raised explicitly as collection grows. Reaching that operation budget
closes the gate rather than treating a partial scan as complete; it is not a
permanent maximum database size or a lowered seven-day requirement.

## Evaluation chronology and execution assumptions

The dataset is one venue, symbol and candle interval. Event IDs, exact OHLCV,
source, market timestamps and receipt timestamps enter its content fingerprint.
Every result retains the data manifest, model fingerprint, evaluator version,
cost policy, split boundaries, and trade-level evidence IDs.

For a signal computed from bar *i*, features use only closed bars through *i*.
The built-in indicator window is bounded at 64 bars. EMA and Wilder RSI seeds are
deterministically recalculated within that prefix, which can differ from an
indicator with an unlimited historical initialization. The decision cannot be
earlier than its actual feature receipt. A candle received after bar *i+1* has
opened cannot trade at that already-past opening price: it waits for the next
eligible bar open. Very stale features are censored.

Entries and exits use candle opening prices as reference prices. Entry pays
adverse slippage, exit receives adverse slippage, and fees apply on both sides.
For fee fraction *f* and slippage fraction *s*, the unlevered capital factor is

`exit_open × (1 − s) × (1 − f) / [entry_open × (1 + s) × (1 + f)]`.

Only one long position is held at a time. A fixed holding period determines exit;
the evaluator does not infer the ordering of intrabar highs/lows or manufacture
stop fills. Capacity is checked against the last observed candle's volume, never
the future entry bar's volume. The historical wealth curve compounds a unit
strategy allocation, starting from the configured paper quote size. This
capacity proxy does not verify order-book depth or actual execution liquidity.

Turnover, fee drag, slippage drag, net wealth, trade outcomes and maximum
candle-close liquidation drawdown are reported. Intrabar drawdown and exchange
fills are not verified. There is no leverage, short selling, borrow cost,
funding-payment simulation, queue-position simulation, or dynamically estimated
market-impact model in this evaluator. Derivative histories remain blocked in
the production cycle, so funding cannot silently disappear from a derivatives
backtest.

Training and validation trades are purged when their final outcome receipt plus
the configured embargo is not strictly earlier than the next partition. Features
cannot borrow later-received observations from another partition. The final 20%
is not scored during candidate generation or validation ranking. Only the
selected candidate gets a final test. Its reservation is committed before the
test, so a failed process cannot restore the same holdout's unseen status.

This release executes a single purged chronological development/validation split
and a final holdout. The pre-existing `purged_walk_forward` utility is available
for independently specified samples; a full repeated walk-forward training and
cross-asset challenge pipeline is not automatically executed by `cycle()`.

## Statistical requirements and their limits

The default immutable policy requires at least 30 completed trades in each
unseen segment, positive net wealth and mean trade return after modeled costs,
and at most 20% candle-close drawdown. It also uses an exact one-sided fair-sign
test. Ties count against the strategy. Its null assumes independent trade signs;
nonoverlapping positions do not guarantee that assumption in financial data.
Passing this screen is not a probability that the next trade will win.

Every started trial counts toward lifetime multiple testing, including failures
and attempts interrupted before a result. For lifetime trial count *N*, trial
ordinal *j*, and default family-wise budget `alpha = 0.01`, the required sign-test
threshold is the smaller of `alpha / N` and `alpha / [j × (j + 1)]`. The first term
is Bonferroni over all remembered attempts. The second spends a summable budget
across an unbounded future sequence. Candidate comparisons and promotion checks
use the full current count, not just the successful trials in one cycle.

Prospective reviews also spend alpha across repeated looks. If the paper minimum
is *m* observations and *n* have completed, the look index is
`L = max(1, n − m + 1)`. The prospective sign-test threshold, including the paired
challenger comparison, is additionally divided by `L × (L + 1)`. Re-reading the
same observation count uses the same look; newly accumulated observations do not
get an unlimited sequence of tests at a fixed alpha. This guards repeated
promotion checks under the stated sign-test assumptions.

**Deflated Sharpe Ratio (DSR), probabilistic Sharpe, estimated discovery
probabilities and fitted calibration are not implemented.** No field is labeled
DSR or statistical confidence on the basis of the sign test. Model and signal
probabilities stay null. Regime stability, unseen-symbol generalization, liquidity
capacity and market-survivorship correction remain separate unmet research
requirements. Their absence is shown in the sealed artifact's limitations.

## Prospective shadow validation and governance

Only an internal computed validation artifact can create a model version. The
store binds it to the frozen trial, exact manifest, costs and policy. It rechecks
trade chronology, holding period, evidence identities, costed returns and
statistics. Raw JSON containing impressive returns or a caller-supplied
`validation_passed` flag is not accepted. A synthetic or imported dataset cannot
be sealed as verified live evidence.

The initial version state is `paper`. Runtime `on_event()` callbacks accept fresh
live closed candles already present in the journal. Before a future entry open,
the laboratory persists an intent containing the model version, decision time,
feature availability and evidence IDs. Later live receipts complete the planned
entry/holding/exit path. Imported data, fixture callbacks, stale replay, duplicate
events and incomplete paths cannot earn prospective credit. Paper marks include
modeled costs and the observed candle-close path. They remain reference
simulations, not exchange fills.

Starting quote size and participation are frozen with the validation artifact,
along with fees and slippage. Later configuration changes cannot make an old
version eligible under looser liquidity or cost assumptions. Paper allocation
compounds the same unit-strategy wealth as historical evaluation. A prospective
observation and its account update commit atomically; duplicate callbacks and a
restart before the scheduling checkpoint cannot credit the same outcome twice.

The default paper requirement is 100 completed prospective observations under
the same statistical and risk policy. Missing prospective observations block
promotion regardless of historical results. `promote(version_id)` returns a
review with `allowed`, `blockers`, current lifetime trial count and paper metrics.
Approval is always `approved_shadow`; it never authorizes or places a real order.

A challenger replacing an existing champion must additionally show significant
positive paired net-return improvement on enough identical prospective entry and
exit windows. Disjoint or incomparable histories do not prove superiority and
leave it waiting for evidence. Superseded versions continue collecting paper
observations so a potential rollback can be evaluated against current evidence.

Monitoring examines the latest policy-sized prospective window. Nonpositive net
wealth or excessive drawdown retires a version, removes its championship, and
queues a mutated child as experimental. This is rule adaptation with a new
validation obligation. It is not a claim that an ML model has retrained itself.

`retire(version_id, reason)` requires a reason. `rollback(version_id, reason)` is
restricted to previously approved, non-retired versions that still pass their
own evidence policy. Champion changes, retirement and rollback are transactions
with immutable audit records. A rejected rollback leaves the current champion
unchanged. The process cannot silently overwrite a previously validated artifact.

The seal is an application trust boundary and a persisted integrity digest, not
an attempt to defend against the local owner modifying Python or SQLite. The
artifact factory and trusted feature callbacks are internal code interfaces;
they are not exposed as routes accepting arbitrary numerical scores.

## Storage, budgets and commands

For `data/apex.sqlite3`, research uses the adjacent
`data/apex.research.sqlite3`. It has an independent schema version. Event schema
migrations are unaffected. SQLite uses WAL, full synchronous durability, foreign
keys and transactional writes. Hypothesis definitions, validation artifacts,
prospective observations and audit rows have immutable database protections.
Failed experiments and exact data references are retained rather than pruned
silently. Dataset manifests are registered before trial evaluation. The
`protected_event_ids()` helper includes datasets, trials, model manifests,
prospective intents and observations, and unfinished position paths. Explicit
journal pruning uses `retention_guard()` to hold a research write lock while the
journal preserves those IDs. An active or unrecovered running research run
blocks pruning. This prevents a new run from racing the protection snapshot and
prevents ordinary event retention from deleting the source evidence for an
experiment. Export the journal and its research sidecar together for a complete
independent reproduction archive.

Default cycle budgets are four trials and 20,000 loaded bars. The background
interval is 900 seconds and requires the explicit enable flag. Streams rotate
between eligible instrument/interval scopes. Per-request catalogue and
experiment pagination permits 1–1000 records. These are compute and response
budgets, not lifetime catalogue limits. The root runtime includes research,
discovery, journal and WAL/SHM sizes in the shared storage guard.

```bash
python -m apex_intel strategies --limit 20
python -m apex_intel hypothesize --count 4
python -m apex_intel strategy-status
python -m apex_intel experiments --limit 20 --offset 0
```

Those commands inspect state or create dataset-free experimental definitions.
After real collection and an explicitly enabled configuration, the guarded
production command is:

```bash
python -m apex_intel research-cycle --config config.local.json
```

It still refuses to run if the journal fails the real-data gate. Governance
commands operate on exact recorded version IDs:

```bash
python -m apex_intel promote MODEL_VERSION_ID
python -m apex_intel retire MODEL_VERSION_ID --reason "Observed prospective deterioration"
python -m apex_intel rollback PREVIOUS_VERSION_ID --reason "Restore an eligible prior shadow version"
```

Read routes `/api/strategies` and `/api/experiments` expose state, catalogue,
experiment pages, versions and audit records. There is no route for submitting
fabricated performance scores or bypassing the real-data gate.

## Validation performed for this release

The focused suite covers safe grammar and unknown features; deterministic
mutation and combination lineage; registry extension and pagination; persistent
failure memory; complete lifetime trial counting; actual receipt causality;
next-open entry and delayed-open deferral; both-side cost accounting; capacity
without future volume; purged labels and untouched final holdout; repeatable
results; immutable audit/artifacts; promotion without prospective evidence;
champion transactions and rollback; and the pending research queue.

Regression tests also cover frozen paper capacity and costs after configuration
changes, compounded sizing, within-position prospective drawdown, sequential
paper look correction, raw-evidence retention guards, duplicate intent identity,
and account recovery after an interrupted scheduling checkpoint.

A generated in-memory protocol test mocks the real-data gate explicitly to
exercise a completed validation artifact, prospectively registered intents and
later paper outcomes. It is a software integration fixture, not evidence of
market performance. No real dataset was searched, no strategy was approved from
real historical results, and no live trade was executed during development.
