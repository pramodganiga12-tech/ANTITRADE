# Apex Free Intelligence roadmap

## Current baseline

This first release is a usable local collection, evidence and paper-research
application. The supplied ANTITRADE GitHub remote was empty when inspected; the
previously reported local implementation and 79-test result were not available
for verification. This release creates its own tested baseline.

The completed scope is public Binance Spot and Delta India ingestion, current
instrument discovery, a durable event journal, explicit quality gates, bounded
microstructure features, a seven-stage heuristic lifecycle, audited alerts,
conservative spot paper execution, a local dashboard and a gated Phase 4.5 research
foundation. It is not the completed institutional multi-exchange platform.

No paid API, cloud host, model service or subscription database is needed for this
baseline. Electricity, internet, hardware and disk capacity still matter. Future
features should use public permitted data and local open-source components unless
the user explicitly changes that requirement.

## Delivery matrix

| Area | Current state | Work still required |
| --- | --- | --- |
| Binance Spot | Public trades, top-20 snapshots, closed 1m candles and current listings | Sustained operation evidence, broader measured subscription coverage |
| Delta India | Verified-unit perpetual trades, top-15 snapshots, ticker/OI and status | Longer prospective validation; funding normalization needs verified units |
| Other CEX venues | Not implemented | Independent OKX, Bybit, Coinbase, Deribit and Binance derivative adapters |
| DEX discovery | Not implemented | Provider-specific permitted feeds, contract identity and liquidity/risk filters |
| Durable evidence | Implemented | Longer retention, measured throughput and partitioned archive workflows |
| Liquidity intelligence | Executed flow and bounded displayed depth | Continuous book reconstruction, cancellations/replenishment and robust absorption |
| Seven-stage lifecycle | Functional, explicit heuristic rules | Prospective outcome analysis and comparison with any supplied earlier engine |
| Phase 4.5 event research | Labels, controls, censoring, causal retrieval and purged split construction | Full real-data study, monitoring eligibility, expanded replay and research UI |
| Paper execution | Conservative long spot USDT simulation | Venue rounding/minimums, measured impact/latency and calibrated fill assumptions |
| Multi-timeframe direction | Not implemented | Closed-bar hierarchy from monthly through minute, BTC/alt context and conflicts |
| Prediction/calibration | Not implemented | Validated feature datasets, out-of-sample models and probability calibration |
| Model-selection controls | Not implemented | Trial registry, DSR or another justified selection-bias control and promotion gates |
| Dashboard | Functional local candidates, evidence, alerts, feeds and paper status | Liquidity heatmaps, event timelines, multi-timeframe and research comparison views |
| Production operations | Local process, reconnects, limits and visible errors | User-host service setup, soak tests, recoverability and capacity measurements |

## Phase 4.5 — establish trustworthy observation and event research

Continue live collection within measured CPU, RAM and disk budgets. Confirm real
source behavior, timing, units, clock skew, maintenance handling and gap reporting.
A short successful subscription is a smoke test, not a sustained reliability result.

Validate a real database before any historical strategy work. The current
reconstruction gate requires at least seven days of continuous valid live closed
candles, complete scans and accepted provenance. The gate assesses candle structure;
continuous microstructure, authentic data contents and point-in-time universe
completeness remain separate requirements.

The implemented event classes are E1 20–<50%, E2 50–<100%, E3 100–<200%, E4
200–<500% and E5 ≥500%, with 1h, 4h, 24h and 7d horizons. Controls use the same
sampling grid as expansion windows. Incomplete future paths are censored. Outcome
availability includes late receipts, and raw evidence supporting alerts, simulated
fills and persisted labels survives retention maintenance.

Next acceptance gates:

1. Retain sufficient real history for feature warmup and completed label horizons.
2. Document active monitoring intervals and data eligibility before reporting true
   missed opportunities. Unalerted candle windows alone are insufficient.
3. Build reviewed event timelines combining only evidence available at each cutoff.
4. Measure false alerts, lead-time intervals, censoring and coverage by instrument.
5. Establish repeatable datasets and provenance before adding any strategy search.

No historical search runner or training pipeline is included in the current build.
A passing reconstruction gate does not implicitly authorize or create either one.

## Phase 4.6 — expand discovery without overwhelming the host

Current listing commands discover instruments but subscribe only to configured
symbols. Extend to additional venues and DEX pools through separately verified
adapters. Preserve venue, contract type, base/quote units and token contract identity.

Add a resource-aware observation tier and a smaller detailed-monitoring tier after
measuring actual bandwidth, storage and processing costs. Store listing changes
prospectively so future studies can include delistings and failed tokens. Present
evidence quality and executable liquidity; percentage gains alone are not a
pre-expansion ranking method.

Acceptance requires current and point-in-time universe coverage, rate-limit
handling, explicit exclusions and performance evidence on the intended machine.

## Phase 4.7 — continuous liquidity and derivatives evidence

Upgrade bounded snapshots only where public protocols support reliable reconstruction.
Implement snapshot/delta bootstrap, sequence recovery and checksum validation where
applicable. Persist the observations needed to explain every derived claim.

Build absorption, replenishment, cancellation and liquidity-withdrawal features from
compatible executed trades and book changes. Normalize OI, funding, basis and
contract conventions before combining venues. Current raw native funding is not a
verified normalized signal. Public large prints do not identify the underlying
trader or prove institutional intent.

Acceptance requires deterministic replay across disconnects and unambiguous handling
of missing updates, stale books, incompatible units and venue maintenance.

## Phase 4.8 — a closed-bar multi-timeframe engine

Add monthly, weekly, daily, 4h, 1h, 15m, 5m and 1m structure using correctly closed
bars and explicit data availability. Do not synthesize missing months from a short
live session. Report unavailable history and conflicting timeframes.

BTC context can inform altcoin analysis only through measured relationships;
separate token-specific and cross-market evidence. Liquidity targets and invalidation
levels require a documented rule and supporting observations. No BTC macro or
multi-timeframe “AI” capability is present in the current build.

## Phase 4.9 — validated predictive research

Begin only after data quality, historical availability, universe reconstruction and
monitoring eligibility are established. Start with transparent baselines. Define
feature/label availability, leakage controls and explicit chronological training,
validation and test partitions before selecting models.

Add purged walk-forward training, a complete trial registry, selection-bias controls,
calibration evaluation and prospective shadow validation. Any displayed probability
must be supported by out-of-sample calibration and its relevant sample size. Leave
it unavailable when evidence is insufficient.

Acceptance must consider false alerts, missed eligible events, lead time, costs,
market regime and liquidity cohort, not an isolated accuracy or Sharpe figure.
No model, winning-strategy search or claimed trading edge has been delivered in
this first release.

## Phases 5.0–5.1 — unified research views and continuous shadow validation

Extend the existing local dashboard with event timelines, validated heatmaps,
closed-bar context, monitoring coverage and model-version comparisons. Keep the
alert history and source evidence inspectable. Compare candidate revisions on the
same eligible prospective observations before promotion.

Measure resource use and prolonged failures on the user's machine. Add supervised
startup and documented recovery only after the process behavior is verified.
Maintain paper/shadow operation; live order execution is outside the delivered
scope and would require a separate explicitly requested project.
