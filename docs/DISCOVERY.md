# Persistent discovery and subscription allocation

Version 0.2 separates the observed catalogue from active streaming. SQLite keeps
observed listings while a smaller allocation receives detailed trade/book
processing. There is no lifetime catalogue, indicator or strategy-count limit.
Page sizes, per-cycle work and simultaneous streams are operating budgets.

## Provider coverage

| Provider | Observed scope | Streaming eligibility |
| --- | --- | --- |
| Binance Spot | Currently trading spot metadata, including quotes beyond USDT/USDC | Verified current metadata; selected native symbols only |
| Delta India | Current live perpetual product pages, retaining unit exclusions | Verified vanilla base-denominated contracts |
| GeckoTerminal | Public new/trending pool pages across supported networks | Discovery only; no execution adapter is inferred |

Delta follows server cursors to exhaustion with progress checks and cancellable
pacing; the old 50-page cutoff is removed. GeckoTerminal's public endpoint imposes
a ten-page boundary. The adapter discloses that provider limit, alternates
new/trending scopes and persists its cursor between cycles. It does not claim
exhaustive global coverage or bypass the provider's free limits.

Primary references: [official GeckoTerminal documentation](https://api.geckoterminal.com/docs/index.html)
and [OpenAPI specification](https://api.geckoterminal.com/docs/v2/swagger.json).
The adapter sets `Accept: application/json;version=20230203`. The observed docs
report approximately ten calls per minute and one-minute endpoint caching; the
client conservatively paces at thirteen seconds and respects server cooldowns.
No API key or paid endpoint is used.

## Identity, time and audit

The sidecar is `data/apex.discovery.sqlite3` beside the default journal. It keeps
current metadata, eligibility, first/last observations, allocation timestamps,
provider state and an observation audit. CEX universe event IDs link to the main
journal. Allocation time records a subscription attempt, not proven delivery.

First seen is not listing time. A provider's pool-creation timestamp is not token
creation time. Missing timestamps stay null. Contradictory pool ID, address and
network facts are rejected; fractional/nonfinite transaction counts are unknown.

Only a complete authoritative CEX scope can mark absent listings as removed from
that scope. Partial responses cannot retire unrelated listings, reparent complete
scope membership or resurrect a retired listing. Older responses cannot replace
newer observations. DEX pages are partial views, so a missing pool is not labelled
delisted. None of this reconstructs earlier universe membership or eliminates
survivorship bias.

## Token facts and risk flags

Known fields can include network, DEX, pool/token addresses, reported USD reserves,
24-hour volume, buy/sell transaction counts and pool-creation time. Flags use
explicit research thresholds: reserves below USD 50,000; volume above twenty times
current reserves; or pool creation within twenty-four hours.

Those flags are not safety or manipulation findings. Transactions are not unique
wallets, reported reserves are not executable depth, and high turnover does not
prove wash trading. Holder concentration, unique buyers, mint/freeze authority,
LP locks and honeypot status remain null. The scanner never labels a token safe
because an unsupported check is missing.

## Fair rotation

Configured instruments, open paper positions and pending entries remain pinned.
Free slots go to fresh, eligible, present listings in least recently allocated
order. Page size never creates a permanent top-N selection. The shared default
budget is eight CEX instruments across venues, and can be raised explicitly.

Automatic rotation defaults to off. When enabled, its default 900-second interval
must allow baseline warm-up. The runtime cancels affected collectors, drains
accepted events, then rechecks protected positions. A newly protected market
aborts its proposed removal. Restarted venues reset all evidence windows,
including retained instruments, because socket sequence tracking restarts.
Removed markets release in-memory buffers. Delta-only rotation preserves the
Binance history task. DEX pool rows never enter the CEX paper simulator.

## Settings and commands

| Setting | Default | Purpose |
| --- | --- | --- |
| `enable_discovery` | true | Refresh catalogue |
| `enable_dex_discovery` | true | Include public DEX pools |
| `discovery_interval_seconds` | 300 | Pause after completed cycles |
| `discovery_request_budget` | 6 | DEX pages per cycle; cursor retained |
| `discovery_page_size` | 100 | Default catalogue API/CLI page size |
| `max_symbols` | 8 | Shared active CEX budget |
| `auto_rotate_symbols` | false | Apply allocation proposals |
| `rotation_interval_seconds` | 900 | Minimum allocation dwell |

```bash
python -m apex_intel scan-markets --config config.json
python -m apex_intel scanner --config config.json --venue geckoterminal --limit 50
python -m apex_intel scanner --config config.json --query BTC
python -m apex_intel market-schedule --config config.json
```

`scan-markets` collects one public cycle without historical strategy research.
`scanner` and `market-schedule` read local records. Server `--offline` disables
feeds, history fetching, discovery, rotation and autonomous research. All HTTP
routes remain read-only. Combined storage limits include all database sidecars;
catalogue and audit records are not automatically deleted.
