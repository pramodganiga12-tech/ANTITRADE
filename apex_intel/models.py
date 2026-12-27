"""Small, explicit interchange contract shared by collectors and research."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
import math
import time
from typing import Any

VENUES = ("binance", "delta", "okx", "bybit", "coinbase", "deribit")
EVENT_KINDS = frozenset({"trade", "book", "book_snapshot", "book_delta", "ticker", "candle", "history_candle", "quality", "universe"})


def now_ms() -> int:
    return time.time_ns() // 1_000_000


@dataclass(frozen=True, slots=True)
class MarketEvent:
    event_id: str
    venue: str
    symbol: str
    kind: str
    event_ts_ms: int
    received_ts_ms: int
    payload: dict[str, Any]
    source: str = "live"

    def __post_init__(self) -> None:
        if not self.event_id or not self.venue or not self.symbol:
            raise ValueError("An event needs stable identity, venue and canonical symbol")
        if self.kind not in EVENT_KINDS:
            raise ValueError(f"Unsupported event kind: {self.kind}")
        if self.source not in {"live", "import", "fixture"}:
            raise ValueError("Unrecognized source provenance")
        for value in (self.event_ts_ms, self.received_ts_ms):
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError("Timestamps must be positive integer UTC milliseconds")
        if not isinstance(self.payload, dict):
            raise ValueError("payload must be a dictionary")

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def finite_number(value: Any, *, positive: bool = False) -> float:
    if isinstance(value, bool):
        raise ValueError("Boolean is not a market quantity")
    result = float(value)
    if not math.isfinite(result) or (positive and result <= 0):
        raise ValueError("Market quantity must be finite and within its allowed range")
    return result


@dataclass(slots=True)
class Settings:
    database_path: str = "data/apex.sqlite3"
    host: str = "127.0.0.1"
    port: int = 8765
    binance_symbols: list[str] = field(default_factory=lambda: ["BTCUSDT", "ETHUSDT"])
    delta_symbols: list[str] = field(default_factory=lambda: ["BTCUSD", "ETHUSD"])
    okx_symbols: list[str] = field(default_factory=lambda: ["BTC-USDT", "ETH-USDT"])
    bybit_symbols: list[str] = field(default_factory=lambda: ["BTCUSDT", "ETHUSDT"])
    coinbase_symbols: list[str] = field(default_factory=lambda: ["BTC-USD", "ETH-USD"])
    deribit_symbols: list[str] = field(default_factory=lambda: ["BTC-PERPETUAL", "ETH-PERPETUAL"])
    enable_binance: bool = True
    enable_delta: bool = True
    enable_okx: bool = False
    enable_bybit: bool = False
    enable_coinbase: bool = False
    enable_deribit: bool = False
    enable_incremental_books: bool = True
    orderbook_snapshot_depth: int = 5_000
    orderbook_max_levels_per_side: int = 10_000
    orderbook_max_buffered_deltas: int = 2_000
    orderbook_projection_depth: int = 20
    replay_event_budget: int = 100_000
    forensics_event_budget: int = 100_000
    cross_venue_window_seconds: int = 120
    cross_venue_max_skew_ms: int = 2_000
    microstructure_sample_ms: int = 1_000
    microstructure_history_samples: int = 300
    max_symbols: int = 8
    stale_after_ms: int = 15_000
    max_event_lag_ms: int = 5_000
    max_clock_skew_ms: int = 2_000
    feature_window_seconds: int = 120
    baseline_window_seconds: int = 600
    min_trades: int = 30
    min_window_seconds: int = 60
    queue_capacity: int = 10_000
    paper_initial_cash: float = 10_000.0
    paper_order_quote: float = 100.0
    paper_fee_bps: float = 10.0
    paper_slippage_bps: float = 5.0
    paper_max_positions: int = 3
    paper_participation: float = 0.01
    max_spread_bps: float = 25.0
    retention_days: int = 7
    disk_stop_mb: int = 512
    database_max_mb: int = 2_048
    enable_advanced_intelligence: bool = True
    enable_history_seed: bool = True
    indicator_bars: int = 240
    enable_discovery: bool = True
    enable_dex_discovery: bool = True
    discovery_interval_seconds: int = 300
    discovery_request_budget: int = 6
    discovery_page_size: int = 100
    auto_rotate_symbols: bool = False
    rotation_interval_seconds: int = 900
    enable_autonomous_research: bool = False
    research_interval_seconds: int = 900
    research_trials_per_cycle: int = 4
    research_bar_budget: int = 20_000
    research_validation_bar_budget: int = 100_000
    research_min_trades: int = 30
    research_min_paper_observations: int = 100
    liquidity_window_seconds: int = 60
    liquidity_alert_cooldown_seconds: int = 120
    mode: str = "shadow"

