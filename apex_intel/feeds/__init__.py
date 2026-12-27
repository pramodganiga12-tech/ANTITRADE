"""Public market-data adapters; no account credentials or order endpoints."""

from .binance import BinanceCollector, discover_binance_symbols
from .delta import DeltaCollector, discover_delta_products
from .okx import OKXCollector, discover_okx_symbols
from .bybit import BybitCollector, discover_bybit_symbols
from .coinbase import CoinbaseCollector, discover_coinbase_symbols
from .deribit import DeribitCollector, discover_deribit_products


def collector_classes() -> dict:
    return {"binance": BinanceCollector, "delta": DeltaCollector, "okx": OKXCollector,
            "bybit": BybitCollector, "coinbase": CoinbaseCollector, "deribit": DeribitCollector}


def discovery_functions() -> dict:
    return {"binance": discover_binance_symbols, "delta": discover_delta_products,
            "okx": discover_okx_symbols, "bybit": discover_bybit_symbols,
            "coinbase": discover_coinbase_symbols, "deribit": discover_deribit_products}


__all__ = ["BinanceCollector", "DeltaCollector", "OKXCollector", "BybitCollector", "CoinbaseCollector",
           "DeribitCollector", "discover_binance_symbols", "discover_delta_products", "discover_okx_symbols",
           "discover_bybit_symbols", "discover_coinbase_symbols", "discover_deribit_products",
           "collector_classes", "discovery_functions"]
