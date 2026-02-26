"""
Data fetching module for stock data
"""

from .fetcher import StockDataFetcher
from .qlib_fetcher import QlibDataFetcher

__all__ = ["StockDataFetcher", "QlibDataFetcher"]
