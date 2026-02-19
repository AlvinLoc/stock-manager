"""
Stock data fetcher - Fetches stock data from various sources
"""

from typing import List, Dict, Any
import pandas as pd
from prefect import task, get_run_logger


class StockDataFetcher:
    """
    Base class for fetching stock data
    """

    def __init__(self, config: Dict[str, Any] = None):
        self.config = config or {}

    @task
    async def fetch_stock_data(self, symbol: str, start_date: str, end_date: str) -> pd.DataFrame:
        """
        Fetch stock data for a given symbol

        Args:
            symbol: Stock symbol (e.g., 'AAPL', 'MSFT')
            start_date: Start date in 'YYYY-MM-DD' format
            end_date: End date in 'YYYY-MM-DD' format

        Returns:
            DataFrame containing stock data
        """
        logger = get_run_logger()
        logger.info(f"Fetching stock data for {symbol} from {start_date} to {end_date}")

        data = await self._fetch_from_source(symbol, start_date, end_date)
        return data

    @task
    async def fetch_multiple_stocks(self, symbols: List[str], start_date: str, end_date: str) -> Dict[str, pd.DataFrame]:
        """
        Fetch data for multiple stocks

        Args:
            symbols: List of stock symbols
            start_date: Start date in 'YYYY-MM-DD' format
            end_date: End date in 'YYYY-MM-DD' format

        Returns:
            Dictionary mapping symbols to DataFrames
        """
        logger = get_run_logger()
        logger.info(f"Fetching data for {len(symbols)} stocks")

        results = {}
        for symbol in symbols:
            data = await self.fetch_stock_data(symbol, start_date, end_date)
            results[symbol] = data

        return results

    async def _fetch_from_source(self, symbol: str, start_date: str, end_date: str) -> pd.DataFrame:
        """
        Internal method to fetch data from the actual source
        To be implemented by subclasses
        """
        raise NotImplementedError("Subclasses must implement _fetch_from_source")

    @task
    async def fetch_real_time_data(self, symbol: str) -> Dict[str, Any]:
        """
        Fetch real-time stock data

        Args:
            symbol: Stock symbol

        Returns:
            Dictionary containing real-time stock data
        """
        logger = get_run_logger()
        logger.info(f"Fetching real-time data for {symbol}")

        data = await self._fetch_real_time_from_source(symbol)
        return data

    async def _fetch_real_time_from_source(self, symbol: str) -> Dict[str, Any]:
        """
        Internal method to fetch real-time data
        To be implemented by subclasses
        """
        raise NotImplementedError("Subclasses must implement _fetch_real_time_from_source")
