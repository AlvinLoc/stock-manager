"""
Stock monitor - Monitors stock prices and sends alerts
"""

from typing import List, Dict, Any
import pandas as pd
from prefect import task, get_run_logger


class StockMonitor:
    """
    Base class for stock monitoring
    """

    def __init__(self, config: Dict[str, Any] = None):
        self.config = config or {}
        self.alerts = []

    @task
    async def monitor_stocks(self, symbols: List[str], thresholds: Dict[str, Dict[str, float]]) -> List[Dict[str, Any]]:
        """
        Monitor stocks for price movements

        Args:
            symbols: List of stock symbols to monitor
            thresholds: Dictionary mapping symbols to threshold configs

        Returns:
            List of alerts
        """
        logger = get_run_logger()
        logger.info(f"Monitoring {len(symbols)} stocks")

        alerts = []

        for symbol in symbols:
            symbol_alerts = await self._check_thresholds(symbol, thresholds.get(symbol, {}))
            alerts.extend(symbol_alerts)

        return alerts

    async def _check_thresholds(self, symbol: str, thresholds: Dict[str, float]) -> List[Dict[str, Any]]:
        """
        Check if stock price crosses thresholds
        """
        alerts = []

        current_price = await self._get_current_price(symbol)

        if "upper" in thresholds and current_price >= thresholds["upper"]:
            alerts.append({
                "symbol": symbol,
                "type": "UPPER_THRESHOLD",
                "price": current_price,
                "threshold": thresholds["upper"],
                "timestamp": pd.Timestamp.now().isoformat()
            })

        if "lower" in thresholds and current_price <= thresholds["lower"]:
            alerts.append({
                "symbol": symbol,
                "type": "LOWER_THRESHOLD",
                "price": current_price,
                "threshold": thresholds["lower"],
                "timestamp": pd.Timestamp.now().isoformat()
            })

        return alerts

    async def _get_current_price(self, symbol: str) -> float:
        """
        Get current price for a stock
        To be implemented by subclasses
        """
        raise NotImplementedError("Subclasses must implement _get_current_price")

    @task
    async def send_alerts(self, alerts: List[Dict[str, Any]]) -> bool:
        """
        Send alerts to configured channels

        Args:
            alerts: List of alert dictionaries

        Returns:
            True if all alerts sent successfully
        """
        logger = get_run_logger()
        logger.info(f"Sending {len(alerts)} alerts")

        success = True

        for alert in alerts:
            sent = await self._send_single_alert(alert)
            if not sent:
                success = False

        return success

    async def _send_single_alert(self, alert: Dict[str, Any]) -> bool:
        """
        Send a single alert
        To be implemented by subclasses
        """
        raise NotImplementedError("Subclasses must implement _send_single_alert")

    @task
    async def track_performance(self, symbols: List[str], period: str = "1D") -> Dict[str, Dict[str, Any]]:
        """
        Track stock performance over a period

        Args:
            symbols: List of stock symbols
            period: Time period to track

        Returns:
            Dictionary mapping symbols to performance metrics
        """
        logger = get_run_logger()
        logger.info(f"Tracking performance for {len(symbols)} stocks over {period}")

        performance = {}

        for symbol in symbols:
            perf = await self._calculate_performance(symbol, period)
            performance[symbol] = perf

        return performance

    async def _calculate_performance(self, symbol: str, period: str) -> Dict[str, Any]:
        """
        Calculate performance metrics for a stock
        """
        return {
            "symbol": symbol,
            "period": period,
            "return": 0.0,
            "volatility": 0.0,
            "high": 0.0,
            "low": 0.0
        }

    @task
    async def generate_report(self, performance_data: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
        """
        Generate monitoring report

        Args:
            performance_data: Dictionary of performance data

        Returns:
            Report dictionary
        """
        logger = get_run_logger()
        logger.info("Generating monitoring report")

        report = {
            "timestamp": pd.Timestamp.now().isoformat(),
            "total_stocks": len(performance_data),
            "stocks": performance_data,
            "summary": self._calculate_summary(performance_data)
        }

        return report

    def _calculate_summary(self, performance_data: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
        """
        Calculate summary statistics from performance data
        """
        return {
            "average_return": 0.0,
            "best_performer": None,
            "worst_performer": None
        }
