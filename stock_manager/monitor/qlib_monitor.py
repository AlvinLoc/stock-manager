"""
Qlib monitor - Real-time monitoring for recommended and watchlist stocks
"""

from typing import List, Dict, Any, Optional
import pandas as pd
from prefect import task, get_run_logger
import json
from pathlib import Path
import os

import qlib
try:
    from qlib.data import D
except ImportError:
    D = None


class QlibMonitor:
    """
    Qlib-based stock monitor for real-time monitoring
    """

    def __init__(self, provider_uri: str = "~/.qlib/qlib_data/cn_data", region: str = "cn"):
        """
        Initialize qlib monitor

        Args:
            provider_uri: Path to qlib data directory
            region: Market region
        """
        self.provider_uri = provider_uri
        self.region = region
        self._init_qlib()

    def _init_qlib(self):
        """
        Initialize qlib
        """
        logger = get_run_logger()
        
        if not hasattr(qlib, 'init'):
            logger.info("Qlib init function not available, skipping initialization")
            return
        
        try:
            qlib.init(provider_uri=self.provider_uri, region=self.region, skip_if_reg=True)
            logger.info(f"Qlib initialized successfully with provider_uri={self.provider_uri}, region={self.region}")
        except Exception as e:
            logger.warning(f"Failed to initialize qlib: {e}, continuing without initialization")

    @task
    def get_realtime_data(
        self,
        symbols: List[str],
        fields: List[str] = None
    ) -> Dict[str, Dict[str, Any]]:
        """
        Get real-time data for monitored stocks

        Args:
            symbols: List of stock symbols
            fields: List of fields to fetch

        Returns:
            Dictionary mapping symbols to real-time data
        """
        logger = get_run_logger()
        logger.info(f"Getting real-time data for {len(symbols)} symbols")

        if D is None:
            logger.warning("Qlib data module not available, returning empty data")
            return {}

        if fields is None:
            fields = ['$close', '$open', '$high', '$low', '$volume', '$vwap']

        try:
            data = D.features(
                instruments=symbols,
                fields=fields,
                freq="1d"
            )

            result = {}
            for symbol in symbols:
                if symbol in data.index.get_level_values('instrument'):
                    symbol_data = data.loc[symbol]
                    if len(symbol_data) > 0:
                        latest = symbol_data.iloc[-1]
                        result[symbol] = {
                            'close': float(latest['$close']) if '$close' in latest else None,
                            'open': float(latest['$open']) if '$open' in latest else None,
                            'high': float(latest['$high']) if '$high' in latest else None,
                            'low': float(latest['$low']) if '$low' in latest else None,
                            'volume': float(latest['$volume']) if '$volume' in latest else None,
                            'vwap': float(latest['$vwap']) if '$vwap' in latest else None,
                            'timestamp': pd.Timestamp.now().isoformat()
                        }

            logger.info(f"Got real-time data for {len(result)} symbols")
            return result
        except Exception as e:
            logger.error(f"Error getting real-time data: {e}")
            return {}

    @task
    def check_thresholds(
        self,
        symbols: List[str],
        thresholds: Dict[str, Dict[str, float]],
        realtime_data: Dict[str, Dict[str, Any]] = None
    ) -> List[Dict[str, Any]]:
        """
        Check if stock prices cross thresholds

        Args:
            symbols: List of stock symbols
            thresholds: Dictionary mapping symbols to threshold configs
            realtime_data: Real-time data (optional, will fetch if not provided)

        Returns:
            List of alerts
        """
        logger = get_run_logger()
        logger.info(f"Checking thresholds for {len(symbols)} symbols")

        if realtime_data is None:
            realtime_data = self.get_realtime_data(symbols)

        alerts = []
        for symbol in symbols:
            if symbol not in realtime_data:
                continue

            data = realtime_data[symbol]
            symbol_thresholds = thresholds.get(symbol, {})

            if 'upper' in symbol_thresholds and data['close'] >= symbol_thresholds['upper']:
                alerts.append({
                    'symbol': symbol,
                    'type': 'UPPER_THRESHOLD',
                    'price': data['close'],
                    'threshold': symbol_thresholds['upper'],
                    'message': f"{symbol} price {data['close']:.2f} crossed upper threshold {symbol_thresholds['upper']:.2f}",
                    'timestamp': pd.Timestamp.now().isoformat()
                })

            if 'lower' in symbol_thresholds and data['close'] <= symbol_thresholds['lower']:
                alerts.append({
                    'symbol': symbol,
                    'type': 'LOWER_THRESHOLD',
                    'price': data['close'],
                    'threshold': symbol_thresholds['lower'],
                    'message': f"{symbol} price {data['close']:.2f} crossed lower threshold {symbol_thresholds['lower']:.2f}",
                    'timestamp': pd.Timestamp.now().isoformat()
                })

            if 'change_percent' in symbol_thresholds:
                change = (data['close'] - data['open']) / data['open'] * 100
                if abs(change) >= symbol_thresholds['change_percent']:
                    alerts.append({
                        'symbol': symbol,
                        'type': 'CHANGE_PERCENT',
                        'price': data['close'],
                        'change_percent': change,
                        'threshold': symbol_thresholds['change_percent'],
                        'message': f"{symbol} changed {change:.2f}% (threshold: {symbol_thresholds['change_percent']}%)",
                        'timestamp': pd.Timestamp.now().isoformat()
                    })

        logger.info(f"Generated {len(alerts)} alerts")

        return alerts

    @task
    def track_performance(
        self,
        symbols: List[str],
        period: str = "5d"
    ) -> Dict[str, Dict[str, Any]]:
        """
        Track stock performance over a period

        Args:
            symbols: List of stock symbols
            period: Time period (5d, 10d, 20d, etc.)

        Returns:
            Dictionary mapping symbols to performance metrics
        """
        logger = get_run_logger()
        logger.info(f"Tracking performance for {len(symbols)} symbols over {period}")

        if D is None:
            logger.warning("Qlib data module not available, returning empty performance")
            return {}

        from datetime import datetime, timedelta

        end_date = datetime.now()
        start_date = end_date - timedelta(days=int(period.replace('d', '')))

        try:
            data = D.features(
                instruments=symbols,
                fields=['$close'],
                start_time=start_date.strftime('%Y-%m-%d'),
                end_time=end_date.strftime('%Y-%m-%d'),
                freq="1d"
            )

            performance = {}
            for symbol in symbols:
                if symbol in data.index.get_level_values('instrument'):
                    symbol_data = data.loc[symbol]
                    if len(symbol_data) > 1:
                        first_close = symbol_data.iloc[0]['$close']
                        last_close = symbol_data.iloc[-1]['$close']
                        total_return = (last_close - first_close) / first_close * 100

                        performance[symbol] = {
                            'symbol': symbol,
                            'period': period,
                            'start_price': float(first_close),
                            'end_price': float(last_close),
                            'total_return': round(total_return, 2),
                            'high': float(symbol_data['$close'].max()),
                            'low': float(symbol_data['$close'].min()),
                            'volatility': round(symbol_data['$close'].pct_change().std() * 100, 2) if len(symbol_data) > 2 else 0.0,
                            'timestamp': pd.Timestamp.now().isoformat()
                        }

            logger.info(f"Tracked performance for {len(performance)} symbols")

            return performance

        except Exception as e:
            logger.error(f"Error tracking performance: {e}")
            return {}

    @task
    def generate_monitoring_report(
        self,
        recommendations: List[Dict[str, Any]],
        watchlist: List[str],
        performance_data: Dict[str, Dict[str, Any]] = None,
        alerts: List[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Generate comprehensive monitoring report

        Args:
            recommendations: List of recommended stocks
            watchlist: List of watchlist stocks
            performance_data: Performance data
            alerts: List of alerts

        Returns:
            Monitoring report dictionary
        """
        logger = get_run_logger()
        logger.info("Generating monitoring report")

        if performance_data is None:
            all_symbols = [rec['symbol'] for rec in recommendations] + watchlist
            performance_data = self.track_performance(all_symbols)

        if alerts is None:
            all_symbols = [rec['symbol'] for rec in recommendations] + watchlist
            alerts = self.check_thresholds(all_symbols, {})

        report = {
            'timestamp': pd.Timestamp.now().isoformat(),
            'summary': {
                'total_monitored': len(set([rec['symbol'] for rec in recommendations] + watchlist)),
                'recommendations_count': len(recommendations),
                'watchlist_count': len(watchlist),
                'alerts_count': len(alerts)
            },
            'recommendations': recommendations,
            'watchlist': watchlist,
            'performance': performance_data,
            'alerts': alerts,
            'top_performers': sorted(
                [(k, v) for k, v in performance_data.items()],
                key=lambda x: x[1]['total_return'],
                reverse=True
            )[:5] if performance_data else [],
            'bottom_performers': sorted(
                [(k, v) for k, v in performance_data.items()],
                key=lambda x: x[1]['total_return']
            )[:5] if performance_data else []
        }

        logger.info("Monitoring report generated")

        return report

    @task
    def save_monitoring_state(
        self,
        state: Dict[str, Any],
        state_file: str = "monitoring_state.json"
    ):
        """
        Save monitoring state to file

        Args:
            state: Monitoring state dictionary
            state_file: Path to state file
        """
        logger = get_run_logger()
        logger.info(f"Saving monitoring state to {state_file}")

        state_path = Path(state_file)
        state_path.parent.mkdir(exist_ok=True, parents=True)

        with open(state_path, 'w', encoding='utf-8') as f:
            json.dump(state, f, indent=2, ensure_ascii=False)

        logger.info("Monitoring state saved")

    @task
    def load_monitoring_state(
        self,
        state_file: str = "monitoring_state.json"
    ) -> Dict[str, Any]:
        """
        Load monitoring state from file

        Args:
            state_file: Path to state file

        Returns:
            Monitoring state dictionary
        """
        logger = get_run_logger()
        logger.info(f"Loading monitoring state from {state_file}")

        state_path = Path(state_file)

        if not state_path.exists():
            logger.warning(f"State file not found: {state_file}, returning empty state")
            return {}

        with open(state_path, 'r', encoding='utf-8') as f:
            state = json.load(f)

        logger.info("Monitoring state loaded")

        return state
