"""
Main entry point for the stock manager application
"""

import asyncio
import argparse
from typing import List, Dict, Any
from stock_manager.flows import (
    stock_analysis_flow,
    stock_monitoring_flow,
    recommendation_flow,
    daily_workflow
)
from stock_manager.config import load_prefect_config


async def run_analysis(symbols: List[str], start_date: str = None, end_date: str = None):
    """
    Run stock analysis flow

    Args:
        symbols: List of stock symbols
        start_date: Start date for analysis
        end_date: End date for analysis
    """
    print(f"Running stock analysis for: {symbols}")

    result = await stock_analysis_flow(symbols, start_date, end_date)

    print(f"\nAnalysis Results:")
    print(f"Symbols analyzed: {result['symbols']}")
    print(f"Date range: {result['start_date']} to {result['end_date']}")
    print(f"Recommendations generated: {len(result['recommendations'])}")

    for rec in result['recommendations']:
        print(f"\n  {rec['symbol']}: {rec['signal']} (Score: {rec['score']:.2f}, Confidence: {rec['confidence']:.2f})")


async def run_monitoring(symbols: List[str], thresholds: Dict[str, Dict[str, float]] = None):
    """
    Run stock monitoring flow

    Args:
        symbols: List of stock symbols
        thresholds: Threshold configurations
    """
    print(f"Running stock monitoring for: {symbols}")

    result = await stock_monitoring_flow(symbols, thresholds)

    print(f"\nMonitoring Results:")
    print(f"Symbols monitored: {result['symbols']}")
    print(f"Alerts triggered: {len(result['alerts'])}")

    for alert in result['alerts']:
        print(f"\n  Alert: {alert['symbol']} - {alert['type']} (Price: {alert['price']}, Threshold: {alert['threshold']})")


async def run_recommendation(symbols: List[str], budget: float = 10000.0, min_confidence: float = 0.5):
    """
    Run recommendation flow

    Args:
        symbols: List of stock symbols
        budget: Budget for portfolio
        min_confidence: Minimum confidence threshold
    """
    print(f"Running recommendation flow for: {symbols}")
    print(f"Budget: ${budget}, Min Confidence: {min_confidence}")

    result = await recommendation_flow(symbols, budget, min_confidence)

    print(f"\nRecommendation Results:")
    print(f"Recommendations: {len(result['recommendations'])}")
    print(f"Portfolio Budget: ${result['portfolio']['budget']}")

    for rec in result['recommendations']:
        print(f"\n  {rec['symbol']}: {rec['signal']} (Rank: {rec['rank']}, Score: {rec['score']:.2f})")


async def run_daily_workflow(watchlist: List[str], budget: float = 10000.0):
    """
    Run daily workflow

    Args:
        watchlist: List of stocks to watch
        budget: Budget for portfolio
    """
    print(f"Running daily workflow for: {watchlist}")
    print(f"Budget: ${budget}")

    result = await daily_workflow(watchlist, budget=budget)

    print(f"\nDaily Workflow Results:")
    print(f"Watchlist: {result['watchlist']}")
    print(f"Alerts: {len(result['monitoring']['alerts'])}")
    print(f"Recommendations: {len(result['recommendations']['recommendations'])}")


def parse_thresholds(threshold_args: List[str]) -> Dict[str, Dict[str, float]]:
    """
    Parse threshold arguments

    Args:
        threshold_args: List of threshold strings in format "SYMBOL:UPPER:LOWER"

    Returns:
        Dictionary of thresholds
    """
    thresholds = {}

    for arg in threshold_args:
        parts = arg.split(':')
        if len(parts) == 3:
            symbol = parts[0]
            upper = float(parts[1]) if parts[1] else None
            lower = float(parts[2]) if parts[2] else None

            thresholds[symbol] = {}
            if upper is not None:
                thresholds[symbol]['upper'] = upper
            if lower is not None:
                thresholds[symbol]['lower'] = lower

    return thresholds


async def main():
    """
    Main entry point
    """
    parser = argparse.ArgumentParser(description="Stock Manager - Stock recommendation and monitoring tool")

    subparsers = parser.add_subparsers(dest='command', help='Available commands')

    analysis_parser = subparsers.add_parser('analyze', help='Run stock analysis')
    analysis_parser.add_argument('symbols', nargs='+', help='Stock symbols to analyze')
    analysis_parser.add_argument('--start-date', help='Start date (YYYY-MM-DD)')
    analysis_parser.add_argument('--end-date', help='End date (YYYY-MM-DD)')

    monitoring_parser = subparsers.add_parser('monitor', help='Run stock monitoring')
    monitoring_parser.add_argument('symbols', nargs='+', help='Stock symbols to monitor')
    monitoring_parser.add_argument('--threshold', action='append', help='Threshold in format SYMBOL:UPPER:LOWER')

    recommendation_parser = subparsers.add_parser('recommend', help='Run recommendation flow')
    recommendation_parser.add_argument('symbols', nargs='+', help='Stock symbols to analyze')
    recommendation_parser.add_argument('--budget', type=float, default=10000.0, help='Portfolio budget')
    recommendation_parser.add_argument('--min-confidence', type=float, default=0.5, help='Minimum confidence')

    daily_parser = subparsers.add_parser('daily', help='Run daily workflow')
    daily_parser.add_argument('watchlist', nargs='+', help='Stock watchlist')
    daily_parser.add_argument('--budget', type=float, default=10000.0, help='Portfolio budget')

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        return

    config = load_prefect_config()
    print(f"Prefect API URL: {config['api_url']}")
    print(f"Log Level: {config['log_level']}\n")

    if args.command == 'analyze':
        await run_analysis(args.symbols, args.start_date, args.end_date)

    elif args.command == 'monitor':
        thresholds = parse_thresholds(args.threshold) if args.threshold else {}
        await run_monitoring(args.symbols, thresholds)

    elif args.command == 'recommend':
        await run_recommendation(args.symbols, args.budget, args.min_confidence)

    elif args.command == 'daily':
        await run_daily_workflow(args.watchlist, args.budget)


if __name__ == "__main__":
    asyncio.run(main())
