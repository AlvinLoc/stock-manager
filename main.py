"""
Main entry point for the stock manager application
"""

import argparse
from typing import List, Dict, Any
from stock_manager.flows.qlib_flows import (
    data_download_flow,
    intelligent_recommendation_flow,
    intelligent_unrecommendation_flow,
    realtime_monitoring_flow,
    daily_workflow,
    watchlist_management_flow,
    prediction_analysis_flow,
    update_workflow_config_flow
)


def run_data_download(target_dir: str = None, exists_skip: bool = False):
    """
    Run data download flow

    Args:
        target_dir: Target directory for data
        exists_skip: Skip if data already exists
    """
    print(f"Running data download to: {target_dir}")

    result = data_download_flow(
        target_dir=target_dir,
        exists_skip=exists_skip
    )

    print(f"\nData Download Results:")
    print(f"Status: {result['status']}")
    print(f"Target directory: {result['target_dir']}")
    print(f"Timestamp: {result['timestamp']}")


def run_recommendation(topk: int = 50, min_score: float = 0.5, lookback_days: int = 5):
    """
    Run intelligent recommendation flow

    Args:
        topk: Number of top stocks to recommend
        min_score: Minimum score threshold
        lookback_days: Number of recent days to analyze
    """
    print(f"Running intelligent recommendation flow")
    print(f"TopK: {topk}, Min Score: {min_score}, Lookback Days: {lookback_days}")

    result = intelligent_recommendation_flow(
        topk=topk,
        min_score=min_score,
        lookback_days=lookback_days,
        send_notification=True
    )

    print(f"\nRecommendation Results:")
    print(f"Status: {result['status']}")
    print(f"Recommendations: {len(result['recommendations'])}")

    for rec in result['recommendations'][:10]:
        print(f"\n  {rec['symbol']}: {rec['signal']} (Score: {rec['composite_score']:.2f}, Rank: {rec['overall_rank']})")

    if len(result['recommendations']) > 10:
        print(f"\n  ... and {len(result['recommendations']) - 10} more")


def run_unrecommendation(bottomk: int = 50, max_score: float = 0.5, lookback_days: int = 5):
    """
    Run intelligent unrecommendation flow

    Args:
        bottomk: Number of bottom stocks to unrecommend
        max_score: Maximum score threshold
        lookback_days: Number of recent days to analyze
    """
    print(f"Running intelligent unrecommendation flow")
    print(f"BottomK: {bottomk}, Max Score: {max_score}, Lookback Days: {lookback_days}")

    result = intelligent_unrecommendation_flow(
        bottomk=bottomk,
        max_score=max_score,
        lookback_days=lookback_days,
        send_notification=True
    )

    print(f"\nUnrecommendation Results:")
    print(f"Status: {result['status']}")
    print(f"Unrecommendations: {len(result['unrecommendations'])}")

    for rec in result['unrecommendations'][:10]:
        print(f"\n  {rec['symbol']}: {rec['signal']} (Score: {rec['composite_score']:.2f}, Rank: {rec['overall_rank']})")

    if len(result['unrecommendations']) > 10:
        print(f"\n  ... and {len(result['unrecommendations']) - 10} more")


def run_monitoring(thresholds: Dict[str, Dict[str, float]] = None):
    """
    Run real-time monitoring flow

    Args:
        thresholds: Threshold configurations
    """
    print(f"Running real-time monitoring flow")

    result = realtime_monitoring_flow(
        thresholds=thresholds,
        send_notification=True
    )

    print(f"\nMonitoring Results:")
    print(f"Status: {result['status']}")
    print(f"Monitored symbols: {len(result['monitored_symbols'])}")
    print(f"Alerts triggered: {len(result['alerts'])}")

    if result['alerts']:
        print(f"\nAlerts:")
        for alert in result['alerts']:
            print(f"  {alert['symbol']}: {alert['message']}")


def run_daily_workflow(topk: int = 50, min_score: float = 0.5, lookback_days: int = 5, update_data: bool = True, train_model: bool = True):
    """
    Run daily workflow

    Args:
        topk: Number of top stocks to recommend
        min_score: Minimum score threshold
        lookback_days: Number of recent days to analyze
        update_data: Whether to update stock data (default: True)
        train_model: Whether to train model and generate predictions (default: True)
    """
    print(f"Running daily workflow")
    print(f"TopK: {topk}, Min Score: {min_score}, Lookback Days: {lookback_days}, Update Data: {update_data}, Train Model: {train_model}")

    result = daily_workflow(
        topk=topk,
        min_score=min_score,
        lookback_days=lookback_days,
        update_data=update_data,
        train_model=train_model,
        send_notification=True
    )

    print(f"\nDaily Workflow Results:")
    print(f"Status: {result['status']}")
    print(f"Recommendations: {len(result['recommendations'])}")
    print(f"Alerts: {len(result['monitoring']['alerts'])}")
    print(f"Monitored Symbols: {len(result['monitoring']['monitored_symbols'])}")

    if result['recommendations']:
        print(f"\n📊 Top 5 Recommendations:")
        for i, rec in enumerate(result['recommendations'][:5], 1):
            print(f"  {i}. {rec['symbol']}: {rec['signal']} (Score: {rec['composite_score']:.2f}, Rank: {rec['overall_rank']})")

    if result['monitoring']['alerts']:
        print(f"\n🚨 Alerts:")
        for alert in result['monitoring']['alerts'][:3]:
            print(f"  {alert['symbol']}: {alert['message']}")


def run_watchlist_management(action: str, symbol: str = None, watchlist_path: str = "watchlist.txt"):
    """
    Run watchlist management flow

    Args:
        action: Action to perform (add, remove, list)
        symbol: Stock symbol (for add/remove)
        watchlist_path: Path to watchlist file
    """
    print(f"Running watchlist management: {action}")

    result = watchlist_management_flow(
        action=action,
        symbol=symbol,
        watchlist_path=watchlist_path
    )

    print(f"\nWatchlist Management Results:")
    print(f"Status: {result['status']}")
    print(f"Action: {result['action']}")
    print(f"Message: {result['message']}")

    if action == "list":
        print(f"\nWatchlist ({result['count']} stocks):")
        for stock in result['watchlist']:
            print(f"  - {stock}")


def run_prediction_analysis(last_n_days: int = 5):
    """
    Run prediction analysis flow

    Args:
        last_n_days: Number of days to analyze
    """
    print(f"Running prediction analysis for last {last_n_days} days")

    result = prediction_analysis_flow(last_n_days=last_n_days)

    print(f"\nPrediction Analysis Results:")
    print(f"Status: {result['status']}")
    print(f"Total predictions: {result['summary']['total_predictions']}")
    print(f"Dates covered: {result['summary']['dates_covered']}")
    print(f"Last date: {result['summary']['last_date']}")
    print(f"Prediction range: {result['summary']['prediction_range']['min']:.2f} to {result['summary']['prediction_range']['max']:.2f}")

    print(f"\nTop 10 stocks:")
    for stock in result['top_stocks']:
        print(f"  {stock['stock']}: {stock['prediction']:.2f} (Rank: {stock['rank']:.0f})")


def run_update_config(end_date: str = None, workflow_config_path: str = None):
    """
    Run update workflow config flow

    Args:
        end_date: New end date (YYYY-MM-DD)
        workflow_config_path: Path to workflow config file
    """
    print(f"Running update workflow config flow")

    result = update_workflow_config_flow(
        end_date=end_date,
        workflow_config_path=workflow_config_path
    )

    print(f"\nUpdate Config Results:")
    print(f"Status: {result['status']}")
    print(f"End date: {result['end_date']}")
    print(f"Updated config: {result['updated_config_path']}")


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
        if len(parts) >= 2:
            symbol = parts[0]
            upper = float(parts[1]) if parts[1] else None
            lower = float(parts[2]) if len(parts) > 2 and parts[2] else None

            thresholds[symbol] = {}
            if upper is not None:
                thresholds[symbol]['upper'] = upper
            if lower is not None:
                thresholds[symbol]['lower'] = lower

    return thresholds


def main():
    """
    Main entry point
    """
    parser = argparse.ArgumentParser(description="Stock Manager - Qlib-based stock recommendation and monitoring tool")

    subparsers = parser.add_subparsers(dest='command', help='Available commands')

    download_parser = subparsers.add_parser('download', help='Download qlib data')
    download_parser.add_argument('--target-dir', default='~/.qlib/qlib_data/cn_data', help='Target directory')
    download_parser.add_argument('--no-skip', action='store_true', help='Do not skip if data exists')

    recommendation_parser = subparsers.add_parser('recommend', help='Run intelligent recommendation')
    recommendation_parser.add_argument('--topk', type=int, default=50, help='Number of top stocks')
    recommendation_parser.add_argument('--min-score', type=float, default=0.5, help='Minimum score')
    recommendation_parser.add_argument('--lookback-days', type=int, default=5, help='Lookback days')

    unrecommendation_parser = subparsers.add_parser('unrecommend', help='Run intelligent unrecommendation')
    unrecommendation_parser.add_argument('--bottomk', type=int, default=50, help='Number of bottom stocks')
    unrecommendation_parser.add_argument('--max-score', type=float, default=0.5, help='Maximum score')
    unrecommendation_parser.add_argument('--lookback-days', type=int, default=5, help='Lookback days')

    monitoring_parser = subparsers.add_parser('monitor', help='Run real-time monitoring')
    monitoring_parser.add_argument('--threshold', action='append', help='Threshold in format SYMBOL:UPPER:LOWER')

    daily_parser = subparsers.add_parser('daily', help='Run daily workflow')
    daily_parser.add_argument('--topk', type=int, default=50, help='Number of top stocks')
    daily_parser.add_argument('--min-score', type=float, default=0.5, help='Minimum score')
    daily_parser.add_argument('--lookback-days', type=int, default=5, help='Lookback days')
    daily_parser.add_argument('--skip-update-data', action='store_true', help='Skip updating stock data')
    daily_parser.add_argument('--skip-train-model', action='store_true', help='Skip training model and generating predictions')

    watchlist_parser = subparsers.add_parser('watchlist', help='Manage watchlist')
    watchlist_subparsers = watchlist_parser.add_subparsers(dest='watchlist_action', help='Watchlist actions')

    watchlist_add_parser = watchlist_subparsers.add_parser('add', help='Add stock to watchlist')
    watchlist_add_parser.add_argument('symbol', help='Stock symbol')

    watchlist_remove_parser = watchlist_subparsers.add_parser('remove', help='Remove stock from watchlist')
    watchlist_remove_parser.add_argument('symbol', help='Stock symbol')

    watchlist_subparsers.add_parser('list', help='List watchlist')

    analysis_parser = subparsers.add_parser('analyze', help='Run prediction analysis')
    analysis_parser.add_argument('--days', type=int, default=5, help='Number of days to analyze')

    config_parser = subparsers.add_parser('update-config', help='Update workflow config')
    config_parser.add_argument('--end-date', help='End date (YYYY-MM-DD)')
    config_parser.add_argument('--config-path', help='Workflow config path')

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        return

    if args.command == 'download':
        run_data_download(
            target_dir=args.target_dir,
            exists_skip=not args.no_skip
        )

    elif args.command == 'recommend':
        run_recommendation(
            topk=args.topk,
            min_score=args.min_score,
            lookback_days=args.lookback_days
        )

    elif args.command == 'unrecommend':
        run_unrecommendation(
            bottomk=args.bottomk,
            max_score=args.max_score,
            lookback_days=args.lookback_days
        )

    elif args.command == 'monitor':
        thresholds = parse_thresholds(args.threshold) if args.threshold else {}
        run_monitoring(thresholds=thresholds)

    elif args.command == 'daily':
        run_daily_workflow(
            topk=args.topk,
            min_score=args.min_score,
            lookback_days=args.lookback_days,
            update_data=not args.skip_update_data,
            train_model=not args.skip_train_model
        )

    elif args.command == 'watchlist':
        if args.watchlist_action == 'add':
            run_watchlist_management('add', symbol=args.symbol)
        elif args.watchlist_action == 'remove':
            run_watchlist_management('remove', symbol=args.symbol)
        elif args.watchlist_action == 'list':
            run_watchlist_management('list')
        else:
            watchlist_parser.print_help()

    elif args.command == 'analyze':
        run_prediction_analysis(last_n_days=args.days)

    elif args.command == 'update-config':
        run_update_config(
            end_date=args.end_date,
            workflow_config_path=args.config_path
        )


if __name__ == "__main__":
    main()
