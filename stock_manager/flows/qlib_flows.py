"""
Prefect workflow definitions for stock management using qlib
"""

from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
from prefect import flow, task, get_run_logger
from stock_manager.data_fetcher.qlib_fetcher import QlibDataFetcher
from stock_manager.recommender.qlib_recommender import QlibRecommender
from stock_manager.monitor.qlib_monitor import QlibMonitor
from stock_manager.notifications import FeishuNotifier
import pandas as pd


@flow(name="Data Download Flow", retries=3, retry_delay_seconds=5)
def data_download_flow(
    target_dir: str = "~/.qlib/qlib_data/cn_data",
    exists_skip: bool = False
) -> Dict[str, Any]:
    """
    Download qlib data using qlib's built-in get_data

    Args:
        target_dir: Target directory for data
        exists_skip: Skip if data already exists

    Returns:
        Dictionary containing download results
    """
    logger = get_run_logger()
    logger.info("Starting data download flow")

    fetcher = QlibDataFetcher()
    fetcher.download_qlib_data(target_dir=target_dir, exists_skip=exists_skip)

    result = {
        "status": "success",
        "target_dir": target_dir,
        "timestamp": datetime.now().isoformat()
    }

    logger.info("Data download flow completed")

    return result


@flow(name="Intelligent Recommendation Flow")
def intelligent_recommendation_flow(
    topk: int = 50,
    min_score: float = 0.5,
    lookback_days: int = 5,
    send_notification: bool = True
) -> Dict[str, Any]:
    """
    Generate intelligent recommendations based on qlib predictions

    Args:
        topk: Number of top stocks to recommend
        min_score: Minimum score threshold
        lookback_days: Number of recent days to analyze
        send_notification: Whether to send notification

    Returns:
        Dictionary containing recommendations
    """
    logger = get_run_logger()
    logger.info("Starting intelligent recommendation flow")

    recommender = QlibRecommender({
        'topk': topk,
        'min_score': min_score,
        'lookback_days': lookback_days
    })

    recommendations = recommender.generate_recommendations(
        topk=topk,
        min_score=min_score
    )

    next_day_pred = recommender.get_next_day_prediction()

    logger.info(f"✅ Generated {len(recommendations)} recommendations")
    if recommendations:
        logger.info(f"   Top 3 recommendations:")
        for i, rec in enumerate(recommendations[:3], 1):
            logger.info(f"     {i}. {rec['symbol']}: {rec['signal']} (Score: {rec['composite_score']:.2f}, Rank: {rec['overall_rank']})")

    result = {
        "status": "success",
        "recommendations": recommendations,
        "next_day_prediction": next_day_pred,
        "timestamp": datetime.now().isoformat()
    }

    if send_notification:
        notifier = FeishuNotifier()
        notifier.send_recommendations(recommendations, "智能推荐")

    logger.info(f"Intelligent recommendation flow completed with {len(recommendations)} recommendations")

    return result


@flow(name="Intelligent Unrecommendation Flow")
def intelligent_unrecommendation_flow(
    bottomk: int = 50,
    max_score: float = 0.5,
    lookback_days: int = 5,
    send_notification: bool = True
) -> Dict[str, Any]:
    """
    Generate intelligent unrecommendations based on qlib predictions

    Args:
        bottomk: Number of bottom stocks to unrecommend
        max_score: Maximum score threshold
        lookback_days: Number of recent days to analyze
        send_notification: Whether to send notification

    Returns:
        Dictionary containing unrecommendations
    """
    logger = get_run_logger()
    logger.info("Starting intelligent unrecommendation flow")

    recommender = QlibRecommender({
        'topk': bottomk,
        'min_score': max_score,
        'lookback_days': lookback_days
    })

    unrecommendations = recommender.generate_unrecommendations(
        bottomk=bottomk,
        max_score=max_score
    )

    next_day_pred = recommender.get_next_day_prediction()

    logger.info(f"✅ Generated {len(unrecommendations)} unrecommendations")
    if unrecommendations:
        logger.info(f"   Top 3 unrecommendations:")
        for i, rec in enumerate(unrecommendations[:3], 1):
            logger.info(f"     {i}. {rec['symbol']}: {rec['signal']} (Score: {rec['composite_score']:.2f}, Rank: {rec['overall_rank']})")

    result = {
        "status": "success",
        "unrecommendations": unrecommendations,
        "next_day_prediction": next_day_pred,
        "timestamp": datetime.now().isoformat()
    }

    if send_notification:
        notifier = FeishuNotifier()
        notifier.send_unrecommendations(unrecommendations, "最不推荐")

    logger.info(f"Intelligent unrecommendation flow completed with {len(unrecommendations)} unrecommendations")

    return result


@flow(name="Real-time Monitoring Flow")
def realtime_monitoring_flow(
    recommendations: List[Dict[str, Any]] = None,
    watchlist: List[str] = None,
    thresholds: Dict[str, Dict[str, float]] = None,
    send_notification: bool = True
) -> Dict[str, Any]:
    """
    Real-time monitoring for recommended and watchlist stocks

    Args:
        recommendations: List of recommended stocks
        watchlist: User's watchlist
        thresholds: Threshold configurations
        send_notification: Whether to send notification

    Returns:
        Dictionary containing monitoring results
    """
    logger = get_run_logger()
    logger.info("Starting real-time monitoring flow")

    monitor = QlibMonitor()

    if recommendations is None:
        recommender = QlibRecommender()
        recommendations = recommender.generate_recommendations()

    if watchlist is None:
        recommender = QlibRecommender()
        watchlist = recommender.get_user_watchlist()

    if thresholds is None:
        thresholds = {}

    monitored_symbols = list(set([rec['symbol'] for rec in recommendations] + watchlist))
    alerts = monitor.check_thresholds(monitored_symbols, thresholds)
    performance = monitor.track_performance(monitored_symbols, period="5d")
    report = monitor.generate_monitoring_report(
        recommendations=recommendations,
        watchlist=watchlist,
        performance_data=performance,
        alerts=alerts
    )

    result = {
        "status": "success",
        "monitored_symbols": monitored_symbols,
        "watchlist": watchlist,
        "alerts": alerts,
        "performance": performance,
        "report": report,
        "timestamp": datetime.now().isoformat()
    }

    if send_notification:
        notifier = FeishuNotifier()
        if alerts:
            notifier.send_alerts(alerts)
        notifier.send_monitoring_report(report)

    logger.info(f"Real-time monitoring flow completed with {len(alerts)} alerts")

    return result


@flow(name="Daily Workflow")
def daily_workflow(
    topk: int = 50,
    min_score: float = 0.5,
    lookback_days: int = 5,
    update_data: bool = True,
    train_model: bool = True,
    send_notification: bool = True
) -> Dict[str, Any]:
    """
    Daily workflow combining recommendation and monitoring

    Args:
        topk: Number of top stocks to recommend
        min_score: Minimum score threshold
        lookback_days: Number of recent days to analyze
        update_data: Whether to update stock data (default: True)
        train_model: Whether to train model and generate predictions (default: True)
        send_notification: Whether to send notification

    Returns:
        Dictionary containing daily workflow results
    """
    logger = get_run_logger()
    logger.info("🚀 Starting daily workflow")
    logger.info(f"   Parameters: topk={topk}, min_score={min_score}, lookback_days={lookback_days}, update_data={update_data}, train_model={train_model}")

    notifier = FeishuNotifier()
    notifier.send_workflow_status("Daily Workflow", "running")

    try:
        logger.info("📥 Step 1: Updating stock data...")
        data_download_flow(
            target_dir="~/.qlib/qlib_data/cn_data",
            exists_skip=False
        )
        logger.info("✅ Step 1 completed: Stock data updated")

        logger.info("⚙️ Step 2: Updating workflow config...")
        recommender = QlibRecommender()
        end_date = pd.Timestamp.now().strftime('%Y-%m-%d')
        updated_config_path = recommender.update_workflow_config(end_date=end_date)
        logger.info("✅ Step 2 completed: Workflow config updated")
        logger.info(f"   Updated config saved to: {updated_config_path}")

        logger.info("🔍 Step 2.5: Filtering stocks...")
        logger.info("   Running qlib/filter_stocks.py to generate stock list")
        
        import subprocess
        import os
        
        filter_stocks_path = "qlib/filter_stocks.py"
        
        if not os.path.exists(filter_stocks_path):
            logger.warning(f"Filter stocks script not found: {filter_stocks_path}")
            logger.warning("Skipping stock filtering...")
        else:
            logger.info(f"Executing: python {filter_stocks_path}")
            
            try:
                result = subprocess.run(
                    ["python", filter_stocks_path],
                    capture_output=True,
                    text=True,
                    timeout=600,
                    check=True
                )
                
                logger.info("Stock filtering output:")
                for line in result.stdout.split('\n'):
                    if line.strip():
                        logger.info(f"   {line}")
                
                if result.stderr:
                    logger.warning("Stock filtering errors:")
                    for line in result.stderr.split('\n'):
                        if line.strip():
                            logger.warning(f"   {line}")
                
                logger.info("✅ Step 2.5 completed: Stock filtering completed")
                
            except subprocess.TimeoutExpired:
                logger.error("Stock filtering timed out after 10 minutes")
                raise
            except subprocess.CalledProcessError as e:
                logger.error(f"Stock filtering failed with exit code {e.returncode}")
                if e.stdout:
                    logger.error(f"stdout: {e.stdout}")
                if e.stderr:
                    logger.error(f"stderr: {e.stderr}")
                raise
            except Exception as e:
                logger.error(f"Stock filtering failed: {e}")
                raise

        logger.info("🤖 Step 4: Training model and generating predictions...")
        logger.info("   Running qlib workflow...")
        logger.info(f"   Using updated config: {updated_config_path}")
        
        import subprocess
        import os
        
        if not os.path.exists(updated_config_path):
            logger.warning(f"Updated workflow config file not found: {updated_config_path}")
            logger.warning("Skipping model training...")
        else:
            logger.info(f"Executing: python -m qlib.cli.run {updated_config_path}")
            
            try:
                result = subprocess.run(
                    ["python", "-m", "qlib.cli.run", updated_config_path],
                    capture_output=True,
                    text=True,
                    timeout=3600,
                    check=True
                )
                
                logger.info("Model training output:")
                for line in result.stdout.split('\n'):
                    if line.strip():
                        logger.info(f"   {line}")
                
                if result.stderr:
                    logger.warning("Model training errors:")
                    for line in result.stderr.split('\n'):
                        if line.strip():
                            logger.warning(f"   {line}")
                
                logger.info("✅ Step 4 completed: Model training and prediction generation")
                
            except subprocess.TimeoutExpired:
                logger.error("Model training timed out after 60 minutes")
                raise
            except subprocess.CalledProcessError as e:
                logger.error(f"Model training failed with exit code {e.returncode}")
                if e.stdout:
                    logger.error(f"stdout: {e.stdout}")
                if e.stderr:
                    logger.error(f"stderr: {e.stderr}")
                raise
            except Exception as e:
                logger.error(f"Model training failed: {e}")
                raise

        logger.info("📊 Step 5: Generating intelligent recommendations...")
        logger.info("   Using QlibRecommender to generate stock recommendations")
        logger.info("   Calculating composite score based on predictions")
        logger.info("   - Next day prediction: 60% weight")
        logger.info("   - Average prediction: 20% weight")
        logger.info("   - Prediction trend: 10% weight")
        logger.info("   - Prediction stability: 10% weight")
        
        recommendation_result = intelligent_recommendation_flow(
            topk=topk,
            min_score=min_score,
            lookback_days=lookback_days,
            send_notification=False
        )

        logger.info(f"✅ Step 5 completed: {len(recommendation_result['recommendations'])} recommendations generated")
        logger.info(f"   Next day prediction date: {recommendation_result['next_day_prediction']['date']}")
        logger.info(f"   Prediction range: {recommendation_result['next_day_prediction']['prediction_range']['min']:.2f} to {recommendation_result['next_day_prediction']['prediction_range']['max']:.2f}")

        logger.info("📉 Step 5.5: Generating intelligent unrecommendations...")
        logger.info("   Using QlibRecommender to generate stock unrecommendations")
        logger.info("   Calculating composite score based on predictions")
        logger.info("   - Next day prediction: 60% weight")
        logger.info("   - Average prediction: 20% weight")
        logger.info("   - Prediction trend: 10% weight")
        logger.info("   - Prediction stability: 10% weight")
        
        unrecommendation_result = intelligent_unrecommendation_flow(
            bottomk=50,
            max_score=0.5,
            lookback_days=lookback_days,
            send_notification=False
        )

        logger.info(f"✅ Step 5.5 completed: {len(unrecommendation_result['unrecommendations'])} unrecommendations generated")
        logger.info(f"   Next day prediction date: {unrecommendation_result['next_day_prediction']['date']}")
        logger.info(f"   Prediction range: {unrecommendation_result['next_day_prediction']['prediction_range']['min']:.2f} to {unrecommendation_result['next_day_prediction']['prediction_range']['max']:.2f}")

        logger.info("📈 Step 6: Running real-time monitoring...")
        logger.info("   Monitoring recommended stocks for price changes")
        logger.info("   Checking threshold alerts")
        logger.info("   Tracking performance metrics")
        logger.info("   - Total return")
        logger.info("   - Volatility")
        logger.info("   - Price changes")
        
        monitoring_result = realtime_monitoring_flow(
            recommendations=recommendation_result['recommendations'],
            watchlist=[],
            thresholds={},
            send_notification=False
        )

        logger.info(f"✅ Step 6 completed: {len(monitoring_result['monitored_symbols'])} symbols monitored")
        logger.info(f"   Alerts triggered: {len(monitoring_result['alerts'])}")
        logger.info(f"   Performance tracked: {len(monitoring_result['performance'])} symbols")

        result = {
            "status": "success",
            "recommendations": recommendation_result['recommendations'],
            "unrecommendations": unrecommendation_result['unrecommendations'],
            "next_day_prediction": recommendation_result['next_day_prediction'],
            "monitoring": monitoring_result,
            "timestamp": datetime.now().isoformat()
        }

        if send_notification:
            logger.info("📱 Step 7: Sending daily summary to Feishu...")
            logger.info("   Sending recommendations to Feishu")
            logger.info("   Sending unrecommendations to Feishu")
            logger.info("   Sending alerts to Feishu")
            logger.info("   Sending performance report to Feishu")
            logger.info("   - Top 20 recommendations")
            logger.info("   - Top 20 unrecommendations")
            logger.info("   - Alerts summary")
            logger.info("   - Performance summary")
            
            notifier.send_daily_summary(
                recommendations=recommendation_result['recommendations'],
                unrecommendations=unrecommendation_result['unrecommendations'],
                watchlist=monitoring_result['watchlist'],
                alerts=monitoring_result['alerts'],
                performance=monitoring_result['performance']
            )
            logger.info("✅ Step 7 completed: Daily summary sent")

        logger.info("🎉 Daily workflow completed successfully!")
        logger.info(f"   Total recommendations: {len(recommendation_result['recommendations'])}")
        logger.info(f"   Total alerts: {len(monitoring_result['alerts'])}")
        logger.info(f"   Total monitored symbols: {len(monitoring_result['monitored_symbols'])}")

        return result

    except Exception as e:
        logger.error(f"Daily workflow failed: {e}")
        logger.info("📱 Sending failure notification to Feishu...")
        notifier.send_workflow_status(
            "Daily Workflow",
            "failed",
            {
                "timestamp": datetime.now().isoformat(),
                "error": str(e)
            }
        )
        raise


@flow(name="Watchlist Management Flow")
async def watchlist_management_flow(
    action: str,
    symbol: str = None,
    watchlist_path: str = "watchlist.txt"
) -> Dict[str, Any]:
    """
    Manage user watchlist

    Args:
        action: Action to perform (add, remove, list)
        symbol: Stock symbol (for add/remove)
        watchlist_path: Path to watchlist file

    Returns:
        Dictionary containing watchlist management results
    """
    logger = get_run_logger()
    logger.info(f"Starting watchlist management flow: {action}")

    recommender = QlibRecommender()

    if action == "add":
        if not symbol:
            raise ValueError("Symbol is required for add action")
        await recommender.add_to_watchlist(symbol, watchlist_path)
        message = f"Added {symbol} to watchlist"

    elif action == "remove":
        if not symbol:
            raise ValueError("Symbol is required for remove action")
        await recommender.remove_from_watchlist(symbol, watchlist_path)
        message = f"Removed {symbol} from watchlist"

    elif action == "list":
        watchlist = await recommender.get_user_watchlist(watchlist_path)
        message = f"Watchlist contains {len(watchlist)} stocks"
        result = {
            "status": "success",
            "action": action,
            "watchlist": watchlist,
            "count": len(watchlist),
            "message": message,
            "timestamp": datetime.now().isoformat()
        }
        logger.info(f"Watchlist management flow completed: {message}")
        return result

    else:
        raise ValueError(f"Invalid action: {action}")

    watchlist = await recommender.get_user_watchlist(watchlist_path)

    result = {
        "status": "success",
        "action": action,
        "symbol": symbol,
        "watchlist": watchlist,
        "count": len(watchlist),
        "message": message,
        "timestamp": datetime.now().isoformat()
    }

    logger.info(f"Watchlist management flow completed: {message}")

    return result


@flow(name="Prediction Analysis Flow")
async def prediction_analysis_flow(
    last_n_days: int = 5,
    mlruns_dir: str = "mlruns"
) -> Dict[str, Any]:
    """
    Analyze prediction results

    Args:
        last_n_days: Number of days to analyze
        mlruns_dir: Path to mlruns directory

    Returns:
        Dictionary containing analysis results
    """
    logger = get_run_logger()
    logger.info(f"Starting prediction analysis flow for last {last_n_days} days")

    fetcher = QlibDataFetcher()

    analysis_df = await fetcher.get_prediction_analysis(
        last_n_days=last_n_days,
        mlruns_dir=mlruns_dir
    )

    last_date = analysis_df['date'].max()
    last_day_df = analysis_df[analysis_df['date'] == last_date]

    top_stocks = last_day_df.nlargest(10, 'prediction')
    bottom_stocks = last_day_df.nsmallest(10, 'prediction')

    result = {
        "status": "success",
        "analysis_data": analysis_df.to_dict('records'),
        "summary": {
            "total_predictions": len(analysis_df),
            "dates_covered": analysis_df['date'].nunique(),
            "last_date": str(last_date),
            "prediction_range": {
                "min": float(analysis_df['prediction'].min()),
                "max": float(analysis_df['prediction'].max()),
                "mean": float(analysis_df['prediction'].mean())
            }
        },
        "top_stocks": top_stocks[['stock', 'prediction', 'rank']].to_dict('records'),
        "bottom_stocks": bottom_stocks[['stock', 'prediction', 'rank']].to_dict('records'),
        "timestamp": datetime.now().isoformat()
    }

    logger.info(f"Prediction analysis flow completed: {len(analysis_df)} predictions analyzed")

    return result


@flow(name="Update Workflow Config Flow")
async def update_workflow_config_flow(
    end_date: str = None,
    workflow_config_path: str = None
) -> Dict[str, Any]:
    """
    Update workflow config with latest end date

    Args:
        end_date: New end date (YYYY-MM-DD)
        workflow_config_path: Path to workflow config file

    Returns:
        Dictionary containing update results
    """
    logger = get_run_logger()
    logger.info("Starting update workflow config flow")

    if end_date is None:
        end_date = datetime.now().strftime('%Y-%m-%d')

    recommender = QlibRecommender()

    if workflow_config_path:
        recommender.config['workflow_config_path'] = workflow_config_path

    updated_config_path = await recommender.update_workflow_config(end_date)

    result = {
        "status": "success",
        "end_date": end_date,
        "updated_config_path": updated_config_path,
        "timestamp": datetime.now().isoformat()
    }

    logger.info(f"Update workflow config flow completed: {updated_config_path}")

    return result
