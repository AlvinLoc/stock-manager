"""
Prefect workflow definitions for stock management
"""

from typing import List, Dict, Any
from datetime import datetime, timedelta
from prefect import flow, get_run_logger
from stock_manager.data_fetcher import StockDataFetcher
from stock_manager.data_processor import StockDataProcessor
from stock_manager.recommender import StockRecommender
from stock_manager.monitor import StockMonitor


@flow(name="Stock Analysis Flow")
async def stock_analysis_flow(
    symbols: List[str],
    start_date: str = None,
    end_date: str = None
) -> Dict[str, Any]:
    """
    Main flow for stock analysis

    Args:
        symbols: List of stock symbols to analyze
        start_date: Start date for analysis (default: 30 days ago)
        end_date: End date for analysis (default: today)

    Returns:
        Dictionary containing analysis results
    """
    logger = get_run_logger()
    logger.info(f"Starting stock analysis flow for {len(symbols)} symbols")

    if start_date is None:
        start_date = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")

    if end_date is None:
        end_date = datetime.now().strftime("%Y-%m-%d")

    fetcher = StockDataFetcher()
    processor = StockDataProcessor()
    recommender = StockRecommender()

    stocks_data = await fetcher.fetch_multiple_stocks(symbols, start_date, end_date)

    processed_data = {}
    for symbol, data in stocks_data.items():
        cleaned_data = await processor.clean_data(data)
        indicators_data = await processor.calculate_indicators(cleaned_data)
        processed_data[symbol] = indicators_data

    recommendations = await recommender.generate_recommendations(processed_data)
    ranked_recommendations = await recommender.rank_stocks(recommendations)

    result = {
        "symbols": symbols,
        "start_date": start_date,
        "end_date": end_date,
        "recommendations": ranked_recommendations,
        "timestamp": datetime.now().isoformat()
    }

    logger.info(f"Stock analysis flow completed with {len(ranked_recommendations)} recommendations")

    return result


@flow(name="Stock Monitoring Flow")
async def stock_monitoring_flow(
    symbols: List[str],
    thresholds: Dict[str, Dict[str, float]] = None
) -> Dict[str, Any]:
    """
    Flow for monitoring stocks and sending alerts

    Args:
        symbols: List of stock symbols to monitor
        thresholds: Dictionary mapping symbols to threshold configs

    Returns:
        Dictionary containing monitoring results
    """
    logger = get_run_logger()
    logger.info(f"Starting stock monitoring flow for {len(symbols)} symbols")

    if thresholds is None:
        thresholds = {}

    monitor = StockMonitor()

    alerts = await monitor.monitor_stocks(symbols, thresholds)

    if alerts:
        await monitor.send_alerts(alerts)

    performance = await monitor.track_performance(symbols)
    report = await monitor.generate_report(performance)

    result = {
        "symbols": symbols,
        "alerts": alerts,
        "performance": performance,
        "report": report,
        "timestamp": datetime.now().isoformat()
    }

    logger.info(f"Stock monitoring flow completed with {len(alerts)} alerts")

    return result


@flow(name="Stock Recommendation Flow")
async def recommendation_flow(
    symbols: List[str],
    budget: float = 10000.0,
    min_confidence: float = 0.5
) -> Dict[str, Any]:
    """
    Flow for generating stock recommendations and portfolio allocation

    Args:
        symbols: List of stock symbols to analyze
        budget: Total budget for portfolio
        min_confidence: Minimum confidence threshold for recommendations

    Returns:
        Dictionary containing recommendations and portfolio
    """
    logger = get_run_logger()
    logger.info(f"Starting recommendation flow for {len(symbols)} symbols with budget {budget}")

    analysis_result = await stock_analysis_flow(symbols)

    recommender = StockRecommender()
    filtered_recommendations = await recommender.filter_recommendations(
        analysis_result["recommendations"],
        min_confidence
    )

    portfolio = await recommender.generate_portfolio(filtered_recommendations, budget)

    result = {
        "symbols": symbols,
        "budget": budget,
        "min_confidence": min_confidence,
        "recommendations": filtered_recommendations,
        "portfolio": portfolio,
        "timestamp": datetime.now().isoformat()
    }

    logger.info(f"Recommendation flow completed with {len(filtered_recommendations)} recommendations")

    return result


@flow(name="Daily Stock Workflow")
async def daily_workflow(
    watchlist: List[str],
    thresholds: Dict[str, Dict[str, float]] = None,
    budget: float = 10000.0
) -> Dict[str, Any]:
    """
    Daily workflow that combines monitoring and recommendation

    Args:
        watchlist: List of stocks to watch
        thresholds: Thresholds for monitoring alerts
        budget: Budget for portfolio allocation

    Returns:
        Dictionary containing daily workflow results
    """
    logger = get_run_logger()
    logger.info(f"Starting daily workflow for {len(watchlist)} stocks")

    monitoring_result = await stock_monitoring_flow(watchlist, thresholds)

    recommendation_result = await recommendation_flow(watchlist, budget)

    result = {
        "watchlist": watchlist,
        "monitoring": monitoring_result,
        "recommendations": recommendation_result,
        "timestamp": datetime.now().isoformat()
    }

    logger.info("Daily workflow completed successfully")

    return result
