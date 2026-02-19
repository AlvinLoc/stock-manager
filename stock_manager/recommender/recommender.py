"""
Stock recommender - Generates stock recommendations
"""

from typing import List, Dict, Any
import pandas as pd
from prefect import task, get_run_logger


class StockRecommender:
    """
    Base class for stock recommendation engine
    """

    def __init__(self, config: Dict[str, Any] = None):
        self.config = config or {}

    @task
    async def generate_recommendations(self, stocks_data: Dict[str, pd.DataFrame]) -> List[Dict[str, Any]]:
        """
        Generate stock recommendations based on analysis

        Args:
            stocks_data: Dictionary mapping symbols to DataFrames

        Returns:
            List of recommendation dictionaries
        """
        logger = get_run_logger()
        logger.info(f"Generating recommendations for {len(stocks_data)} stocks")

        recommendations = []

        for symbol, data in stocks_data.items():
            rec = await self._analyze_stock(symbol, data)
            if rec:
                recommendations.append(rec)

        return recommendations

    async def _analyze_stock(self, symbol: str, data: pd.DataFrame) -> Dict[str, Any]:
        """
        Analyze a single stock and generate recommendation

        Args:
            symbol: Stock symbol
            data: Stock data DataFrame

        Returns:
            Recommendation dictionary
        """
        score = await self._calculate_score(symbol, data)
        signal = self._determine_signal(score)
        confidence = self._calculate_confidence(score, data)

        return {
            "symbol": symbol,
            "signal": signal,
            "score": score,
            "confidence": confidence,
            "timestamp": pd.Timestamp.now().isoformat()
        }

    async def _calculate_score(self, symbol: str, data: pd.DataFrame) -> float:
        """
        Calculate recommendation score for a stock
        To be implemented by subclasses
        """
        raise NotImplementedError("Subclasses must implement _calculate_score")

    def _determine_signal(self, score: float) -> str:
        """
        Determine buy/sell/hold signal based on score
        """
        if score > 0.7:
            return "BUY"
        elif score < 0.3:
            return "SELL"
        else:
            return "HOLD"

    def _calculate_confidence(self, score: float, data: pd.DataFrame) -> float:
        """
        Calculate confidence level for recommendation
        """
        return abs(score - 0.5) * 2

    @task
    async def rank_stocks(self, recommendations: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Rank stocks by recommendation score

        Args:
            recommendations: List of recommendation dictionaries

        Returns:
            Sorted list of recommendations
        """
        logger = get_run_logger()
        logger.info("Ranking stocks by recommendation score")

        sorted_recs = sorted(recommendations, key=lambda x: x["score"], reverse=True)

        for i, rec in enumerate(sorted_recs):
            rec["rank"] = i + 1

        return sorted_recs

    @task
    async def filter_recommendations(self, recommendations: List[Dict[str, Any]], min_confidence: float = 0.5) -> List[Dict[str, Any]]:
        """
        Filter recommendations by minimum confidence level

        Args:
            recommendations: List of recommendation dictionaries
            min_confidence: Minimum confidence threshold

        Returns:
            Filtered list of recommendations
        """
        logger = get_run_logger()
        logger.info(f"Filtering recommendations with min confidence: {min_confidence}")

        filtered = [rec for rec in recommendations if rec["confidence"] >= min_confidence]

        return filtered

    @task
    async def generate_portfolio(self, recommendations: List[Dict[str, Any]], budget: float) -> Dict[str, Any]:
        """
        Generate portfolio allocation based on recommendations

        Args:
            recommendations: List of recommendation dictionaries
            budget: Total budget for portfolio

        Returns:
            Portfolio allocation dictionary
        """
        logger = get_run_logger()
        logger.info(f"Generating portfolio with budget: {budget}")

        portfolio = self._allocate_budget(recommendations, budget)

        return portfolio

    def _allocate_budget(self, recommendations: List[Dict[str, Any]], budget: float) -> Dict[str, Any]:
        """
        Allocate budget across recommended stocks
        """
        return {
            "budget": budget,
            "allocations": [],
            "total_invested": 0
        }
