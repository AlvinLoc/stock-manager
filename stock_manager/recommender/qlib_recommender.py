"""
Qlib recommender - Uses qlib's prediction results for intelligent recommendations
"""

from typing import List, Dict, Any, Optional
import pandas as pd
import pickle
from pathlib import Path
from prefect import task, get_run_logger
import yaml
import os


class QlibRecommender:
    """
    Qlib-based stock recommender using prediction results
    """

    def __init__(self, config: Dict[str, Any] = None):
        """
        Initialize qlib recommender

        Args:
            config: Configuration dictionary
        """
        self.config = config or {}
        self.default_config = {
            'topk': 50,
            'n_drop': 5,
            'min_score': 0.5,
            'lookback_days': 5,
            'mlruns_dir': 'qlib/mlruns',
            'workflow_config_path': 'qlib/examples/benchmarks/LightGBM/workflow_config_lightgbm_Alpha158.yaml'
        }
        self.config = {**self.default_config, **self.config}

    @task
    def load_predictions(self) -> pd.DataFrame:
        """
        Load latest predictions from mlruns

        Returns:
            DataFrame with predictions
        """
        logger = get_run_logger()
        logger.info("Loading latest predictions")

        mlruns_dir = Path(self.config['mlruns_dir'])
        experiments = sorted([d for d in mlruns_dir.iterdir() if d.is_dir()], key=lambda x: x.stat().st_mtime)
        if not experiments:
            raise FileNotFoundError("No experiments found in mlruns directory")
        latest_exp = experiments[-1]
        recorders = [d for d in latest_exp.iterdir() if d.is_dir()]
        latest_recorder = max(recorders, key=lambda x: x.stat().st_mtime)

        pred_file = latest_recorder / "artifacts" / "pred.pkl"
        pred = pickle.load(open(pred_file, 'rb'))

        logger.info(f"Loaded predictions: {pred.shape}")

        return pred

    @task
    def get_recent_predictions(self, n_days: int = 5) -> pd.DataFrame:
        """
        Get predictions for the last N days

        Args:
            n_days: Number of recent days to analyze

        Returns:
            DataFrame with recent predictions and analysis
        """
        logger = get_run_logger()
        logger.info(f"Getting predictions for last {n_days} days")

        pred = self.load_predictions()

        all_dates = pred.index.get_level_values('datetime').unique()
        recent_dates = sorted(all_dates)[-n_days:]

        results = []
        for date in recent_dates:
            date_pred = pred.loc[date].copy()
            pred_col = date_pred.columns[0]

            date_df = date_pred.reset_index().rename(columns={'instrument': 'stock', pred_col: 'prediction'})
            date_df['date'] = date
            date_df['prediction'] = date_df['prediction'].round(2)
            results.append(date_df)

        final_df = pd.concat(results, ignore_index=True)
        final_df = final_df.sort_values(['date', 'prediction'], ascending=[True, False])
        final_df['rank'] = final_df.groupby('date')['prediction'].rank(ascending=False)

        logger.info(f"Got {len(final_df)} predictions across {n_days} days")

        return final_df

    @task
    def calculate_composite_score(self, predictions_df: pd.DataFrame) -> pd.DataFrame:
        """
        Calculate composite score based on recent predictions
        Priority is given to the next trading day's prediction

        Args:
            predictions_df: DataFrame with recent predictions

        Returns:
            DataFrame with composite scores
        """
        logger = get_run_logger()
        logger.info("Calculating composite scores with priority on next day prediction")

        stock_scores = predictions_df.groupby('stock').agg({
            'prediction': ['mean', 'std', 'max', 'min', 'last', 'first'],
            'rank': ['mean', 'min']
        }).reset_index()

        stock_scores.columns = ['stock', 'pred_mean', 'pred_std', 'pred_max', 'pred_min', 'pred_last', 'pred_first',
                               'rank_mean', 'rank_min']

        stock_scores['pred_trend'] = (stock_scores['pred_last'] - stock_scores['pred_first']) / (stock_scores['pred_first'] + 0.001)
        stock_scores['pred_stability'] = 1 / (stock_scores['pred_std'] + 0.1)

        stock_scores['composite_score'] = (
            stock_scores['pred_last'] * 0.6 +
            stock_scores['pred_mean'] * 0.2 +
            stock_scores['pred_trend'] * 0.1 +
            stock_scores['pred_stability'] * 0.1
        )

        stock_scores = stock_scores.sort_values('composite_score', ascending=False)
        stock_scores['overall_rank'] = range(1, len(stock_scores) + 1)

        for col in stock_scores.columns:
            if stock_scores[col].dtype in ['float64', 'float32']:
                stock_scores[col] = stock_scores[col].round(2)

        logger.info(f"Calculated composite scores for {len(stock_scores)} stocks")
        logger.info(f"Next day prediction weight: 60%, Mean prediction weight: 20%, Trend weight: 10%, Stability weight: 10%")

        return stock_scores

    @task
    def generate_recommendations(
        self,
        topk: int = None,
        min_score: float = None
    ) -> List[Dict[str, Any]]:
        """
        Generate stock recommendations based on composite scores

        Args:
            topk: Number of top stocks to recommend
            min_score: Minimum score threshold

        Returns:
            List of recommendation dictionaries
        """
        logger = get_run_logger()
        logger.info("Generating recommendations")

        topk = topk or self.config['topk']
        min_score = min_score or self.config['min_score']

        predictions_df = self.get_recent_predictions(self.config['lookback_days'])
        scores_df = self.calculate_composite_score(predictions_df)

        filtered_scores = scores_df[scores_df['composite_score'] >= min_score]
        top_stocks = filtered_scores.head(topk)

        recommendations = []
        for _, row in top_stocks.iterrows():
            rec = {
                'symbol': row['stock'],
                'composite_score': row['composite_score'],
                'overall_rank': int(row['overall_rank']),
                'pred_last': row['pred_last'],
                'pred_mean': row['pred_mean'],
                'pred_trend': row['pred_trend'],
                'pred_stability': row['pred_stability'],
                'signal': 'BUY' if row['composite_score'] > 0.7 else 'HOLD' if row['composite_score'] > 0.3 else 'SELL',
                'confidence': min(1.0, max(0.0, row['composite_score'])),
                'timestamp': pd.Timestamp.now().isoformat()
            }
            recommendations.append(rec)

        logger.info(f"Generated {len(recommendations)} recommendations")

        return recommendations

    @task
    def generate_unrecommendations(
        self,
        bottomk: int = None,
        max_score: float = None
    ) -> List[Dict[str, Any]]:
        """
        Generate stock unrecommendations based on composite scores

        Args:
            bottomk: Number of bottom stocks to unrecommend
            max_score: Maximum score threshold

        Returns:
            List of unrecommendation dictionaries
        """
        logger = get_run_logger()
        logger.info("Generating unrecommendations")

        bottomk = bottomk or self.config['topk']
        max_score = max_score or self.config['min_score']

        predictions_df = self.get_recent_predictions(self.config['lookback_days'])
        scores_df = self.calculate_composite_score(predictions_df)

        filtered_scores = scores_df[scores_df['composite_score'] <= max_score]
        bottom_stocks = filtered_scores.tail(bottomk).iloc[::-1]

        unrecommendations = []
        for _, row in bottom_stocks.iterrows():
            rec = {
                'symbol': row['stock'],
                'composite_score': row['composite_score'],
                'overall_rank': int(row['overall_rank']),
                'pred_last': row['pred_last'],
                'pred_mean': row['pred_mean'],
                'pred_trend': row['pred_trend'],
                'pred_stability': row['pred_stability'],
                'signal': 'SELL' if row['composite_score'] < 0.3 else 'HOLD' if row['composite_score'] < 0.7 else 'BUY',
                'confidence': min(1.0, max(0.0, 1.0 - row['composite_score'])),
                'timestamp': pd.Timestamp.now().isoformat()
            }
            unrecommendations.append(rec)

        logger.info(f"Generated {len(unrecommendations)} unrecommendations")

        return unrecommendations

    @task
    def get_next_day_prediction(self) -> Dict[str, Any]:
        """
        Get next day prediction for all stocks

        Returns:
            Dictionary with next day prediction info
        """
        logger = get_run_logger()
        logger.info("Getting next day prediction")

        pred = self.load_predictions()

        all_dates = pred.index.get_level_values('datetime').unique()
        last_date = all_dates.max()

        last_day_pred = pred.loc[last_date].copy()
        pred_col = last_day_pred.columns[0]

        last_day_df = last_day_pred.reset_index().rename(columns={'instrument': 'stock', pred_col: 'prediction'})
        last_day_df['date'] = last_date
        last_day_df['prediction'] = last_day_df['prediction'].round(2)
        last_day_df['rank'] = last_day_df['prediction'].rank(ascending=False).round(2)
        last_day_df = last_day_df.sort_values('prediction', ascending=False)

        result = {
            'date': str(last_date),
            'predictions': last_day_df.to_dict('records'),
            'total_stocks': len(last_day_df),
            'prediction_range': {
                'min': float(last_day_df['prediction'].min()),
                'max': float(last_day_df['prediction'].max())
            },
            'timestamp': pd.Timestamp.now().isoformat()
        }

        logger.info(f"Got next day prediction for {len(last_day_df)} stocks")

        return result

    @task
    def update_workflow_config(self, end_date: str = None) -> str:
        """
        Update workflow config with latest end date

        Args:
            end_date: New end date (YYYY-MM-DD), defaults to today

        Returns:
            Path to updated config file
        """
        logger = get_run_logger()
        logger.info("Updating workflow config")

        if end_date is None:
            end_date = pd.Timestamp.now().strftime('%Y-%m-%d')

        config_path = self.config['workflow_config_path']
        logger.info(f"Loading workflow config from: {config_path}")

        with open(config_path, 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)

        old_end_time = config['data_handler_config'].get('end_time', 'N/A')
        old_backtest_end = config['port_analysis_config']['backtest'].get('end_time', 'N/A')

        config['data_handler_config']['end_time'] = end_date
        config['port_analysis_config']['backtest']['end_time'] = end_date

        logger.info(f"Updated data_handler_config.end_time: {old_end_time} -> {end_date}")
        logger.info(f"Updated port_analysis_config.backtest.end_time: {old_backtest_end} -> {end_date}")

        if 'segments' in config['task']['dataset']['kwargs']:
            segments = config['task']['dataset']['kwargs']['segments']
            if 'test' in segments:
                test_end = segments['test'][1]
                from datetime import datetime
                end_date_dt = datetime.strptime(end_date, '%Y-%m-%d').date()
                if test_end < end_date_dt:
                    old_test_end = test_end
                    segments['test'][1] = end_date
                    logger.info(f"Updated dataset.kwargs.segments.test[1]: {old_test_end} -> {end_date}")
                else:
                    logger.info(f"Dataset test segment end date ({test_end}) is already >= new end date ({end_date}), skipping update")
            else:
                logger.info("No test segment found in dataset.kwargs.segments")
        else:
            logger.info("No segments found in dataset.kwargs")

        updated_config_path = config_path.replace('.yaml', f'_updated_{end_date.replace("-", "")}.yaml')

        with open(updated_config_path, 'w', encoding='utf-8') as f:
            yaml.dump(config, f, allow_unicode=True, default_flow_style=False)

        logger.info(f"Updated workflow config saved to: {updated_config_path}")

        return updated_config_path

    @task
    def get_user_watchlist(self, watchlist_path: str = "watchlist.txt") -> List[str]:
        """
        Get user's watchlist

        Args:
            watchlist_path: Path to watchlist file

        Returns:
            List of stock symbols
        """
        logger = get_run_logger()
        logger.info(f"Loading watchlist from {watchlist_path}")

        watchlist_file = Path(watchlist_path)
        if not watchlist_file.exists():
            logger.warning(f"Watchlist file not found: {watchlist_path}, returning empty list")
            return []

        with open(watchlist_file, 'r', encoding='utf-8') as f:
            watchlist = [line.strip() for line in f if line.strip()]

        logger.info(f"Loaded {len(watchlist)} stocks from watchlist")

        return watchlist

    @task
    def add_to_watchlist(self, symbol: str, watchlist_path: str = "watchlist.txt"):
        """
        Add a stock to watchlist

        Args:
            symbol: Stock symbol to add
            watchlist_path: Path to watchlist file
        """
        logger = get_run_logger()
        logger.info(f"Adding {symbol} to watchlist")

        watchlist_file = Path(watchlist_path)
        watchlist_file.parent.mkdir(exist_ok=True, parents=True)

        existing_watchlist = []
        if watchlist_file.exists():
            with open(watchlist_file, 'r', encoding='utf-8') as f:
                existing_watchlist = [line.strip() for line in f if line.strip()]

        if symbol not in existing_watchlist:
            with open(watchlist_file, 'a', encoding='utf-8') as f:
                f.write(f"{symbol}\n")
            logger.info(f"Added {symbol} to watchlist")
        else:
            logger.info(f"{symbol} already in watchlist")

    @task
    def remove_from_watchlist(self, symbol: str, watchlist_path: str = "watchlist.txt"):
        """
        Remove a stock from watchlist

        Args:
            symbol: Stock symbol to remove
            watchlist_path: Path to watchlist file
        """
        logger = get_run_logger()
        logger.info(f"Removing {symbol} from watchlist")

        watchlist_file = Path(watchlist_path)

        if not watchlist_file.exists():
            logger.warning(f"Watchlist file not found: {watchlist_path}")
            return

        with open(watchlist_file, 'r', encoding='utf-8') as f:
            watchlist = [line.strip() for line in f if line.strip()]

        watchlist = [s for s in watchlist if s != symbol]

        with open(watchlist_file, 'w', encoding='utf-8') as f:
            for s in watchlist:
                f.write(f"{s}\n")

        logger.info(f"Removed {symbol} from watchlist")
