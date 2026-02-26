"""
Qlib data fetcher - Uses qlib's built-in data fetching capabilities
"""

from typing import List, Dict, Any, Optional
import pandas as pd
import qlib
from pathlib import Path
from prefect import task, get_run_logger
import os

try:
    from qlib.tests.data import GetData
except ImportError:
    GetData = None


class QlibDataFetcher:
    """
    Qlib data fetcher using qlib's built-in data fetching
    """

    def __init__(self, provider_uri: str = "~/.qlib/qlib_data/cn_data", region: str = "cn"):
        """
        Initialize qlib data fetcher

        Args:
            provider_uri: Path to qlib data directory
            region: Market region (cn, us, etc.)
        """
        self.provider_uri = provider_uri
        self.region = region
        self._init_qlib()

    def _init_qlib(self):
        """
        Initialize qlib
        """
        if not hasattr(qlib, 'init'):
            return
        
        qlib.init(provider_uri=self.provider_uri, region=self.region)

    @task(retries=3, retry_delay_seconds=5)
    def download_qlib_data(self, target_dir: str = "~/.qlib/qlib_data/cn_data", exists_skip: bool = True):
        """
        Download qlib data using qlib's built-in get_data

        Args:
            target_dir: Target directory for data
            exists_skip: Skip if data already exists
        """
        logger = get_run_logger()
        logger.info(f"Downloading qlib data to {target_dir}")

        if GetData is None:
            logger.warning("GetData class not available, skipping download")
            logger.info("Please ensure qlib data is already downloaded")
            return

        import shutil
        from pathlib import Path

        target_path = Path(target_dir).expanduser()
        
        if target_path.exists():
            if exists_skip:
                logger.info(f"Data directory already exists: {target_path}, skipping download")
                return
            
            logger.info(f"Checking for incomplete cache in: {target_path}")
            
            cache_dir = target_path / "cache"
            if cache_dir.exists():
                try:
                    shutil.rmtree(cache_dir)
                    logger.info(f"Removed incomplete cache: {cache_dir}")
                except Exception as e:
                    logger.warning(f"Failed to remove cache: {e}")

        get_data = GetData()
        get_data.qlib_data(
            target_dir=target_dir,
            exists_skip=False
        )

        logger.info("Qlib data download completed")

    @task
    def get_instruments(self, market: str = "csi1000-online-300") -> List[str]:
        """
        Get list of instruments for a given market

        Args:
            market: Market name (e.g., csi1000-online-300)

        Returns:
            List of instrument symbols
        """
        logger = get_run_logger()
        logger.info(f"Getting instruments for market: {market}")

        from qlib.data import D
        instruments = D.instruments(market=market)
        logger.info(f"Found {len(instruments)} instruments in {market}")

        return instruments

    @task
    def fetch_stock_data(
        self,
        instruments: List[str],
        fields: List[str] = None,
        start_time: str = None,
        end_time: str = None,
        freq: str = "1d"
    ) -> pd.DataFrame:
        """
        Fetch stock data using qlib's data API

        Args:
            instruments: List of instrument symbols
            fields: List of fields to fetch (e.g., ['$close', '$open', '$high', '$low'])
            start_time: Start time in format YYYY-MM-DD
            end_time: End time in format YYYY-MM-DD
            freq: Data frequency (1d, 1h, etc.)

        Returns:
            DataFrame with stock data
        """
        logger = get_run_logger()
        logger.info(f"Fetching data for {len(instruments)} instruments")

        from qlib.data import D

        if fields is None:
            fields = ['$close', '$open', '$high', '$low', '$volume', '$factor', '$vwap']

        data = D.features(
            instruments=instruments,
            fields=fields,
            start_time=start_time,
            end_time=end_time,
            freq=freq
        )

        logger.info(f"Fetched data shape: {data.shape}")

        return data

    @task
    async def fetch_latest_predictions(self, mlruns_dir: str = "mlruns") -> pd.DataFrame:
        """
        Fetch latest predictions from mlruns directory

        Args:
            mlruns_dir: Path to mlruns directory

        Returns:
            DataFrame with predictions
        """
        logger = get_run_logger()
        logger.info("Fetching latest predictions")

        import pickle
        from pathlib import Path

        mlruns_path = Path(mlruns_dir)

        if not mlruns_path.exists():
            raise FileNotFoundError(f"mlruns directory not found: {mlruns_dir}")

        experiments = sorted([d for d in mlruns_path.iterdir() if d.is_dir()], key=lambda x: x.stat().st_mtime)
        if not experiments:
            raise FileNotFoundError("No experiments found in mlruns directory")

        latest_exp = experiments[-1]
        logger.info(f"Latest experiment: {latest_exp.name}")

        recorders = [d for d in latest_exp.iterdir() if d.is_dir()]
        if not recorders:
            raise FileNotFoundError(f"No recorders found in {latest_exp}")

        latest_recorder = max(recorders, key=lambda x: x.stat().st_mtime)
        logger.info(f"Latest recorder: {latest_recorder.name}")

        pred_file = latest_recorder / "artifacts" / "pred.pkl"

        if not pred_file.exists():
            raise FileNotFoundError(f"Prediction file not found: {pred_file}")

        pred = pickle.load(open(pred_file, 'rb'))
        logger.info(f"Prediction data shape: {pred.shape}")

        return pred

    @task
    async def get_prediction_analysis(
        self,
        last_n_days: int = 5,
        mlruns_dir: str = "mlruns"
    ) -> pd.DataFrame:
        """
        Get prediction analysis for last N days

        Args:
            last_n_days: Number of days to analyze
            mlruns_dir: Path to mlruns directory

        Returns:
            DataFrame with prediction analysis
        """
        logger = get_run_logger()
        logger.info(f"Analyzing predictions for last {last_n_days} days")

        import pickle
        import pandas as pd
        from pathlib import Path

        mlruns_path = Path(mlruns_dir)

        experiments = sorted([d for d in mlruns_path.iterdir() if d.is_dir()], key=lambda x: x.stat().st_mtime)
        latest_exp = experiments[-1]
        latest_recorder = max([d for d in latest_exp.iterdir() if d.is_dir()], key=lambda x: x.stat().st_mtime)
        artifacts_dir = latest_recorder / "artifacts"

        pred_file = artifacts_dir / "pred.pkl"
        label_file = artifacts_dir / "label.pkl"

        pred = pickle.load(open(pred_file, 'rb'))
        label = pickle.load(open(label_file, 'rb'))

        all_dates = pred.index.get_level_values('datetime').unique()
        last_dates = sorted(all_dates)[-last_n_days:]

        results = []
        for date in last_dates:
            date_pred = pred.loc[date].copy()
            date_label = label.loc[date].copy()

            pred_col = date_pred.columns[0]
            label_col = date_label.columns[0]

            date_pred = date_pred.reset_index().rename(columns={'instrument': 'stock', pred_col: 'prediction'})
            date_label = date_label.reset_index().rename(columns={'instrument': 'stock', label_col: 'label'})

            merged = pd.merge(date_pred, date_label, on=['stock'], how='outer')
            merged['date'] = date
            results.append(merged)

        final_df = pd.concat(results, ignore_index=True)
        final_df['prediction_error'] = final_df['prediction'] - final_df['label']
        final_df['abs_error'] = abs(final_df['prediction_error'])
        final_df = final_df.sort_values(['date', 'prediction'], ascending=[True, False])
        final_df['rank'] = final_df.groupby('date')['prediction'].rank(ascending=False)

        for col in final_df.columns:
            if final_df[col].dtype in ['float64', 'float32']:
                final_df[col] = final_df[col].round(2)

        logger.info(f"Analysis completed: {len(final_df)} predictions across {last_n_days} days")

        return final_df
