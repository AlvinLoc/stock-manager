"""
Prefect flows module
"""

from .flows import (
    stock_analysis_flow,
    stock_monitoring_flow,
    recommendation_flow,
    daily_workflow
)
from .qlib_flows import (
    data_download_flow,
    intelligent_recommendation_flow,
    intelligent_unrecommendation_flow,
    realtime_monitoring_flow,
    daily_workflow as qlib_daily_workflow,
    watchlist_management_flow,
    prediction_analysis_flow,
    update_workflow_config_flow
)

__all__ = [
    "stock_analysis_flow",
    "stock_monitoring_flow",
    "recommendation_flow",
    "daily_workflow",
    "data_download_flow",
    "intelligent_recommendation_flow",
    "realtime_monitoring_flow",
    "qlib_daily_workflow",
    "watchlist_management_flow",
    "prediction_analysis_flow",
    "update_workflow_config_flow"
]
