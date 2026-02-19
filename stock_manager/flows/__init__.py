"""
Prefect flows module
"""

from .flows import (
    stock_analysis_flow,
    stock_monitoring_flow,
    recommendation_flow,
    daily_workflow
)

__all__ = [
    "stock_analysis_flow",
    "stock_monitoring_flow",
    "recommendation_flow",
    "daily_workflow"
]
