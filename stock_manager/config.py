"""
Prefect configuration and utilities
"""

from prefect import flow
from prefect.context import get_run_context
from typing import Any
import os
from dotenv import load_dotenv

load_dotenv()


def get_config(key: str, default: Any = None) -> Any:
    """
    Get configuration value from environment variables

    Args:
        key: Configuration key
        default: Default value if key not found

    Returns:
        Configuration value
    """
    return os.getenv(key, default)


@flow(name="Stock Manager Configuration")
def load_prefect_config() -> dict:
    """
    Load Prefect configuration

    Returns:
        Configuration dictionary
    """
    config = {
        "api_url": get_config("PREFECT_API_URL", "http://127.0.0.1:4200/api"),
        "api_key": get_config("PREFECT_API_KEY", ""),
        "database_url": get_config("DATABASE_URL", "sqlite:///./stock_manager.db"),
        "log_level": get_config("LOG_LEVEL", "INFO"),
    }

    return config
