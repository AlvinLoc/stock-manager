from setuptools import setup, find_packages

setup(
    name="stock-manager",
    version="0.1.0",
    description="Stock recommendation and monitoring tool",
    packages=find_packages(),
    python_requires=">=3.9",
    install_requires=[
        "prefect>=2.14.0",
        "pandas>=2.0.0",
        "numpy>=1.24.0",
        "requests>=2.31.0",
        "python-dotenv>=1.0.0",
        "pydantic>=2.0.0",
        "aiohttp>=3.9.0",
        "sqlalchemy>=2.0.0",
        "alembic>=1.12.0",
    ],
)
