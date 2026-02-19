# 股票推荐和监控工具

基于Prefect工作流框架构建的股票推荐和监控工具，帮助用户跟踪和分析股票市场动态。

## 功能特性

- **股票数据获取** - 从多种数据源获取股票历史数据和实时数据
- **数据处理** - 数据清洗、技术指标计算和数据标准化
- **智能推荐** - 基于多因素分析的股票推荐系统
- **实时监控** - 股票价格监控和阈值告警
- **工作流管理** - 使用Prefect进行任务编排和调度

## 技术栈

- **Prefect** - 工作流编排和任务调度
- **Python 3.9+** - 主要开发语言
- **Pandas** - 数据处理和分析
- **NumPy** - 数值计算
- **SQLAlchemy** - 数据库ORM

## 项目结构

```
stock_manager/
├── stock_manager/
│   ├── __init__.py
│   ├── config.py              # Prefect配置管理
│   ├── data_fetcher/          # 数据获取模块
│   │   ├── __init__.py
│   │   └── fetcher.py         # 股票数据获取器
│   ├── data_processor/        # 数据处理模块
│   │   ├── __init__.py
│   │   └── processor.py       # 数据处理器
│   ├── recommender/           # 推荐引擎模块
│   │   ├── __init__.py
│   │   └── recommender.py     # 股票推荐器
│   ├── monitor/               # 监控模块
│   │   ├── __init__.py
│   │   └── monitor.py         # 股票监控器
│   └── flows/                 # Prefect工作流
│       ├── __init__.py
│       └── flows.py           # 工作流定义
├── main.py                    # 主程序入口
├── requirements.txt           # Python依赖
├── setup.py                   # 包配置
├── .env.example              # 环境变量示例
└── README.md
```

## 快速开始

### 环境要求

- Python 3.9 或更高版本
- pip 包管理器

### 安装步骤

```bash
# 克隆项目
git clone <repository-url>
cd stock_manager

# 创建虚拟环境（推荐）
python -m venv venv
source venv/bin/activate  # Linux/Mac
# 或
venv\Scripts\activate     # Windows

# 安装依赖
pip install -r requirements.txt

# 配置环境变量
cp .env.example .env
# 编辑 .env 文件，设置必要的配置
```

### Prefect配置

```bash
# 启动Prefect服务器（可选，用于UI监控）
prefect server start

# 或使用Prefect Cloud
prefect cloud login
```

## 使用说明

### 命令行界面

```bash
# 运行股票分析
python main.py analyze AAPL MSFT GOOG

# 指定日期范围
python main.py analyze AAPL MSFT --start-date 2024-01-01 --end-date 2024-12-31

# 运行股票监控
python main.py monitor AAPL MSFT --threshold AAPL:200:150

# 生成推荐
python main.py recommend AAPL MSFT GOOG --budget 10000 --min-confidence 0.6

# 运行每日工作流
python main.py daily AAPL MSFT GOOG --budget 10000
```

### 模块使用

```python
import asyncio
from stock_manager.flows import stock_analysis_flow, recommendation_flow

async def example():
    # 股票分析
    result = await stock_analysis_flow(['AAPL', 'MSFT'])
    print(result)

    # 股票推荐
    recommendations = await recommendation_flow(['AAPL', 'MSFT'], budget=10000)
    print(recommendations)

asyncio.run(example())
```

## 工作流说明

### 1. Stock Analysis Flow
获取股票数据，进行数据处理和指标计算，生成分析结果。

### 2. Stock Monitoring Flow
监控股票价格，检测阈值突破，发送告警通知。

### 3. Recommendation Flow
基于分析结果生成股票推荐，计算投资组合分配。

### 4. Daily Workflow
结合监控和推荐的每日工作流，适合定期执行。

## 扩展开发

### 实现数据源

继承 `StockDataFetcher` 类，实现 `_fetch_from_source` 和 `_fetch_real_time_from_source` 方法。

### 实现推荐算法

继承 `StockRecommender` 类，实现 `_calculate_score` 方法。

### 实现告警通道

继承 `StockMonitor` 类，实现 `_send_single_alert` 方法。

## 许可证

MIT License
