# Prefect Workflows 完整指南

## 概述

本项目包含 **12 个 Prefect Workflows**，分为原有版本和 Qlib 版本。Qlib 版本是基于 Qlib 框架重构的，推荐在生产环境中使用。

## 目录

- [原有 Workflows](#原有-workflows-4个)
- [Qlib Workflows](#qlib-workflows-8个)
- [Workflow 选择指南](#workflow-选择指南)
- [最佳实践](#最佳实践)

---

## 原有 Workflows (4个)

### 1. Stock Analysis Flow

**文件**: `stock_manager/flows/flows.py`

**功能**: 股票分析流程，获取、处理和分析股票数据

**参数**:
- `symbols: List[str]` - 股票代码列表
- `start_date: str` - 开始日期 (YYYY-MM-DD)，默认 30 天前
- `end_date: str` - 结束日期 (YYYY-MM-DD)，默认今天

**返回**:
```python
{
    "symbols": ["SH600000", "SZ000001"],
    "start_date": "2026-01-23",
    "end_date": "2026-02-23",
    "recommendations": [...],
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# Python API
from stock_manager.flows import stock_analysis_flow
result = await stock_analysis_flow(
    symbols=["SH600000", "SZ000001"],
    start_date="2026-01-23",
    end_date="2026-02-23"
)
```

---

### 2. Stock Monitoring Flow

**文件**: `stock_manager/flows/flows.py`

**功能**: 股票监控流程，监控价格并发送预警

**参数**:
- `symbols: List[str]` - 股票代码列表
- `thresholds: Dict[str, Dict[str, float]]` - 阈值配置
  ```python
  {
      "SH600000": {"upper": 10.0, "lower": 8.0},
      "SZ000001": {"change_percent": 5.0}
  }
  ```

**返回**:
```python
{
    "symbols": ["SH600000"],
    "alerts": [...],
    "performance": {...},
    "report": {...},
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# Python API
from stock_manager.flows import stock_monitoring_flow
result = await stock_monitoring_flow(
    symbols=["SH600000", "SZ000001"],
    thresholds={
        "SH600000": {"upper": 10.0, "lower": 8.0}
    }
)
```

---

### 3. Recommendation Flow

**文件**: `stock_manager/flows/flows.py`

**功能**: 推荐流程，生成股票推荐和投资组合

**参数**:
- `symbols: List[str]` - 股票代码列表
- `budget: float` - 投资组合预算，默认 10000.0
- `min_confidence: float` - 最小置信度，默认 0.5

**返回**:
```python
{
    "symbols": ["SH600000"],
    "budget": 10000.0,
    "min_confidence": 0.5,
    "recommendations": [...],
    "portfolio": {...},
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# Python API
from stock_manager.flows import recommendation_flow
result = await recommendation_flow(
    symbols=["SH600000", "SZ000001"],
    budget=10000.0,
    min_confidence=0.5
)
```

---

### 4. Daily Workflow (原有版本)

**文件**: `stock_manager/flows/flows.py`

**功能**: 每日工作流，整合监控和推荐

**参数**:
- `watchlist: List[str]` - 观察列表
- `thresholds: Dict[str, Dict[str, float]]` - 阈值配置
- `budget: float` - 投资组合预算，默认 10000.0

**返回**:
```python
{
    "watchlist": ["SH600000"],
    "monitoring": {...},
    "recommendations": {...},
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# Python API
from stock_manager.flows import daily_workflow
result = await daily_workflow(
    watchlist=["SH600000", "SZ000001"],
    budget=10000.0
)
```

---

## Qlib Workflows (7个)

### 1. Data Download Flow ⭐

**文件**: `stock_manager/flows/qlib_flows.py`

**功能**: 使用 Qlib 内置 get_data 下载股票数据

**参数**:
- `target_dir: str` - 数据目录，默认 `~/.qlib/qlib_data/cn_data`
- `exists_skip: bool` - 如果数据存在则跳过，默认 True

**返回**:
```python
{
    "status": "success",
    "target_dir": "~/.qlib/qlib_data/cn_data",
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# 命令行
python main.py download
python main.py download --target-dir ~/.qlib/qlib_data/cn_data
python main.py download --no-skip  # 强制重新下载

# Python API
from stock_manager.flows import data_download_flow
result = await data_download_flow(
    target_dir="~/.qlib/qlib_data/cn_data",
    exists_skip=True
)
```

**使用场景**:
- 首次安装时下载 Qlib 数据
- 定期更新数据
- 更换数据目录时重新下载

---

### 2. Intelligent Recommendation Flow ⭐⭐⭐

**文件**: `stock_manager/flows/qlib_flows.py`

**功能**: 基于最近 5 天的预测结果生成智能推荐

**核心算法**:
```
综合评分 = 下日预测 × 0.6 + 平均预测 × 0.2 + 预测趋势 × 0.1 + 预测稳定性 × 0.1
```

**参数**:
- `topk: int` - 推荐股票数量，默认 50
- `min_score: float` - 最小评分阈值，默认 0.5
- `lookback_days: int` - 回溯天数，默认 5
- `send_notification: bool` - 是否发送飞书通知，默认 True

**返回**:
```python
{
    "status": "success",
    "recommendations": [
        {
            "symbol": "SH600000",
            "composite_score": 0.85,
            "overall_rank": 1,
            "pred_last": 0.92,
            "pred_mean": 0.78,
            "pred_trend": 0.15,
            "pred_stability": 8.5,
            "signal": "BUY",
            "confidence": 0.85,
            "timestamp": "2026-02-23T10:00:00"
        }
    ],
    "next_day_prediction": {...},
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# 命令行
python main.py recommend
python main.py recommend --topk 50 --min-score 0.5 --lookback-days 5

# Python API
from stock_manager.flows import intelligent_recommendation_flow
result = await intelligent_recommendation_flow(
    topk=50,
    min_score=0.5,
    lookback_days=5,
    send_notification=True
)
```

**使用场景**:
- 每日生成智能推荐
- 基于模型预测筛选股票
- 优先考虑下日预测结果

---

### 3. Intelligent Unrecommendation Flow ⭐⭐⭐

**文件**: `stock_manager/flows/qlib_flows.py`

**功能**: 基于最近 5 天的预测结果生成最不推荐股票

**核心算法**:
```
综合评分 = 下日预测 × 0.6 + 平均预测 × 0.2 + 预测趋势 × 0.1 + 预测稳定性 × 0.1
```

**参数**:
- `bottomk: int` - 不推荐股票数量，默认 50
- `max_score: float` - 最大评分阈值，默认 0.5
- `lookback_days: int` - 回溯天数，默认 5
- `send_notification: bool` - 是否发送飞书通知，默认 True

**返回**:
```python
{
    "status": "success",
    "unrecommendations": [
        {
            "symbol": "SH600000",
            "composite_score": 0.15,
            "overall_rank": 295,
            "pred_last": 0.12,
            "pred_mean": 0.18,
            "pred_trend": -0.25,
            "pred_stability": 3.2,
            "signal": "SELL",
            "confidence": 0.85,
            "timestamp": "2026-02-23T10:00:00"
        }
    ],
    "next_day_prediction": {...},
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# 命令行
python main.py unrecommend
python main.py unrecommend --bottomk 50 --max-score 0.5 --lookback-days 5

# Python API
from stock_manager.flows import intelligent_unrecommendation_flow
result = await intelligent_unrecommendation_flow(
    bottomk=50,
    max_score=0.5,
    lookback_days=5,
    send_notification=True
)
```

**使用场景**:
- 每日生成最不推荐股票
- 基于模型预测筛选需要回避的股票
- 优先考虑下日预测结果（评分最低）
- 风险控制和资产配置参考

---

### 4. Real-time Monitoring Flow ⭐⭐⭐

**文件**: `stock_manager/flows/qlib_flows.py`

**功能**: 实时监控推荐股票和自选股票

**参数**:
- `recommendations: List[Dict[str, Any]]` - 推荐股票列表（可选）
- `watchlist: List[str]` - 自选股票列表（可选）
- `thresholds: Dict[str, Dict[str, float]]` - 阈值配置
- `send_notification: bool` - 是否发送飞书通知，默认 True

**返回**:
```python
{
    "status": "success",
    "monitored_symbols": ["SH600000", "SZ000001"],
    "alerts": [
        {
            "symbol": "SH600000",
            "type": "UPPER_THRESHOLD",
            "price": 10.5,
            "threshold": 10.0,
            "message": "SH600000 价格 10.50 超过上限 10.00",
            "timestamp": "2026-02-23T10:00:00"
        }
    ],
    "performance": {
        "SH600000": {
            "symbol": "SH600000",
            "period": "5d",
            "start_price": 9.5,
            "end_price": 10.5,
            "total_return": 10.53,
            "high": 10.8,
            "low": 9.3,
            "volatility": 2.5
        }
    },
    "report": {...},
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# 命令行
python main.py monitor
python main.py monitor --threshold SH600000:10.0:8.0

# Python API
from stock_manager.flows import realtime_monitoring_flow
result = await realtime_monitoring_flow(
    thresholds={
        "SH600000": {"upper": 10.0, "lower": 8.0},
        "SZ000001": {"change_percent": 5.0}
    },
    send_notification=True
)
```

**使用场景**:
- 实时监控推荐股票
- 监控自选股票
- 价格预警和涨跌幅预警
- 跟踪股票表现

---

### 5. Qlib Daily Workflow ⭐⭐⭐⭐⭐

**文件**: `stock_manager/flows/qlib_flows.py`

**功能**: 每日工作流，整合智能推荐和实时监控（最常用）

**参数**:
- `topk: int` - 推荐股票数量，默认 50
- `min_score: float` - 最小评分阈值，默认 0.5
- `lookback_days: int` - 回溯天数，默认 5
- `send_notification: bool` - 是否发送飞书通知，默认 True

**返回**:
```python
{
    "status": "success",
    "recommendations": [...],
    "next_day_prediction": {...},
    "monitoring": {
        "monitored_symbols": [...],
        "alerts": [...],
        "performance": {...},
        "report": {...}
    },
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# 命令行（推荐）
python main.py daily
python main.py daily --topk 50 --min-score 0.5 --lookback-days 5

# Python API
from stock_manager.flows import qlib_daily_workflow
result = await qlib_daily_workflow(
    topk=50,
    min_score=0.5,
    lookback_days=5,
    send_notification=True
)
```

**使用场景**:
- 每日例行任务
- 自动化推荐和监控
- 生成每日汇总报告
- 发送飞书通知

**工作流程**:
1. 运行智能推荐流程
2. 运行实时监控流程
3. 生成每日汇总
4. 发送飞书通知

---

### 6. Watchlist Management Flow ⭐⭐

**文件**: `stock_manager/flows/qlib_flows.py`

**功能**: 管理用户自选股票列表

**参数**:
- `action: str` - 操作类型 (add, remove, list)
- `symbol: str` - 股票代码（add/remove 时必需）
- `watchlist_path: str` - 自选列表文件路径，默认 `watchlist.txt`

**返回**:
```python
# list 操作
{
    "status": "success",
    "action": "list",
    "watchlist": ["SH600000", "SZ000001"],
    "count": 2,
    "message": "Watchlist contains 2 stocks",
    "timestamp": "2026-02-23T10:00:00"
}

# add/remove 操作
{
    "status": "success",
    "action": "add",
    "symbol": "SH600000",
    "watchlist": ["SH600000", "SZ000001"],
    "count": 2,
    "message": "Added SH600000 to watchlist",
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# 命令行
python main.py watchlist add SH600000
python main.py watchlist remove SH600000
python main.py watchlist list

# Python API
from stock_manager.flows import watchlist_management_flow

# 添加股票
result = await watchlist_management_flow(
    action="add",
    symbol="SH600000"
)

# 移除股票
result = await watchlist_management_flow(
    action="remove",
    symbol="SH600000"
)

# 列出股票
result = await watchlist_management_flow(action="list")
```

**使用场景**:
- 添加关注股票
- 移除不再关注的股票
- 查看当前自选列表

---

### 7. Prediction Analysis Flow ⭐⭐

**文件**: `stock_manager/flows/qlib_flows.py`

**功能**: 分析最近 N 天的预测结果

**参数**:
- `last_n_days: int` - 分析天数，默认 5
- `mlruns_dir: str` - mlruns 目录，默认 `mlruns`

**返回**:
```python
{
    "status": "success",
    "analysis_data": [...],
    "summary": {
        "total_predictions": 1500,
        "dates_covered": 5,
        "last_date": "2026-02-23",
        "prediction_range": {
            "min": -0.85,
            "max": 0.92,
            "mean": 0.05
        }
    },
    "top_stocks": [
        {
            "stock": "SH600000",
            "prediction": 0.92,
            "rank": 1.0
        }
    ],
    "bottom_stocks": [...],
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# 命令行
python main.py analyze
python main.py analyze --days 5

# Python API
from stock_manager.flows import prediction_analysis_flow
result = await prediction_analysis_flow(
    last_n_days=5,
    mlruns_dir="mlruns"
)
```

**使用场景**:
- 分析模型预测表现
- 识别最佳和最差股票
- 评估预测准确性
- 生成分析报告

---

### 8. Update Workflow Config Flow ⭐

**文件**: `stock_manager/flows/qlib_flows.py`

**功能**: 更新 workflow 配置文件的结束日期

**参数**:
- `end_date: str` - 新结束日期 (YYYY-MM-DD)，默认今天
- `workflow_config_path: str` - workflow 配置文件路径

**返回**:
```python
{
    "status": "success",
    "end_date": "2026-02-23",
    "updated_config_path": "qlib/examples/benchmarks/LightGBM/workflow_config_lightgbm_Alpha158_updated_20260223.yaml",
    "timestamp": "2026-02-23T10:00:00"
}
```

**参考命令**:
```bash
# 命令行
python main.py update-config
python main.py update-config --end-date 2026-02-23
python main.py update-config --config-path qlib/examples/benchmarks/LightGBM/workflow_config_lightgbm_Alpha158.yaml

# Python API
from stock_manager.flows import update_workflow_config_flow
result = await update_workflow_config_flow(
    end_date="2026-02-23",
    workflow_config_path="qlib/examples/benchmarks/LightGBM/workflow_config_lightgbm_Alpha158.yaml"
)
```

**使用场景**:
- 每日更新配置
- 扩展预测时间范围
- 准备新的训练任务

---

## Workflow 选择指南

### 按使用频率

| Workflow | 频率 | 推荐度 |
|----------|--------|---------|
| qlib_daily_workflow | 每日 | ⭐⭐⭐⭐⭐ |
| intelligent_recommendation_flow | 每日 | ⭐⭐⭐⭐ |
| intelligent_unrecommendation_flow | 每日 | ⭐⭐⭐⭐ |
| realtime_monitoring_flow | 每日 | ⭐⭐⭐⭐ |
| watchlist_management_flow | 按需 | ⭐⭐⭐ |
| prediction_analysis_flow | 每周 | ⭐⭐ |
| data_download_flow | 首次/定期 | ⭐⭐ |
| update_workflow_config_flow | 每日 | ⭐⭐ |

### 按功能需求

**数据准备**:
- `data_download_flow` - 下载 Qlib 数据

**推荐相关**:
- `intelligent_recommendation_flow` - 生成智能推荐
- `intelligent_unrecommendation_flow` - 生成最不推荐
- `qlib_daily_workflow` - 完整的每日流程（包含推荐）

**监控相关**:
- `realtime_monitoring_flow` - 实时监控
- `qlib_daily_workflow` - 完整的每日流程（包含监控）

**分析相关**:
- `prediction_analysis_flow` - 分析预测结果

**管理相关**:
- `watchlist_management_flow` - 管理自选股票
- `update_workflow_config_flow` - 更新配置

### 推荐使用组合

**每日自动化**:
```bash
# 完整的每日流程（推荐）
python main.py daily
```

**分步执行**:
```bash
# 1. 生成推荐
python main.py recommend --topk 50

# 2. 生成不推荐
python main.py unrecommend --bottomk 50

# 3. 监控股票
python main.py monitor

# 4. 分析预测
python main.py analyze --days 5
```

**首次设置**:
```bash
# 1. 下载数据
python main.py download

# 2. 添加自选股
python main.py watchlist add SH600000
python main.py watchlist add SZ000001

# 3. 查看自选列表
python main.py watchlist list

# 4. 运行每日流程
python main.py daily
```

---

## 最佳实践

### 1. 定时任务设置

使用 cron 设置每日自动运行：

```bash
# 每天早上 9:00 运行每日工作流
0 9 * * * cd /Users/alvin/workspace/stock-manager && python main.py daily >> logs/daily.log 2>&1

# 每天早上 8:30 运行推荐
30 8 * * * cd /Users/alvin/workspace/stock-manager && python main.py recommend >> logs/recommend.log 2>&1

# 每周一早上 9:00 运行预测分析
0 9 * * 1 cd /Users/alvin/workspace/stock-manager && python main.py analyze --days 7 >> logs/analysis.log 2>&1
```

### 2. 参数调优

根据实际情况调整参数：

```bash
# 保守策略（更严格）
python main.py daily --topk 30 --min-score 0.6 --lookback-days 10

# 激进策略（更宽松）
python main.py daily --topk 100 --min-score 0.4 --lookback-days 3

# 平衡策略（默认）
python main.py daily --topk 50 --min-score 0.5 --lookback-days 5
```

### 3. 监控阈值设置

根据股票价格设置合理的阈值：

```bash
# 价格阈值
python main.py monitor --threshold SH600000:10.0:8.0

# 涨跌幅阈值
python main.py monitor --threshold SZ000001::5.0

# 组合阈值
python main.py monitor --threshold SH600000:10.0:8.0 --threshold SZ000001::5.0
```

### 4. 日志管理

记录运行日志便于问题排查：

```bash
# 创建日志目录
mkdir -p logs

# 运行时记录日志
python main.py daily >> logs/daily_$(date +%Y%m%d).log 2>&1

# 查看最新日志
tail -f logs/daily_$(date +%Y%m%d).log
```

### 5. 错误处理

使用 try-except 捕获错误：

```python
from stock_manager.flows import qlib_daily_workflow

try:
    result = await qlib_daily_workflow(
        topk=50,
        min_score=0.5,
        lookback_days=5
    )
    print("Workflow completed successfully")
except Exception as e:
    print(f"Workflow failed: {e}")
    # 发送错误通知
    # 记录错误日志
```

### 6. 性能优化

- 使用缓存避免重复下载
- 并行处理多个股票
- 定期清理旧数据

---

## 常见问题

### Q1: 如何选择使用哪个 workflow？

**A**: 
- 日常使用：`qlib_daily_workflow`
- 只需要推荐：`intelligent_recommendation_flow`
- 只需要监控：`realtime_monitoring_flow`
- 首次使用：先运行 `data_download_flow`

### Q2: 原有 workflows 和 Qlib workflows 有什么区别？

**A**: Qlib workflows 基于 Qlib 框架，具有以下优势：
- 使用 Qlib 内置的数据获取和预测
- 更先进的智能推荐算法
- 集成飞书消息提醒
- 更适合生产环境

### Q3: 如何设置定时任务？

**A**: 使用 cron 或 systemd timer 设置定时任务，参考"最佳实践"部分。

### Q4: 如何调试 workflow？

**A**: 
1. 查看日志文件
2. 使用 `--no-skip` 强制重新执行
3. 检查配置文件
4. 验证数据目录

### Q5: 如何扩展 workflow？

**A**: 
1. 在 `stock_manager/flows/qlib_flows.py` 中添加新的 flow
2. 使用 `@flow` 装饰器
3. 在 `__init__.py` 中导出
4. 在 `main.py` 中添加命令行接口

---

## 总结

本项目提供了 11 个 Prefect Workflows，覆盖了数据获取、智能推荐、实时监控、预测分析、自选股管理和配置更新等完整功能。

**核心推荐**:
- 日常使用：`qlib_daily_workflow`
- 智能推荐：`intelligent_recommendation_flow`
- 实时监控：`realtime_monitoring_flow`
- 自选管理：`watchlist_management_flow`

所有 workflows 都支持命令行和 Python API 两种调用方式，方便灵活使用。
