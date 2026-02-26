# Stock Manager - 重构说明

## 架构概述

本项目已重构为基于 Qlib 的智能股票推荐和监控系统，使用 Prefect 进行任务编排，并集成飞书消息提醒。

## 核心功能

### 1. 数据获取 (基于 Qlib)
- 使用 Qlib 内置的 `get_data` 功能下载股票数据
- 支持从 mlruns 目录加载预测结果
- 自动缓存机制，避免重复下载

### 2. 智能推荐 (基于 Qlib 预测)
- 基于最近 5 天的预测结果计算综合评分
- **优先考虑下一个交易日的预测结果（权重 60%）**
- 综合评分算法：
  - 下日预测: 60%
  - 平均预测: 20%
  - 预测趋势: 10%
  - 预测稳定性: 10%
- 支持下一个交易日的预测结果
- 自动更新 workflow config
- 可配置的 TopK 和最小评分阈值

### 3. 实时监控
- 针对推荐股票和用户自选股票进行监控
- 支持价格阈值预警
- 支持涨跌幅预警
- 生成性能分析报告

### 4. 任务编排 (Prefect)
- 完整的 Prefect 工作流定义
- 支持异步任务执行
- 完善的错误处理和日志记录

### 5. 消息提醒 (飞书)
- 实时预警推送
- 每日汇总报告
- 工作流状态更新

## 项目结构

```
stock_manager/
├── data_fetcher/
│   ├── fetcher.py              # 原有数据获取器（保留）
│   └── qlib_fetcher.py        # Qlib 数据获取器（新增）
├── recommender/
│   ├── recommender.py          # 原有推荐器（保留）
│   └── qlib_recommender.py    # Qlib 推荐器（新增）
├── monitor/
│   ├── monitor.py             # 原有监控器（保留）
│   └── qlib_monitor.py        # Qlib 监控器（新增）
├── notifications/
│   └── feishu_notifier.py     # 飞书通知服务（新增）
└── flows/
    ├── flows.py               # 原有工作流（保留）
    └── qlib_flows.py          # Qlib 工作流（新增）
```

## 使用方法

### 命令行接口

#### 1. 下载数据
```bash
python main.py download
python main.py download --target-dir ~/.qlib/qlib_data/cn_data
python main.py download --no-skip  # 强制重新下载
```

#### 2. 智能推荐
```bash
python main.py recommend
python main.py recommend --topk 50 --min-score 0.5 --lookback-days 5
```

#### 3. 实时监控
```bash
python main.py monitor
python main.py monitor --threshold SH600000:10.0:8.0
```

#### 4. 每日工作流
```bash
python main.py daily
python main.py daily --topk 50 --min-score 0.5 --lookback-days 5
```

#### 5. 自选股管理
```bash
python main.py watchlist add SH600000
python main.py watchlist remove SH600000
python main.py watchlist list
```

#### 6. 预测分析
```bash
python main.py analyze
python main.py analyze --days 5
```

#### 7. 更新配置
```bash
python main.py update-config
python main.py update-config --end-date 2026-02-23
python main.py update-config --config-path qlib/examples/benchmarks/LightGBM/workflow_config_lightgbm_Alpha158.yaml
```

### Python API 使用

```python
from stock_manager.flows.qlib_flows import (
    data_download_flow,
    intelligent_recommendation_flow,
    realtime_monitoring_flow,
    daily_workflow,
    watchlist_management_flow,
    prediction_analysis_flow,
    update_workflow_config_flow
)

# 下载数据
await data_download_flow()

# 智能推荐
result = await intelligent_recommendation_flow(topk=50, min_score=0.5)

# 实时监控
result = await realtime_monitoring_flow()

# 每日工作流
result = await daily_workflow()

# 自选股管理
result = await watchlist_management_flow('add', 'SH600000')

# 预测分析
result = await prediction_analysis_flow(last_n_days=5)

# 更新配置
result = await update_workflow_config_flow(end_date='2026-02-23')
```

## 配置说明

### 飞书 Webhook

默认飞书 Webhook URL 已配置在 `stock_manager/notifications/feishu_notifier.py` 中：

```python
self.webhook_url = "https://open.feishu.cn/open-apis/bot/v2/hook/9a11cd5f-93be-4e7f-b1da-6b34351fa0ee"
```

### Qlib 配置

- 数据目录: `~/.qlib/qlib_data/cn_data`
- 市场: `cn` (中国)
- 预测结果目录: `mlruns`
- Workflow 配置: `qlib/examples/benchmarks/LightGBM/workflow_config_lightgbm_Alpha158.yaml`

### 推荐器配置

默认配置在 `QlibRecommender` 中：

```python
{
    'topk': 50,              # 推荐股票数量
    'n_drop': 5,             # 淘汰数量
    'min_score': 0.5,        # 最小评分
    'lookback_days': 5,      # 回溯天数
    'mlruns_dir': 'mlruns',  # 预测结果目录
    'workflow_config_path': 'qlib/examples/benchmarks/LightGBM/workflow_config_lightgbm_Alpha158.yaml'
}
```

## 工作流说明

### 1. Data Download Flow
下载 Qlib 数据，支持缓存和跳过已存在数据。

### 2. Intelligent Recommendation Flow
基于 Qlib 预测结果生成智能推荐：
- 加载最近 N 天的预测结果
- 计算综合评分（最新预测 40%，平均预测 30%，最大预测 20%，排名 10%）
- 生成推荐列表
- 获取下一个交易日的预测
- 可选发送飞书通知

### 3. Real-time Monitoring Flow
实时监控推荐股票和自选股票：
- 获取实时数据
- 检查价格阈值
- 跟踪性能（5日收益率）
- 生成监控报告
- 可选发送飞书通知

### 4. Daily Workflow
每日工作流，整合推荐和监控：
- 运行智能推荐
- 运行实时监控
- 生成每日汇总
- 发送飞书通知

### 5. Watchlist Management Flow
管理用户自选股：
- 添加股票到自选列表
- 从自选列表移除股票
- 列出所有自选股票

### 6. Prediction Analysis Flow
分析预测结果：
- 分析最近 N 天的预测
- 计算预测统计信息
- 识别最佳和最差股票

### 7. Update Workflow Config Flow
更新 workflow 配置：
- 更新结束日期
- 自动生成新的配置文件

## 飞书通知类型

1. **文本消息**: 基础文本通知
2. **股票预警**: 价格阈值和涨跌幅预警
3. **智能推荐**: 推荐股票列表
4. **监控报告**: 监控汇总报告
5. **工作流状态**: 工作流执行状态
6. **每日汇总**: 每日推荐和监控汇总

## 依赖项

- Python >= 3.8
- Qlib
- Prefect
- Pandas
- Requests
- PyYAML

## 注意事项

1. 确保已正确安装和配置 Qlib
2. 确保 mlruns 目录包含有效的预测结果
3. 飞书 Webhook URL 需要正确配置
4. 首次运行需要下载 Qlib 数据，可能需要较长时间

## 后续优化建议

1. 添加数据库支持，持久化监控状态
2. 支持更多消息通知渠道（邮件、微信等）
3. 添加 Web UI 界面
4. 支持回测功能
5. 添加更多技术指标分析
6. 支持多市场（美股、港股等）
