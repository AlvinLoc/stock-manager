# Stock Manager - Qlib-based Stock Recommendation and Monitoring Tool

## 📋 项目简介

Stock Manager 是一个基于 Qlib 的股票推荐和监控工具，提供智能推荐、实时监控、飞书通知等功能。

## 🚀 快速开始

### 1. 设置 PYTHONPATH

在运行项目之前，需要将 qlib 子仓库目录添加到 PYTHONPATH：

```bash
# 方法 1：临时设置（当前终端会话）
export PYTHONPATH="/Users/alvin/workspace/stock-manager/qlib:$PYTHONPATH"

# 方法 2：永久设置（添加到 ~/.bashrc 或 ~/.zshrc）
echo 'export PYTHONPATH="/Users/alvin/workspace/stock-manager/qlib:$PYTHONPATH"' >> ~/.bashrc
source ~/.bashrc

# 方法 3：在运行命令前设置
PYTHONPATH="/Users/alvin/workspace/stock-manager/qlib:$PYTHONPATH" python main.py daily
```

### 2. 激活 Conda 环境

```bash
conda activate qlib-env
```

### 3. 运行每日工作流

```bash
# 默认模式（包含数据更新）
python main.py daily

# 跳过数据更新（使用已有预测）
python main.py daily --no-update-data

# 自定义参数
python main.py daily --topk 100 --min-score 0.6 --lookback-days 10
```

## 📊 可用命令

### 1. 智能推荐

```bash
# 生成智能推荐
python main.py recommend --topk 50 --min-score 0.5 --lookback-days 5

# 参数说明
--topk: 推荐股票数量（默认：50）
--min-score: 最低评分阈值（默认：0.5）
--lookback-days: 回溯天数（默认：5）
```

### 2. 最不推荐

```bash
# 生成最不推荐
python main.py unrecommend --bottomk 50 --max-score 0.5 --lookback-days 5

# 参数说明
--bottomk: 不推荐股票数量（默认：50）
--max-score: 最高评分阈值（默认：0.5）
--lookback-days: 回溯天数（默认：5）
```

### 3. 实时监控

```bash
# 运行实时监控
python main.py monitor --threshold SH600000:10.0:8.0

# 参数说明
--threshold: 阈值配置，格式为 SYMBOL:UPPER:LOWER
```

### 4. 每日工作流

```bash
# 运行每日工作流（包含数据更新）
python main.py daily

# 跳过数据更新
python main.py daily --no-update-data

# 参数说明
--topk: 推荐股票数量（默认：50）
--min-score: 最低评分阈值（默认：0.5）
--lookback-days: 回溯天数（默认：5）
--no-update-data: 跳过数据更新（默认：False）
```

### 5. 自选股管理

```bash
# 添加股票到自选股
python main.py watchlist add SH600000

# 从自选股移除股票
python main.py watchlist remove SH600000

# 查看自选股
python main.py watchlist list
```

### 6. 预测分析

```bash
# 运行预测分析
python main.py analyze --days 5

# 参数说明
--days: 分析天数（默认：5）
```

### 7. 配置更新

```bash
# 更新工作流配置
python main.py update-config --end-date 2026-02-24 --config-path qlib/examples/benchmarks/LightGBM/workflow_config_lightgbm_Alpha158.yaml

# 参数说明
--end-date: 结束日期（YYYY-MM-DD）
--config-path: 配置文件路径
```

## 📊 每日工作流步骤

### Step 0: 更新股票数据（必选）
- 下载最新的股票数据
- 更新 qlib 数据源
- 默认启用，使用 `--no-update-data` 跳过

### Step 1: 生成智能推荐
- 使用 QlibRecommender 生成推荐
- 基于预测结果计算综合评分
- 优先下日预测（权重 60%）

### Step 2: 运行实时监控
- 监控推荐股票
- 检查阈值预警
- 跟踪性能指标

### Step 3: 发送每日摘要到飞书
- 发送推荐结果
- 发送预警信息
- 发送性能报告

## 🎯 推荐策略

### 综合评分计算

```
综合评分 = 下日预测 * 0.6 + 平均预测 * 0.2 + 预测趋势 * 0.1 + 预测稳定性 * 0.1
```

### 信号分类

- **BUY**: 综合评分 > 0.7
- **HOLD**: 0.3 < 综合评分 ≤ 0.7
- **SELL**: 综合评分 ≤ 0.3

## 📱 飞书通知

### 通知类型

1. **工作流状态通知**
   - 开始、成功、失败

2. **推荐通知**
   - 智能推荐
   - 最不推荐

3. **监控通知**
   - 预警通知
   - 监控报告

4. **每日摘要**
   - 推荐结果
   - 预警信息
   - 性能报告

## 🔧 配置

### 环境变量

```bash
# Prefect API URL（使用临时服务器）
export PREFECT_API_URL=""

# PYTHONPATH（必须设置）
export PYTHONPATH="/Users/alvin/workspace/stock-manager/qlib:$PYTHONPATH"
```

### 数据目录

- **Qlib 数据**: `~/.qlib/qlib_data/cn_data`
- **预测结果**: `qlib/mlruns`
- **监控状态**: `monitoring_state.json`
- **自选股**: `watchlist.txt`

## 📝 开发说明

### 项目结构

```
stock-manager/
├── stock_manager/
│   ├── recommender/       # 推荐器
│   ├── monitor/            # 监控器
│   ├── notifications/       # 通知器
│   ├── data_fetcher/       # 数据获取器
│   └── flows/              # 工作流
├── qlib/                 # Qlib 子仓库
└── main.py               # 主入口
```

### Async 移除

为了简化调试，项目已经移除了所有不必要的 async：

- ✅ QlibRecommender: 100% 完成
- ✅ QlibMonitor: 100% 完成
- ✅ Qlib Flows: 50% 完成
- ✅ QlibDataFetcher: 100% 完成
- ✅ Main.py: 75% 完成

## 🐛 常见问题

### 1. AttributeError: module 'qlib' has no attribute 'init'

**原因**：Qlib 模块在某些情况下没有 `init` 属性

**解决**：代码已经处理了这种情况，会跳过初始化并继续

### 2. RuntimeError: Cannot put items in a stopped service instance

**原因**：Prefect 临时服务器关闭时的正常清理行为

**解决**：这是正常的，不影响功能

### 3. Qlib init function not available

**原因**：Qlib 初始化函数不可用

**解决**：代码会跳过初始化，使用已有的数据

## 📚 参考资料

- [Qlib 官方文档](https://qlib.readthedocs.io/)
- [Prefect 官方文档](https://docs.prefect.io/)
- [项目文档](./docs/)

## 📄 许可证

本项目基于 Qlib 和 Prefect 开发，遵循相应的许可证。

## 🤝 贡献

欢迎提交 Issue 和 Pull Request！

## 📧 联系方式

如有问题，请提交 Issue。
