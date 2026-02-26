# Async 移除指南

## 需要移除 async 的文件和方法

### 1. stock_manager/recommender/qlib_recommender.py
✅ 已完成：
- `load_predictions` - 第 37 行
- `get_recent_predictions` - 第 65 行
- `calculate_composite_score` - 第 101 行
- `generate_recommendations` - 第 146 行
- `generate_unrecommendations` - 第 194 行
- `get_next_day_prediction` - 第 242 行
- `update_workflow_config` - 第 282 行
- `get_user_watchlist` - 第 323 行
- `add_to_watchlist` - 第 350 行
- `remove_from_watchlist` - 第 376 行

### 2. stock_manager/monitor/qlib_monitor.py
✅ 已完成：
- `get_realtime_data` - 第 58 行

⚠️ 还需要处理：
- `check_thresholds` - 第 115 行
- `track_performance` - 第 185 行
- `generate_monitoring_report` - 第 251 行
- `save_monitoring_state` - 第 309 行
- `load_monitoring_state` - 第 333 行

### 3. stock_manager/notifications/feishu_notifier.py
⚠️ 还需要处理：
- `send_message` - 第 25 行
- `send_text` - 第 70 行
- `send_alert` - 第 86 行
- `send_recommendations` - 第 112 行
- `send_unrecommendations` - 第 141 行
- `send_monitoring_report` - 第 181 行
- `send_workflow_status` - 第 221 行
- `send_daily_summary` - 第 268 行

### 4. stock_manager/flows/qlib_flows.py
⚠️ 还需要处理：
- `intelligent_recommendation_flow` - 第 47 行
- `intelligent_unrecommendation_flow` - 第 98 行
- `realtime_monitoring_flow` - 第 149 行
- `daily_workflow` - 第 232 行
- `watchlist_management_flow` - 第 327 行
- `prediction_analysis_flow` - 第 362 行
- `update_workflow_config_flow` - 第 406 行

## 修改方法

### 移除 async 的步骤：

1. 将 `async def` 改为 `def`
2. 移除方法调用前的 `await` 关键字
3. 保持 `@task` 装饰器不变

### 示例：

**修改前：**
```python
@task
async def load_predictions(self) -> pd.DataFrame:
    logger.info("Loading predictions")
    # ...
    return pred
```

**修改后：**
```python
@task
def load_predictions(self) -> pd.DataFrame:
    logger.info("Loading predictions")
    # ...
    return pred
```

**调用前：**
```python
pred = await self.load_predictions()
```

**调用后：**
```python
pred = self.load_predictions()
```

## 为什么移除 async？

1. **Prefect 不要求 async**：`@task` 和 `@flow` 装饰器支持同步函数
2. **没有真正的异步操作**：所有操作都是同步的（文件 I/O、pandas 操作）
3. **简化调试**：async 会使调试变得复杂，需要处理事件循环
4. **提高性能**：对于同步操作，同步执行更快

## 完成状态

- ✅ qlib_recommender.py: 所有 async 已移除
- ⚠️ qlib_monitor.py: 部分完成
- ⚠️ feishu_notifier.py: 未开始
- ⚠️ qlib_flows.py: 未开始
