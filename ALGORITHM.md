# 智能推荐算法说明

## 算法概述

智能推荐算法基于 Qlib 模型的预测结果，综合多个维度对股票进行评分和排名。算法优先考虑下一个交易日的预测结果，同时结合历史预测的稳定性、趋势等信息。

## 综合评分计算

### 评分公式

```
综合评分 = 下日预测 × 0.6 + 平均预测 × 0.2 + 预测趋势 × 0.1 + 预测稳定性 × 0.1
```

### 各维度说明

#### 1. 下日预测 (权重: 60%)
- **定义**: 最近一天（下一个交易日）的模型预测值
- **计算方式**: `pred_last`
- **权重原因**: 
  - 最新的预测值反映了模型对当前市场状况的判断
  - 优先考虑下日预测符合投资决策的实际需求
  - 60% 的权重确保了最新预测的主导地位

#### 2. 平均预测 (权重: 20%)
- **定义**: 最近 N 天（默认 5 天）预测值的平均值
- **计算方式**: `pred_mean`
- **权重原因**:
  - 平均值反映了股票的长期表现
  - 可以平滑单日预测的波动
  - 作为下日预测的补充参考

#### 3. 预测趋势 (权重: 10%)
- **定义**: 最近 N 天预测值的变化趋势
- **计算方式**: `(pred_last - pred_first) / (pred_first + 0.001)`
- **权重原因**:
  - 正向趋势表示模型对该股票的信心在增强
  - 负向趋势表示模型对该股票的信心在减弱
  - 趋势信息有助于识别上升或下降通道

#### 4. 预测稳定性 (权重: 10%)
- **定义**: 最近 N 天预测值的稳定性（标准差的倒数）
- **计算方式**: `1 / (pred_std + 0.1)`
- **权重原因**:
  - 稳定性高的股票预测更可靠
  - 避免选择波动过大的股票
  - 增加投资决策的确定性

## 算法实现

### 数据准备

```python
# 获取最近 N 天的预测数据
predictions_df = await get_recent_predictions(n_days=5)

# 按股票分组计算统计指标
stock_scores = predictions_df.groupby('stock').agg({
    'prediction': ['mean', 'std', 'max', 'min', 'last', 'first'],
    'rank': ['mean', 'min']
}).reset_index()
```

### 指标计算

```python
# 预测趋势
stock_scores['pred_trend'] = (
    (stock_scores['pred_last'] - stock_scores['pred_first']) / 
    (stock_scores['pred_first'] + 0.001)
)

# 预测稳定性
stock_scores['pred_stability'] = 1 / (stock_scores['pred_std'] + 0.1)

# 综合评分
stock_scores['composite_score'] = (
    stock_scores['pred_last'] * 0.6 +      # 下日预测
    stock_scores['pred_mean'] * 0.2 +      # 平均预测
    stock_scores['pred_trend'] * 0.1 +     # 预测趋势
    stock_scores['pred_stability'] * 0.1     # 预测稳定性
)
```

### 排名和筛选

```python
# 按综合评分降序排序
stock_scores = stock_scores.sort_values('composite_score', ascending=False)

# 添加整体排名
stock_scores['overall_rank'] = range(1, len(stock_scores) + 1)

# 筛选满足最小评分的股票
filtered_scores = stock_scores[stock_scores['composite_score'] >= min_score]

# 选择 Top K 只股票
top_stocks = filtered_scores.head(topk)
```

## 信号生成

基于综合评分生成买卖信号：

```python
if composite_score > 0.7:
    signal = "BUY"      # 强烈推荐买入
elif composite_score > 0.3:
    signal = "HOLD"     # 持有观望
else:
    signal = "SELL"      # 建议卖出
```

## 置信度计算

```python
confidence = min(1.0, max(0.0, composite_score))
```

置信度直接等于综合评分，范围 [0, 1]。

## 算法优势

1. **优先考虑最新预测**: 60% 的权重确保了下日预测的主导地位
2. **多维度综合**: 不仅看单日预测，还考虑趋势和稳定性
3. **风险控制**: 通过稳定性指标过滤波动过大的股票
4. **趋势识别**: 趋势指标帮助识别上升或下降通道
5. **可解释性强**: 每个维度的含义清晰，便于理解

## 参数调优

### 可调参数

1. **lookback_days**: 回溯天数（默认 5 天）
   - 增加天数：更稳定，但反应较慢
   - 减少天数：反应更快，但波动更大

2. **min_score**: 最小评分阈值（默认 0.5）
   - 提高阈值：更严格，推荐股票更少
   - 降低阈值：更宽松，推荐股票更多

3. **topk**: 推荐股票数量（默认 50）
   - 根据投资规模和风险偏好调整

4. **权重配置**: 可根据实际效果调整各维度权重
   - 下日预测权重：0.4-0.8
   - 平均预测权重：0.1-0.3
   - 趋势权重：0.05-0.2
   - 稳定性权重：0.05-0.2

## 使用示例

```python
from stock_manager.recommender.qlib_recommender import QlibRecommender

# 初始化推荐器
recommender = QlibRecommender({
    'topk': 50,
    'min_score': 0.5,
    'lookback_days': 5
})

# 生成推荐
recommendations = await recommender.generate_recommendations(
    topk=50,
    min_score=0.5
)

# 查看推荐结果
for rec in recommendations[:10]:
    print(f"{rec['symbol']}: 评分 {rec['composite_score']:.2f}, "
          f"下日预测 {rec['pred_last']:.2f}, "
          f"趋势 {rec['pred_trend']:.2%}, "
          f"稳定性 {rec['pred_stability']:.2f}")
```

## 注意事项

1. **数据依赖**: 算法依赖 mlruns 目录中的预测结果
2. **时效性**: 预测结果需要定期更新，建议每日更新
3. **市场环境**: 算法在不同市场环境下表现可能不同
4. **风险提示**: 推荐结果仅供参考，不构成投资建议
5. **回测验证**: 建议在实际使用前进行充分的回测验证

## 未来优化方向

1. **动态权重**: 根据市场环境动态调整各维度权重
2. **机器学习**: 使用机器学习模型自动学习最优权重
3. **多模型融合**: 融合多个模型的预测结果
4. **风险模型**: 引入风险模型进行风险调整
5. **行业因子**: 考虑行业轮动和因子暴露
