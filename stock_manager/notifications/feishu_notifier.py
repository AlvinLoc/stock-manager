"""
Feishu notification service - Send alerts and reports to Feishu
"""

from typing import List, Dict, Any, Optional
import requests
from prefect import task, get_run_logger
import json


class FeishuNotifier:
    """
    Feishu notification service
    """

    def __init__(self, webhook_url: str = None):
        """
        Initialize Feishu notifier

        Args:
            webhook_url: Feishu webhook URL
        """
        self.webhook_url = webhook_url or "https://open.feishu.cn/open-apis/bot/v2/hook/9a11cd5f-93be-4e7f-b1da-6b34351fa0ee"

    @task
    def send_message(
        self,
        msg_type: str,
        content: Dict[str, Any]
    ) -> bool:
        """
        Send message to Feishu

        Args:
            msg_type: Message type (text, post, interactive, etc.)
            content: Message content

        Returns:
            True if sent successfully
        """
        logger = get_run_logger()
        logger.info(f"Sending {msg_type} message to Feishu")

        payload = {
            "msg_type": msg_type,
            "content": content
        }

        logger.info(f"Payload: {json.dumps(payload, ensure_ascii=False)}")

        try:
            response = requests.post(
                self.webhook_url,
                json=payload,
                headers={'Content-Type': 'application/json'},
                timeout=10
            )

            logger.info(f"Response status: {response.status_code}")
            logger.info(f"Response body: {response.text}")

            result = response.json()

            if result.get('code') == 0:
                logger.info("Message sent successfully to Feishu")
                return True
            else:
                logger.error(f"Failed to send message: {result.get('msg')}")
                logger.error(f"Error code: {result.get('code')}")
                return False
        except Exception as e:
            logger.error(f"Error sending message to Feishu: {e}")
            return False

    @task
    def send_text(self, text: str) -> bool:
        """
        Send text message

        Args:
            text: Text content

        Returns:
            True if sent successfully
        """
        content = {
            "text": text
        }
        return self.send_message("text", content)

    @task
    def send_alert(self, alert: Dict[str, Any]) -> bool:
        """
        Send stock alert

        Args:
            alert: Alert dictionary

        Returns:
            True if sent successfully
        """
        logger = get_run_logger()
        logger.info(f"Sending alert for {alert.get('symbol')}")

        text = f"🚨 股票预警\n\n"
        text += f"股票代码: {alert.get('symbol')}\n"
        text += f"预警类型: {alert.get('type')}\n"
        text += f"当前价格: {alert.get('price'):.2f}\n"
        text += f"阈值: {alert.get('threshold'):.2f}\n"
        text += f"时间: {alert.get('timestamp')}\n"

        if 'message' in alert:
            text += f"\n{alert['message']}"

        return self.send_text(text)

    @task
    def send_alerts(self, alerts: List[Dict[str, Any]]) -> bool:
        """
        Send multiple alerts

        Args:
            alerts: List of alert dictionaries

        Returns:
            True if all sent successfully
        """
        logger = get_run_logger()
        logger.info(f"Sending {len(alerts)} alerts to Feishu")

        if not alerts:
            logger.info("No alerts to send")
            return True

        text = f"🚨 股票预警汇总 ({len(alerts)}条)\n\n"
        for i, alert in enumerate(alerts, 1):
            text += f"{i}. {alert.get('symbol')} - {alert.get('type')}\n"
            text += f"   价格: {alert.get('price'):.2f}, 阈值: {alert.get('threshold'):.2f}\n"
            if 'message' in alert:
                text += f"   {alert['message']}\n"
            text += "\n"

        return self.send_text(text)

    @task
    def send_recommendations(
        self,
        recommendations: List[Dict[str, Any]],
        title: str = "智能推荐"
    ) -> bool:
        """
        Send stock recommendations

        Args:
            recommendations: List of recommendation dictionaries
            title: Message title

        Returns:
            True if sent successfully
        """
        logger = get_run_logger()
        logger.info(f"Sending {len(recommendations)} recommendations to Feishu")

        text = f"📊 {title}\n\n"
        text += f"推荐数量: {len(recommendations)}\n"
        text += f"生成时间: {recommendations[0].get('timestamp') if recommendations else '-'}\n"
        text += f"算法权重: 下日预测60%, 平均预测20%, 趋势10%, 稳定性10%\n\n"

        for i, rec in enumerate(recommendations[:10], 1):
            text += f"{i}. {rec.get('symbol')}\n"
            text += f"   综合评分: {rec.get('composite_score'):.2f}\n"
            text += f"   排名: {rec.get('overall_rank')}\n"
            text += f"   信号: {rec.get('signal')}\n"
            text += f"   置信度: {rec.get('confidence'):.2f}\n"
            text += f"   下日预测: {rec.get('pred_last'):.2f}\n"
            text += f"   平均预测: {rec.get('pred_mean'):.2f}\n"
            text += f"   预测趋势: {rec.get('pred_trend', 0):.2f}\n"
            text += f"   预测稳定性: {rec.get('pred_stability', 0):.2f}\n\n"

        if len(recommendations) > 10:
            text += f"... 还有 {len(recommendations) - 10} 只股票\n"

        return self.send_text(text)

    @task
    def send_unrecommendations(
        self,
        unrecommendations: List[Dict[str, Any]],
        title: str = "最不推荐"
    ) -> bool:
        """
        Send stock unrecommendations

        Args:
            unrecommendations: List of unrecommendation dictionaries
            title: Message title

        Returns:
            True if sent successfully
        """
        logger = get_run_logger()
        logger.info(f"Sending {len(unrecommendations)} unrecommendations to Feishu")

        text = f"📉 {title}\n\n"
        text += f"不推荐数量: {len(unrecommendations)}\n"
        text += f"生成时间: {unrecommendations[0].get('timestamp') if unrecommendations else '-'}\n"
        text += f"算法权重: 下日预测60%, 平均预测20%, 趋势10%, 稳定性10%\n\n"

        for i, rec in enumerate(unrecommendations[:10], 1):
            text += f"{i}. {rec.get('symbol')}\n"
            text += f"   综合评分: {rec.get('composite_score'):.2f}\n"
            text += f"   排名: {rec.get('overall_rank')}\n"
            text += f"   信号: {rec.get('signal')}\n"
            text += f"   置信度: {rec.get('confidence'):.2f}\n"
            text += f"   下日预测: {rec.get('pred_last'):.2f}\n"
            text += f"   平均预测: {rec.get('pred_mean'):.2f}\n"
            text += f"   预测趋势: {rec.get('pred_trend', 0):.2f}\n"
            text += f"   预测稳定性: {rec.get('pred_stability', 0):.2f}\n\n"

        if len(unrecommendations) > 10:
            text += f"... 还有 {len(unrecommendations) - 10} 只股票\n"

        return self.send_text(text)

    @task
    def send_monitoring_report(
        self,
        report: Dict[str, Any]
    ) -> bool:
        """
        Send monitoring report

        Args:
            report: Monitoring report dictionary

        Returns:
            True if sent successfully
        """
        logger = get_run_logger()
        logger.info("Sending monitoring report to Feishu")

        text = f"📈 监控报告\n\n"
        text += f"报告时间: {report.get('timestamp')}\n\n"
        summary = report.get('summary', {})
        text += f"📊 汇总信息\n"
        text += f"- 监控股票数: {summary.get('total_monitored', 0)}\n"
        text += f"- 推荐股票数: {summary.get('recommendations_count', 0)}\n"
        text += f"- 自选股票数: {summary.get('watchlist_count', 0)}\n"
        text += f"- 预警数量: {summary.get('alerts_count', 0)}\n\n"

        if report.get('top_performers'):
            text += f"🏆 表现最佳\n"
            for symbol, perf in report['top_performers'][:3]:
                text += f"- {symbol}: {perf['total_return']:.2f}%\n"
            text += "\n"

        if report.get('bottom_performers'):
            text += f"📉 表现最差\n"
            for symbol, perf in report['bottom_performers'][:3]:
                text += f"- {symbol}: {perf['total_return']:.2f}%\n"
            text += "\n"

        if report.get('alerts'):
            text += f"🚨 最新预警\n"
            for alert in report['alerts'][:3]:
                text += f"- {alert['symbol']}: {alert['message']}\n"
            text += "\n"

        return self.send_text(text)

    @task
    def send_workflow_status(
        self,
        workflow_name: str,
        status: str,
        details: Dict[str, Any] = None
    ) -> bool:
        """
        Send workflow status update

        Args:
            workflow_name: Name of the workflow
            status: Status (success, failed, running)
            details: Additional details

        Returns:
            True if sent successfully
        """
        logger = get_run_logger()
        logger.info(f"Sending workflow status: {workflow_name} - {status}")

        status_emoji = {
            'success': '✅',
            'failed': '❌',
            'running': '🔄'
        }.get(status, 'ℹ️')

        text = f"{status_emoji} 工作流状态更新\n\n"
        text += f"工作流: {workflow_name}\n"
        text += f"状态: {status.upper()}\n"
        text += f"时间: {details.get('timestamp') if details else '-'}\n\n"

        if details:
            for key, value in details.items():
                if key != 'timestamp':
                    text += f"{key}: {value}\n"

        return self.send_text(text)

    @task
    def send_daily_summary(
        self,
        recommendations: List[Dict[str, Any]],
        unrecommendations: List[Dict[str, Any]],
        watchlist: List[str] = None,
        alerts: List[Dict[str, Any]] = None,
        performance: Dict[str, Dict[str, Any]] = None
    ) -> bool:
        """
        Send daily summary

        Args:
            recommendations: List of recommendations
            unrecommendations: List of unrecommendations
            watchlist: List of watchlist symbols
            alerts: List of alerts
            performance: Performance data

        Returns:
            True if sent successfully
        """
        logger = get_run_logger()
        logger.info("Sending daily summary to Feishu")

        text = f"📅 每日汇总\n\n"
        text += f"生成时间: {performance.get(list(performance.keys())[0], {}).get('timestamp') if performance else '-'}\n\n"

        text += f"📊 智能推荐 (Top 20)\n\n"
        text += f"推荐数量: {len(recommendations)}\n\n"
        
        rec_dict = {rec['symbol']: rec for rec in recommendations}
        watchlist_set = set(watchlist) if watchlist else set()
        
        for i, rec in enumerate(recommendations[:20], 1):
            text += f"{i}. {rec.get('symbol')}\n"
            text += f"   综合评分: {rec.get('composite_score'):.2f}\n"
            text += f"   排名: {rec.get('overall_rank')}\n"
            text += f"   信号: {rec.get('signal')}\n"
            text += f"   置信度: {rec.get('confidence'):.2f}\n"
            text += f"   下日预测: {rec.get('pred_last'):.2f}\n"
            text += f"   平均预测: {rec.get('pred_mean'):.2f}\n"
            text += f"   预测趋势: {rec.get('pred_trend', 0):.2f}\n"
            text += f"   预测稳定性: {rec.get('pred_stability', 0):.2f}\n"
            if rec.get('symbol') in watchlist_set:
                text += f"   ⭐ 已在关注列表\n"
            text += "\n"

        if len(recommendations) > 20:
            text += f"... 还有 {len(recommendations) - 20} 只股票\n\n"

        text += f"📉 最不推荐 (Top 20)\n\n"
        text += f"不推荐数量: {len(unrecommendations)}\n\n"
        
        unrec_dict = {rec['symbol']: rec for rec in unrecommendations}
        
        for i, rec in enumerate(unrecommendations[:20], 1):
            text += f"{i}. {rec.get('symbol')}\n"
            text += f"   综合评分: {rec.get('composite_score'):.2f}\n"
            text += f"   排名: {rec.get('overall_rank')}\n"
            text += f"   信号: {rec.get('signal')}\n"
            text += f"   置信度: {rec.get('confidence'):.2f}\n"
            text += f"   下日预测: {rec.get('pred_last'):.2f}\n"
            text += f"   平均预测: {rec.get('pred_mean'):.2f}\n"
            text += f"   预测趋势: {rec.get('pred_trend', 0):.2f}\n"
            text += f"   预测稳定性: {rec.get('pred_stability', 0):.2f}\n"
            if rec.get('symbol') in watchlist_set:
                text += f"   ⭐ 已在关注列表\n"
            text += "\n"

        if len(unrecommendations) > 20:
            text += f"... 还有 {len(unrecommendations) - 20} 只股票\n\n"

        text += f"🚨 预警信息\n\n"
        alerts_list = alerts if alerts is not None else []
        text += f"预警数量: {len(alerts_list)}\n"
        for alert in alerts_list[:10]:
            text += f"{alert.get('symbol')}: {alert.get('message')}\n"
        if len(alerts_list) > 10:
            text += f"... 还有 {len(alerts_list) - 10} 条预警\n\n"

        text += f"📈 表现概览\n\n"
        performance_dict = performance if performance is not None else {}
        if performance_dict:
            sorted_perf = sorted(performance_dict.items(), key=lambda x: x[1]['total_return'], reverse=True)
            text += f"最佳: {sorted_perf[0][0]} ({sorted_perf[0][1]['total_return']:.2f}%)\n"
            text += f"最差: {sorted_perf[-1][0]} ({sorted_perf[-1][1]['total_return']:.2f}%)\n"

        return self.send_text(text)
