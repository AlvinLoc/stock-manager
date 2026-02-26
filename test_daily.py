"""
Simple test script for daily workflow without Prefect server
"""

import asyncio
from stock_manager.recommender.qlib_recommender import QlibRecommender
from stock_manager.monitor.qlib_monitor import QlibMonitor
from stock_manager.notifications import FeishuNotifier
from datetime import datetime


async def test_daily_workflow():
    """
    Test daily workflow without Prefect server
    """
    print(f"Running daily workflow test")
    print(f"TopK: 50, Min Score: 0.5, Lookback Days: 5\n")

    try:
        recommender = QlibRecommender({
            'topk': 50,
            'min_score': 0.5,
            'lookback_days': 5
        })

        print("1. Generating recommendations...")
        recommendations = await recommender.generate_recommendations(
            topk=50,
            min_score=0.5
        )

        print(f"   Generated {len(recommendations)} recommendations")

        for i, rec in enumerate(recommendations[:5], 1):
            print(f"   {i}. {rec['symbol']}: {rec['signal']} (Score: {rec['composite_score']:.2f}, Rank: {rec['overall_rank']})")

        print("\n2. Generating unrecommendations...")
        unrecommendations = await recommender.generate_unrecommendations(
            bottomk=10,
            max_score=0.5
        )

        print(f"   Generated {len(unrecommendations)} unrecommendations")

        for i, rec in enumerate(unrecommendations[:5], 1):
            print(f"   {i}. {rec['symbol']}: {rec['signal']} (Score: {rec['composite_score']:.2f}, Rank: {rec['overall_rank']})")

        print("\n3. Getting next day prediction...")
        next_day_pred = await recommender.get_next_day_prediction()
        print(f"   Prediction date: {next_day_pred['date']}")
        print(f"   Total stocks: {next_day_pred['total_stocks']}")
        print(f"   Prediction range: {next_day_pred['prediction_range']['min']:.2f} to {next_day_pred['prediction_range']['max']:.2f}")

        print("\n4. Testing monitoring...")
        monitor = QlibMonitor()

        recommended_symbols = [rec['symbol'] for rec in recommendations[:10]]
        watchlist = await recommender.get_user_watchlist()

        monitored_symbols = list(set(recommended_symbols + watchlist))
        print(f"   Monitoring {len(monitored_symbols)} symbols")

        print("\n5. Testing notifications...")
        notifier = FeishuNotifier()

        print("   Sending recommendations to Feishu...")
        await notifier.send_recommendations(recommendations[:5], "智能推荐测试")

        print("   Sending unrecommendations to Feishu...")
        await notifier.send_unrecommendations(unrecommendations[:5], "最不推荐测试")

        print("\n✅ Daily workflow test completed successfully!")
        print(f"\nTimestamp: {datetime.now().isoformat()}")

    except Exception as e:
        print(f"\n❌ Error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    asyncio.run(test_daily_workflow())
