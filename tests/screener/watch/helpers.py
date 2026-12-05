"""觀察池測試共用的小參數與資料產生函式。數字都小到可以手算。"""
import pandas as pd

# 小參數：4 日線、2 日前比較、接下來 2 天的扣抵；B1 視窗 6 日、每 2 日取一個值；B2 看 5 日高點
PARAMS = {
    "watch_avg_value_days": 3, "watch_min_avg_value": 1000.0, "watch_history_days": 3,
    "watch_ma_days": 4, "watch_ma_rise_days": 2, "watch_turn_days": 2, "watch_min_bars": 6,
    "watch_new_high_days": 4, "watch_new_high_recent_days": 2,
    "watch_chip_window": 6, "watch_week_step": 2, "watch_week_up_ratio": 0.6, "watch_min_coverage": 0.9,
    "watch_recent_days": 2, "watch_foreign_min_rise": 2.0,
    "watch_margin_min_base": 100.0, "watch_margin_min_rise_pct": 30.0, "watch_margin_near_high": 0.95,
    "watch_holders_levels": [12, 13, 14, 15], "watch_holders_weeks": 3, "watch_holders_rises": 2,
    "watch_holders_max_gap_days": 10, "holders_max_age_days": 21, "watch_contrarian_days": 2,
    "watch_b2_high_days": 5, "watch_b2_pullback_min": 3.0, "watch_b2_pullback_max": 20.0,
    "watch_b2_volume_days": 2, "watch_b2_volume_avg_days": 5, "watch_b2_volume_ratio": 0.7,
    "watch_b2_swing_window": 1, "watch_b2_swing_lookback": 10,
    "watch_max_daily_move": 11.0, "watch_guard_days": 8,
}
DAYS = ["2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27", "2026-11-30",
        "2026-12-01", "2026-12-02"]     # 9 個交易日；最後一天是參考日
BAR_COLUMNS = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]


def bars(stock_id, closes, market="TWSE", days=None, value=2000.0, volume=100.0):
    """每列 high = close + 0.5、low = close − 0.5；日期取 DAYS 的最後 len(closes) 天。"""
    days = days or DAYS[-len(closes):]
    return pd.DataFrame({"date": days, "stock_id": stock_id, "market": market, "open": closes,
                         "high": [c + 0.5 for c in closes], "low": [c - 0.5 for c in closes], "close": closes,
                         "volume": volume, "value": value}, columns=BAR_COLUMNS)


def last_row(features, stock_id):
    return features[features["stock_id"] == stock_id].iloc[-1]
