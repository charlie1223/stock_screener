"""觀察池測試共用的小參數與資料產生函式。數字都小到可以手算。"""
import pandas as pd

# 小參數：4 日線、2 日前比較、接下來 2 天的扣抵；B1 視窗 6 日、每 2 日取一個值；回檔狀況看 5 日高點
PARAMS = {
    "watch_avg_value_days": 3, "watch_min_avg_value": 1000.0, "watch_history_days": 3,
    "watch_ma_days": 4, "watch_ma_rise_days": 2, "watch_turn_days": 2, "watch_min_bars": 6,
    "watch_new_high_days": 4, "watch_new_high_recent_days": 2,
    "watch_chip_window": 6, "watch_week_step": 2, "watch_week_up_ratio": 0.6, "watch_min_coverage": 0.9,
    "watch_recent_days": 2, "watch_foreign_min_rise": 2.0,
    "watch_margin_min_base": 100.0, "watch_margin_min_rise_pct": 30.0, "watch_margin_near_high": 0.95,
    "watch_holders_levels": [12, 13, 14, 15], "watch_holders_weeks": 3, "watch_holders_rises": 2,
    # 大戶開關：既有的大戶測試鎖定打開時的行為；暫停時的行為在 test_pool_b1.py 另外測
    "watch_holders_enabled": True,
    "watch_holders_max_gap_days": 10, "holders_max_age_days": 21, "watch_contrarian_days": 2,
    "watch_pullback_high_days": 5, "watch_pullback_peak_before": 2, "watch_pullback_peak_after": 1,
    "watch_pullback_burst_avg_days": 3, "watch_pullback_burst_ratio": 2.0, "watch_pullback_near_high_days": 2,
    "watch_pullback_near_ma_pct": 3.0, "watch_pullback_shrink_days": 4,
    "watch_max_daily_move": 11.0, "watch_guard_days": 8,
    # 連續確認：既有測試鎖定「當天成立就進、不成立就出」的行為，所以兩個天數都是 1
    "watch_enter_days": 1, "watch_exit_days": 1, "watch_confirm_warmup_days": 3,
    # 作者會看的現象（只是描述）
    "watch_handover_min_drop": 3.0,
    "watch_quiet_volume_days": 2, "watch_quiet_volume_avg_days": 4, "watch_quiet_volume_ratio": 0.7,
    "watch_quiet_range_days": 3, "watch_quiet_range_pct": 10.0, "watch_warm_lookback_days": 2,
    "watch_warm_volume_ratio": 1.5, "watch_warm_ma_days": [2, 3, 4, 5, 6], "watch_warm_min_above": 4,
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


RISING = [10, 11, 12, 13, 14, 15, 16, 17, 18]
PARAMS_VALUE = {**PARAMS, "watch_min_avg_value": 2e7}


def foreign_rows(stock, values, market="TWSE"):
    return pd.DataFrame({"date": DAYS, "stock_id": stock, "market": market, "foreign_pct": values})


def compute_inputs(**overrides):
    """compute() 的完整輸入（說明見 test_pool.py 的各測試）；overrides 取代其中幾項。"""
    value = 3e7
    frames = [bars("1101", RISING, value=value), bars("2330", RISING, value=value),
              bars("1216", [10, 11, 12, 13, 14, 15, 16, 17, 20], value=value),
              bars("2317", [10, 11, 12, 13, 14, 15, 16, 17, 16], value=value),
              bars("6488", RISING, market="TPEX", value=value)]
    illiquid = bars("1102", RISING, value=value)
    illiquid.loc[illiquid.index[-2:], "value"] = 0.0
    rising_pct = [10, 11, 12, 13, 14, 15, 16, 17, 18]
    foreign = pd.concat([foreign_rows(s, rising_pct) for s in ("1101", "1102", "1216", "2317")]
                        + [foreign_rows("2330", [10, 10, 10, 10, 11, 11, 11.5, 11.5, 13]),
                           foreign_rows("6488", rising_pct, "TPEX")], ignore_index=True)
    inputs = {
        "bars": pd.concat(frames + [illiquid], ignore_index=True),
        "events": pd.DataFrame(columns=["date", "stock_id", "market", "kind", "prev_close", "ref_price"]),
        "foreign": foreign, "margin": pd.DataFrame(columns=["date", "stock_id", "market", "margin_balance"]),
        "holders": pd.DataFrame(columns=["date", "stock_id", "level", "holders", "shares", "pct"]),
        "market_margin": pd.DataFrame(columns=["date", "market", "margin_amount"]),
        "market_daily": pd.DataFrame(columns=["date", "foreign_spot_net"]),
        "stock_info": pd.DataFrame({"stock_id": ["1101", "2330"], "name": ["台泥", "台積電"],
                                    "industry": ["水泥工業", "半導體業"],
                                    "shares_issued": [3_000_000.0, 3_000_000.0]}),
        "quotes": pd.DataFrame(columns=["stock_id", "price", "high", "low", "volume", "prev_close"]),
        "session_date": "2026-12-03", "reference_day": DAYS[-1], "elapsed_fraction": 1.0, "intraday": False,
        "stale_markets": {"TPEX"}, "params": PARAMS_VALUE,
    }
    return {**inputs, **overrides}
