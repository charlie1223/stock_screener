"""觀察池：A（長期趨勢）與 B1（長期籌碼）同時成立的股票入池，池子裡的股票再看 B2（賣壓消失）。

定義見 docs/superpowers/specs/2026-12-05-watch-pool-design.md 第 4 節；門檻是 config/settings.py 中 watch_ 開頭的鍵。
只做計算：輸入是資料表與參數，不讀資料庫、不讀時鐘、不連網路。`analyze(ctx)` 是唯一讀 MarketContext 的入口。
- 價格一律用還原價（MarketContext.adjusted_bars()）；成交量、成交金額不還原。
- 每一項的結果是 PASS／FAIL／NO_DATA 之一；資料不足不算成立，也不算不成立的理由。
- 「N 日」是該股最近 N 個有日K的交易列（同大盤環境）；B1 與逆勢標示的視窗以交易日曆（日K出現過的日期）計。
- A 與 B1 只用參考日（含）以前的資料；B2 另外把今天的報價接在後面。
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date

import numpy as np
import pandas as pd

from screener.indicators.adjust import event_factors
from screener.indicators.swing import swing_lows
from screener.indicators.volume import trading_elapsed_fraction
from screener.market.environment import MARKETS, in_universe

PASS, FAIL, NO_DATA = "pass", "fail", "no_data"
EPSILON = 1e-6
A_RISING, A_TURNING = "已上揚", "即將上翹"
SUSPECT_REASON = "價格可能未還原"
B1_ITEMS = ("foreign", "margin", "holders")
B1_LABELS = {"foreign": "外資", "margin": "融資", "holders": "大戶"}
FEATURE_COLUMNS = ["date", "stock_id", "market", "open", "high", "low", "close", "volume", "value"]

POOL_COLUMNS = [
    "stock_id", "name", "market", "industry", "close", "ma", "ma_gap_pct", "a_reason", "new_high_recent",
    "foreign_status", "foreign_reason", "foreign_change", "foreign_recent_change", "foreign_up_weeks",
    "margin_status", "margin_reason", "margin_base", "margin_balance", "margin_change_pct", "margin_up_weeks",
    "holders_status", "holders_reason", "holders_pct", "holders_rises",
    "b1_passed", "foreign_contrarian", "margin_contrarian",
    "entry_date", "pool_days", "pool_days_capped", "is_new",
    "pullback_status", "pullback_pct", "volume_status", "volume_ratio", "low_status", "swing_low", "low_after",
    "b2_reason", "b2", "price_suspect",
]
EXCLUDED_COLUMNS = ["stock_id", "name", "market", "industry", "reasons", "price_suspect"]


@dataclass
class WatchResult:
    """compute() 的結果。pool 的欄位是 POOL_COLUMNS，excluded 是 EXCLUDED_COLUMNS（reasons 是 list[str]），
    history 是最近 watch_history_days 個交易日每天在池子裡的股票（欄位 date、stock_id）。"""
    session_date: str
    reference_day: str | None
    intraday: bool
    pool: pd.DataFrame
    excluded: pd.DataFrame
    history: pd.DataFrame
    stale_markets: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


# ---- A、成交金額、防呆、一年新高：每股每個交易列一列 ----
def price_features(bars: pd.DataFrame, params: dict) -> pd.DataFrame:
    """計入的股票（4 碼、不以 00 開頭）每個交易列的判斷：
    a_status／a_reason、ma（240 日線）、avg_value（20 日平均成交金額）、liquid、suspect（防呆）、new_high_recent（1.0／0.0／空值）。"""
    rows = bars.loc[in_universe(bars["stock_id"]), FEATURE_COLUMNS].copy()
    rows[["open", "high", "low", "close", "volume", "value"]] = \
        rows[["open", "high", "low", "close", "volume", "value"]].astype(float)
    rows = rows.sort_values(["stock_id", "date"], kind="stable").reset_index(drop=True)
    by_stock = rows.groupby("stock_id", sort=False)
    n_ma, rise, turn = params["watch_ma_days"], params["watch_ma_rise_days"], params["watch_turn_days"]

    def rolling(column, window, how, min_periods=None):
        result = getattr(rows.groupby("stock_id", sort=False)[column].rolling(window, min_periods=min_periods), how)()
        return result.reset_index(level=0, drop=True)

    rows["count"] = by_stock.cumcount() + 1
    rows["ma"] = rolling("close", n_ma, "mean")
    rows["ma_prev"] = rows.groupby("stock_id", sort=False)["ma"].shift(rise)
    # 接下來 turn 天依序被拿掉的收盤：從 n_ma 列前（含）起的 turn 列，取其中最高者
    rows["_turn_window"] = rolling("close", turn, "max")
    rows["turn_max"] = rows.groupby("stock_id", sort=False)["_turn_window"].shift(n_ma - turn)
    enough = ((rows["count"] >= params["watch_min_bars"]) & rows["ma"].notna() & rows["ma_prev"].notna()
              & rows["turn_max"].notna())
    above = rows["close"] > rows["ma"] + EPSILON
    rising = rows["ma"] > rows["ma_prev"] + EPSILON
    turning = rows["close"] > rows["turn_max"] + EPSILON
    rows["a_status"] = np.select([~enough, above & (rising | turning)], [NO_DATA, PASS], FAIL)
    rows["a_reason"] = np.select(
        [~enough, above & rising, above & turning, ~above],
        [f"還原日K不足 {params['watch_min_bars']} 筆", A_RISING, A_TURNING, f"收盤未高於 {n_ma} 日線"],
        f"{n_ma} 日線未上揚，接下來 {turn} 天也不會上翹")
    rows["avg_value"] = rolling("value", params["watch_avg_value_days"], "mean")
    rows["liquid"] = rows["avg_value"] >= params["watch_min_avg_value"]
    previous = by_stock["close"].shift(1)
    rows["_jump"] = ((rows["close"] / previous - 1).abs() > params["watch_max_daily_move"] / 100 + EPSILON).astype(float)
    rows["suspect"] = rolling("_jump", params["watch_guard_days"], "max", min_periods=1) > 0
    rows["_prior_high"] = by_stock["high"].shift(1)
    prior_max = rolling("_prior_high", params["watch_new_high_days"], "max")
    rows["_new_high"] = (rows["high"] >= prior_max - EPSILON).astype(float).where(prior_max.notna() & rows["high"].notna())
    rows["new_high_recent"] = rolling("_new_high", params["watch_new_high_recent_days"], "max", min_periods=1)
    return rows.drop(columns=["_turn_window", "_jump", "_prior_high", "_new_high"])
