"""作者會看的現象：只是描述，不影響入池、出池、名單與排序。

定義見 docs/superpowers/specs/2026-12-24-pool-author-notes-design.md；門檻是 config/settings.py 中 watch_ 開頭的鍵。
只做計算：輸入是寬表（交易日 × 股票）或單一股票的收盤、成交量陣列，加上參數。這個檔不匯入 pool.py（pool.py 匯入這裡）。
"""
from __future__ import annotations

import numpy as np
import pandas as pd

EPSILON = 1e-6
HANDOVER_COLUMNS = ["handover_date", "handover_drop"]
NOTE_COLUMNS = ["quiet", "warm", "ma_above"]
NOTE_MA_DAYS = (5, 20, 60, 120, 240)          # 只給畫面文字用；計算用的是參數 watch_warm_ma_days


def handover_item(foreign: pd.DataFrame, volume: pd.DataFrame, shares: pd.Series, position: int, stocks: pd.Index,
                  params: dict) -> pd.DataFrame:
    """疑似外資換手：最近 watch_chip_window 次逐日變化裡，外資持股比例一天減少至少 watch_handover_min_drop
    個百分點，而且減少的股數比當天成交量還多（市場上賣不出這麼多）。有多件取最近的一件。

    foreign 是外資持股比例（百分比）、volume 是成交量（張），兩張寬表的索引都是交易日曆，position 是參考日的列號。
    只比相鄰兩個交易日的原始值，不補值；任何一邊沒有資料就不成立。shares 是已發行股數，用的是目前的數字，
    早期事件（之後有增減資的股票）可能略有誤差。只看外資持股與成交量，沒有用到大戶資料。

    回傳以 stocks 為索引、HANDOVER_COLUMNS 為欄：日期（YYYY-MM-DD）與減少的百分點（正數），沒有事件時都是 None。
    判定用原始值，輸出四捨五入到小數 2 位。
    """
    start = max(position - params["watch_chip_window"], 0)
    pct = foreign.iloc[start:position + 1].reindex(columns=stocks)
    drop = -pct.diff()
    traded = volume.reindex(index=pct.index, columns=stocks) * 1000
    lost = drop / 100 * shares.reindex(stocks).astype(float)
    hit = (drop >= params["watch_handover_min_drop"] - EPSILON) & (lost > traded + EPSILON)
    dates, drops = [], []
    for stock in stocks:
        days = hit.index[hit[stock].to_numpy()]
        dates.append(days[-1] if len(days) else None)
        drops.append(round(float(drop.at[days[-1], stock]), 2) if len(days) else None)
    return pd.DataFrame({column: pd.Series(values, index=stocks, dtype=object)
                         for column, values in zip(HANDOVER_COLUMNS, (dates, drops))}, index=stocks)


def _quiet_on(closes: np.ndarray, volumes: np.ndarray, position: int, params: dict) -> bool | None:
    """第 position 列那一天是不是量縮價穩（只看到那天為止）。列數不夠、有空值或長均量不大於 0 時是 None。"""
    short, long = params["watch_quiet_volume_days"], params["watch_quiet_volume_avg_days"]
    span = params["watch_quiet_range_days"]
    if position + 1 < max(short, long, span):
        return None
    lots = volumes[position + 1 - max(short, long): position + 1]
    prices = closes[position + 1 - span: position + 1]
    if np.isnan(lots).any() or np.isnan(prices).any():
        return None
    average = lots[-long:].mean()
    if average <= 0:
        return None
    shrunk = lots[-short:].mean() <= params["watch_quiet_volume_ratio"] * average + EPSILON
    steady = (prices.max() / prices.min() - 1) * 100 <= params["watch_quiet_range_pct"] + EPSILON
    return bool(shrunk and steady)


def quiet_warm_item(closes: np.ndarray, volumes: np.ndarray, params: dict) -> dict:
    """量縮價穩、量增溫且站上均線。closes、volumes 是同一檔股票逐日的收盤與成交量，由舊到新，最後一個是今天。

    quiet：今天是量縮價穩（近幾日均量明顯低於長期均量，而且近期收盤高低差不大）。
    ma_above：今天收盤高於 watch_warm_ma_days 這幾條均線（含今天）中的幾條；任何一條算不出來是 None。
    warm：往前 watch_warm_lookback_days 天（不含今天）裡最近的一個量縮價穩日，今天的量不低於那天短均量的
    watch_warm_volume_ratio 倍、收盤高於前一天、ma_above 至少 watch_warm_min_above；往前任何一天判斷不出來、
    ma_above 是 None 或今天沒有成交量時是 None。

    回傳 NOTE_COLUMNS 三鍵。
    """
    today = len(closes) - 1
    ma_days = params["watch_warm_ma_days"]
    ma_above = None
    if today + 1 >= max(ma_days):
        averages = [closes[-days:].mean() for days in ma_days]
        if not np.isnan(averages).any():
            ma_above = int(sum(closes[-1] > average + EPSILON for average in averages))
    before = [(position, _quiet_on(closes, volumes, position, params))
              for position in range(today - 1, today - 1 - params["watch_warm_lookback_days"], -1)]
    warm = None
    if ma_above is not None and not np.isnan(volumes[-1]) and all(state is not None for _, state in before):
        warm = False
        latest = next((position for position, state in before if state), None)
        if latest is not None:
            base = volumes[latest + 1 - params["watch_quiet_volume_days"]: latest + 1].mean()
            warm = bool(volumes[-1] >= params["watch_warm_volume_ratio"] * base - EPSILON
                        and closes[-1] > closes[-2] + EPSILON and ma_above >= params["watch_warm_min_above"])
    return {"quiet": _quiet_on(closes, volumes, today, params), "warm": warm, "ma_above": ma_above}
