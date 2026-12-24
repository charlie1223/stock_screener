"""作者會看的現象：只是描述，不影響入池、出池、名單與排序。

定義見 docs/superpowers/specs/2026-12-24-pool-author-notes-design.md；門檻是 config/settings.py 中 watch_ 開頭的鍵。
只做計算：輸入是寬表（交易日 × 股票）與參數。這個檔不匯入 pool.py（pool.py 匯入這裡）。
"""
from __future__ import annotations

import pandas as pd

EPSILON = 1e-6
HANDOVER_COLUMNS = ["handover_date", "handover_drop"]


def handover_item(foreign: pd.DataFrame, volume: pd.DataFrame, shares: pd.Series, position: int, stocks: pd.Index,
                  params: dict) -> pd.DataFrame:
    """疑似外資換手：最近 watch_chip_window 次逐日變化裡，外資持股比例一天減少至少 watch_handover_min_drop
    個百分點，而且減少的股數比當天成交量還多（市場上賣不出這麼多）。有多件取最近的一件。

    foreign 是外資持股比例（百分比）、volume 是成交量（張），兩張寬表的索引都是交易日曆，position 是參考日的列號。
    只比相鄰兩個交易日的原始值，不補值；任何一邊沒有資料就不成立。shares 是已發行股數，用的是目前的數字，
    早期事件（之後有增減資的股票）可能略有誤差。只看外資持股與成交量，沒有用到大戶資料。

    回傳以 stocks 為索引、HANDOVER_COLUMNS 為欄：日期（YYYY-MM-DD）與減少的百分點（正數），沒有事件時都是 None。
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
        drops.append(float(drop.at[days[-1], stock]) if len(days) else None)
    return pd.DataFrame({column: pd.Series(values, index=stocks, dtype=object)
                         for column, values in zip(HANDOVER_COLUMNS, (dates, drops))}, index=stocks)
