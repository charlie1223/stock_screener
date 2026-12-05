"""還原價：把除權息、減資造成的價格缺口往回調整（觀察池設計文件 4.5）。

每筆事件的係數＝參考價 ÷ 事件前收盤價（同一股票同一天有多筆事件時相乘）。
某一列的還原價＝原始價 × 日期嚴格晚於這一列的所有事件係數的乘積；事件當天與之後的列不調整，
所以傳入的事件都早於或等於最後一列的日期時，最後一列的價格等於原始價。
開、高、低、收都還原；成交量與成交金額不還原。函式不讀設定、不讀時間、不做 I/O。
"""
from __future__ import annotations

import numpy as np
import pandas as pd

PRICE_COLUMNS = ["open", "high", "low", "close"]


def event_factors(events: pd.DataFrame) -> pd.DataFrame:
    """每股每個事件日一列：stock_id、date、factor（參考價 ÷ 事件前收盤價，同一天多筆相乘），依代號、日期排序。"""
    if events.empty:
        return pd.DataFrame({"stock_id": pd.Series(dtype=object), "date": pd.Series(dtype=object),
                             "factor": pd.Series(dtype=float)})
    frame = events.assign(factor=events["ref_price"].astype(float) / events["prev_close"].astype(float))
    factors = frame.groupby(["stock_id", "date"], as_index=False)["factor"].prod()
    return factors.sort_values(["stock_id", "date"], kind="stable").reset_index(drop=True)


def adjust_bars(bars: pd.DataFrame, events: pd.DataFrame) -> pd.DataFrame:
    """回傳 bars 的複本：開高低收乘上還原係數，另加一欄 adj_factor（該列乘上的係數，沒有事件為 1.0）。
    前提是事件的 prev_close、ref_price 都大於 0（由 provider 在入庫前保證），這裡不再檢查。
    回傳的表會重設索引（0 起算），不保留 bars 原本的索引。"""
    out = bars.copy().reset_index(drop=True)
    out[PRICE_COLUMNS] = out[PRICE_COLUMNS].astype(float)
    factor = np.ones(len(out))
    factors = event_factors(events)
    if not out.empty and not factors.empty:
        bar_dates = out["date"].astype(str).to_numpy()
        by_stock = {stock_id: group for stock_id, group in factors.groupby("stock_id", sort=False)}
        for stock_id, positions in out.groupby("stock_id", sort=False).indices.items():
            group = by_stock.get(stock_id)
            if group is None:
                continue
            dates = group["date"].astype(str).to_numpy()
            # suffix[k]：第 k 個事件與之後所有事件的係數乘積；最後補 1.0 給「之後沒有事件」的列
            suffix = np.append(np.cumprod(group["factor"].to_numpy()[::-1])[::-1], 1.0)
            factor[positions] = suffix[np.searchsorted(dates, bar_dates[positions], side="right")]
    out["adj_factor"] = factor
    out[PRICE_COLUMNS] = out[PRICE_COLUMNS].mul(factor, axis=0)
    return out
