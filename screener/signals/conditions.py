"""持有燈號的三個條件：破 20 日線、破前低、破大量區。定義見持有燈號設計文件第 6.1 節。

輸入是單一股票、已還原的日線。每一列的結果只用到當天為止的資料。
均線、均量、「近 N 日」都數這一檔自己有日線的列，不照全市場日曆。
函式不讀設定、不讀時間、不做 I/O。
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from screener.indicators.swing import swing_lows

BROKEN, OK, UNKNOWN = "broken", "ok", "unknown"
COLUMNS = ("date", "close", "ma", "ma_state", "swing_date", "swing_low", "swing_state",
           "burst_date", "burst_low", "burst_state", "breaks")
_TOLERANCE = 1e-9   # 收盤等於參考值不算破，浮點誤差也不算


def _state(close: float, reference: float) -> str:
    return BROKEN if close < reference * (1 - _TOLERANCE) else OK


def evaluate(bars: pd.DataFrame, params: dict) -> pd.DataFrame:
    """bars：單一股票、已還原、依日期遞增，欄至少 date, low, close, volume。
    回傳每根日線一列、欄 COLUMNS、RangeIndex。收盤或最低價缺值的列丟掉，量缺值當 0。
    ma_state／swing_state／burst_state 為 broken、ok、unknown；沒有參考值時日期與價格是 None（ma 是 NaN）。
    """
    bars = bars.dropna(subset=["close", "low"])
    dates = bars["date"].tolist()
    close = bars["close"].to_numpy(dtype=float)
    low = bars["low"].to_numpy(dtype=float)
    volume = np.nan_to_num(bars["volume"].to_numpy(dtype=float))

    ma = pd.Series(close).rolling(params["signal_ma_days"]).mean().to_numpy()
    avg_volume = pd.Series(volume).rolling(params["signal_burst_avg_days"]).mean().to_numpy()

    # 波段低點要等後面 window 根走完才成立，所以位置 i 的低點從第 i + window 列起才能用
    window = params["signal_swing_window"]
    pending = swing_lows(low, window)
    usable, swing = 0, None

    burst_window = params["signal_burst_window"]
    rows = []
    for i, date in enumerate(dates):
        while usable < len(pending) and pending[usable][0] + window <= i:
            swing = pending[usable]
            usable += 1

        ma_state = UNKNOWN if np.isnan(ma[i]) else _state(close[i], ma[i])

        swing_date, swing_low, swing_state = None, None, UNKNOWN
        if swing is not None:
            swing_date, swing_low = dates[swing[0]], swing[1]
            swing_state = _state(close[i], swing_low)

        burst_date, burst_low, burst_state = None, None, UNKNOWN
        if i + 1 >= burst_window:
            burst_state = OK
            # 反過來取 argmax：同量時取較晚的一根
            j = i - int(np.argmax(volume[i + 1 - burst_window: i + 1][::-1]))
            # 均量是 NaN（那一根自己的歷史不足）時比較不成立；整段都沒有成交量時沒有大量 K
            if volume[j] > 0 and volume[j] >= params["signal_burst_ratio"] * avg_volume[j]:
                burst_date, burst_low = dates[j], float(low[j])
                burst_state = _state(close[i], burst_low)

        breaks = [ma_state, swing_state, burst_state].count(BROKEN)
        rows.append((date, close[i], ma[i], ma_state, swing_date, swing_low, swing_state,
                     burst_date, burst_low, burst_state, breaks))
    # 有缺值的欄用 object，讓 None 保持是 None
    columns = list(zip(*rows)) if rows else [()] * len(COLUMNS)
    numeric = {"close": float, "ma": float, "breaks": int}
    return pd.DataFrame({name: pd.Series(list(values), dtype=numeric.get(name, object))
                         for name, values in zip(COLUMNS, columns)})


def first_day(conditions: pd.DataFrame, start: str, end: str | None, min_breaks: int) -> str | None:
    """start（含）到 end（含；None 表示到最後）之間第一個 breaks >= min_breaks 的日期。"""
    hit = (conditions["date"] >= start) & (conditions["breaks"] >= min_breaks)
    if end is not None:
        hit &= conditions["date"] <= end
    days = conditions.loc[hit, "date"]
    return None if days.empty else days.iloc[0]


def suspect(closes: pd.Series, max_move_pct: float) -> bool:
    """相鄰兩根還原收盤的漲跌幅有任何一次 > max_move_pct/100 + 1e-6（多半是沒抓到的事件，例如面額變更）。"""
    moves = closes.dropna().pct_change().abs()
    return bool((moves > max_move_pct / 100 + 1e-6).any())
