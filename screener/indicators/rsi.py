"""RSI（相對強弱指標）。

沿用舊程式（src/screeners/filters.py 的 RSIOversoldScreener）的算法：
漲跌分開後各自做 ewm(span=period, adjust=False)，也就是 alpha = 2 / (period + 1) 的指數平均，
起始值為第一筆（第一筆 diff 是 NaN，被換成 0）。這不是 Wilder 的 1/period 平滑。
因為指數平均的結果與序列起點有關，呼叫端必須餵入與舊程式相同長度的歷史視窗。
函式不讀設定、不讀時間、不做 I/O。
"""
from __future__ import annotations

import pandas as pd


def rsi_series(closes, period: int = 14) -> pd.Series:
    """整條 RSI 序列（未四捨五入），長度與輸入相同。

    移植自 src/screeners/filters.py 第 1554–1567 行。
    全漲時 avg_loss=0 → RSI=100；全跌時 → 0；完全持平時 0/0 → NaN（保留舊行為）。
    """
    if isinstance(closes, pd.Series):
        series = closes.reset_index(drop=True).astype(float)
    else:
        series = pd.Series(list(closes), dtype=float)

    delta = series.diff()
    gain = delta.where(delta > 0, 0)
    loss = (-delta).where(delta < 0, 0)
    avg_gain = gain.ewm(span=period, adjust=False).mean()
    avg_loss = loss.ewm(span=period, adjust=False).mean()
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def rsi(closes, period: int = 14, *, ndigits: int | None = 1) -> float | None:
    """最新一筆 RSI。

    移植自 src/screeners/filters.py 第 1545–1571 行：
    - 資料少於 period + 2 筆回 None（舊程式第 1546 行的門檻，因為它同時要今天與昨天的 RSI）。
    - 舊程式回傳 round(rsi.iloc[-1], 1)，之後的門檻比較都用四捨五入後的值，
      所以預設 ndigits=1；ndigits=None 取得未四捨五入的值。
    - 價格完全持平時回 NaN（不是 None），與舊程式相同。
    昨天的 RSI 請用 round(rsi_series(closes).iloc[-2], 1)。
    """
    series = rsi_series(closes, period)
    if len(series) < period + 2:
        return None
    value = series.iloc[-1]
    if ndigits is not None:
        value = round(value, ndigits)
    return float(value)
