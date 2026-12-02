"""均線指標：簡單移動平均、均線斜率、多頭排列。

這些計算原本內嵌在舊篩選器（src/screeners/filters.py 的 MovingAverageScreener、
PullbackScreener）裡，這裡原樣抽出成純函式，輸入一律由舊到新排序。
函式不讀設定、不讀時間、不做 I/O；資料不足時回 None。
"""
from __future__ import annotations

import math
from typing import Sequence

import pandas as pd


def _to_series(values) -> pd.Series:
    if isinstance(values, pd.Series):
        return values.reset_index(drop=True).astype(float)
    return pd.Series(list(values), dtype=float)


def sma(values, period: int) -> float | None:
    """最後 period 筆的簡單平均。

    移植自 src/screeners/filters.py 第 243–246 行（closes.rolling(N).mean().iloc[-1]）
    與第 1015–1016 行。刻意沿用 rolling().mean() 而非 tail().mean()，
    讓浮點結果與舊程式逐位一致。資料不足或視窗內有 NaN 時回 None（舊程式得到 NaN，比較一律為 False）。
    """
    series = _to_series(values)
    if len(series) < period:
        return None
    value = series.rolling(period).mean().iloc[-1]
    if pd.isna(value):
        return None
    return float(value)


def slope_is_up(values, period: int, lookback: int) -> bool | None:
    """均線最新值是否嚴格高於 iloc[-lookback] 位置的均線值。

    移植自 src/screeners/filters.py 第 1015–1021 行（PullbackScreener）：
        ma_series.iloc[-1] > ma_series.iloc[-self.slope_lookback]
    注意 iloc[-lookback] 是 lookback-1 筆之前（lookback=5 時比的是 4 筆前），與簡報
    「lookback 筆之前」的描述不同，以舊程式為準。
    比較基準的均線值不存在（資料少於 period + lookback - 1 筆，或為 NaN）時回 None；
    舊程式在這些情況一律當成 False（未計算或 NaN 比較）。
    """
    series = _to_series(values)
    if lookback < 1 or len(series) < period + lookback - 1:
        return None
    ma_series = series.rolling(period).mean()
    current = ma_series.iloc[-1]
    earlier = ma_series.iloc[-lookback]
    if pd.isna(current) or pd.isna(earlier):
        return None
    return bool(current > earlier)


def is_bullish_alignment(price: float, averages: Sequence[float | None]) -> bool:
    """多頭排列：price > averages[0] > averages[1] > ...（全部嚴格大於）。

    移植自 src/screeners/filters.py 第 257–262 行：
        bullish = current_price > ma5 > ma10 > ma20 > ma60
    相等不算。任一值為 None 時舊程式會丟 TypeError 被 bare except 吞掉，結果為 False；
    NaN 比較本來就是 False。
    """
    chain = [price, *averages]
    for value in chain:
        if value is None or (isinstance(value, float) and math.isnan(value)):
            return False
    return all(chain[i] > chain[i + 1] for i in range(len(chain) - 1))
