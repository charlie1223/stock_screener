"""量能指標：量比、已交易時間比例。

沿用舊程式（src/screeners/filters.py 的 VolumeRatioScreener）的計算；連續縮量的迴圈在
screener/screeners/volume.py 的 VolumeShrinkScreener 內。
函式只處理數字，不做股／張換算（舊程式在篩選器內把歷史量除以 1000；新系統歷史量已是張）。
不讀設定、不讀時間（時間由參數傳入）、不做 I/O。
"""
from __future__ import annotations

import math
from datetime import datetime

# 舊程式寫死的交易時間：09:00–13:30，共 270 分鐘；比例下限 0.1
MARKET_MINUTES = 270
MIN_ELAPSED_FRACTION = 0.1


def volume_ratio(today_volume, average_volume, elapsed_fraction: float = 1.0) -> float | None:
    """量比 = today_volume / (average_volume * elapsed_fraction)。

    移植自 src/screeners/filters.py 第 68–73 行：
        expected_volume = avg_volume * time_ratio
        ratio = current_volume / expected_volume
    average_volume 為 None、NaN 或 <= 0 時回 None（舊程式記為 NaN 後被剔除）。
    """
    if average_volume is None:
        return None
    if isinstance(average_volume, float) and math.isnan(average_volume):
        return None
    if not average_volume > 0:
        return None
    expected_volume = average_volume * elapsed_fraction
    return today_volume / expected_volume


def trading_elapsed_fraction(as_of: datetime) -> float:
    """已交易時間占全日（270 分鐘）的比例，下限 0.1。

    移植自 src/screeners/filters.py 第 43–55 行：
    - hour < 9：0 分鐘
    - hour > 13，或 13 點且 minute >= 30：270 分鐘（13:30 整即視為收盤）
    - 其餘：(hour - 9) * 60 + minute（秒數不計）
    - 比例 = max(分鐘 / 270, 0.1)
    不看日期與星期，只看 as_of 的時與分。
    """
    if as_of.hour < 9:
        elapsed_minutes = 0
    elif as_of.hour > 13 or (as_of.hour == 13 and as_of.minute >= 30):
        elapsed_minutes = MARKET_MINUTES
    else:
        elapsed_minutes = (as_of.hour - 9) * 60 + as_of.minute
    return max(elapsed_minutes / MARKET_MINUTES, MIN_ELAPSED_FRACTION)

