"""量能指標：量比、已交易時間比例、連續縮量。

沿用舊程式（src/screeners/filters.py 的 VolumeRatioScreener、VolumeShrinkScreener）的計算。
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


def is_consecutive_shrink(volumes, days: int, tolerance: float) -> bool | None:
    """最後 days 天是否每天都「縮量」：v[i] < v[i-1] * (1 + tolerance)。

    移植自 src/screeners/filters.py 第 1107–1120 行（舊程式 tolerance 寫死為 1.05，即 0.05）：
    取最後 days+1 筆，由新往舊比較，成立就累計、不成立就中斷；累計 >= days 為 True。
    嚴格小於；容差內的小幅增加（例如 +4%）仍算縮量。比較中出現 NaN 視為不成立。
    少於 days+1 筆時回 None（舊程式在此情況比較次數不足，結果為 False）。
    """
    values = [float(v) for v in volumes]
    if len(values) < days + 1:
        return None
    recent = values[-(days + 1):]
    multiplier = 1 + tolerance
    consecutive = 0
    for i in range(len(recent) - 1, 0, -1):
        if recent[i] < recent[i - 1] * multiplier:
            consecutive += 1
        else:
            break
    return consecutive >= days
