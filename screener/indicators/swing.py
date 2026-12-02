"""波段低點與底底高。

沿用舊程式（src/screeners/filters.py 的 HigherLowsScreener）的判定：
某根 K 棒的低點等於「前後各 window 根（含自己）」中的最小值，即為波段低點；
相鄰兩個波段低點的位置至少相距 window 根。底底高次數是最後一段連續墊高的次數。
函式不讀設定、不讀時間、不做 I/O。
"""
from __future__ import annotations

import numpy as np


def swing_lows(lows, window: int) -> list[tuple[int, float]]:
    """回傳 [(位置, 低點), ...]，位置為輸入序列中的索引（由 0 起算）。

    移植自 src/screeners/filters.py 第 949–966 行（_find_local_lows）：
    - 只檢查 range(window, len - window)，頭尾不足 window 根的位置不檢查。
    - lows[i] == lows[i-window : i+window+1].min() 即可（平手也算）。
    - 與上一個已記錄低點的距離必須 >= window，否則略過（簡報未提，以舊程式為準）。
    - 視窗內有 NaN 時 numpy min 為 NaN，等式不成立，不算低點。
    資料不足時回空清單。舊篩選器另有「資料少於 window*2+3 筆即不通過」的門檻（第 902 行），
    屬於篩選器層級，不在此函式內。
    """
    arr = np.asarray(lows, dtype=float)
    result: list[tuple[int, float]] = []
    w = window
    for i in range(w, len(arr) - w):
        window_slice = arr[i - w: i + w + 1]
        if arr[i] == window_slice.min():
            if not result or (i - result[-1][0]) >= w:
                result.append((i, float(arr[i])))
    return result


def count_higher_lows(lows: list[float], tolerance_pct: float) -> int:
    """相鄰低點逐一比較，curr > prev * (1 - tolerance_pct / 100) 就累加，否則歸零。

    移植自 src/screeners/filters.py 第 919–929 行。
    嚴格大於；因為遇到更低的低點會歸零，回傳值是「最後一段」連續墊高的次數。
    少於兩個低點時回 0。
    """
    count = 0
    for i in range(1, len(lows)):
        prev_low = lows[i - 1]
        curr_low = lows[i]
        if curr_low > prev_low * (1 - tolerance_pct / 100):
            count += 1
        else:
            count = 0
    return count
