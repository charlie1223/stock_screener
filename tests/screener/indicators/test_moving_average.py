"""均線指標測試。規範依據：src/screeners/filters.py 的 MovingAverageScreener 與 PullbackScreener。"""
import math

import pandas as pd

from screener.indicators.moving_average import is_bullish_alignment, slope_is_up, sma


def test_sma_of_last_n_values():
    # 最後 3 筆：(3 + 4 + 5) / 3 = 4.0
    assert sma([1, 2, 3, 4, 5], 3) == 4.0
    # 也接受 pd.Series
    assert sma(pd.Series([1.0, 2.0, 3.0, 4.0, 5.0]), 3) == 4.0


def test_sma_returns_none_when_not_enough_values():
    assert sma([1, 2], 3) is None
    assert sma([], 5) is None


def test_sma_exactly_period_values():
    # 邊界：剛好 period 筆 → (2 + 4 + 6) / 3 = 4.0
    assert sma([2, 4, 6], 3) == 4.0


def test_sma_nan_in_window_is_none():
    # 舊程式 rolling().mean() 視窗內有 NaN 會得到 NaN，比較時一律為 False；新函式以 None 表示
    assert sma([1.0, float("nan"), 3.0], 2) is None


def test_slope_is_up_compares_with_earlier_average():
    # period=2 的均線序列：[nan, 1.5, 2.5, 3.5, 4.5, 5.5]
    # 舊程式 ma.iloc[-1] > ma.iloc[-lookback]，lookback=3 → 5.5 > 3.5 → True
    assert slope_is_up([1, 2, 3, 4, 5, 6], 2, 3) is True
    # 均線下彎：[6,5,4,3,2,1] → 均線 [nan,5.5,4.5,3.5,2.5,1.5]，1.5 > 3.5 → False
    assert slope_is_up([6, 5, 4, 3, 2, 1], 2, 3) is False


def test_slope_compares_with_iloc_minus_lookback_quirk():
    # 舊程式（filters.py 第 1019 行）比的是 iloc[-lookback]，也就是 lookback-1 筆之前，不是 lookback 筆之前。
    # period=1 時均線即原值；lookback=5 → 比較 values[-1]=6 與 values[-5]=9 → 6 > 9 → False
    # （若誤解為「5 筆之前」會比 values[-6]=0，得到 True）
    assert slope_is_up([0, 9, 5, 5, 5, 6], 1, 5) is False


def test_slope_equal_is_not_up():
    # 嚴格大於：均線持平 → False
    assert slope_is_up([5, 5, 5, 5, 5], 2, 3) is False


def test_slope_returns_none_when_not_enough_history():
    # period=3、lookback=3：需要 iloc[-3] 的均線有值 → 至少 3 + 3 - 1 = 5 筆
    assert slope_is_up([1, 2, 3, 4], 3, 3) is None
    # 剛好 5 筆：均線 [nan,nan,2,3,4] → 4 > 2 → True
    assert slope_is_up([1, 2, 3, 4, 5], 3, 3) is True
    assert slope_is_up([], 3, 3) is None


def test_bullish_alignment_requires_strict_ordering():
    # 舊程式第 259 行：current_price > ma5 > ma10 > ma20 > ma60（嚴格大於）
    assert is_bullish_alignment(10, [9, 8, 7, 6]) is True
    # 均線之間相等 → 不算多頭排列
    assert is_bullish_alignment(10, [9, 9, 8]) is False
    # 價格等於第一條均線 → 不算
    assert is_bullish_alignment(9, [9, 8, 7]) is False
    # 順序反了 → 不算
    assert is_bullish_alignment(10, [7, 8, 9]) is False


def test_bullish_alignment_nan_or_missing_average_is_false():
    # 舊程式 NaN 比較為 False；None 會丟 TypeError 被 bare except 吞掉 → False
    assert is_bullish_alignment(10, [9, math.nan, 7]) is False
    assert is_bullish_alignment(10, [9, None, 7]) is False
