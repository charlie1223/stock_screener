"""波段低點與底底高測試。規範依據：src/screeners/filters.py 的 HigherLowsScreener。"""
from screener.indicators.swing import count_higher_lows, swing_lows


def test_swing_lows_found_with_window():
    # window=2，檢查位置 2..6（range(w, len-w)）
    # i=2：視窗 [5,4,3,4,5] 最小 3 == lows[2] → (2, 3)
    # i=6：視窗 [5,4,2,4,5] 最小 2 == lows[6]，與上一個低點相距 4 >= 2 → (6, 2)
    # 其餘位置都不是視窗最小值
    lows = [5, 4, 3, 4, 5, 4, 2, 4, 5]
    assert swing_lows(lows, 2) == [(2, 3.0), (6, 2.0)]


def test_swing_lows_ignores_edges_without_full_window():
    # 頭尾的 1 前後不足 window 根，不檢查；中間 i=2 的 5 不是視窗最小值 → 沒有低點
    assert swing_lows([1, 5, 5, 5, 1], 2) == []
    # 長度不足 2*window+1 → 空清單
    assert swing_lows([3, 1, 3], 2) == []
    assert swing_lows([], 5) == []


def test_swing_lows_tie_counts_but_needs_spacing_quirk():
    # 舊程式第 961–964 行：lows[i] == 視窗最小值即可（平手也算），
    # 但與上一個已記錄低點的距離必須 >= window。
    # window=2：i=2 視窗 [6,5,3,3,5] 最小 3 → (2,3)；
    # i=3 視窗 [5,3,3,5,6] 最小 3 也相等，但距離 1 < 2 → 略過
    assert swing_lows([6, 5, 3, 3, 5, 6, 7], 2) == [(2, 3.0)]


def test_count_higher_lows_counts_consecutive_rises():
    # 10 → 11 → 12：兩次墊高
    assert count_higher_lows([10, 11, 12], 1.0) == 2
    # 出現更低的低點就歸零，只算最後一段連續墊高
    # 11>10 → 1；9>11? 否 → 0；9.5>9 → 1；10>9.5 → 2
    assert count_higher_lows([10, 11, 9, 9.5, 10], 0.0) == 2
    # 最後一個更低 → 0
    assert count_higher_lows([10, 11, 12, 8], 1.0) == 0


def test_count_higher_lows_tolerance_treats_near_equal_as_not_lower():
    # 容差 1%：99.5 > 100 * (1 - 1/100) = 99.0 → 算墊高
    assert count_higher_lows([100, 99.5], 1.0) == 1
    # 沒有容差：99.5 > 100? 否 → 0
    assert count_higher_lows([100, 99.5], 0.0) == 0
    # 剛好在容差邊界：99.0 > 99.0? 否（嚴格大於）→ 0
    assert count_higher_lows([100, 99.0], 1.0) == 0
    # 持平在容差內也算
    assert count_higher_lows([100, 100], 1.0) == 1


def test_count_higher_lows_with_fewer_than_two_lows_is_zero():
    assert count_higher_lows([], 1.0) == 0
    assert count_higher_lows([5.0], 1.0) == 0
