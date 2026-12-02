"""RSI 測試。規範依據：src/screeners/filters.py 的 RSIOversoldScreener._calculate_rsi_and_ma5。

舊程式的平滑方式：gain/loss 各自做 ewm(span=period, adjust=False)，
也就是 alpha = 2 / (period + 1)，avg_t = alpha * x_t + (1 - alpha) * avg_{t-1}，
起始值是第一筆（第一筆 diff 為 NaN，被 where(...) 換成 0）。這不是 Wilder 的 1/period 平滑。
"""
import math

import pandas as pd

from screener.indicators.rsi import rsi, rsi_series


def test_rsi_all_gains_is_100():
    # 全部上漲：avg_loss 一直是 0 → rs = inf → 100 - 100/(1+inf) = 100
    closes = list(range(1, 17))  # 16 筆
    assert rsi(closes) == 100.0


def test_rsi_all_losses_is_0():
    # 全部下跌：avg_gain 一直是 0 → rs = 0 → 100 - 100/1 = 0
    closes = list(range(16, 0, -1))
    assert rsi(closes) == 0.0


def test_rsi_matches_hand_computed_value():
    # 16 筆：前 14 筆持平 10，接著 11、10.5
    # diff：第 0 筆 NaN→0，第 1–13 筆 0，第 14 筆 +1，第 15 筆 -0.5
    # alpha = 2/15
    # 第 14 筆：avg_gain = 2/15 * 1 = 2/15；avg_loss = 0
    # 第 15 筆：avg_gain = 13/15 * 2/15 = 26/225；avg_loss = 2/15 * 0.5 = 1/15 = 15/225
    # rs = 26/15；RSI = 100 - 100/(1 + 26/15) = 100 * 26/41 = 63.4146... → 四捨五入一位 63.4
    # （若用 Wilder 平滑 alpha=1/14：gain=13/196、loss=7/196 → RSI=65.0，可區分兩種公式）
    closes = [10.0] * 14 + [11.0, 10.5]
    assert rsi(closes) == 63.4
    # 不四捨五入時就是 100*26/41
    assert math.isclose(rsi(closes, ndigits=None), 100 * 26 / 41, rel_tol=1e-12)
    # 前一天（第 14 筆）avg_loss = 0 → 100
    assert rsi_series(closes).iloc[-2] == 100.0


def test_rsi_returns_none_when_not_enough_values():
    # 舊程式第 1546 行：len < period + 2 → None（因為同時要算今天與昨天的 RSI）
    assert rsi([10.0] * 13 + [11.0, 10.5]) is None  # 15 筆 < 16
    assert rsi([]) is None
    # period 參數：period=3 需要至少 5 筆
    assert rsi([1, 2, 3, 4], period=3) is None
    assert rsi([1, 2, 3, 4, 5], period=3) == 100.0


def test_rsi_series_last_value_equals_rsi():
    closes = [10.0, 10.2, 10.1, 10.5, 10.3, 10.4, 10.0, 9.8, 9.9, 10.1, 10.6, 10.4, 10.2, 10.3, 10.7, 10.5, 10.4]
    series = rsi_series(closes)
    assert isinstance(series, pd.Series)
    assert len(series) == len(closes)
    # 舊程式第 1570 行：round(rsi.iloc[-1], 1)
    assert rsi(closes) == round(series.iloc[-1], 1)
    assert rsi(closes, ndigits=None) == series.iloc[-1]


def test_rsi_flat_prices_is_nan_quirk():
    # 舊程式：價格完全不動時 avg_gain = avg_loss = 0 → 0/0 = NaN，RSI 為 NaN（不是 None，也不是 50）。
    # 舊篩選器拿 NaN 做比較一律 False。新函式保留 NaN。
    assert math.isnan(rsi([10.0] * 16))


def test_rsi_series_empty_input():
    assert rsi_series([]).empty
