"""量能指標測試。規範依據：src/screeners/filters.py 的 VolumeRatioScreener。"""
import math
from datetime import datetime

from screener.indicators.volume import trading_elapsed_fraction, volume_ratio


def _at(hour, minute, second=0):
    return datetime(2026, 12, 3, hour, minute, second)


def test_volume_ratio_scales_by_elapsed_fraction():
    # 舊程式：expected = avg * time_ratio；ratio = current / expected
    # 全日：3000 / (2000 * 1.0) = 1.5
    assert volume_ratio(3000, 2000) == 1.5
    # 盤中一半：1500 / (2000 * 0.5) = 1.5
    assert volume_ratio(1500, 2000, elapsed_fraction=0.5) == 1.5
    # 開盤下限 0.1：100 / (2000 * 0.1) = 0.5
    assert math.isclose(volume_ratio(100, 2000, elapsed_fraction=0.1), 0.5)


def test_volume_ratio_none_when_average_is_zero_or_missing():
    # 舊程式第 69 行：avg_volume > 0 才計算，否則 NaN（新函式回 None）
    assert volume_ratio(1000, 0) is None
    assert volume_ratio(1000, -5) is None
    assert volume_ratio(1000, None) is None
    assert volume_ratio(1000, float("nan")) is None


def test_elapsed_fraction_at_open_mid_session_and_after_close():
    # 舊程式第 44–55 行：交易時間 09:00–13:30 共 270 分鐘；
    # 9 點前 elapsed=0；13:30（含）之後 elapsed=270；其餘 (hour-9)*60+minute；比例下限 0.1
    # 開盤 09:00 → 0/270 = 0 → 下限 0.1
    assert trading_elapsed_fraction(_at(9, 0)) == 0.1
    # 盤中 11:15 → 135/270 = 0.5
    assert trading_elapsed_fraction(_at(11, 15)) == 0.5
    # 收盤後 14:00 → 270/270 = 1.0
    assert trading_elapsed_fraction(_at(14, 0)) == 1.0


def test_elapsed_fraction_boundaries():
    # 開盤前 08:59 → 0 → 0.1
    assert trading_elapsed_fraction(_at(8, 59)) == 0.1
    # 09:20 → 20/270 ≈ 0.074 < 0.1 → 0.1
    assert trading_elapsed_fraction(_at(9, 20)) == 0.1
    # 09:54 → 54/270 = 0.2
    assert trading_elapsed_fraction(_at(9, 54)) == 54 / 270
    # 13:29 → 269/270（尚未收盤）
    assert trading_elapsed_fraction(_at(13, 29)) == 269 / 270
    # 13:30 整 → 視為收盤 → 1.0
    assert trading_elapsed_fraction(_at(13, 30)) == 1.0
    # 秒數不計：11:15:59 仍是 135 分鐘
    assert trading_elapsed_fraction(_at(11, 15, 59)) == 0.5

