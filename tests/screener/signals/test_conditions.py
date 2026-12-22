"""持有燈號三個條件：破 20 日線、破前低、破大量區。定義見持有燈號設計文件第 6.1 節。"""
import numpy as np
import pandas as pd
import pytest

from config import settings
from screener.signals.conditions import COLUMNS, evaluate, first_day, suspect
from tests.screener.signals.helpers import PARAMS, make_bars

def test_settings_match_spec():
    assert settings.SIGNAL_PARAMS == {
        "signal_ma_days": 20, "signal_swing_window": 5, "signal_burst_window": 60,
        "signal_burst_avg_days": 60, "signal_burst_ratio": 2.0, "signal_track_days": 60,
        "signal_chase_exit_breaks": 2, "signal_pool_watch_breaks": 2,
        "signal_pool_removed_days": 5, "signal_guard_before_days": 120}
    assert not set(settings.SIGNAL_PARAMS) & set(settings.SCREENING_PARAMS)

def test_ma_broken_ok_unknown():
    table = evaluate(make_bars([100.0] * 19 + [90.0]), PARAMS)
    assert list(table["ma_state"][:19]) == ["unknown"] * 19
    assert table["ma"].iloc[-1] == pytest.approx(99.5) and table["ma_state"].iloc[-1] == "broken"
    assert evaluate(make_bars([100.0] * 20), PARAMS)["ma_state"].iloc[-1] == "ok"   # 等於均線不算破

def test_ma_equal_with_float_noise_is_not_broken():
    closes = [80.37, 78.67, 80.07, 78.97, 81.17, 77.87, 80.04, 79.0, 80.34, 78.7,
              80.81, 78.23, 80.62, 78.42, 79.7, 79.34, 79.58, 79.46, 79.52, 79.52]
    table = evaluate(make_bars(closes), PARAMS)        # 均線算出 79.52000000000001，收盤 79.52
    assert table["close"].iloc[-1] < table["ma"].iloc[-1] and table["ma_state"].iloc[-1] == "ok"


def test_swing_low_usable_only_after_five_bars():
    lows = [10, 10, 10, 10, 10, 8, 10, 10, 10, 10, 10, 7.9]     # 位置 5 是低點，第 10 列起可用
    table = evaluate(make_bars(lows), PARAMS)
    assert list(table["swing_state"][:10]) == ["unknown"] * 10
    assert table["swing_state"].iloc[10] == "ok" and table["swing_low"].iloc[10] == 8
    assert table["swing_state"].iloc[11] == "broken" and table["swing_date"].iloc[11] == table["date"].iloc[5]

def test_burst_zone():
    volumes = [1000] * 60 + [3000] + [1000] * 5
    closes = [100.0] * 60 + [105.0] + [104.0] * 4 + [99.0]
    lows = [100.0] * 60 + [101.0] + [104.0] * 4 + [99.0]
    table = evaluate(make_bars(closes, lows=lows, volumes=volumes), PARAMS)
    assert table["burst_state"].iloc[58] == "unknown"              # 不滿 60 列
    assert table["burst_state"].iloc[59] == "ok" and table["burst_date"].iloc[59] is None   # 沒有大量 K
    assert table["burst_low"].iloc[61] == 101.0 and table["burst_state"].iloc[61] == "ok"
    assert table["burst_state"].iloc[-1] == "broken"

def test_burst_needs_twice_the_average():
    volumes = [1000] * 60 + [1900] + [1000] * 3                  # 不到 2 倍
    table = evaluate(make_bars([100.0] * 63 + [50.0], volumes=volumes), PARAMS)
    assert table["burst_state"].iloc[-1] == "ok" and table["burst_date"].iloc[-1] is None

def test_no_lookahead():
    rng = np.random.default_rng(7)
    closes = list(100 + rng.normal(0, 2, 150).cumsum()); volumes = list(rng.integers(500, 5000, 150))
    volumes[70] = volumes[100] = 20000                  # 隨機量到不了均量 2 倍，插兩根大量 K 才走得到大量區
    full = evaluate(make_bars(closes, volumes=volumes), PARAMS)
    assert full["burst_date"].notna().any()
    assert full["burst_date"].iloc[75] == full["date"].iloc[70]        # 切點 75、120 落在有大量 K 參考值的區間
    assert full["burst_date"].iloc[120] == full["date"].iloc[100]
    for cut in (30, 75, 120, 149):
        part = evaluate(make_bars(closes[:cut + 1], volumes=volumes[:cut + 1]), PARAMS)
        pd.testing.assert_series_equal(part.iloc[-1], full.iloc[cut], check_names=False)

def test_breaks_counts_and_first_day():
    table = evaluate(make_bars([100.0] * 19 + [90.0, 100.0, 89.0], lows=[1.0] * 22), PARAMS)   # 最低價很低，不會破前低
    assert table["breaks"].iloc[19] == 1
    assert first_day(table, table["date"].iloc[0], None, 1) == table["date"].iloc[19]
    assert first_day(table, table["date"].iloc[20], None, 1) == table["date"].iloc[21]
    assert first_day(table, table["date"].iloc[0], table["date"].iloc[18], 1) is None
    assert first_day(table, table["date"].iloc[0], None, 2) is None

def test_missing_values_and_short_history_do_not_raise():
    bars = make_bars([100.0, float("nan"), 101.0]); bars.loc[2, "volume"] = float("nan")
    table = evaluate(bars, PARAMS)
    assert len(table) == 2 and set(table["ma_state"]) == {"unknown"} and list(table["breaks"]) == [0, 0]
    assert list(evaluate(make_bars([]), PARAMS).columns) == list(COLUMNS)

def test_suspect():
    assert suspect(pd.Series([100.0, 111.0]), 11.0) is False       # 剛好 11% 不算
    assert suspect(pd.Series([100.0, 111.2]), 11.0) is True
    assert suspect(pd.Series([100.0, 88.0]), 11.0) is True
    assert suspect(pd.Series([100.0]), 11.0) is False


def test_burst_tie_takes_the_later_bar():
    volumes = [1000] * 60 + [3000, 3000, 1000]
    lows = [100.0] * 60 + [90.0, 95.0, 100.0]
    table = evaluate(make_bars([100.0] * 63, lows=lows, volumes=volumes), PARAMS)
    assert table["burst_date"].iloc[-1] == table["date"].iloc[61] and table["burst_low"].iloc[-1] == 95.0


def test_burst_bar_leaves_the_window():
    volumes = [1000] * 59 + [3000] + [1000] * 60          # 大量 K 在位置 59
    table = evaluate(make_bars([100.0] * 120, volumes=volumes), PARAMS)
    assert table["burst_date"].iloc[118] == table["date"].iloc[59]
    assert table["burst_date"].iloc[119] is None


def test_burst_bar_needs_its_own_full_history():
    volumes = [1000] * 58 + [3000] + [1000] * 5           # 大量 K 在位置 58，自己不滿 60 列
    table = evaluate(make_bars([100.0] * 63 + [50.0], volumes=volumes), PARAMS)
    assert table["burst_state"].iloc[-1] == "ok" and table["burst_date"].iloc[-1] is None


def test_missing_volume_counts_as_zero():
    bars = make_bars([100.0] * 61, volumes=[1000] * 59 + [3000, 1000])
    bars.loc[10, "volume"] = float("nan")
    table = evaluate(bars, PARAMS)
    assert len(table) == 61 and table["burst_date"].iloc[-1] == bars["date"].iloc[59]


def test_all_zero_volume_is_not_a_burst():
    """60 天都沒有成交量時 0 >= 2 × 0 成立，不能因此憑空出現大量 K。"""
    table = evaluate(make_bars([100.0] * 60 + [99.0, 98.0], volumes=[0.0] * 62), PARAMS)
    assert table["burst_date"].isna().all() and table["burst_low"].isna().all()
    assert table["burst_state"].iloc[-1] == "ok"
