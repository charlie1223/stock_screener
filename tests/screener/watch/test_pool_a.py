"""A（長期趨勢）、計入條件、防呆與一年新高的測試。參數見 helpers.PARAMS：4 日線、2 日前、接下來 2 天的扣抵、至少 6 筆。"""
import pandas as pd

from screener.watch import pool
from tests.screener.watch.helpers import PARAMS, bars, last_row


def _a(closes):
    return last_row(pool.price_features(bars("1101", closes), PARAMS), "1101")


def test_a_passes_when_above_a_rising_average():
    row = _a([10, 11, 12, 13, 14, 15])
    # 今天的 4 日線 (12+13+14+15)/4 = 13.5；2 日前 (10+11+12+13)/4 = 11.5 → 已上揚；收盤 15 > 13.5
    assert (row["a_status"], row["a_reason"], row["ma"]) == (pool.PASS, pool.A_RISING, 13.5)


def test_a_passes_when_the_average_is_about_to_turn_up():
    row = _a([20, 20, 10, 10, 18, 16])
    # 4 日線 (10+10+18+16)/4 = 13.5 < 2 日前 (20+20+10+10)/4 = 15，沒有上揚；收盤 16 > 13.5
    # 接下來 2 天拿掉的是第 3、4 筆的 10、10，收盤 16 都比它們高 → 即將上翹
    # （若扣抵價晚取一天，會取到第 4、5 筆的 10、18，16 不高於 18 → 不成立；這筆資料專門抓這種錯）
    assert (row["a_status"], row["a_reason"]) == (pool.PASS, pool.A_TURNING)


def test_a_fails_below_the_average():
    row = _a([10, 11, 12, 13, 14, 11])
    # 4 日線 (12+13+14+11)/4 = 12.5，收盤 11 沒有高於它
    assert (row["a_status"], row["a_reason"]) == (pool.FAIL, "收盤未高於 4 日線")


def test_a_fails_when_the_average_neither_rises_nor_will_turn():
    row = _a([20, 20, 30, 30, 10, 26])
    # 4 日線 (30+30+10+26)/4 = 24 < 2 日前 (20+20+30+30)/4 = 25；收盤 26 > 24 但不高於接下來的扣抵價 30
    assert (row["a_status"], row["a_reason"]) == (pool.FAIL, "4 日線未上揚，接下來 2 天也不會上翹")


def test_a_is_no_data_with_fewer_bars_than_required():
    row = _a([10, 11, 12, 13, 14])
    assert (row["a_status"], row["a_reason"]) == (pool.NO_DATA, "還原日K不足 6 筆")


def test_universe_excludes_etfs_and_non_four_digit_codes():
    frame = pd.concat([bars("1101", [10] * 6), bars("0050", [10] * 6), bars("00878", [10] * 6)])
    assert set(pool.price_features(frame, PARAMS)["stock_id"]) == {"1101"}


def test_liquidity_uses_the_average_value_of_the_last_n_rows():
    frame = bars("1101", [10] * 6)
    frame["value"] = [9000.0, 9000.0, 9000.0, 1500.0, 900.0, 600.0]
    row = last_row(pool.price_features(frame, PARAMS), "1101")
    assert row["avg_value"] == 1000.0 and bool(row["liquid"]) is True     # (1500+900+600)/3 = 1000，等於門檻也算
    frame.loc[5, "value"] = 599.0
    assert bool(last_row(pool.price_features(frame, PARAMS), "1101")["liquid"]) is False


def test_guard_flags_a_daily_move_above_eleven_percent_within_the_window():
    jumpy = last_row(pool.price_features(bars("1101", [10, 10, 10, 8.8, 8.8, 8.8]), PARAMS), "1101")
    assert bool(jumpy["suspect"]) is True                                  # 10 → 8.8 跌 12%
    limit = last_row(pool.price_features(bars("1101", [10, 10, 10, 9.0, 9.0, 9.0]), PARAMS), "1101")
    assert bool(limit["suspect"]) is False                                 # 跌 10%（跌停）不算


def test_guard_forgets_a_jump_older_than_the_window():
    closes = [10, 8.0] + [8.0] * 8                                         # 第 2 列跌 20%，之後 8 列都沒有變
    frame = bars("1101", closes, days=[f"2026-10-{d:02d}" for d in range(1, 11)])
    rows = pool.price_features(frame, PARAMS)
    # 防呆看最近 8 列（含當天）：第 2 列的跳動在第 2～9 列都看得到，第 10 列就看不到了
    assert rows["suspect"].tolist() == [False] + [True] * 8 + [False]


def test_new_high_flag_within_recent_days():
    rising = last_row(pool.price_features(bars("1101", [10, 11, 12, 13, 14, 15]), PARAMS), "1101")
    # 第 5 列最高 14.5 ≥ 之前 4 列最高價的最高 13.5 → 近 2 日內創新高
    assert rising["new_high_recent"] == 1.0
    falling = last_row(pool.price_features(bars("1101", [20, 20, 30, 30, 10, 26]), PARAMS), "1101")
    assert falling["new_high_recent"] == 0.0                               # 10.5、26.5 都低於之前的 30.5
    short = last_row(pool.price_features(bars("1101", [10, 11, 12, 13]), PARAMS), "1101")
    assert pd.isna(short["new_high_recent"])                               # 之前不足 4 列：無法判斷
