"""作者會看的現象（只是描述）：疑似外資換手、量縮價穩、量增溫且站上均線。參數見 helpers.PARAMS。"""
import logging

import numpy as np
import pandas as pd
import pytest

from config.settings import SCREENING_PARAMS
from screener.watch import author_notes, pool
from tests.screener.watch.helpers import DAYS, PARAMS, PARAMS_VALUE, compute_inputs, foreign_rows

STOCKS = pd.Index(["A"], name="stock_id")


def _handover(pct, volume=100.0, shares=3_000_000.0):
    """A 的外資持股比例從 DAYS[0] 起逐日一個值；volume 單位是張。參考日是最後一天。"""
    index = pd.Index(DAYS[:len(pct)], name="date")
    table = pd.DataFrame({"A": pct}, index=index, dtype=float)
    lots = pd.DataFrame({"A": volume}, index=index, dtype=float)
    out = author_notes.handover_item(table, lots, pd.Series({"A": shares}), len(pct) - 1, STOCKS, PARAMS)
    return out.loc["A"].tolist()


def test_handover_needs_a_big_drop_that_exceeds_the_volume():
    # 少 3.5 個百分點 × 300 萬股 = 105,000 股；成交 100 張 = 100,000 股 → 對不上，疑似換手
    assert _handover([20, 20, 16.5, 17]) == [DAYS[2], 3.5]
    assert _handover([20, 20, 16.5, 17], volume=106.0) == [None, None]          # 106,000 股，賣得出來
    assert _handover([20, 20, 17, 17], shares=4e6) == [DAYS[2], 3.0]            # 剛好 3.0（含邊界）
    assert _handover([20, 20, 17.01, 17], shares=4e6) == [None, None]
    assert _handover([20, 20, 17, 17], shares=4e6, volume=120.0) == [None, None]   # 120,000 股剛好等於成交量，要嚴格大於才算


def test_handover_drop_is_rounded_to_two_decimals():
    # 20.0 − 16.68 的浮點結果是 3.3200000000000003；3.32% × 300 萬股 = 99,600 股 > 成交 90 張
    assert _handover([20.0, 20.0, 16.68, 17.0], volume=90.0) == [DAYS[2], 3.32]


def test_handover_takes_the_most_recent_event():
    assert _handover([20, 16.5, 20, 15, 15]) == [DAYS[3], 5.0]


def test_handover_only_looks_at_the_last_window_of_daily_changes():
    # 視窗 6 天：7 天的日曆有 6 次變化，第 1 次還在裡面；再多一天就看不到
    assert _handover([20, 16, 16, 16, 16, 16, 16]) == [DAYS[1], 4.0]
    assert _handover([20, 16, 16, 16, 16, 16, 16, 16]) == [None, None]


def test_handover_with_missing_data_is_empty():
    assert _handover([20, None, 16.5, 17]) == [None, None]                      # 前一天沒有資料，不跨日相減
    assert _handover([20, 20, 16.5], volume=[100, 100, None]) == [None, None]   # 那天沒有成交量
    assert _handover([20, 20, 16.5, 17], shares=None) == [None, None]           # 沒有已發行股數
    empty = pd.DataFrame(index=pd.Index(DAYS, name="date"), dtype=float)
    out = author_notes.handover_item(empty, empty, pd.Series(dtype=float), len(DAYS) - 1, STOCKS, PARAMS)
    assert out.loc["A"].tolist() == [None, None]                                # 三個來源都沒有這一檔


# 1101、1216：11-26 從 16 掉到 12.5，外資條件仍成立；2330：11-26 從 14 掉到 10.5，只有參考日成立
DROP = [10, 11, 12, 16, 12.5, 14, 15, 16, 17]
LATE_DROP = [10, 10, 10, 14, 10.5, 11, 11.5, 11.5, 13]


def _compute_with_drop(shares=3_000_000.0, note_params=None, **overrides):
    """連續 2 天進、3 天出：1101 在池、1216 因防呆剔除、2330 是候選。"""
    stocks = ["1101", "2330", "1216"]
    inputs = compute_inputs(params={**PARAMS_VALUE, "watch_enter_days": 2, "watch_exit_days": 3, **(note_params or {})},
                            **overrides)
    inputs["foreign"] = pd.concat([foreign_rows("1101", DROP), foreign_rows("1216", DROP),
                                   foreign_rows("2330", LATE_DROP)], ignore_index=True)
    inputs["stock_info"] = pd.DataFrame({"stock_id": stocks, "name": ["台泥", "台積電", "統一"],
                                         "industry": ["測試業"] * 3, "shares_issued": [shares] * 3})
    return pool.compute(**inputs)


def test_handover_reaches_pool_candidates_and_excluded():
    result = _compute_with_drop()
    for frame, stock in ((result.pool, "1101"), (result.candidates, "2330"), (result.excluded, "1216")):
        row = frame.set_index("stock_id").loc[stock]
        assert row[author_notes.HANDOVER_COLUMNS].tolist() == ["2026-11-26", 3.5], stock


def test_handover_does_not_change_the_lists():
    marked, plain = _compute_with_drop(), _compute_with_drop(shares=2_800_000.0)    # 98,000 股 < 100 張 → 沒有標示
    assert plain.pool["handover_date"].isna().all()
    for name in ("pool", "candidates", "excluded"):
        pd.testing.assert_frame_equal(getattr(marked, name).drop(columns=author_notes.HANDOVER_COLUMNS),
                                      getattr(plain, name).drop(columns=author_notes.HANDOVER_COLUMNS))
    pd.testing.assert_frame_equal(marked.history, plain.history)


def test_handover_of_a_pool_stock_without_a_bar_on_the_reference_day():
    bars = compute_inputs()["bars"]
    result = _compute_with_drop(bars=bars[~((bars["stock_id"] == "1101") & (bars["date"] == DAYS[-1]))])
    row = result.pool.set_index("stock_id").loc["1101"]
    assert (row["pullback_reason"], row["handover_date"]) == ("參考日沒有日K", "2026-11-26")
    assert row[author_notes.NOTE_COLUMNS].isna().all()


def test_handover_setting():
    assert SCREENING_PARAMS["watch_handover_min_drop"] == 3.0


def _notes(closes, volumes, **params):
    return author_notes.quiet_warm_item(np.array(closes, float), np.array(volumes, float), {**PARAMS, **params})


FLAT = [100] * 5
QUIET = [260, 260, 260, 140, 140]        # 第 5 天：近 2 日均量 140 = 0.7 × 近 4 日均量 200 → 量縮價穩


def test_quiet_boundaries():
    assert _notes([100] * 4, [260, 260, 140, 140])["quiet"] is True              # 剛好 0.7 倍
    assert _notes([100] * 4, [260, 260, 141, 141])["quiet"] is False
    assert _notes([100, 100, 105, 110], [260, 260, 140, 140])["quiet"] is True   # 近 3 日收盤高低差剛好 10%
    assert _notes([100, 100, 105, 111], [260, 260, 140, 140])["quiet"] is False


def test_warm_needs_volume_a_higher_close_and_enough_averages():
    assert _notes(FLAT + [103], QUIET + [210]) == {"quiet": False, "warm": True, "ma_above": 5}   # 210 = 1.5 × 140
    assert _notes(FLAT + [103], QUIET + [209])["warm"] is False
    assert _notes(FLAT + [100], QUIET + [210]) == {"quiet": False, "warm": False, "ma_above": 0}  # 沒有高於前一天
    four = _notes([120, 100, 100, 100, 100, 103], QUIET + [210])      # 只低於 6 日線 103.8
    three = _notes([150, 130, 100, 100, 100, 103], QUIET + [210])     # 低於 5 日線 106.6、6 日線 113.8
    assert (four["ma_above"], four["warm"], three["ma_above"], three["warm"]) == (4, True, 3, False)


def test_warm_compares_with_the_most_recent_quiet_day():
    # 第 4 天（均量 100）與第 5 天（均量 130）都是量縮價穩 → 用第 5 天，門檻是 195，不是 150
    volumes = [400, 400, 100, 100, 160]
    assert _notes(FLAT + [103], volumes + [160])["warm"] is False
    assert _notes(FLAT + [103], volumes + [195])["warm"] is True


def test_warm_only_looks_back_a_few_days():
    closes, volumes = [100] * 6 + [103], [400, 400, 100, 100, 300, 300, 900]     # 量縮價穩在 3 天前
    assert _notes(closes, volumes)["warm"] is False
    assert _notes(closes, volumes, watch_warm_lookback_days=3)["warm"] is True


def test_notes_without_enough_bars_are_empty():
    assert _notes(FLAT, QUIET) == {"quiet": True, "warm": None, "ma_above": None}          # 算不出 6 日線
    assert _notes([100] * 3, [1] * 3) == {"quiet": None, "warm": None, "ma_above": None}


def test_notes_with_a_missing_value_are_empty():
    assert _notes(FLAT + [103], QUIET + [None]) == {"quiet": None, "warm": None, "ma_above": 5}   # 今天沒有成交量
    assert _notes([100] * 4, [None, 260, 140, 140])["quiet"] is None
    assert _notes([100] * 4, [0, 0, 0, 0])["quiet"] is None                                      # 均量不大於 0


def _pool_rows(price, volume, prev_close, elapsed_fraction=1.0, **params):
    quotes = pd.DataFrame({"stock_id": ["1101"], "price": [price], "high": [price + 0.3], "low": [price - 0.1],
                           "volume": [volume], "prev_close": [prev_close]})
    return pool.compute(**compute_inputs(quotes=quotes, elapsed_fraction=elapsed_fraction,
                                         params={**PARAMS_VALUE, **params})).pool.set_index("stock_id")


def test_notes_in_the_pool_use_the_estimated_full_day_volume():
    # 歷史每天 100 張。整日 4 張：(100 + 4) / 2 = 52 ≤ 0.7 × 76 = 53.2；只過一半時間的 4 張估成 8 張：54 > 53.9
    row = _pool_rows(17.0, 4.0, 18.0, watch_quiet_range_pct=100.0).loc["1101"]
    assert row[author_notes.NOTE_COLUMNS].tolist() == [True, False, 2]      # 17.0 只高於 5 日線 16.6、6 日線 16.0
    half = _pool_rows(17.0, 4.0, 18.0, elapsed_fraction=0.5, watch_quiet_range_pct=100.0).loc["1101"]
    assert bool(half["quiet"]) is False


def test_notes_use_history_scaled_to_todays_price_basis():
    # 昨收 9.0 ÷ 最後收盤 18 = 0.5：歷史收盤變成 …7.5、8、8.5、9，8.7 高於 4、5、6 日線 → 3 條（沒換算會是 0）
    rows = _pool_rows(8.7, 20.0, 9.0)
    assert rows.loc["1101", "ma_above"] == 3
    assert rows.loc["2330", "pullback_reason"] == "今天沒有可用的報價"
    assert rows.loc["2330", author_notes.NOTE_COLUMNS].isna().all()


QUOTES = pd.DataFrame({"stock_id": ["1101", "2330"], "price": [18.5, 18.5], "high": [18.8, 18.8], "low": [18.4, 18.4],
                       "volume": [100.0, 100.0], "prev_close": [18.0, 18.0]})
DESCRIBED = author_notes.HANDOVER_COLUMNS + author_notes.NOTE_COLUMNS


def _assert_same_lists(left, right, columns):
    """三張表去掉 columns 之後、以及歷史，兩次完全相同（含順序與型別），而且三張表都不是空的。"""
    for name in ("pool", "candidates", "excluded"):
        a, b = (getattr(result, name).drop(columns=columns, errors="ignore") for result in (left, right))
        assert len(a) > 0, name
        pd.testing.assert_frame_equal(a, b)
    pd.testing.assert_frame_equal(left.history, right.history)


def test_quiet_and_warm_settings_do_not_change_the_lists():
    loose = _compute_with_drop(quotes=QUOTES, note_params={
        "watch_quiet_volume_ratio": 10.0, "watch_quiet_range_pct": 1000.0, "watch_warm_volume_ratio": 0.1})
    strict = _compute_with_drop(quotes=QUOTES, note_params={
        "watch_quiet_volume_ratio": 0.1, "watch_quiet_range_pct": 0.0, "watch_warm_volume_ratio": 100.0,
        "watch_warm_ma_days": [1] * 5})             # 1 日線就是今天的收盤，不會高於它
    assert loose.pool[author_notes.NOTE_COLUMNS].values.tolist() == [[True, True, 5]]
    assert strict.pool[author_notes.NOTE_COLUMNS].values.tolist() == [[False, False, 0]]
    _assert_same_lists(loose, strict, author_notes.NOTE_COLUMNS)


# ---- 描述計算出錯：只有描述留空，名單照算 ----
def _raise(*args, **kwargs):
    raise ValueError("/Users/someone/secret")


def _warnings(caplog):
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]


def test_nothing_failed_leaves_no_trace(caplog):
    assert _compute_with_drop(quotes=QUOTES).notes_failed == () and _warnings(caplog) == []


@pytest.mark.parametrize("name,columns,failed", [
    ("handover_item", author_notes.HANDOVER_COLUMNS, ("疑似外資換手",)),
    ("quiet_warm_item", author_notes.NOTE_COLUMNS, ("量縮價穩、量增溫、站上均線（1 檔）",)),
])
def test_a_failing_description_only_empties_its_own_columns(monkeypatch, caplog, name, columns, failed):
    good = _compute_with_drop(quotes=QUOTES)
    assert good.pool[DESCRIBED].notna().all(axis=None)                       # 沒出錯時這些欄位都有值
    monkeypatch.setattr(pool, name, _raise)
    bad = _compute_with_drop(quotes=QUOTES)
    _assert_same_lists(good, bad, columns)
    for frame in (bad.pool, bad.candidates, bad.excluded):
        for column in set(columns) & set(frame.columns):
            assert all(value is None for value in frame[column]), column
    assert bad.notes_failed == failed and bad.notes == good.notes
    (message,) = _warnings(caplog)
    assert "ValueError" in message and failed[0].split("（")[0] in message
    assert "secret" not in caplog.text and "Traceback" not in caplog.text


def test_a_failure_while_filling_the_tables_leaves_no_half_filled_columns(monkeypatch):
    real = pool.handover_item

    def broken_second_column(*args):
        out = real(*args)
        out.columns = ["handover_date", "handover_date"]                     # 取一欄會拿到兩欄，填表時才出錯
        return out

    monkeypatch.setattr(pool, "handover_item", broken_second_column)
    result = _compute_with_drop()
    assert result.notes_failed == ("疑似外資換手",)
    for frame in (result.pool, result.candidates, result.excluded):
        assert all(value is None for value in frame[author_notes.HANDOVER_COLUMNS].to_numpy().ravel())


def test_one_failing_stock_does_not_affect_the_others(monkeypatch, caplog):
    good = pool.compute(**compute_inputs(quotes=QUOTES)).pool.set_index("stock_id")
    real, calls = pool.quiet_warm_item, []

    def first_call_fails(*args):
        calls.append(args)
        return _raise() if len(calls) == 1 else real(*args)

    monkeypatch.setattr(pool, "quiet_warm_item", first_call_fails)
    result = pool.compute(**compute_inputs(quotes=QUOTES))
    rows = result.pool.set_index("stock_id")
    assert len(calls) == 2 and result.notes_failed == ("量縮價穩、量增溫、站上均線（1 檔）",)
    assert rows.loc["1101", author_notes.NOTE_COLUMNS].isna().all()          # 依代號順序計算，1101 是第一檔
    assert rows.loc["2330", author_notes.NOTE_COLUMNS].tolist() == good.loc["2330", author_notes.NOTE_COLUMNS].tolist()

    caplog.clear()
    monkeypatch.setattr(pool, "quiet_warm_item", _raise)
    assert pool.compute(**compute_inputs(quotes=QUOTES)).notes_failed == ("量縮價穩、量增溫、站上均線（2 檔）",)
    assert len(_warnings(caplog)) == 1                                       # 兩檔都失敗也只記一次


def test_note_settings():
    expected = {"watch_quiet_volume_days": 5, "watch_quiet_volume_avg_days": 60, "watch_quiet_volume_ratio": 0.7,
                "watch_quiet_range_days": 10, "watch_quiet_range_pct": 10.0, "watch_warm_lookback_days": 5,
                "watch_warm_volume_ratio": 1.5, "watch_warm_ma_days": [5, 20, 60, 120, 240], "watch_warm_min_above": 4}
    assert {key: SCREENING_PARAMS[key] for key in expected} == expected
    assert SCREENING_PARAMS["watch_warm_ma_days"] == list(author_notes.NOTE_MA_DAYS)     # 畫面文字與參數一致
