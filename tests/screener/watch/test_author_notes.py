"""作者會看的現象（只是描述）：疑似外資換手、量縮價穩、量增溫且站上均線。參數見 helpers.PARAMS。"""
import pandas as pd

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


def _compute_with_drop(shares=3_000_000.0, **overrides):
    """連續 2 天進、3 天出：1101 在池、1216 因防呆剔除、2330 是候選。"""
    stocks = ["1101", "2330", "1216"]
    inputs = compute_inputs(params={**PARAMS_VALUE, "watch_enter_days": 2, "watch_exit_days": 3}, **overrides)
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


def test_handover_setting():
    assert SCREENING_PARAMS["watch_handover_min_drop"] == 3.0
