"""連續 N 天確認的進出規則（設計文件 4.6，2026-12-06 修訂）。

compute_inputs 的真實資料（helpers）：外資的 6 日視窗要到第 6 個交易日（11-30）才算得出來，所以 11-30 以前每檔都不成立。
11-30、12-01、12-02 三天「當天條件」成立的情形：
- 1101：成立、成立、成立
- 1102、2317：成立、成立、不成立（1102 成交金額不足、2317 收盤未高於 4 日線）
- 1216：成立、成立、不成立（被「價格可能未還原」擋下）
- 2330：不成立、不成立、成立
watch_history_days＝3，所以歷史是 11-30、12-01、12-02；暖身 3 天是 11-25、11-26、11-27。
"""
import numpy as np
import pandas as pd

from config.settings import SCREENING_PARAMS
from screener.watch import pool
from tests.screener.watch.helpers import DAYS, PARAMS_VALUE, compute_inputs


def _params(enter, exit_, warmup=3):
    return {**PARAMS_VALUE, "watch_enter_days": enter, "watch_exit_days": exit_, "watch_confirm_warmup_days": warmup}


def _history(result):
    return result.history.groupby("date")["stock_id"].apply(sorted).to_dict()


def test_new_params_have_the_decided_values():
    assert (SCREENING_PARAMS["watch_enter_days"], SCREENING_PARAMS["watch_exit_days"],
            SCREENING_PARAMS["watch_confirm_warmup_days"]) == (3, 3, 20)


# ---- 狀態重放（純函式） ----
def _states(flags, enter=3, exit_=3):
    ok = pd.DataFrame({"9999": flags}, index=[f"d{i}" for i in range(len(flags))])
    states, passes, fails = pool.confirm_states(ok, enter, exit_)
    return states["9999"].tolist(), passes["9999"].tolist(), fails["9999"].tolist()


def test_enters_only_after_n_consecutive_days():
    states, passes, _ = _states([True, True, False, True, True, True])
    # 前兩天成立後中斷，不入池；第 4～6 天連續 3 天成立，第 6 天入池
    assert states == [False, False, False, False, False, True]
    assert passes == [1, 2, 0, 1, 2, 3]


def test_exits_on_the_nth_consecutive_failing_day_and_one_good_day_resets_the_count():
    states, _, fails = _states([True, True, True, False, False, True, False, False, False, True])
    # 第 3 天入池；第 4、5 天不成立還在池裡；第 6 天成立把不成立的天數歸零；
    # 第 7、8 天不成立還在池裡，第 9 天是連續第 3 天不成立 → 出池（這一天不算在池中）；第 10 天只成立 1 天，不會回來
    assert states == [False, False, True, True, True, True, True, True, False, False]
    assert fails == [0, 0, 0, 1, 2, 0, 1, 2, 3, 0]


def test_one_and_one_equals_the_daily_condition():
    rng = np.random.default_rng(7)
    ok = pd.DataFrame(rng.random((40, 6)) > 0.5, columns=[f"{1000 + k}" for k in range(6)])
    states, _, _ = pool.confirm_states(ok, 1, 1)
    assert states.equals(ok)


# ---- compute：真實資料 ----
def test_compute_three_days_to_enter_with_candidates():
    result = pool.compute(**compute_inputs(params=_params(3, 3)))
    # 只有 1101 連續 3 天成立 → 12-02 入池、新進；1102、1216、2317 只成立 2 天就斷了，從來沒有入池
    assert _history(result) == {"2026-12-02": ["1101"]}
    row = result.pool.set_index("stock_id").loc["1101"]
    assert row[["entry_date", "pool_days", "is_new", "today_ok", "fail_days"]].tolist() == \
        ["2026-12-02", 1, True, True, 0]
    assert row["today_reasons"] is None
    # 2330 參考日成立但只連續 1 天 → 候選；1101 已入池不是候選
    assert result.candidates.to_dict("records") == [
        {"stock_id": "2330", "name": "台積電", "market": "TWSE", "industry": "半導體業", "pass_days": 1,
         "handover_date": None, "handover_drop": None}]
    # 剔除名單照現行方式：只因防呆不入池的 1216 仍列出；1102、2317 前一天不在池子裡，不列
    assert result.excluded["stock_id"].tolist() == ["1216"]


def test_compute_stays_in_pool_on_failing_days_and_reports_them():
    result = pool.compute(**compute_inputs(params=_params(2, 3)))
    # 2 天進：1101、1102、1216、2317 都在 12-01 入池；12-02 1102、2317 第 1 天不成立，還在池子裡
    rows = result.pool.set_index("stock_id")
    assert sorted(rows.index) == ["1101", "1102", "2317"]
    assert rows.loc["2317", ["today_ok", "fail_days", "is_new", "entry_date", "pool_days"]].tolist() == \
        [False, 1, False, "2026-12-01", 2]
    assert rows.loc["2317", "today_reasons"] == ["A 不成立（收盤未高於 4 日線）"]
    assert rows.loc["1102", "today_reasons"] == ["3 日平均成交金額 1,000 萬元，低於 2,000 萬元"]
    assert rows.loc["1101", ["today_ok", "fail_days"]].tolist() == [True, 0]
    assert result.candidates["stock_id"].tolist() == ["2330"]


def test_price_suspect_on_the_reference_day_is_out_regardless_of_state():
    result = pool.compute(**compute_inputs(params=_params(1, 3)))
    # 1216 在 11-30、12-01 都在池子裡；參考日只不成立 1 天（未滿 3 天），但因為「價格可能未還原」一律不在參考日的池子裡
    assert "1216" not in set(result.pool["stock_id"])
    assert _history(result)["2026-12-01"] == ["1101", "1102", "1216", "2317"]
    assert "1216" not in _history(result)["2026-12-02"]
    excluded = result.excluded.set_index("stock_id")
    assert excluded.index.tolist() == ["1216"]
    # 不是連續 3 天不成立出池的，原因不加「連續 N 天不成立」
    assert excluded.loc["1216", ["reasons", "price_suspect"]].tolist() == [[pool.SUSPECT_REASON], True]
    assert sorted(result.pool["stock_id"]) == ["1101", "1102", "2317", "2330"]


def test_one_and_one_ignores_the_warmup():
    first = pool.compute(**compute_inputs(params=_params(1, 1, warmup=0)))
    second = pool.compute(**compute_inputs(params=_params(1, 1, warmup=3)))
    pd.testing.assert_frame_equal(first.pool, second.pool)
    pd.testing.assert_frame_equal(first.history, second.history)
    pd.testing.assert_frame_equal(first.excluded, second.excluded)
    assert first.candidates.empty and second.candidates.empty


# ---- compute：把指定股票指定日子的當天條件換掉，其餘照真實計算 ----
def _script(monkeypatch, script):
    """script：{股票: {日期: 當天條件}}。改成不成立時 A 也改成不成立（原因「測試」），讓剔除原因看得出來。"""
    original = pool._evaluate_day

    def scripted(position, day, features_by_day, tables, stale, params):
        frame = original(position, day, features_by_day, tables, stale, params)
        for stock, by_day in script.items():
            if day in by_day and stock in frame.index:
                frame.loc[stock, "today_ok"] = by_day[day]
                if not by_day[day]:
                    frame.loc[stock, ["a_status", "a_reason"]] = [pool.FAIL, "測試"]
        return frame
    monkeypatch.setattr(pool, "_evaluate_day", scripted)


REPLAY = DAYS[3:]          # 暖身 3 天＋歷史 3 天：11-25、11-26、11-27、11-30、12-01、12-02


def test_exit_on_the_third_failing_day_with_the_reason(monkeypatch):
    _script(monkeypatch, {"1101": dict(zip(REPLAY, [True, True, True, False, False, False]))})
    result = pool.compute(**compute_inputs(params=_params(3, 3)))
    # 暖身期 11-27 入池；11-30、12-01 不成立第 1、2 天還在；12-02 第 3 天 → 出池
    history = _history(result)
    assert "1101" in history["2026-11-30"] and "1101" in history["2026-12-01"]
    assert "1101" not in history.get("2026-12-02", [])
    excluded = result.excluded.set_index("stock_id")
    assert excluded.loc["1101", "reasons"] == ["連續 3 天不成立", "A 不成立（測試）"]


def test_warmup_decides_the_state_on_the_first_history_day(monkeypatch):
    script = {"1101": dict(zip(REPLAY, [True, True, True, False, False, True]))}
    _script(monkeypatch, script)
    warm = pool.compute(**compute_inputs(params=_params(3, 3)))
    # 有暖身：11-27 已入池，歷史 3 天都在池子裡，入池日停在歷史第一天（到達上限）
    row = warm.pool.set_index("stock_id").loc["1101"]
    assert row[["entry_date", "pool_days", "pool_days_capped", "is_new", "today_ok"]].tolist() == \
        ["2026-11-30", 3, True, False, True]
    cold = pool.compute(**compute_inputs(params=_params(3, 3, warmup=0)))
    # 沒有暖身：從 11-30 起算，11-30、12-01 不成立，12-02 只成立 1 天 → 不在池子裡，是候選
    assert "1101" not in set(cold.pool["stock_id"])
    assert cold.candidates.set_index("stock_id").loc["1101", "pass_days"] == 1


def test_reference_day_failure_in_the_pool_counts_days(monkeypatch):
    _script(monkeypatch, {"1101": dict(zip(REPLAY, [True, True, True, True, False, False]))})
    row = pool.compute(**compute_inputs(params=_params(3, 3))).pool.set_index("stock_id").loc["1101"]
    assert row[["today_ok", "fail_days", "is_new"]].tolist() == [False, 2, False]
    assert row["today_reasons"] == ["A 不成立（測試）"]


# ---- 參考日沒有日K＝當天條件不成立，照狀態機走（不另設例外） ----
def _without_reference_bar(stock="1101", **overrides):
    inputs = compute_inputs(**overrides)
    bars = inputs["bars"]
    return {**inputs, "bars": bars[~((bars["stock_id"] == stock) & (bars["date"] == DAYS[-1]))]}


def test_missing_reference_bar_stays_in_the_pool_until_n_failing_days(monkeypatch):
    _script(monkeypatch, {"1101": dict(zip(REPLAY[:-1], [True] * 5))})     # 11-25～12-01 成立；12-02 沒有日K
    result = pool.compute(**_without_reference_bar(params=_params(3, 3)))
    row = result.pool.set_index("stock_id").loc["1101"]
    # 11-27 入池；參考日沒有日K → 不成立第 1 天，還在池子裡
    assert row[["today_ok", "fail_days", "is_new", "market", "name"]].tolist() == [False, 1, False, "TWSE", "台泥"]
    assert row["today_reasons"] == ["參考日沒有日K"]
    assert all(pd.isna(row[column]) for column in ("close", "ma", "ma_gap_pct"))
    assert row["pullback_reason"] == "參考日沒有日K"
    assert all(pd.isna(row[column]) for column in pool.PULLBACK_COLUMNS if column != "pullback_reason")
    assert "1101" in _history(result)["2026-12-02"] and "1101" not in set(result.excluded["stock_id"])


def test_missing_reference_bar_with_one_day_exit_matches_the_old_text():
    result = pool.compute(**_without_reference_bar(params=_params(1, 1)))
    # 1／1：12-01 在池、12-02 沒有日K → 出池，原因文字與舊版相同（不加前綴，市場留空）
    assert "1101" not in set(result.pool["stock_id"])
    excluded = result.excluded.set_index("stock_id")
    assert excluded.loc["1101", ["reasons", "market", "price_suspect"]].tolist() == [["參考日沒有日K"], None, False]


def test_missing_reference_bar_exits_after_n_days_with_the_prefix(monkeypatch):
    _script(monkeypatch, {"1101": dict(zip(REPLAY[:-1], [True, True, True, False, False]))})
    result = pool.compute(**_without_reference_bar(params=_params(3, 3)))
    # 11-27 入池；11-30、12-01 不成立，12-02 沒有日K是第 3 天 → 出池
    assert "1101" not in set(result.pool["stock_id"])
    assert result.excluded.set_index("stock_id").loc["1101", "reasons"] == ["連續 3 天不成立", "參考日沒有日K"]
